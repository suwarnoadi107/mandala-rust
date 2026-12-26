use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use bytes::Bytes;
use chrono::{Datelike, Utc};
use futures::stream::{self, StreamExt};
use moka::future::Cache;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjPath;
use object_store::{ClientOptions, Error as ObjError, ObjectStore};
use serde::Serialize;

use crate::cache::chunk_cache::DiskChunkCache;
use crate::config::AppConfig;
use crate::zarr::codec::{decode_filters, decompress_chunk, fill_value_bytes};
use crate::zarr::metadata::{ZarrArrayMeta, ZarrGroupMeta};

#[derive(Debug, Clone, Serialize)]
pub struct ZarrMetaCacheInfo {
    pub hits: u64,
    pub misses: u64,
    pub currsize: u64,
    pub maxsize: u64,
    pub ttl: u64,
}

pub struct S3ZarrStore {
    store: Arc<dyn ObjectStore>,
    pub bucket: String,
    pub chunk_cache: Arc<DiskChunkCache>,
    meta_cache: Cache<String, Arc<ZarrGroupMeta>>,
    meta_hits: AtomicU64,
    meta_misses: AtomicU64,
    meta_maxsize: u64,
    meta_ttl: u64,
}

impl S3ZarrStore {
    pub fn new(cfg: &AppConfig) -> Result<Self> {
        let client_opts = ClientOptions::new()
            .with_allow_invalid_certificates(true)
            .with_allow_http(true)
            .with_connect_timeout(Duration::from_secs(300))
            .with_timeout(Duration::from_secs(300));

        let s3 = AmazonS3Builder::new()
            .with_endpoint(&cfg.s3_endpoint)
            .with_region(&cfg.s3_region)
            .with_bucket_name(&cfg.s3_bucket)
            .with_access_key_id(&cfg.s3_key)
            .with_secret_access_key(&cfg.s3_secret)
            .with_virtual_hosted_style_request(false)
            .with_client_options(client_opts)
            .build()?;

        let chunk_cache = Arc::new(DiskChunkCache::new(
            cfg.zarr_chunk_cache_enabled,
            &cfg.zarr_chunk_cache_dir,
            cfg.zarr_chunk_cache_max_mb,
            cfg.zarr_chunk_cache_ttl,
            cfg.zarr_metadata_cache_ttl,
        ));

        let meta_cache = Cache::builder()
            .max_capacity(cfg.zarr_metadata_cache_maxsize)
            .time_to_live(Duration::from_secs(cfg.zarr_metadata_cache_ttl))
            .build();

        Ok(Self {
            store: Arc::new(s3),
            bucket: cfg.s3_bucket.clone(),
            chunk_cache,
            meta_cache,
            meta_hits: AtomicU64::new(0),
            meta_misses: AtomicU64::new(0),
            meta_maxsize: cfg.zarr_metadata_cache_maxsize,
            meta_ttl: cfg.zarr_metadata_cache_ttl,
        })
    }

    pub fn is_mutable_partition(prefix: &str) -> bool {
        let lower = prefix.to_lowercase();
        let now = Utc::now();
        if lower.contains("/obs/") && lower.contains(&format!("year={}", now.year())) {
            return true;
        }
        if lower.contains("/grid/")
            && lower.contains(&format!("year={}/month={:02}", now.year(), now.month()))
        {
            return true;
        }
        false
    }

    /// Raw object GET returning `Ok(None)` on 404 NotFound.
    pub async fn get_raw_object(&self, key: &str) -> Result<Option<Bytes>> {
        let clean = key.trim_start_matches('/');
        let path = ObjPath::from(clean);
        match self.store.get(&path).await {
            Ok(res) => Ok(Some(res.bytes().await?)),
            Err(ObjError::NotFound { .. }) => Ok(None),
            Err(e) => Err(anyhow!("S3 GET failed for {clean}: {e}")),
        }
    }

    /// Lists sub-prefixes matching `partition_prefix` (e.g. `year=`, `month=`, `day=`), sorted descending.
    pub async fn list_sorted_partitions(
        &self,
        base_prefix: &str,
        partition_prefix: &str,
    ) -> Vec<String> {
        let clean = format!("{}/", base_prefix.trim_matches('/'));
        let path = ObjPath::from(clean.as_str());
        let Ok(list_res) = self.store.list_with_delimiter(Some(&path)).await else {
            return Vec::new();
        };

        let mut matched: Vec<(i64, String, String)> = Vec::new();
        for p in list_res.common_prefixes {
            let p_str = p.to_string();
            let name = p_str.trim_end_matches('/').rsplit('/').next().unwrap_or("");
            if let Some(val_str) = name.strip_prefix(partition_prefix) {
                let num = val_str.parse::<i64>().unwrap_or(i64::MIN);
                matched.push((num, val_str.to_string(), p_str.trim_end_matches('/').to_string()));
            }
        }

        matched.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
        matched.into_iter().map(|(_, _, p)| p).collect()
    }

    /// Opens consolidated `.zmetadata` for a Zarr v2 partition.
    pub async fn open_group(&self, prefix: &str) -> Result<Arc<ZarrGroupMeta>> {
        let clean = prefix.trim_matches('/').to_string();
        let mutable = Self::is_mutable_partition(&clean);

        if !mutable {
            if let Some(cached) = self.meta_cache.get(&clean).await {
                self.meta_hits.fetch_add(1, Ordering::Relaxed);
                return Ok(cached);
            }
        }

        self.meta_misses.fetch_add(1, Ordering::Relaxed);
        let zmeta_key = format!("{clean}/.zmetadata");
        let full_cache_key = format!("{}/{zmeta_key}", self.bucket);

        let bytes_opt = if mutable {
            self.get_raw_object(&zmeta_key).await?
        } else {
            self.chunk_cache
                .get_or_fetch(&full_cache_key, || self.get_raw_object(&zmeta_key))
                .await?
        };

        let bytes = bytes_opt
            .ok_or_else(|| anyhow!("No Zarr .zmetadata found at {clean}"))?;
        let group = Arc::new(ZarrGroupMeta::from_consolidated_json(&clean, &bytes)?);

        if !mutable {
            self.meta_cache.insert(clean, group.clone()).await;
        }
        Ok(group)
    }

    /// Reads an arbitrary N-dimensional subset `[start..end)` per axis of a Zarr v2 array,
    /// fetching ONLY overlapping chunks concurrently (via DiskChunkCache for immutable partitions).
    pub async fn read_array_subset_raw(
        &self,
        group: &ZarrGroupMeta,
        arr: &ZarrArrayMeta,
        slices: &[(usize, usize)],
    ) -> Result<Vec<u8>> {
        let ndim = arr.shape.len();
        if slices.len() != ndim {
            return Err(anyhow!(
                "Slice rank {} != array rank {} for {}",
                slices.len(),
                ndim,
                arr.name
            ));
        }

        let elem_size = arr.dtype.element_size();
        let out_shape: Vec<usize> = slices.iter().map(|(s, e)| e.saturating_sub(*s)).collect();
        let total_elems: usize = out_shape.iter().product();
        if total_elems == 0 {
            return Ok(Vec::new());
        }

        // Pre-fill output buffer with fill_value (handles missing chunks per Zarr spec)
        let fv_bytes = fill_value_bytes(arr);
        let mut out = Vec::with_capacity(total_elems * elem_size);
        for _ in 0..total_elems {
            out.extend_from_slice(&fv_bytes);
        }

        if ndim == 0 {
            // Scalar array ("0")
            let raw = self.fetch_decoded_chunk(group, arr, "0").await?;
            if let Some(chunk_bytes) = raw {
                if chunk_bytes.len() >= elem_size {
                    out[..elem_size].copy_from_slice(&chunk_bytes[..elem_size]);
                }
            }
            return Ok(out);
        }

        // Compute overlapping chunk coordinate ranges per axis
        let chunk_ranges: Vec<(usize, usize)> = (0..ndim)
            .map(|d| {
                let csize = arr.chunks[d].max(1);
                let (s, e) = slices[d];
                let c_start = s / csize;
                let c_end = (e - 1) / csize + 1;
                (c_start, c_end)
            })
            .collect();

        let chunk_coords = cartesian_coords(&chunk_ranges);
        let concurrency = 16usize;

        let fetched_chunks: Vec<(Vec<usize>, Option<Vec<u8>>)> = stream::iter(chunk_coords)
            .map(|coords| {
                let chunk_name = coords
                    .iter()
                    .map(|c| c.to_string())
                    .collect::<Vec<_>>()
                    .join(&arr.dimension_separator);
                async move {
                    let data = self.fetch_decoded_chunk(group, arr, &chunk_name).await?;
                    Ok::<_, anyhow::Error>((coords, data))
                }
            })
            .buffer_unordered(concurrency)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()?;

        let out_strides = compute_c_strides(&out_shape);
        let chunk_strides = compute_c_strides(&arr.chunks);

        for (coords, data_opt) in fetched_chunks {
            let Some(chunk_bytes) = data_opt else {
                continue;
            };
            let expected_chunk_bytes: usize = arr.chunks.iter().product::<usize>() * elem_size;
            // Live-append obs partitions can transiently have a partial/mismatched chunk size
            if chunk_bytes.len() < expected_chunk_bytes && ndim > 1 {
                return Err(anyhow!(
                    "cannot reshape chunk {:?} for {}: got {} bytes, expected {}",
                    coords,
                    arr.name,
                    chunk_bytes.len(),
                    expected_chunk_bytes
                ));
            }
            let max_chunk_elems = chunk_bytes.len() / elem_size;

            // Compute intersection of chunk [c_lo, c_hi) with requested slice [s, e)
            let mut copy_ranges: Vec<(usize, usize, usize)> = Vec::with_capacity(ndim);
            let mut empty = false;
            for d in 0..ndim {
                let c_lo = coords[d] * arr.chunks[d];
                let c_hi = (c_lo + arr.chunks[d]).min(arr.shape[d]);
                let lo = slices[d].0.max(c_lo);
                let hi = slices[d].1.min(c_hi);
                if lo >= hi {
                    empty = true;
                    break;
                }
                copy_ranges.push((lo - c_lo, lo - slices[d].0, hi - lo));
            }
            if empty {
                continue;
            }

            // Copy contiguous inner-dimension spans
            copy_nd_slice(
                &chunk_bytes,
                max_chunk_elems,
                &chunk_strides,
                &mut out,
                &out_strides,
                &copy_ranges,
                elem_size,
            );
        }

        Ok(out)
    }

    pub async fn read_array_full_raw(
        &self,
        group: &ZarrGroupMeta,
        arr: &ZarrArrayMeta,
    ) -> Result<Vec<u8>> {
        let slices: Vec<(usize, usize)> = arr.shape.iter().map(|&n| (0, n)).collect();
        self.read_array_subset_raw(group, arr, &slices).await
    }

    async fn fetch_decoded_chunk(
        &self,
        group: &ZarrGroupMeta,
        arr: &ZarrArrayMeta,
        chunk_name: &str,
    ) -> Result<Option<Vec<u8>>> {
        let rel_key = format!("{}/{}/{}", group.root_prefix, arr.name, chunk_name);
        let full_cache_key = format!("{}/{}", self.bucket, rel_key);
        let mutable = Self::is_mutable_partition(&group.root_prefix);

        let compressed_opt = if mutable {
            self.get_raw_object(&rel_key).await?
        } else {
            self.chunk_cache
                .get_or_fetch(&full_cache_key, || self.get_raw_object(&rel_key))
                .await?
        };

        let Some(compressed) = compressed_opt else {
            return Ok(None);
        };

        let comp = arr.compressor.clone();
        let filters = arr.filters.clone();
        let decoded = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
            let decompressed = decompress_chunk(&compressed, comp.as_ref())?;
            decode_filters(decompressed, &filters)
        })
        .await??;

        Ok(Some(decoded))
    }

    pub fn meta_cache_info(&self) -> ZarrMetaCacheInfo {
        ZarrMetaCacheInfo {
            hits: self.meta_hits.load(Ordering::Relaxed),
            misses: self.meta_misses.load(Ordering::Relaxed),
            currsize: self.meta_cache.entry_count(),
            maxsize: self.meta_maxsize,
            ttl: self.meta_ttl,
        }
    }

    pub fn clear_meta_cache(&self) -> u64 {
        let prev = self.meta_cache.entry_count();
        self.meta_cache.invalidate_all();
        self.meta_hits.store(0, Ordering::Relaxed);
        self.meta_misses.store(0, Ordering::Relaxed);
        prev
    }
}

fn cartesian_coords(ranges: &[(usize, usize)]) -> Vec<Vec<usize>> {
    let mut acc = vec![Vec::with_capacity(ranges.len())];
    for &(start, end) in ranges {
        let mut next = Vec::with_capacity(acc.len() * end.saturating_sub(start));
        for prefix in &acc {
            for v in start..end {
                let mut row = prefix.clone();
                row.push(v);
                next.push(row);
            }
        }
        acc = next;
    }
    acc
}

fn compute_c_strides(shape: &[usize]) -> Vec<usize> {
    let mut strides = vec![1usize; shape.len()];
    for i in (0..shape.len().saturating_sub(1)).rev() {
        strides[i] = strides[i + 1] * shape[i + 1];
    }
    strides
}

fn copy_nd_slice(
    src: &[u8],
    src_max_elems: usize,
    src_strides: &[usize],
    dst: &mut [u8],
    dst_strides: &[usize],
    ranges: &[(usize, usize, usize)], // (src_off, dst_off, len) per dim
    elem_size: usize,
) {
    let ndim = ranges.len();
    if ndim == 1 {
        let (so, doff, len) = ranges[0];
        let actual_len = len.min(src_max_elems.saturating_sub(so));
        if actual_len == 0 {
            return;
        }
        let s_start = so * elem_size;
        let d_start = doff * elem_size;
        let byte_len = actual_len * elem_size;
        if s_start + byte_len <= src.len() && d_start + byte_len <= dst.len() {
            dst[d_start..d_start + byte_len].copy_from_slice(&src[s_start..s_start + byte_len]);
        }
        return;
    }

    // Iterate over outer dimensions [0..ndim-1], memcpy inner dim (ndim-1)
    let outer_dims = ndim - 1;
    let inner = ranges[outer_dims];
    let mut idx = vec![0usize; outer_dims];

    loop {
        let mut s_elem = inner.0;
        let mut d_elem = inner.1;
        for d in 0..outer_dims {
            s_elem += (ranges[d].0 + idx[d]) * src_strides[d];
            d_elem += (ranges[d].1 + idx[d]) * dst_strides[d];
        }
        let copy_elems = inner.2.min(src_max_elems.saturating_sub(s_elem));
        if copy_elems > 0 {
            let s_b = s_elem * elem_size;
            let d_b = d_elem * elem_size;
            let b_len = copy_elems * elem_size;
            if s_b + b_len <= src.len() && d_b + b_len <= dst.len() {
                dst[d_b..d_b + b_len].copy_from_slice(&src[s_b..s_b + b_len]);
            }
        }

        // Increment odometer
        let mut carry = true;
        for d in (0..outer_dims).rev() {
            idx[d] += 1;
            if idx[d] < ranges[d].2 {
                carry = false;
                break;
            }
            idx[d] = 0;
        }
        if carry {
            break;
        }
    }
}
