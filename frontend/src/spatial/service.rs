use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use dashmap::DashMap;
use futures_util::stream::{self, StreamExt};
use moka::future::Cache;
use thiserror::Error;
use tracing::{info, warn};

use crate::spatial::capabilities::{CapabilitiesStore, LayerCapabilities};
use crate::spatial::config::SpatialConfig;
use crate::spatial::grid::{
    haversine_km, sample_geometry, snap_to_level, step_for_level, xyz_to_epsg3857_bbox, CellKey,
    SpatialError,
};
use crate::spatial::models::{
    AggregateOutput, AggregationKind, CellOutput, GeoJsonGeometry, LayerSummary, OutputMode,
    ResponseMeta, SpatialHealthResponse, SpatialStatsResponse, TimeseriesRequest,
    TimeseriesResponse, TrajectoryPointOutput,
};
use crate::spatial::wms_client::{FeatureSample, RawWmsResponse, WmsClient};

#[derive(Debug, Error)]
pub enum ServiceError {
    #[error("Layer '{0}' not found in WMS GetCapabilities")]
    LayerNotFound(String),
    #[error("Layer '{0}' has no valid TIME entries in WMS GetCapabilities")]
    NoValidTimes(String),
    #[error("Invalid start_time '{0}': expected ISO-8601 / RFC3339 timestamp")]
    InvalidStartTime(String),
    #[error("Spatial error: {0}")]
    Spatial(#[from] SpatialError),
    #[error("Bad request: {0}")]
    BadRequest(String),
    #[error("Upstream WMS error: {0}")]
    Upstream(String),
}

#[derive(Debug, Clone)]
pub struct CachedWmsGatewayResp {
    pub status: u16,
    pub content_type: String,
    pub cache_control: Option<String>,
    pub content_disposition: Option<String>,
    pub body: Bytes,
}

pub enum WmsGatewayFetchError {
    Timeout(String),
    Unreachable(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CacheKey {
    layer: Arc<str>,
    ref_time: Arc<str>,
    cell: CellKey,
    time: Arc<str>,
}

#[derive(Clone)]
pub struct MandalaSpatialService {
    pub config: Arc<SpatialConfig>,
    pub capabilities: CapabilitiesStore,
    pub wms: WmsClient,
    cache: Cache<CacheKey, FeatureSample>,
    tile_cache: Cache<String, Bytes>,
    raw_wms_cache: Cache<String, RawWmsResponse>,
    raw_wms_short_cache: Cache<String, RawWmsResponse>,
    wms_gateway_long_cache: Cache<String, CachedWmsGatewayResp>,
    wms_gateway_short_cache: Cache<String, CachedWmsGatewayResp>,
    popular_cells: Arc<DashMap<(String, CellKey), AtomicU64>>,
    cache_hits: Arc<AtomicU64>,
    cache_misses: Arc<AtomicU64>,
    tile_cache_hits: Arc<AtomicU64>,
    tile_cache_misses: Arc<AtomicU64>,
}

impl MandalaSpatialService {
    pub fn new(config: Arc<SpatialConfig>) -> anyhow::Result<Self> {
        let wms = WmsClient::new(config.clone())?;
        let capabilities = CapabilitiesStore::new();

        let cache = Cache::builder()
            .max_capacity(config.cache_max_entries)
            .time_to_live(Duration::from_secs(config.cache_ttl_secs))
            .build();

        let tile_cache = Cache::builder()
            .weigher(|_k: &String, v: &Bytes| v.len().clamp(1, u32::MAX as usize) as u32)
            .max_capacity(config.tile_cache_max_bytes)
            .time_to_live(Duration::from_secs(config.tile_cache_ttl_secs))
            .build();

        let raw_wms_cache = Cache::builder()
            .weigher(|_k: &String, v: &RawWmsResponse| {
                v.body.len().clamp(1, u32::MAX as usize) as u32
            })
            .max_capacity(config.tile_cache_max_bytes)
            .time_to_live(Duration::from_secs(config.tile_cache_ttl_secs))
            .build();

        let raw_wms_short_cache = Cache::builder()
            .weigher(|_k: &String, v: &RawWmsResponse| {
                v.body.len().clamp(1, u32::MAX as usize) as u32
            })
            .max_capacity(32 * 1024 * 1024)
            .time_to_live(Duration::from_secs(60))
            .build();

        let wms_gateway_long_cache = Cache::builder()
            .weigher(|_k: &String, v: &CachedWmsGatewayResp| {
                v.body.len().clamp(1, u32::MAX as usize) as u32
            })
            .max_capacity(config.tile_cache_max_bytes)
            .time_to_live(Duration::from_secs(config.tile_cache_ttl_secs))
            .build();

        let wms_gateway_short_cache = Cache::builder()
            .weigher(|_k: &String, v: &CachedWmsGatewayResp| {
                v.body.len().clamp(1, u32::MAX as usize) as u32
            })
            .max_capacity(32 * 1024 * 1024)
            .time_to_live(Duration::from_secs(60))
            .build();

        Ok(Self {
            config,
            capabilities,
            wms,
            cache,
            tile_cache,
            raw_wms_cache,
            raw_wms_short_cache,
            wms_gateway_long_cache,
            wms_gateway_short_cache,
            popular_cells: Arc::new(DashMap::new()),
            cache_hits: Arc::new(AtomicU64::new(0)),
            cache_misses: Arc::new(AtomicU64::new(0)),
            tile_cache_hits: Arc::new(AtomicU64::new(0)),
            tile_cache_misses: Arc::new(AtomicU64::new(0)),
        })
    }

    pub async fn sync_capabilities_once(&self) -> anyhow::Result<Vec<(String, String)>> {
        self.capabilities
            .refresh(
                self.wms.raw_http(),
                &self.config.wms_base_url,
                self.config.wms_api_key.as_deref(),
                self.config.wms_bearer_token.as_deref(),
            )
            .await
    }

    pub async fn health(&self) -> SpatialHealthResponse {
        let snap = self.capabilities.snapshot().await;
        SpatialHealthResponse {
            status: if snap.layers.is_empty() {
                "degraded".to_string()
            } else {
                "ok".to_string()
            },
            wms_base_url: self.config.wms_base_url.clone(),
            layers_loaded: snap.layers.len(),
            last_capabilities_sync: snap.last_synced_at.map(|t| t.to_rfc3339()),
            cache_entries: self.cache.entry_count(),
        }
    }

    pub async fn stats(&self) -> SpatialStatsResponse {
        let hits = self.cache_hits.load(Ordering::Relaxed);
        let misses = self.cache_misses.load(Ordering::Relaxed);
        let total = hits + misses;
        let ratio = if total > 0 {
            hits as f64 / total as f64
        } else {
            0.0
        };
        let (up_req, up_err) = self.wms.metrics();

        SpatialStatsResponse {
            cache_entries: self.cache.entry_count(),
            cache_hits: hits,
            cache_misses: misses,
            cache_hit_ratio: round_4(ratio),
            tile_cache_entries: self.tile_cache.entry_count()
                + self.raw_wms_cache.entry_count()
                + self.raw_wms_short_cache.entry_count()
                + self.wms_gateway_long_cache.entry_count()
                + self.wms_gateway_short_cache.entry_count(),
            tile_cache_hits: self.tile_cache_hits.load(Ordering::Relaxed),
            tile_cache_misses: self.tile_cache_misses.load(Ordering::Relaxed),
            upstream_requests: up_req,
            upstream_errors: up_err,
            tracked_popular_cells: self.popular_cells.len(),
            layers_loaded: self.capabilities.layer_count().await,
        }
    }

    pub async fn list_layers(&self, filter: Option<&str>) -> Vec<LayerSummary> {
        let snap = self.capabilities.snapshot().await;
        let q = filter.map(|s| s.to_ascii_lowercase());
        let mut list: Vec<LayerSummary> = snap
            .layers
            .values()
            .filter(|l| match &q {
                Some(needle) => l.name.to_ascii_lowercase().contains(needle),
                None => true,
            })
            .map(|l| LayerSummary {
                name: l.name.clone(),
                title: l.title.clone(),
                default_reference_time: l.default_reference_time.clone(),
                time_count: l.times.len(),
                first_time: l.times.first().cloned(),
                last_time: l.times.last().cloned(),
                configured_min_k: self.config.min_k_for_layer(&l.name),
            })
            .collect();
        list.sort_by(|a, b| a.name.cmp(&b.name));
        list
    }

    pub async fn query_timeseries(
        &self,
        req: TimeseriesRequest,
    ) -> Result<TimeseriesResponse, ServiceError> {
        if req.point_times.is_some() {
            return self.query_linestring_trajectory(req).await;
        }

        let started = Instant::now();
        let layer_caps = self
            .capabilities
            .get_layer(&req.layer)
            .await
            .ok_or_else(|| ServiceError::LayerNotFound(req.layer.clone()))?;

        let mut warnings = Vec::new();
        let ref_time = req
            .reference_time
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| layer_caps.default_reference_time.clone());

        let horizon = req.horizon_hours.unwrap_or(60).clamp(1, 240);
        let selected_times = select_valid_times(
            &layer_caps,
            req.start_time.as_deref(),
            horizon,
            &mut warnings,
        )?;

        let min_k = req
            .min_k
            .unwrap_or_else(|| self.config.min_k_for_layer(&req.layer));
        let max_cells = req
            .max_cells
            .map(|m| m.clamp(1, self.config.max_cells_per_query))
            .unwrap_or(self.config.max_cells_per_query);

        let sampled = sample_geometry(
            &req.geometry,
            self.config.base_step_deg,
            min_k,
            max_cells,
            self.config.max_geometry_vertices,
        )?;
        warnings.extend(sampled.warnings);

        for cell in &sampled.cells {
            self.record_popularity(&req.layer, cell.key);
        }

        let n_cells = sampled.cells.len();
        let n_times = selected_times.len();
        let layer_arc: Arc<str> = Arc::from(req.layer.as_str());
        let ref_arc: Arc<str> = Arc::from(ref_time.as_deref().unwrap_or(""));
        let time_arcs: Vec<Arc<str>> = selected_times
            .iter()
            .map(|t| Arc::from(t.as_str()))
            .collect();

        let mut jobs = Vec::with_capacity(n_cells * n_times);
        for (ci, cell) in sampled.cells.iter().enumerate() {
            for (ti, t_arc) in time_arcs.iter().enumerate() {
                jobs.push((ci, ti, cell.key, cell.lat, cell.lon, t_arc.clone()));
            }
        }

        let fanout = (self.config.global_concurrency * 2).max(1);
        let svc = self.clone();

        let results: Vec<(usize, usize, bool, Result<FeatureSample, String>)> = stream::iter(jobs)
            .map(|(ci, ti, cell_key, lat, lon, t_arc)| {
                let svc = svc.clone();
                let layer_arc = layer_arc.clone();
                let ref_arc = ref_arc.clone();
                async move {
                    let key = CacheKey {
                        layer: layer_arc,
                        ref_time: ref_arc,
                        cell: cell_key,
                        time: t_arc,
                    };
                    let (was_hit, res) = svc.get_or_fetch(key, lat, lon).await;
                    (ci, ti, was_hit, res)
                }
            })
            .buffer_unordered(fanout)
            .collect()
            .await;

        let mut matrix: Vec<Vec<Option<f64>>> = vec![vec![None; n_times]; n_cells];
        let mut unit: Option<String> = None;
        let mut hit_count = 0usize;
        let mut ok_count = 0usize;
        let mut fail_count = 0usize;

        for (ci, ti, was_hit, res) in results {
            if was_hit {
                hit_count += 1;
            }
            match res {
                Ok(sample) => {
                    ok_count += 1;
                    matrix[ci][ti] = sample.value;
                    if unit.is_none() {
                        if let Some(u) = sample.unit {
                            unit = Some(u.to_string());
                        }
                    }
                }
                Err(_) => {
                    fail_count += 1;
                    matrix[ci][ti] = None;
                }
            }
        }

        if fail_count > 0 {
            warnings.push(format!(
                "{fail_count} of {} cell-time subrequests failed and were filled with null",
                n_cells * n_times
            ));
        }

        let total_points = (n_cells * n_times).max(1);
        let cache_hit_ratio = round_4(hit_count as f64 / total_points as f64);
        let completeness = round_4(ok_count as f64 / total_points as f64);

        let is_point = matches!(req.geometry, GeoJsonGeometry::Point(_));

        let aggregate = if is_point {
            None
        } else {
            match req.output_mode {
                OutputMode::Aggregate | OutputMode::Both => {
                    let kinds = req
                        .aggregations
                        .unwrap_or_else(|| vec![AggregationKind::Mean]);
                    if kinds.is_empty() {
                        None
                    } else {
                        Some(compute_aggregations(&matrix, n_times, &kinds))
                    }
                }
                OutputMode::Raw => None,
            }
        };

        let cells = if is_point || matches!(req.output_mode, OutputMode::Raw | OutputMode::Both) {
            Some(
                sampled
                    .cells
                    .into_iter()
                    .zip(matrix.into_iter())
                    .map(|(c, values)| CellOutput {
                        cell_id: c.key.id_string(),
                        lat: c.lat,
                        lon: c.lon,
                        distance_km: c.distance_km,
                        values,
                    })
                    .collect(),
            )
        } else {
            None
        };

        Ok(TimeseriesResponse {
            meta: ResponseMeta {
                layer: req.layer,
                unit,
                reference_time: ref_time,
                geometry_type: req.geometry.kind_str().to_string(),
                grid_level_k: sampled.grid_level_k,
                grid_step_deg: sampled.grid_step_deg,
                sampled_cells: n_cells,
                total_distance_km: sampled.total_distance_km,
                distance_range_km: sampled.total_distance_km.map(|d| [0.0, d]),
                cache_hit_ratio,
                completeness,
                elapsed_ms: started.elapsed().as_millis() as u64,
                warnings,
            },
            times: selected_times,
            aggregate,
            cells,
            trajectory: None,
        })
    }

    async fn query_linestring_trajectory(
        &self,
        req: TimeseriesRequest,
    ) -> Result<TimeseriesResponse, ServiceError> {
        let started = Instant::now();
        let point_times = req.point_times.clone().unwrap_or_default();

        let coords = match &req.geometry {
            GeoJsonGeometry::LineString(c) => c,
            other => {
                return Err(ServiceError::BadRequest(format!(
                    "'point_times' is only supported for LineString geometry, got {}",
                    other.kind_str()
                )));
            }
        };

        if coords.is_empty() || point_times.is_empty() {
            return Err(ServiceError::BadRequest(
                "LineString coordinates and 'point_times' must not be empty".to_string(),
            ));
        }
        if coords.len() != point_times.len() {
            return Err(ServiceError::BadRequest(format!(
                "Length mismatch: LineString has {} coordinates, but 'point_times' has {} timestamps",
                coords.len(),
                point_times.len()
            )));
        }
        let max_waypoints = (self.config.max_cells_per_query * 5).max(100);
        if coords.len() > max_waypoints {
            return Err(ServiceError::BadRequest(format!(
                "Too many trajectory waypoints ({}): maximum allowed is {max_waypoints}",
                coords.len()
            )));
        }

        let layer_caps = self
            .capabilities
            .get_layer(&req.layer)
            .await
            .ok_or_else(|| ServiceError::LayerNotFound(req.layer.clone()))?;
        if layer_caps.times.is_empty() {
            return Err(ServiceError::NoValidTimes(req.layer.clone()));
        }

        let ref_time = req
            .reference_time
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| layer_caps.default_reference_time.clone());

        let min_k = req
            .min_k
            .unwrap_or_else(|| self.config.min_k_for_layer(&req.layer))
            .min(14);
        let grid_step = step_for_level(self.config.base_step_deg, min_k);

        let mut warnings = Vec::new();
        let mut snapped_time_count = 0usize;
        let mut waypoints = Vec::with_capacity(coords.len());
        let mut cum_km = 0.0f64;

        for (idx, (&[lon, lat], req_time_raw)) in coords.iter().zip(point_times.iter()).enumerate() {
            if !lat.is_finite()
                || !lon.is_finite()
                || !(-90.0..=90.0).contains(&lat)
                || !(-180.0..=180.0).contains(&lon)
            {
                return Err(ServiceError::Spatial(SpatialError::InvalidCoordinate(
                    lat, lon,
                )));
            }
            if idx > 0 {
                let [prev_lon, prev_lat] = coords[idx - 1];
                cum_km += haversine_km(prev_lat, prev_lon, lat, lon);
            }

            let (matched_time, diff_secs) =
                match_nearest_valid_time(&layer_caps.times, req_time_raw)?;
            if diff_secs > 0 {
                snapped_time_count += 1;
            }

            let cell_key = snap_to_level(lat, lon, self.config.base_step_deg, min_k);
            let (slat, slon) = cell_key.to_lat_lon(self.config.base_step_deg);
            self.record_popularity(&req.layer, cell_key);

            waypoints.push((
                idx,
                cell_key,
                lat,
                lon,
                slat,
                slon,
                (cum_km * 100.0).round() / 100.0,
                req_time_raw.clone(),
                matched_time,
            ));
        }

        if snapped_time_count > 0 {
            warnings.push(format!(
                "{snapped_time_count} of {} requested point_times did not match an exact layer step and were snapped to the nearest valid timestamp",
                waypoints.len()
            ));
        }

        let total_distance_km = (cum_km * 100.0).round() / 100.0;
        let layer_arc: Arc<str> = Arc::from(req.layer.as_str());
        let ref_arc: Arc<str> = Arc::from(ref_time.as_deref().unwrap_or(""));
        let fanout = (self.config.global_concurrency * 2).max(1);
        let svc = self.clone();

        let jobs: Vec<_> = waypoints
            .iter()
            .map(|(idx, key, _, _, slat, slon, _, _, matched_t)| {
                (*idx, *key, *slat, *slon, Arc::<str>::from(matched_t.as_str()))
            })
            .collect();

        let results: Vec<(usize, bool, Result<FeatureSample, String>)> = stream::iter(jobs)
            .map(|(idx, cell_key, slat, slon, t_arc)| {
                let svc = svc.clone();
                let layer_arc = layer_arc.clone();
                let ref_arc = ref_arc.clone();
                async move {
                    let key = CacheKey {
                        layer: layer_arc,
                        ref_time: ref_arc,
                        cell: cell_key,
                        time: t_arc,
                    };
                    let (was_hit, res) = svc.get_or_fetch(key, slat, slon).await;
                    (idx, was_hit, res)
                }
            })
            .buffer_unordered(fanout)
            .collect()
            .await;

        let n = waypoints.len();
        let mut values: Vec<Option<f64>> = vec![None; n];
        let mut unit: Option<String> = None;
        let mut hit_count = 0usize;
        let mut ok_count = 0usize;
        let mut fail_count = 0usize;

        for (idx, was_hit, res) in results {
            if was_hit {
                hit_count += 1;
            }
            match res {
                Ok(sample) => {
                    ok_count += 1;
                    values[idx] = sample.value;
                    if unit.is_none() {
                        if let Some(u) = sample.unit {
                            unit = Some(u.to_string());
                        }
                    }
                }
                Err(_) => {
                    fail_count += 1;
                    values[idx] = None;
                }
            }
        }

        if fail_count > 0 {
            warnings.push(format!(
                "{fail_count} of {n} trajectory point lookups failed and were filled with null"
            ));
        }

        let mut matched_times = Vec::with_capacity(n);
        let mut trajectory = Vec::with_capacity(n);
        for ((idx, key, in_lat, in_lon, slat, slon, dist_km, req_t, matched_t), val) in
            waypoints.into_iter().zip(values.into_iter())
        {
            matched_times.push(matched_t.clone());
            trajectory.push(TrajectoryPointOutput {
                index: idx,
                cell_id: key.id_string(),
                input_lat: in_lat,
                input_lon: in_lon,
                lat: slat,
                lon: slon,
                distance_km: dist_km,
                requested_time: req_t,
                time: matched_t,
                value: val,
            });
        }

        Ok(TimeseriesResponse {
            meta: ResponseMeta {
                layer: req.layer,
                unit,
                reference_time: ref_time,
                geometry_type: "LineString".to_string(),
                grid_level_k: min_k,
                grid_step_deg: grid_step,
                sampled_cells: n,
                total_distance_km: Some(total_distance_km),
                distance_range_km: Some([0.0, total_distance_km]),
                cache_hit_ratio: round_4(hit_count as f64 / n.max(1) as f64),
                completeness: round_4(ok_count as f64 / n.max(1) as f64),
                elapsed_ms: started.elapsed().as_millis() as u64,
                warnings,
            },
            times: matched_times,
            aggregate: None,
            cells: None,
            trajectory: Some(trajectory),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn get_xyz_tile(
        &self,
        layer: &str,
        z: u32,
        x: u32,
        y: u32,
        time: Option<&str>,
        reference_time: Option<&str>,
        styles: Option<&str>,
        tile_size: u32,
    ) -> Result<(Bytes, bool), ServiceError> {
        let caps = self
            .capabilities
            .get_layer(layer)
            .await
            .ok_or_else(|| ServiceError::LayerNotFound(layer.to_string()))?;

        let (min_x, min_y, max_x, max_y) = xyz_to_epsg3857_bbox(z, x, y)?;
        let bbox = format!("{min_x:.6},{min_y:.6},{max_x:.6},{max_y:.6}");
        let size = tile_size.clamp(64, 1024);

        let resolved_ref = reference_time
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| caps.default_reference_time.clone());

        let resolved_time = match time.map(str::trim).filter(|s| !s.is_empty()) {
            Some(t) => Some(t.to_string()),
            None => {
                let mut w = Vec::new();
                select_valid_times(&caps, None, 1, &mut w)
                    .ok()
                    .and_then(|v| v.into_iter().next())
            }
        };

        let cache_key = format!(
            "xyz|{layer}|{}|{}|{}|{size}|{z}/{x}/{y}",
            resolved_ref.as_deref().unwrap_or(""),
            resolved_time.as_deref().unwrap_or(""),
            styles.unwrap_or(""),
        );

        self.get_or_fetch_png(cache_key, || {
            let wms = self.wms.clone();
            let layer = layer.to_string();
            let styles = styles.map(str::to_string);
            async move {
                wms.fetch_map_png(
                    &layer,
                    "EPSG:3857",
                    &bbox,
                    size,
                    size,
                    resolved_time.as_deref(),
                    resolved_ref.as_deref(),
                    styles.as_deref(),
                    true,
                )
                .await
            }
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn get_wms_map(
        &self,
        layer: &str,
        crs: &str,
        bbox: &str,
        width: u32,
        height: u32,
        time: Option<&str>,
        reference_time: Option<&str>,
        styles: Option<&str>,
        transparent: bool,
    ) -> Result<(Bytes, bool), ServiceError> {
        let caps = self
            .capabilities
            .get_layer(layer)
            .await
            .ok_or_else(|| ServiceError::LayerNotFound(layer.to_string()))?;

        if !matches!(crs, "EPSG:3857" | "EPSG:4326" | "CRS:84") {
            return Err(ServiceError::BadRequest(format!(
                "Unsupported CRS '{crs}': allowed EPSG:3857, EPSG:4326, CRS:84"
            )));
        }
        let bbox_parts: Vec<&str> = bbox.split(',').collect();
        if bbox_parts.len() != 4 || bbox_parts.iter().any(|p| p.trim().parse::<f64>().is_err()) {
            return Err(ServiceError::BadRequest(format!(
                "Invalid bbox '{bbox}': expected 4 comma-separated numbers"
            )));
        }
        let w = width.clamp(1, 2048);
        let h = height.clamp(1, 2048);

        let resolved_ref = reference_time
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| caps.default_reference_time.clone());

        let resolved_time = match time.map(str::trim).filter(|s| !s.is_empty()) {
            Some(t) => Some(t.to_string()),
            None => {
                let mut warn_buf = Vec::new();
                select_valid_times(&caps, None, 1, &mut warn_buf)
                    .ok()
                    .and_then(|v| v.into_iter().next())
            }
        };

        let cache_key = format!(
            "map|{layer}|{crs}|{bbox}|{w}x{h}|{}|{}|{}|{transparent}",
            resolved_ref.as_deref().unwrap_or(""),
            resolved_time.as_deref().unwrap_or(""),
            styles.unwrap_or(""),
        );

        self.get_or_fetch_png(cache_key, || {
            let wms = self.wms.clone();
            let layer = layer.to_string();
            let crs = crs.to_string();
            let bbox = bbox.to_string();
            let styles = styles.map(str::to_string);
            async move {
                wms.fetch_map_png(
                    &layer,
                    &crs,
                    &bbox,
                    w,
                    h,
                    resolved_time.as_deref(),
                    resolved_ref.as_deref(),
                    styles.as_deref(),
                    transparent,
                )
                .await
            }
        })
        .await
    }

    pub async fn get_wms_legend(
        &self,
        layer: &str,
        style: Option<&str>,
        width: Option<u32>,
        height: Option<u32>,
    ) -> Result<(Bytes, bool), ServiceError> {
        if self.capabilities.get_layer(layer).await.is_none() {
            return Err(ServiceError::LayerNotFound(layer.to_string()));
        }
        let w = width.map(|v| v.clamp(16, 1024));
        let h = height.map(|v| v.clamp(16, 1024));

        let cache_key = format!(
            "legend|{layer}|{}|{:?}|{:?}",
            style.unwrap_or(""),
            w,
            h
        );

        self.get_or_fetch_png(cache_key, || {
            let wms = self.wms.clone();
            let layer = layer.to_string();
            let style = style.map(str::to_string);
            async move { wms.fetch_legend_png(&layer, style.as_deref(), w, h).await }
        })
        .await
    }

    /// Cached 1:1 passthrough to upstream `/wms` (automatically strips gateway JWT `token` param).
    pub async fn proxy_raw_wms(
        &self,
        raw_query: &str,
    ) -> Result<(RawWmsResponse, &'static str), ServiceError> {
        let clean_query = strip_token_from_raw_query(raw_query);
        let (canonical_key, use_long_cache) = canonicalize_wms_query(&clean_query);
        let target_cache = if use_long_cache {
            &self.raw_wms_cache
        } else {
            &self.raw_wms_short_cache
        };

        if let Some(hit) = target_cache.get(&canonical_key).await {
            self.tile_cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok((hit, "HIT"));
        }

        self.tile_cache_misses.fetch_add(1, Ordering::Relaxed);
        let wms = self.wms.clone();
        let query_owned = clean_query;

        enum ProxyOutcome {
            Passthrough(RawWmsResponse),
            Err(String),
        }

        let res = target_cache
            .try_get_with(canonical_key, async move {
                match wms.fetch_raw_wms(&query_owned).await {
                    Ok(raw) if raw.status == 200 => Ok(raw),
                    Ok(raw) => Err(ProxyOutcome::Passthrough(raw)),
                    Err(e) => Err(ProxyOutcome::Err(e.to_string())),
                }
            })
            .await;

        match res {
            Ok(raw) => Ok((raw, "MISS")),
            Err(arc_err) => match arc_err.as_ref() {
                ProxyOutcome::Passthrough(raw) => Ok((raw.clone(), "BYPASS")),
                ProxyOutcome::Err(msg) => Err(ServiceError::Upstream(msg.clone())),
            },
        }
    }

    /// Cached fetch with singleflight (`moka::try_get_with`) for `/API/TCFPS/wms` and `/API/TCFPS/wms/archive`.
    /// Caches ONLY HTTP 200 OK; non-200 responses pass through with `BYPASS` and errors are never cached.
    pub async fn get_or_fetch_wms_gateway<F, Fut>(
        &self,
        namespace: &str,
        params: &[(String, String)],
        force_long_cache: bool,
        fetcher: F,
    ) -> Result<(CachedWmsGatewayResp, &'static str, f64), (WmsGatewayFetchError, f64)>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<CachedWmsGatewayResp, WmsGatewayFetchError>>,
    {
        let (canonical_query, query_wants_long) = canonicalize_wms_pairs(params);
        let cache_key = format!("{namespace}:{canonical_query}");
        let target_cache = if force_long_cache || query_wants_long {
            &self.wms_gateway_long_cache
        } else {
            &self.wms_gateway_short_cache
        };

        if let Some(hit) = target_cache.get(&cache_key).await {
            self.tile_cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok((hit, "HIT", 0.0));
        }

        self.tile_cache_misses.fetch_add(1, Ordering::Relaxed);
        let t0 = Instant::now();

        enum Outcome {
            Passthrough(CachedWmsGatewayResp),
            FetchErr(WmsGatewayFetchError),
        }

        let fut = fetcher();
        let res = target_cache
            .try_get_with(cache_key, async move {
                match fut.await {
                    Ok(resp) if resp.status == 200 => Ok(resp),
                    Ok(resp) => Err(Outcome::Passthrough(resp)),
                    Err(e) => Err(Outcome::FetchErr(e)),
                }
            })
            .await;

        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        match res {
            Ok(resp) => Ok((resp, "MISS", elapsed_ms)),
            Err(arc_err) => match arc_err.as_ref() {
                Outcome::Passthrough(resp) => Ok((resp.clone(), "BYPASS", elapsed_ms)),
                Outcome::FetchErr(WmsGatewayFetchError::Timeout(msg)) => {
                    Err((WmsGatewayFetchError::Timeout(msg.clone()), elapsed_ms))
                }
                Outcome::FetchErr(WmsGatewayFetchError::Unreachable(msg)) => {
                    Err((WmsGatewayFetchError::Unreachable(msg.clone()), elapsed_ms))
                }
            },
        }
    }

    pub fn invalidate_wms_caches(&self) {
        self.tile_cache.invalidate_all();
        self.raw_wms_cache.invalidate_all();
        self.raw_wms_short_cache.invalidate_all();
        self.wms_gateway_long_cache.invalidate_all();
        self.wms_gateway_short_cache.invalidate_all();
    }

    pub fn invalidate_all_caches(&self) {
        self.cache.invalidate_all();
        self.invalidate_wms_caches();
    }

    async fn get_or_fetch_png<F, Fut>(
        &self,
        key: String,
        fetcher: F,
    ) -> Result<(Bytes, bool), ServiceError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<Bytes>>,
    {
        if let Some(hit) = self.tile_cache.get(&key).await {
            self.tile_cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok((hit, true));
        }

        self.tile_cache_misses.fetch_add(1, Ordering::Relaxed);
        let fut = fetcher();
        let res = self
            .tile_cache
            .try_get_with(key, async move { fut.await.map_err(|e| e.to_string()) })
            .await;

        match res {
            Ok(bytes) => Ok((bytes, false)),
            Err(arc_err) => Err(ServiceError::Upstream(arc_err.as_ref().clone())),
        }
    }

    async fn get_or_fetch(
        &self,
        key: CacheKey,
        lat: f64,
        lon: f64,
    ) -> (bool, Result<FeatureSample, String>) {
        if let Some(hit) = self.cache.get(&key).await {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
            return (true, Ok(hit));
        }

        self.cache_misses.fetch_add(1, Ordering::Relaxed);

        let wms = self.wms.clone();
        let layer = key.layer.clone();
        let ref_time = key.ref_time.clone();
        let time = key.time.clone();

        let res = self
            .cache
            .try_get_with(key, async move {
                let rt = if ref_time.is_empty() {
                    None
                } else {
                    Some(ref_time.as_ref())
                };
                wms.fetch_feature_info(&layer, lat, lon, &time, rt)
                    .await
                    .map_err(|e| e.to_string())
            })
            .await;

        match res {
            Ok(sample) => (false, Ok(sample)),
            Err(arc_err) => (false, Err(arc_err.as_ref().clone())),
        }
    }

    fn record_popularity(&self, layer: &str, cell: CellKey) {
        let key = (layer.to_string(), cell);
        if let Some(counter) = self.popular_cells.get(&key) {
            counter.fetch_add(1, Ordering::Relaxed);
        } else if self.popular_cells.len() < 50_000 {
            self.popular_cells.insert(key, AtomicU64::new(1));
        }
    }

    pub async fn prewarm_changed_layers(&self, changed: Vec<(String, String)>) {
        if self.config.prewarm_top_n == 0 || changed.is_empty() {
            return;
        }

        for (layer_name, new_ref_time) in changed {
            let mut candidates: Vec<(CellKey, u64)> = self
                .popular_cells
                .iter()
                .filter(|entry| entry.key().0 == layer_name)
                .map(|entry| (entry.key().1, entry.value().load(Ordering::Relaxed)))
                .collect();

            if candidates.is_empty() {
                continue;
            }
            candidates.sort_by(|a, b| b.1.cmp(&a.1));
            candidates.truncate(self.config.prewarm_top_n);

            let Some(caps) = self.capabilities.get_layer(&layer_name).await else {
                continue;
            };
            let mut dummy_warn = Vec::new();
            let Ok(times) = select_valid_times(&caps, None, 60, &mut dummy_warn) else {
                continue;
            };

            info!(
                layer = %layer_name,
                reference_time = %new_ref_time,
                cells = candidates.len(),
                times = times.len(),
                "Starting background pre-warm for popular spatial cells"
            );

            let layer_arc: Arc<str> = Arc::from(layer_name.as_str());
            let ref_arc: Arc<str> = Arc::from(new_ref_time.as_str());
            let mut jobs = Vec::with_capacity(candidates.len() * times.len());

            for (cell, _) in candidates {
                let (lat, lon) = cell.to_lat_lon(self.config.base_step_deg);
                for t in &times {
                    jobs.push((cell, lat, lon, Arc::<str>::from(t.as_str())));
                }
            }

            let svc = self.clone();
            let prewarm_conc = self.config.prewarm_concurrency;
            let warmed: usize = stream::iter(jobs)
                .map(|(cell, lat, lon, t_arc)| {
                    let svc = svc.clone();
                    let layer_arc = layer_arc.clone();
                    let ref_arc = ref_arc.clone();
                    async move {
                        let key = CacheKey {
                            layer: layer_arc,
                            ref_time: ref_arc,
                            cell,
                            time: t_arc,
                        };
                        let (_, res) = svc.get_or_fetch(key, lat, lon).await;
                        usize::from(res.is_ok())
                    }
                })
                .buffer_unordered(prewarm_conc)
                .fold(0usize, |acc, ok| async move { acc + ok })
                .await;

            info!(
                layer = %layer_name,
                warmed_points = warmed,
                "Finished background spatial pre-warm"
            );
        }
    }

    pub fn spawn_capabilities_watcher(self) {
        let interval_secs = self.config.capabilities_refresh_secs;
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs));
            ticker.tick().await;
            loop {
                ticker.tick().await;
                match self.sync_capabilities_once().await {
                    Ok(changed) if !changed.is_empty() => {
                        let svc = self.clone();
                        tokio::spawn(async move {
                            svc.prewarm_changed_layers(changed).await;
                        });
                    }
                    Ok(_) => {}
                    Err(e) => {
                        warn!(err = %e, "Periodic WMS GetCapabilities refresh failed");
                    }
                }
            }
        });
    }
}

fn strip_token_from_raw_query(raw_query: &str) -> String {
    raw_query
        .split('&')
        .filter(|part| {
            if part.is_empty() {
                return false;
            }
            let key = part.split_once('=').map(|(k, _)| k).unwrap_or(part);
            !key.eq_ignore_ascii_case("token")
        })
        .collect::<Vec<_>>()
        .join("&")
}

fn match_nearest_valid_time(
    valid_times: &[String],
    requested: &str,
) -> Result<(String, i64), ServiceError> {
    let target = DateTime::parse_from_rfc3339(requested.trim())
        .map_err(|_| ServiceError::InvalidStartTime(requested.to_string()))?
        .with_timezone(&Utc);

    let mut best: Option<(&String, i64)> = None;
    for candidate in valid_times {
        if let Ok(dt) = DateTime::parse_from_rfc3339(candidate) {
            let diff = (dt.with_timezone(&Utc) - target).num_seconds().abs();
            if best.map(|(_, b)| diff < b).unwrap_or(true) {
                best = Some((candidate, diff));
                if diff == 0 {
                    break;
                }
            }
        }
    }

    match best {
        Some((s, diff)) => Ok((s.clone(), diff)),
        None => Ok((valid_times[0].clone(), i64::MAX)),
    }
}

fn select_valid_times(
    caps: &LayerCapabilities,
    start_time: Option<&str>,
    horizon: usize,
    warnings: &mut Vec<String>,
) -> Result<Vec<String>, ServiceError> {
    if caps.times.is_empty() {
        return Err(ServiceError::NoValidTimes(caps.name.clone()));
    }

    let parsed: Vec<Option<DateTime<Utc>>> = caps
        .times
        .iter()
        .map(|s| {
            DateTime::parse_from_rfc3339(s)
                .ok()
                .map(|dt| dt.with_timezone(&Utc))
        })
        .collect();

    let start_idx = if let Some(st_raw) = start_time {
        let target = DateTime::parse_from_rfc3339(st_raw)
            .map_err(|_| ServiceError::InvalidStartTime(st_raw.to_string()))?
            .with_timezone(&Utc);
        parsed
            .iter()
            .position(|dt| dt.map(|d| d >= target).unwrap_or(false))
            .unwrap_or_else(|| {
                warnings.push(format!(
                    "Requested start_time '{}' is after latest available time; falling back to first available time",
                    st_raw
                ));
                0
            })
    } else {
        let cutoff = Utc::now() - ChronoDuration::hours(1);
        match parsed
            .iter()
            .position(|dt| dt.map(|d| d >= cutoff).unwrap_or(false))
        {
            Some(idx) => idx,
            None => {
                warnings.push(
                    "Layer timestamps are older than current system clock; serving from first available valid timestamp"
                        .to_string(),
                );
                0
            }
        }
    };

    let slice: Vec<String> = caps
        .times
        .iter()
        .skip(start_idx)
        .take(horizon)
        .cloned()
        .collect();

    if slice.len() < horizon {
        warnings.push(format!(
            "Requested horizon {} steps, but layer has {} available steps from start index",
            horizon,
            slice.len()
        ));
    }

    Ok(slice)
}

fn compute_aggregations(
    matrix: &[Vec<Option<f64>>],
    n_times: usize,
    kinds: &[AggregationKind],
) -> AggregateOutput {
    let want_mean = kinds.contains(&AggregationKind::Mean);
    let want_std = kinds.contains(&AggregationKind::Std);
    let want_min = kinds.contains(&AggregationKind::Min);
    let want_max = kinds.contains(&AggregationKind::Max);

    let mut mean_v = want_mean.then(|| Vec::with_capacity(n_times));
    let mut std_v = want_std.then(|| Vec::with_capacity(n_times));
    let mut min_v = want_min.then(|| Vec::with_capacity(n_times));
    let mut max_v = want_max.then(|| Vec::with_capacity(n_times));

    let mut vals = Vec::with_capacity(matrix.len());
    for ti in 0..n_times {
        vals.clear();
        for row in matrix {
            if let Some(v) = row[ti] {
                if v.is_finite() {
                    vals.push(v);
                }
            }
        }

        if vals.is_empty() {
            if let Some(v) = &mut mean_v {
                v.push(None);
            }
            if let Some(v) = &mut std_v {
                v.push(None);
            }
            if let Some(v) = &mut min_v {
                v.push(None);
            }
            if let Some(v) = &mut max_v {
                v.push(None);
            }
            continue;
        }

        let n = vals.len() as f64;
        let mean = vals.iter().sum::<f64>() / n;

        if let Some(v) = &mut mean_v {
            v.push(Some(round_4(mean)));
        }
        if let Some(v) = &mut std_v {
            let var = vals.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n;
            v.push(Some(round_4(var.sqrt())));
        }
        if let Some(v) = &mut min_v {
            let m = vals.iter().copied().fold(f64::INFINITY, f64::min);
            v.push(Some(round_4(m)));
        }
        if let Some(v) = &mut max_v {
            let m = vals.iter().copied().fold(f64::NEG_INFINITY, f64::max);
            v.push(Some(round_4(m)));
        }
    }

    AggregateOutput {
        mean: mean_v,
        std: std_v,
        min: min_v,
        max: max_v,
    }
}

#[inline]
fn round_4(v: f64) -> f64 {
    (v * 10_000.0).round() / 10_000.0
}

fn canonicalize_wms_pairs(params: &[(String, String)]) -> (String, bool) {
    let mut pairs: Vec<(String, String)> = params
        .iter()
        .filter(|(k, _)| !k.eq_ignore_ascii_case("token"))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    pairs.sort();

    let mut is_capabilities = false;
    let mut is_legend = false;
    let mut has_time = false;
    let mut has_ref = false;

    for (k, v) in &pairs {
        if k == "request" {
            if v.eq_ignore_ascii_case("getcapabilities") {
                is_capabilities = true;
            } else if v.eq_ignore_ascii_case("getlegendgraphic") {
                is_legend = true;
            }
        } else if k == "time" && !v.is_empty() {
            has_time = true;
        } else if (k == "reference_time" || k == "dim_reference_time") && !v.is_empty() {
            has_ref = true;
        }
    }

    let use_long_cache = !is_capabilities && (is_legend || has_time || has_ref);
    let key = pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    (key, use_long_cache)
}

fn canonicalize_wms_query(raw_query: &str) -> (String, bool) {
    let mut pairs: Vec<(String, &str)> = raw_query
        .split('&')
        .filter(|s| !s.is_empty())
        .map(|kv| match kv.split_once('=') {
            Some((k, v)) => (k.to_ascii_lowercase(), v),
            None => (kv.to_ascii_lowercase(), ""),
        })
        .collect();
    pairs.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(b.1)));

    let mut is_capabilities = false;
    let mut is_legend = false;
    let mut has_time = false;
    let mut has_ref = false;

    for (k, v) in &pairs {
        if k == "request" {
            if v.eq_ignore_ascii_case("getcapabilities") {
                is_capabilities = true;
            } else if v.eq_ignore_ascii_case("getlegendgraphic") {
                is_legend = true;
            }
        } else if k == "time" && !v.is_empty() {
            has_time = true;
        } else if (k == "reference_time" || k == "dim_reference_time") && !v.is_empty() {
            has_ref = true;
        }
    }

    let use_long_cache = !is_capabilities && (is_legend || has_time || has_ref);
    let mut key = String::with_capacity(raw_query.len() + 8);
    for (i, (k, v)) in pairs.iter().enumerate() {
        if i > 0 {
            key.push('&');
        }
        key.push_str(k);
        key.push('=');
        key.push_str(v);
    }
    (key, use_long_cache)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_aggregations_with_nulls() {
        let matrix = vec![
            vec![Some(20.0), Some(30.0)],
            vec![Some(24.0), None],
            vec![Some(28.0), Some(34.0)],
        ];
        let agg = compute_aggregations(
            &matrix,
            2,
            &[
                AggregationKind::Mean,
                AggregationKind::Std,
                AggregationKind::Min,
                AggregationKind::Max,
            ],
        );
        assert_eq!(agg.mean.unwrap(), vec![Some(24.0), Some(32.0)]);
        assert_eq!(agg.std.unwrap()[1], Some(2.0));
        assert_eq!(agg.min.unwrap(), vec![Some(20.0), Some(30.0)]);
        assert_eq!(agg.max.unwrap(), vec![Some(28.0), Some(34.0)]);
    }

    #[test]
    fn test_match_nearest_valid_time() {
        let valid = vec![
            "2026-12-07T06:00:00+00:00".to_string(),
            "2026-12-07T09:00:00+00:00".to_string(),
            "2026-12-07T12:00:00+00:00".to_string(),
        ];
        let (m1, d1) = match_nearest_valid_time(&valid, "2026-12-07T09:00:00Z").unwrap();
        assert_eq!(m1, "2026-12-07T09:00:00+00:00");
        assert_eq!(d1, 0);

        let (m2, d2) = match_nearest_valid_time(&valid, "2026-12-07T10:00:00Z").unwrap();
        assert_eq!(m2, "2026-12-07T09:00:00+00:00");
        assert_eq!(d2, 3600);
    }

    #[test]
    fn test_strip_token_from_raw_query() {
        let cleaned = strip_token_from_raw_query("SERVICE=WMS&token=secret.jwt.here&REQUEST=GetMap");
        assert_eq!(cleaned, "SERVICE=WMS&REQUEST=GetMap");
    }
}
