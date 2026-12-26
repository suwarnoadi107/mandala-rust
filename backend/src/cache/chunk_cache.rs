use std::collections::HashMap;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use anyhow::Result;
use bytes::Bytes;
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::sync::Notify;

#[derive(Debug, Clone, Serialize)]
pub struct ChunkCacheStats {
    pub enabled: bool,
    pub cache_dir: String,
    pub files: u64,
    pub size_mb: f64,
    pub max_mb: u64,
    pub ttl: u64,
    pub worker_hits: u64,
    pub worker_misses: u64,
    pub worker_coalesced: u64,
    pub worker_evictions: u64,
}

pub struct DiskChunkCache {
    enabled: bool,
    cache_dir: PathBuf,
    max_bytes: u64,
    ttl_sec: u64,
    meta_ttl_sec: u64,
    hits: AtomicU64,
    misses: AtomicU64,
    coalesced: AtomicU64,
    evictions: AtomicU64,
    inflight: Mutex<HashMap<String, Arc<Notify>>>,
}

impl DiskChunkCache {
    pub fn new(
        enabled: bool,
        cache_dir: impl Into<PathBuf>,
        max_mb: u64,
        ttl_sec: u64,
        meta_ttl_sec: u64,
    ) -> Self {
        let dir = cache_dir.into();
        if enabled {
            let _ = fs::create_dir_all(&dir);
        }
        Self {
            enabled,
            cache_dir: dir,
            max_bytes: max_mb.saturating_mul(1024 * 1024),
            ttl_sec,
            meta_ttl_sec,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            coalesced: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            inflight: Mutex::new(HashMap::new()),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    fn is_metadata_key(key: &str) -> bool {
        let base = key.rsplit('/').next().unwrap_or(key);
        matches!(
            base,
            ".zmetadata" | ".zarray" | ".zgroup" | ".zattrs" | "zarr.json"
        )
    }

    fn cache_path(&self, full_key: &str) -> PathBuf {
        let mut hasher = Sha256::new();
        hasher.update(full_key.as_bytes());
        let digest = hex::encode(hasher.finalize());
        self.cache_dir.join(digest)
    }

    fn read_cached_sync(&self, path: &Path, key: &str) -> Option<Bytes> {
        let meta = fs::metadata(path).ok()?;
        let modified = meta.modified().ok()?;
        let age = SystemTime::now()
            .duration_since(modified)
            .unwrap_or(Duration::ZERO)
            .as_secs();

        let is_meta = Self::is_metadata_key(key);
        let effective_ttl = if is_meta && self.ttl_sec > 0 && self.meta_ttl_sec > 0 {
            self.ttl_sec.min(self.meta_ttl_sec)
        } else {
            self.ttl_sec
        };

        if effective_ttl > 0 && age > effective_ttl {
            let _ = fs::remove_file(path);
            return None;
        }

        let data = fs::read(path).ok()?;
        Some(Bytes::from(data))
    }

    fn write_cached_sync(&self, path: &Path, data: &[u8]) {
        if self.max_bytes > 0 && (data.len() as u64) > self.max_bytes / 2 {
            return;
        }
        let tmp_name = format!(
            "{}.tmp.{}.{}",
            path.file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("chunk"),
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        );
        let tmp_path = self.cache_dir.join(tmp_name);
        if fs::write(&tmp_path, data).is_ok() {
            if fs::rename(&tmp_path, path).is_ok() {
                self.evict_if_needed_sync();
                return;
            }
        }
        let _ = fs::remove_file(&tmp_path);
    }

    fn evict_if_needed_sync(&self) {
        if self.max_bytes == 0 || !self.cache_dir.is_dir() {
            return;
        }
        let Ok(rd) = fs::read_dir(&self.cache_dir) else {
            return;
        };
        let mut entries: Vec<(SystemTime, u64, PathBuf)> = Vec::new();
        let mut total_size: u64 = 0;

        for entry in rd.flatten() {
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            if name_str.starts_with(".tmp.")
                || name_str.ends_with(".lock")
                || name_str.contains(".tmp.")
            {
                continue;
            }
            if let Ok(meta) = entry.metadata() {
                if meta.is_file() {
                    let sz = meta.len();
                    total_size = total_size.saturating_add(sz);
                    let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                    entries.push((mtime, sz, entry.path()));
                }
            }
        }

        if total_size <= self.max_bytes {
            return;
        }

        entries.sort_by_key(|(mtime, _, _)| *mtime);
        let target_bytes = (self.max_bytes as f64 * 0.85) as u64;
        let mut evicted: u64 = 0;
        for (_, sz, path) in entries {
            if total_size <= target_bytes {
                break;
            }
            if fs::remove_file(path).is_ok() {
                total_size = total_size.saturating_sub(sz);
                evicted += 1;
            }
        }
        if evicted > 0 {
            self.evictions.fetch_add(evicted, Ordering::Relaxed);
        }
    }

    /// Fetches a chunk from disk cache or coalesces concurrent misses via in-process Notify singleflight.
    pub async fn get_or_fetch<F, Fut>(&self, full_key: &str, fetcher: F) -> Result<Option<Bytes>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<Bytes>>>,
    {
        if !self.enabled {
            return fetcher().await;
        }

        let path = self.cache_path(full_key);
        let key_owned = full_key.to_string();

        // Fast-path cache hit
        if let Some(hit) = tokio::task::spawn_blocking({
            let path = path.clone();
            let key = key_owned.clone();
            let cache_dir = self.cache_dir.clone();
            let max_bytes = self.max_bytes;
            let ttl_sec = self.ttl_sec;
            let meta_ttl_sec = self.meta_ttl_sec;
            move || {
                let dummy = Self {
                    enabled: true,
                    cache_dir,
                    max_bytes,
                    ttl_sec,
                    meta_ttl_sec,
                    hits: AtomicU64::new(0),
                    misses: AtomicU64::new(0),
                    coalesced: AtomicU64::new(0),
                    evictions: AtomicU64::new(0),
                    inflight: Mutex::new(HashMap::new()),
                };
                dummy.read_cached_sync(&path, &key)
            }
        })
        .await
        .ok()
        .flatten()
        {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(Some(hit));
        }

        // Singleflight coordination
        let (is_leader, notify) = {
            let mut map = self.inflight.lock().unwrap();
            if let Some(existing) = map.get(&key_owned) {
                (false, existing.clone())
            } else {
                let n = Arc::new(Notify::new());
                map.insert(key_owned.clone(), n.clone());
                (true, n)
            }
        };

        if !is_leader {
            let _ = tokio::time::timeout(Duration::from_secs(35), notify.notified()).await;
            if let Some(hit) = self.read_cached_sync(&path, &key_owned) {
                self.hits.fetch_add(1, Ordering::Relaxed);
                self.coalesced.fetch_add(1, Ordering::Relaxed);
                return Ok(Some(hit));
            }
            // Fallback: fetch directly if leader failed or returned None
            self.misses.fetch_add(1, Ordering::Relaxed);
            return fetcher().await;
        }

        // Leader: fetch, write to disk, and notify all waiters
        struct InflightGuard<'a> {
            cache: &'a DiskChunkCache,
            key: String,
            notify: Arc<Notify>,
        }
        impl Drop for InflightGuard<'_> {
            fn drop(&mut self) {
                if let Ok(mut map) = self.cache.inflight.lock() {
                    map.remove(&self.key);
                }
                self.notify.notify_waiters();
            }
        }
        let _guard = InflightGuard {
            cache: self,
            key: key_owned.clone(),
            notify,
        };

        self.misses.fetch_add(1, Ordering::Relaxed);
        let fetched = fetcher().await?;
        if let Some(ref bytes) = fetched {
            let path_w = path.clone();
            let bytes_w = bytes.clone();
            let dir_w = self.cache_dir.clone();
            let max_b = self.max_bytes;
            let ttl_s = self.ttl_sec;
            let meta_ttl_s = self.meta_ttl_sec;
            let evict_cnt = tokio::task::spawn_blocking(move || {
                let tmp_cache = DiskChunkCache {
                    enabled: true,
                    cache_dir: dir_w,
                    max_bytes: max_b,
                    ttl_sec: ttl_s,
                    meta_ttl_sec: meta_ttl_s,
                    hits: AtomicU64::new(0),
                    misses: AtomicU64::new(0),
                    coalesced: AtomicU64::new(0),
                    evictions: AtomicU64::new(0),
                    inflight: Mutex::new(HashMap::new()),
                };
                tmp_cache.write_cached_sync(&path_w, &bytes_w);
                tmp_cache.evictions.load(Ordering::Relaxed)
            })
            .await
            .unwrap_or(0);
            if evict_cnt > 0 {
                self.evictions.fetch_add(evict_cnt, Ordering::Relaxed);
            }
        }
        Ok(fetched)
    }

    pub fn stats(&self) -> ChunkCacheStats {
        let mut files: u64 = 0;
        let mut total_bytes: u64 = 0;
        if self.cache_dir.is_dir() {
            if let Ok(rd) = fs::read_dir(&self.cache_dir) {
                for entry in rd.flatten() {
                    let name = entry.file_name();
                    let s = name.to_string_lossy();
                    if s.starts_with(".tmp.") || s.ends_with(".lock") || s.contains(".tmp.") {
                        continue;
                    }
                    if let Ok(meta) = entry.metadata() {
                        if meta.is_file() {
                            files += 1;
                            total_bytes = total_bytes.saturating_add(meta.len());
                        }
                    }
                }
            }
        }
        ChunkCacheStats {
            enabled: self.enabled,
            cache_dir: self.cache_dir.to_string_lossy().to_string(),
            files,
            size_mb: ((total_bytes as f64 / (1024.0 * 1024.0)) * 100.0).round() / 100.0,
            max_mb: self.max_bytes / (1024 * 1024),
            ttl: self.ttl_sec,
            worker_hits: self.hits.load(Ordering::Relaxed),
            worker_misses: self.misses.load(Ordering::Relaxed),
            worker_coalesced: self.coalesced.load(Ordering::Relaxed),
            worker_evictions: self.evictions.load(Ordering::Relaxed),
        }
    }

    pub fn clear(&self) -> u64 {
        let mut removed: u64 = 0;
        if self.cache_dir.is_dir() {
            if let Ok(rd) = fs::read_dir(&self.cache_dir) {
                for entry in rd.flatten() {
                    if let Ok(meta) = entry.metadata() {
                        if meta.is_file() && fs::remove_file(entry.path()).is_ok() {
                            removed += 1;
                        }
                    }
                }
            }
        }
        self.hits.store(0, Ordering::Relaxed);
        self.misses.store(0, Ordering::Relaxed);
        self.coalesced.store(0, Ordering::Relaxed);
        self.evictions.store(0, Ordering::Relaxed);
        removed
    }
}
