use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use md5::{Digest, Md5};
use redis::aio::ConnectionManager;
use redis::AsyncCommands;
use tokio::sync::watch;
use tracing::warn;

use crate::config::AppConfig;

#[derive(Debug, Clone)]
pub struct CachedResponse {
    pub status: u16,
    pub content_type: String,
    pub body: Bytes,
}

impl CachedResponse {
    /// Lightweight binary framing:
    /// [status: u16 BE][ct_len: u32 BE][ct bytes][body bytes]
    pub fn encode(&self) -> Vec<u8> {
        let ct_bytes = self.content_type.as_bytes();
        let mut out = Vec::with_capacity(6 + ct_bytes.len() + self.body.len());
        out.extend_from_slice(&self.status.to_be_bytes());
        out.extend_from_slice(&(ct_bytes.len() as u32).to_be_bytes());
        out.extend_from_slice(ct_bytes);
        out.extend_from_slice(&self.body);
        out
    }

    pub fn decode(raw: &[u8]) -> Option<Self> {
        if raw.len() < 6 {
            return None;
        }
        let status = u16::from_be_bytes([raw[0], raw[1]]);
        let ct_len = u32::from_be_bytes([raw[2], raw[3], raw[4], raw[5]]) as usize;
        if raw.len() < 6 + ct_len {
            return None;
        }
        let content_type = String::from_utf8(raw[6..6 + ct_len].to_vec()).ok()?;
        let body = Bytes::copy_from_slice(&raw[6 + ct_len..]);
        Some(Self {
            status,
            content_type,
            body,
        })
    }
}

#[derive(Clone)]
pub enum CacheBackend {
    Redis {
        conn: ConnectionManager,
        prefix: String,
    },
    Memory {
        store: Arc<DashMap<String, (Instant, Vec<u8>)>>,
        prefix: String,
    },
    Null,
}

impl CacheBackend {
    pub async fn from_config(cfg: &AppConfig) -> Self {
        match cfg.cache_type.to_lowercase().as_str() {
            "nullcache" | "null" => Self::Null,
            "simplecache" | "memory" | "memorycache" => Self::Memory {
                store: Arc::new(DashMap::new()),
                prefix: cfg.cache_key_prefix.clone(),
            },
            _ => {
                let redis_url = format!("redis://{}:{}/", cfg.redis_host, cfg.redis_port);
                match redis::Client::open(redis_url.as_str()) {
                    Ok(client) => match ConnectionManager::new(client).await {
                        Ok(conn) => Self::Redis {
                            conn,
                            prefix: cfg.cache_key_prefix.clone(),
                        },
                        Err(e) => {
                            warn!(
                                "Failed to connect to Redis at {}:{} ({}); falling back to NullCache",
                                cfg.redis_host, cfg.redis_port, e
                            );
                            Self::Null
                        }
                    },
                    Err(e) => {
                        warn!("Invalid Redis client URL ({}); falling back to NullCache", e);
                        Self::Null
                    }
                }
            }
        }
    }

    pub fn memory(prefix: impl Into<String>) -> Self {
        Self::Memory {
            store: Arc::new(DashMap::new()),
            prefix: prefix.into(),
        }
    }

    pub fn null() -> Self {
        Self::Null
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn cache_type_name(&self) -> &'static str {
        match self {
            Self::Redis { .. } => "RedisCache",
            Self::Memory { .. } => "SimpleCache",
            Self::Null => "NullCache",
        }
    }

    fn prefixed_key(&self, key: &str) -> String {
        match self {
            Self::Redis { prefix, .. } | Self::Memory { prefix, .. } => format!("{prefix}{key}"),
            Self::Null => key.to_string(),
        }
    }

    pub async fn get_raw(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        let full_key = self.prefixed_key(key);
        match self {
            Self::Null => Ok(None),
            Self::Memory { store, .. } => {
                if let Some(entry) = store.get(&full_key) {
                    let (exp, data) = entry.value();
                    if Instant::now() < *exp {
                        return Ok(Some(data.clone()));
                    }
                    drop(entry);
                    store.remove(&full_key);
                }
                Ok(None)
            }
            Self::Redis { conn, .. } => {
                let mut c = conn.clone();
                c.get::<_, Option<Vec<u8>>>(&full_key)
                    .await
                    .map_err(|e| e.to_string())
            }
        }
    }

    pub async fn set_raw(&self, key: &str, value: Vec<u8>, ttl_secs: u64) -> Result<(), String> {
        let full_key = self.prefixed_key(key);
        match self {
            Self::Null => Ok(()),
            Self::Memory { store, .. } => {
                let exp = Instant::now() + Duration::from_secs(ttl_secs.max(1));
                store.insert(full_key, (exp, value));
                Ok(())
            }
            Self::Redis { conn, .. } => {
                let mut c = conn.clone();
                c.set_ex::<_, _, ()>(&full_key, value, ttl_secs.max(1))
                    .await
                    .map_err(|e| e.to_string())
            }
        }
    }

    pub async fn get_response(&self, key: &str) -> Result<Option<CachedResponse>, String> {
        Ok(self
            .get_raw(key)
            .await?
            .and_then(|raw| CachedResponse::decode(&raw)))
    }

    pub async fn set_response(
        &self,
        key: &str,
        resp: &CachedResponse,
        ttl_secs: u64,
    ) -> Result<(), String> {
        self.set_raw(key, resp.encode(), ttl_secs).await
    }

    /// Safely clears only keys matching `CACHE_KEY_PREFIX` (via SCAN + DEL on Redis).
    pub async fn clear(&self) -> Result<u64, String> {
        match self {
            Self::Null => Ok(0),
            Self::Memory { store, .. } => {
                let count = store.len() as u64;
                store.clear();
                Ok(count)
            }
            Self::Redis { conn, prefix } => {
                let mut c = conn.clone();
                let pattern = format!("{prefix}*");
                let mut cursor: u64 = 0;
                let mut deleted: u64 = 0;
                loop {
                    let (next_cursor, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                        .arg(cursor)
                        .arg("MATCH")
                        .arg(&pattern)
                        .arg("COUNT")
                        .arg(500)
                        .query_async(&mut c)
                        .await
                        .map_err(|e| e.to_string())?;
                    if !keys.is_empty() {
                        let count: u64 = c.del(&keys).await.map_err(|e| e.to_string())?;
                        deleted += count;
                    }
                    cursor = next_cursor;
                    if cursor == 0 {
                        break;
                    }
                }
                Ok(deleted)
            }
        }
    }
}

/// Race-free in-process async Singleflight using `tokio::sync::watch`.
/// Zero CPU polling and zero OS thread blocking for followers.
#[derive(Clone, Default)]
pub struct SingleflightGroup {
    inflight: Arc<DashMap<String, watch::Sender<bool>>>,
}

pub enum SingleflightAcquire {
    Leader(SingleflightGuard),
    Follower(watch::Receiver<bool>),
}

pub struct SingleflightGuard {
    inflight: Arc<DashMap<String, watch::Sender<bool>>>,
    key: String,
    tx: watch::Sender<bool>,
}

impl Drop for SingleflightGuard {
    fn drop(&mut self) {
        self.inflight.remove(&self.key);
        let _ = self.tx.send(true);
    }
}

impl SingleflightGroup {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn acquire(&self, key: &str) -> SingleflightAcquire {
        match self.inflight.entry(key.to_string()) {
            Entry::Vacant(v) => {
                let (tx, _rx) = watch::channel(false);
                v.insert(tx.clone());
                SingleflightAcquire::Leader(SingleflightGuard {
                    inflight: self.inflight.clone(),
                    key: key.to_string(),
                    tx,
                })
            }
            Entry::Occupied(o) => SingleflightAcquire::Follower(o.get().subscribe()),
        }
    }
}

const COORD_QUERY_KEYS: &[&str] = &["lat", "lon", "minlat", "maxlat", "minlon", "maxlon"];

pub fn round_coord_value(raw_val: &str, precision: usize) -> String {
    if raw_val.is_empty() {
        return String::new();
    }
    let factor = 10_f64.powi(precision as i32);
    let mut rounded = Vec::new();
    for p in raw_val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        match p.parse::<f64>() {
            Ok(num) if num.is_finite() => {
                let mut r = (num * factor).round_ties_even() / factor;
                if r == 0.0 {
                    r = 0.0; // avoid "-0.00"
                }
                rounded.push(format!("{r:.precision$}"));
            }
            _ => rounded.push(p.to_string()),
        }
    }
    rounded.join(",")
}

/// Checks if the client explicitly prefers HTML (direct browser navigation) without JSON.
pub fn wants_html_response(accept_header: Option<&str>) -> bool {
    let accept = accept_header.unwrap_or("").trim().to_lowercase();
    accept.contains("text/html") && !accept.contains("application/json")
}

/// Build deterministic normalized cache key matching `api.py::make_normalized_cache_key`:
/// - Strips `token`
/// - Sorts & deduplicates comma-separated `var`/`variable`
/// - Rounds spatial coordinates ONLY for `datatype=model`
/// - Appends `:html` when client explicitly prefers HTML
pub fn build_normalized_cache_key(
    path: &str,
    query_pairs: &[(String, String)],
    wants_html: bool,
    model_coord_precision: usize,
) -> String {
    let datatype = query_pairs
        .iter()
        .find(|(k, _)| k.trim().eq_ignore_ascii_case("datatype"))
        .map(|(_, v)| v.trim().to_lowercase())
        .unwrap_or_default();

    let mut norm_pairs: Vec<(String, String)> = Vec::with_capacity(query_pairs.len());
    for (k, v) in query_pairs {
        let k_lower = k.trim().to_lowercase();
        if k_lower == "token" {
            continue;
        }
        let mut val = v.trim().to_string();
        if (k_lower == "var" || k_lower == "variable") && !val.is_empty() {
            let sorted_vars: BTreeSet<&str> = val
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect();
            val = sorted_vars.into_iter().collect::<Vec<_>>().join(",");
        } else if datatype == "model" && COORD_QUERY_KEYS.contains(&k_lower.as_str()) && !val.is_empty() {
            val = round_coord_value(&val, model_coord_precision);
        }
        norm_pairs.push((k_lower, val));
    }

    norm_pairs.sort();

    let mut hasher = Md5::new();
    for (k, v) in &norm_pairs {
        hasher.update(k.as_bytes());
        hasher.update(b"=");
        hasher.update(v.as_bytes());
        hasher.update(b"&");
    }
    let digest = hex::encode(hasher.finalize());
    if wants_html {
        format!("norm:{path}:{digest}:html")
    } else {
        format!("norm:{path}:{digest}")
    }
}

pub fn parse_iso_datetime(val: &str) -> Option<NaiveDateTime> {
    let s = val.trim();
    if s.is_empty() {
        return None;
    }
    // 1. Full RFC3339 / timezone-aware ISO string (e.g. 2026-01-01T00:00:00Z or +07:00)
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Some(dt.with_timezone(&Utc).naive_utc());
    }
    // 2. Naive ISO datetime formats
    for fmt in &[
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
            return Some(ndt);
        }
    }
    // 3. Date-only format (YYYY-MM-DD)
    if let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return d.and_hms_opt(0, 0, 0);
    }
    None
}

/// Dynamic cache TTL matching `api.py::get_data_cache_ttl`.
pub fn get_data_cache_ttl(query_pairs: &[(String, String)], cfg: &AppConfig) -> u64 {
    let get_param = |name: &str| -> Option<&str> {
        query_pairs
            .iter()
            .find(|(k, _)| k.trim().eq_ignore_ascii_case(name))
            .map(|(_, v)| v.trim())
            .filter(|v| !v.is_empty())
    };

    let datatype = get_param("datatype").unwrap_or("").to_lowercase();
    let end_candidate = get_param("endtime")
        .or_else(|| get_param("enddate"))
        .or_else(|| get_param("time"));

    if let Some(cand) = end_candidate {
        if !cand.contains(',') {
            if let Some(end_dt) = parse_iso_datetime(cand) {
                let cutoff_utc = Utc::now().naive_utc() - chrono::Duration::hours(6);
                if end_dt < cutoff_utc {
                    return cfg.data_cache_ttl_historical;
                }
            }
        }
    }

    match datatype.as_str() {
        "model" => cfg.data_cache_ttl_model,
        "obs" => cfg.data_cache_ttl_obs,
        "grid" => cfg.data_cache_ttl_grid,
        _ => cfg.data_cache_timeout,
    }
}
