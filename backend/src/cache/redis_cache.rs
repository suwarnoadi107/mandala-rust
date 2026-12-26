use std::collections::{BTreeMap, BTreeSet};

use chrono::{Duration as ChronoDuration, NaiveDateTime, Utc};
use redis::aio::ConnectionManager;
use redis::AsyncCommands;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::config::AppConfig;

#[derive(Clone)]
pub struct RedisCache {
    conn: Option<ConnectionManager>,
    pub prefix: String,
    pub host: String,
    pub port: u16,
    pub default_timeout: u64,
    pub data_cache_enabled: bool,
}

impl RedisCache {
    pub async fn connect(cfg: &AppConfig) -> Self {
        let url = match &cfg.redis_password {
            Some(pw) => format!("redis://:{}@{}:{}/", pw, cfg.redis_host, cfg.redis_port),
            None => format!("redis://{}:{}/", cfg.redis_host, cfg.redis_port),
        };

        let conn = match redis::Client::open(url) {
            Ok(client) => match tokio::time::timeout(
                std::time::Duration::from_secs(cfg.redis_timeout_sec.max(2)),
                ConnectionManager::new(client),
            )
            .await
            {
                Ok(Ok(mgr)) => {
                    tracing::info!(
                        "Connected to Redis at {}:{}",
                        cfg.redis_host,
                        cfg.redis_port
                    );
                    Some(mgr)
                }
                Ok(Err(e)) => {
                    tracing::warn!("Redis unavailable ({e}); running with in-memory fallback");
                    None
                }
                Err(_) => {
                    tracing::warn!("Redis connection timeout; running with in-memory fallback");
                    None
                }
            },
            Err(e) => {
                tracing::warn!("Invalid Redis config ({e}); running without Redis");
                None
            }
        };

        Self {
            conn,
            prefix: cfg.cache_key_prefix.clone(),
            host: cfg.redis_host.clone(),
            port: cfg.redis_port,
            default_timeout: 300,
            data_cache_enabled: !cfg.disable_data_cache,
        }
    }

    pub fn raw_connection(&self) -> Option<ConnectionManager> {
        self.conn.clone()
    }

    fn full_key(&self, key: &str) -> String {
        format!("{}{}", self.prefix, key)
    }

    pub async fn get_json(&self, key: &str) -> Option<Value> {
        let mut conn = self.conn.clone()?;
        let fk = self.full_key(key);
        let raw: Option<String> = conn.get(&fk).await.ok()?;
        raw.and_then(|s| serde_json::from_str(&s).ok())
    }

    pub async fn set_json(&self, key: &str, value: &Value, ttl_sec: u64) -> bool {
        let Some(mut conn) = self.conn.clone() else {
            return false;
        };
        let Ok(raw) = serde_json::to_string(value) else {
            return false;
        };
        let fk = self.full_key(key);
        let res: redis::RedisResult<()> = conn.set_ex(&fk, raw, ttl_sec).await;
        res.is_ok()
    }

    pub async fn try_acquire_lock(&self, key: &str, ttl_sec: u64) -> Option<bool> {
        let mut conn = self.conn.clone()?;
        let fk = self.full_key(key);
        let res: redis::RedisResult<Option<String>> = redis::cmd("SET")
            .arg(&fk)
            .arg("1")
            .arg("NX")
            .arg("EX")
            .arg(ttl_sec)
            .query_async(&mut conn)
            .await;
        match res {
            Ok(Some(_)) => Some(true),
            Ok(None) => Some(false),
            Err(_) => None,
        }
    }

    pub async fn exists(&self, key: &str) -> bool {
        let Some(mut conn) = self.conn.clone() else {
            return false;
        };
        let fk = self.full_key(key);
        conn.exists(&fk).await.unwrap_or(false)
    }

    pub async fn delete(&self, key: &str) {
        if let Some(mut conn) = self.conn.clone() {
            let fk = self.full_key(key);
            let _: redis::RedisResult<()> = conn.del(&fk).await;
        }
    }

    pub async fn clear_all_prefixed(&self) -> (bool, Option<String>) {
        let Some(mut conn) = self.conn.clone() else {
            return (true, None);
        };
        let pattern = format!("{}*", self.prefix);
        let keys: redis::RedisResult<Vec<String>> = redis::cmd("KEYS")
            .arg(&pattern)
            .query_async(&mut conn)
            .await;
        match keys {
            Ok(ks) => {
                if !ks.is_empty() {
                    let _: redis::RedisResult<()> = conn.del(ks).await;
                }
                (true, None)
            }
            Err(e) => (false, Some(e.to_string())),
        }
    }

    pub async fn status(&self) -> Value {
        let mut info = json!({
            "type": "RedisCache",
            "default_timeout": self.default_timeout,
            "host": self.host,
            "port": self.port,
            "data_response_cache_enabled": self.data_cache_enabled,
            "connected": false,
        });
        if let Some(mut conn) = self.conn.clone() {
            let ping: redis::RedisResult<String> = redis::cmd("PING").query_async(&mut conn).await;
            match ping {
                Ok(_) => {
                    info["connected"] = json!(true);
                    if let Ok(dbsize) = redis::cmd("DBSIZE").query_async::<i64>(&mut conn).await {
                        info["dbsize"] = json!(dbsize);
                    }
                }
                Err(e) => {
                    info["error"] = json!(e.to_string());
                }
            }
        }
        info
    }
}

pub fn build_cache_key(
    prefix: &str,
    params: &BTreeMap<String, Option<String>>,
    coord_precision: i32,
) -> String {
    let datatype = params
        .get("datatype")
        .and_then(|v| v.as_deref())
        .unwrap_or("")
        .trim()
        .to_lowercase();

    let mut normalized: Vec<(String, String)> = Vec::new();
    for (k, v_opt) in params {
        let Some(v) = v_opt else { continue };
        let mut v_str = v.trim().to_string();
        if v_str.is_empty() {
            continue;
        }
        let k_lower = k.trim().to_lowercase();
        if k_lower == "var" || k_lower == "variable" {
            let parts: BTreeSet<String> = v_str
                .split(',')
                .map(|p| p.trim().to_string())
                .filter(|p| !p.is_empty())
                .collect();
            v_str = parts.into_iter().collect::<Vec<_>>().join(",");
        } else if datatype == "model"
            && coord_precision >= 0
            && (k_lower == "lat" || k_lower == "lon")
            && !v_str.contains(',')
        {
            if let Ok(f) = v_str.parse::<f64>() {
                let p = coord_precision as usize;
                let factor = 10_f64.powi(coord_precision);
                let rounded = (f * factor).round() / factor;
                v_str = format!("{rounded:.p$}");
            }
        }
        normalized.push((k_lower, v_str));
    }

    let raw_key = serde_json::to_string(&normalized).unwrap_or_default();
    let mut hasher = Sha256::new();
    hasher.update(raw_key.as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("{prefix}:{digest}")
}

pub fn get_data_cache_ttl(
    cfg: &AppConfig,
    datatype: &str,
    endtime: Option<&str>,
    time_param: Option<&str>,
) -> u64 {
    if let Some(ref_str) = endtime.or(time_param) {
        let last = ref_str
            .split(',')
            .last()
            .unwrap_or(ref_str)
            .trim()
            .trim_end_matches('Z');
        if let Ok(ref_dt) = NaiveDateTime::parse_from_str(last, "%Y-%m-%dT%H:%M:%S")
            .or_else(|_| NaiveDateTime::parse_from_str(last, "%Y-%m-%d %H:%M:%S"))
        {
            let now = Utc::now().naive_utc();
            if now - ref_dt > ChronoDuration::hours(6) {
                return cfg.data_cache_ttl_historical;
            }
        }
    }
    if datatype.eq_ignore_ascii_case("model") {
        cfg.data_cache_ttl_model
    } else {
        cfg.data_cache_ttl_obs
    }
}
