use std::collections::HashMap;
use std::env;
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct GridDatasetConfig {
    pub lat_dim: String,
    pub lon_dim: String,
    pub level_dim: Option<String>,
    pub lat_min: f64,
    pub lat_max: f64,
    pub lon_min: f64,
    pub lon_max: f64,
    pub levels: Option<Vec<f64>>,
    pub starttime: String,
    #[serde(default)]
    pub flip_lat: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ObsDatasetConfig {
    pub starttime: String,
    pub status_rule: String,
    #[serde(default)]
    pub qc_vars: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct DatasetsConfig {
    #[serde(default)]
    pub models: HashMap<String, GridDatasetConfig>,
    #[serde(default)]
    pub grids: HashMap<String, GridDatasetConfig>,
    #[serde(default)]
    pub obs: HashMap<String, ObsDatasetConfig>,
}

impl DatasetsConfig {
    pub fn load(path: &str) -> Result<Self> {
        let content = fs::read_to_string(path)
            .with_context(|| format!("Failed to read datasets config at {path}"))?;
        let cfg: Self = toml::from_str(&content)
            .with_context(|| format!("Failed to parse TOML datasets config at {path}"))?;
        Ok(cfg)
    }

    pub fn find_model_or_grid(&self, datatype: &str, dataname: &str) -> Option<&GridDatasetConfig> {
        let key = dataname.trim().to_lowercase();
        let map = match datatype {
            "model" => &self.models,
            "grid" => &self.grids,
            _ => return None,
        };
        if let Some(v) = map.get(&key) {
            return Some(v);
        }
        // Substring fallback matching Python's `'inawaves' in root_path` behavior
        map.iter()
            .find(|(k, _)| key.contains(k.as_str()))
            .map(|(_, v)| v)
    }

    pub fn find_obs(&self, dataname: &str) -> Option<&ObsDatasetConfig> {
        let key = dataname.trim().to_lowercase();
        self.obs.get(&key)
    }

    pub fn is_known_obs(&self, dataname: &str) -> bool {
        let key = dataname.trim().to_lowercase();
        self.obs.contains_key(&key)
    }
}

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub port: u16,
    pub debug: bool,
    pub s3_bucket: String,
    pub s3_endpoint: String,
    pub s3_region: String,
    pub s3_key: String,
    pub s3_secret: String,
    pub s3_worker_model: usize,
    pub s3_worker_obs: usize,
    pub redis_host: String,
    pub redis_port: u16,
    pub redis_password: Option<String>,
    pub redis_timeout_sec: u64,
    pub cache_key_prefix: String,
    pub disable_data_cache: bool,
    pub disable_metadata_cache: bool,
    pub data_cache_ttl_historical: u64,
    pub data_cache_ttl_model: u64,
    pub data_cache_ttl_obs: u64,
    pub metadata_cache_ttl: u64,
    pub zarr_metadata_cache_ttl: u64,
    pub zarr_metadata_cache_maxsize: u64,
    pub zarr_chunk_cache_enabled: bool,
    pub zarr_chunk_cache_dir: String,
    pub zarr_chunk_cache_max_mb: u64,
    pub zarr_chunk_cache_ttl: u64,
    pub model_coord_precision: i32,
    pub async_job_ttl: u64,
    pub download_temp_dir: Option<String>,
    pub download_temp_max_age_sec: u64,
    pub data_health_dir: String,
    pub tls_cert_path: String,
    pub tls_key_path: String,
    pub otel_service_name: String,
    pub otel_endpoint: Option<String>,
    pub datasets: DatasetsConfig,
}

fn env_str(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

fn env_u64(key: &str, default: u64) -> u64 {
    env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_bool(key: &str, default: bool) -> bool {
    match env::var(key) {
        Ok(v) => matches!(v.trim().to_lowercase().as_str(), "true" | "1" | "yes"),
        Err(_) => default,
    }
}

impl AppConfig {
    pub fn from_env() -> Result<Self> {
        let datasets_path = env_str("DATASETS_CONFIG_PATH", "config/datasets.toml");
        let datasets = if Path::new(&datasets_path).exists() {
            DatasetsConfig::load(&datasets_path)?
        } else {
            DatasetsConfig::default()
        };

        let redis_password = env::var("CACHE_REDIS_PASSWORD")
            .ok()
            .filter(|s| !s.trim().is_empty());

        let download_temp_dir = env::var("DOWNLOAD_TEMP_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty());

        let otel_endpoint = env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
            .ok()
            .filter(|s| !s.trim().is_empty());

        Ok(Self {
            port: env_u64("PORT", 8450) as u16,
            debug: env_bool("DEBUG", false),
            s3_bucket: env_str("S3_BUCKET", "mandala-demo"),
            s3_endpoint: env_str("S3_ENDPOINT", "http://127.0.0.1:9000"),
            s3_region: env_str("S3_REGION", "us-east-1"),
            s3_key: env_str("S3_KEY_API", ""),
            s3_secret: env_str("S3_SECRET_API", ""),
            s3_worker_model: env_u64("S3_WORKER_MODEL", 8).max(1) as usize,
            s3_worker_obs: env_u64("S3_WORKER_OBS", 8).max(1) as usize,
            redis_host: env_str("CACHE_REDIS_HOST", "127.0.0.1"),
            redis_port: env_u64("CACHE_REDIS_PORT", 6379) as u16,
            redis_password,
            redis_timeout_sec: env_u64("CACHE_REDIS_TIMEOUT", 2),
            cache_key_prefix: env_str("CACHE_KEY_PREFIX", "mandala_rust_"),
            disable_data_cache: env_bool("DISABLE_DATA_CACHE", false),
            disable_metadata_cache: env_bool("DISABLE_METADATA_CACHE", false),
            data_cache_ttl_historical: env_u64("DATA_CACHE_TTL_HISTORICAL", 21600),
            data_cache_ttl_model: env_u64("DATA_CACHE_TTL_MODEL", 1800),
            data_cache_ttl_obs: env_u64("DATA_CACHE_TTL_OBS", 300),
            metadata_cache_ttl: env_u64("METADATA_CACHE_TTL", 600),
            zarr_metadata_cache_ttl: env_u64("ZARR_METADATA_CACHE_TTL", 600),
            zarr_metadata_cache_maxsize: env_u64("ZARR_METADATA_CACHE_MAXSIZE", 256),
            zarr_chunk_cache_enabled: !matches!(
                env_str("ZARR_CHUNK_CACHE_ENABLED", "true")
                    .trim()
                    .to_lowercase()
                    .as_str(),
                "false" | "0" | "no"
            ),
            zarr_chunk_cache_dir: env_str(
                "ZARR_CHUNK_CACHE_DIR",
                "/var/cache/mandala_zarr_chunks_rust",
            ),
            zarr_chunk_cache_max_mb: env_u64("ZARR_CHUNK_CACHE_MAX_MB", 25600),
            zarr_chunk_cache_ttl: env_u64("ZARR_CHUNK_CACHE_TTL", 43200),
            model_coord_precision: env::var("MODEL_COORD_PRECISION")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(2),
            async_job_ttl: env_u64("ASYNC_JOB_TTL", 3600),
            download_temp_dir,
            download_temp_max_age_sec: env_u64("DOWNLOAD_TEMP_MAX_AGE_SEC", 1800),
            data_health_dir: env_str("DATA_HEALTH_DIR", "./demo/sample_data_health"),
            tls_cert_path: env_str("TLS_CERT_PATH", ""),
            tls_key_path: env_str("TLS_KEY_PATH", ""),
            otel_service_name: env_str("OTEL_SERVICE_NAME", "mandala-backend-rust"),
            otel_endpoint,
            datasets,
        })
    }
}
