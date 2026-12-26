use std::env;

use crate::config::AppConfig;

#[derive(Debug, Clone)]
pub struct SpatialConfig {
    pub wms_base_url: String,
    pub wms_api_key: Option<String>,
    pub wms_bearer_token: Option<String>,
    pub global_concurrency: usize,
    pub max_cells_per_query: usize,
    pub wms_request_timeout_ms: u64,
    pub wms_max_retries: usize,
    pub api_request_timeout_secs: u64,
    pub base_step_deg: f64,
    pub bbox_delta_deg: f64,
    pub wms_tile_width: u32,
    pub wms_tile_height: u32,
    pub wms_tile_i: u32,
    pub wms_tile_j: u32,
    pub max_geometry_vertices: usize,
    pub min_k_rules: Vec<(String, u32)>,
    pub default_min_k: u32,
    pub cache_max_entries: u64,
    pub cache_ttl_secs: u64,
    pub tile_cache_max_bytes: u64,
    pub tile_cache_ttl_secs: u64,
    pub capabilities_refresh_secs: u64,
    pub prewarm_top_n: usize,
    pub prewarm_concurrency: usize,
}

impl SpatialConfig {
    pub fn from_app_config(app_cfg: &AppConfig) -> Self {
        let default_wms_base = format!("{}/wms", app_cfg.wms_server_url.trim_end_matches('/'));
        let wms_base_url = env_string("WMS_BASE_URL", &default_wms_base);
        let wms_api_key = Some(app_cfg.wms_api_key.trim().to_string()).filter(|s| !s.is_empty());
        let min_k_raw = env_string("MIN_K_RULES", "CAWO_Atmosphere=5");
        let min_k_rules = parse_min_k_rules(&min_k_raw);

        Self {
            wms_base_url,
            wms_api_key,
            wms_bearer_token: env::var("WMS_BEARER_TOKEN")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            global_concurrency: env_parse("GLOBAL_CONCURRENCY", 20usize).max(1),
            max_cells_per_query: env_parse("MAX_CELLS_PER_QUERY", 20usize).max(1),
            wms_request_timeout_ms: env_parse("WMS_REQUEST_TIMEOUT_MS", 5000u64).max(500),
            wms_max_retries: env_parse("WMS_MAX_RETRIES", 2usize),
            api_request_timeout_secs: env_parse("API_REQUEST_TIMEOUT_SECS", 25u64).max(5),
            base_step_deg: env_parse("BASE_STEP_DEG", 0.0005f64),
            bbox_delta_deg: env_parse("BBOX_DELTA_DEG", 0.00025f64),
            wms_tile_width: env_parse("WMS_TILE_WIDTH", 3u32).max(1),
            wms_tile_height: env_parse("WMS_TILE_HEIGHT", 3u32).max(1),
            wms_tile_i: env_parse("WMS_TILE_I", 1u32),
            wms_tile_j: env_parse("WMS_TILE_J", 1u32),
            max_geometry_vertices: env_parse("MAX_GEOMETRY_VERTICES", 1000usize).max(10),
            min_k_rules,
            default_min_k: env_parse("DEFAULT_MIN_K", 0u32),
            cache_max_entries: env_parse("CACHE_MAX_ENTRIES", 1_000_000u64).max(1_000),
            cache_ttl_secs: env_parse("CACHE_TTL_SECS", 43_200u64).max(60),
            tile_cache_max_bytes: env_parse("TILE_CACHE_MAX_BYTES", 134_217_728u64).max(1_048_576),
            tile_cache_ttl_secs: env_parse("TILE_CACHE_TTL_SECS", 21_600u64).max(60),
            capabilities_refresh_secs: env_parse("CAPABILITIES_REFRESH_SECS", 600u64).max(30),
            prewarm_top_n: env_parse("PREWARM_TOP_N", 20usize),
            prewarm_concurrency: env_parse("PREWARM_CONCURRENCY", 8usize).max(1),
        }
    }

    pub fn min_k_for_layer(&self, layer: &str) -> u32 {
        for (prefix, k) in &self.min_k_rules {
            if layer.starts_with(prefix) {
                return *k;
            }
        }
        self.default_min_k
    }
}

fn env_string(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn env_parse<T: std::str::FromStr>(key: &str, default: T) -> T {
    env::var(key)
        .ok()
        .and_then(|s| s.trim().parse::<T>().ok())
        .unwrap_or(default)
}

fn parse_min_k_rules(raw: &str) -> Vec<(String, u32)> {
    raw.split(',')
        .filter_map(|item| {
            let (prefix, val) = item.split_once('=')?;
            let prefix = prefix.trim().to_string();
            let k = val.trim().parse::<u32>().ok()?;
            if prefix.is_empty() {
                None
            } else {
                Some((prefix, k))
            }
        })
        .collect()
}
