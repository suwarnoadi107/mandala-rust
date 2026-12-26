use std::collections::BTreeSet;
use std::sync::Arc;

use dashmap::DashMap;

use crate::cache::{CacheBackend, SingleflightGroup};
use crate::config::AppConfig;
use crate::db::{create_pool, init_db, DbPool};
use crate::spatial::{MandalaSpatialService, SpatialConfig};

pub struct AppState {
    pub config: AppConfig,
    pub db_pool: DbPool,
    pub cache: CacheBackend,
    pub singleflight: SingleflightGroup,
    pub metadata_vars_cache: DashMap<String, BTreeSet<String>>,
    pub http_client: reqwest::Client,
    pub http_download_client: reqwest::Client,
    pub spatial: MandalaSpatialService,
}

impl AppState {
    pub async fn new(config: AppConfig) -> Result<Arc<Self>, String> {
        let cache = CacheBackend::from_config(&config).await;
        Self::with_cache(config, cache)
    }

    pub fn with_cache(config: AppConfig, cache: CacheBackend) -> Result<Arc<Self>, String> {
        let db_pool = create_pool(&config.user_db_path)?;
        init_db(&db_pool, &config)?;

        let http_client = reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .connect_timeout(config.upstream_connect_timeout)
            .pool_max_idle_per_host(config.http_pool_maxsize)
            .build()
            .map_err(|e| format!("Failed to build reqwest HTTP client: {e}"))?;

        // Dedicated streaming download client: per-chunk read_timeout (matching Python requests),
        // without a hard total timeout so multi-minute large NetCDF downloads never abort mid-stream.
        let http_download_client = reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .connect_timeout(config.upstream_connect_timeout)
            .read_timeout(config.upstream_download_read_timeout)
            .pool_max_idle_per_host(config.http_pool_maxsize)
            .build()
            .map_err(|e| format!("Failed to build reqwest download client: {e}"))?;

        let spatial_cfg = Arc::new(SpatialConfig::from_app_config(&config));
        let spatial = MandalaSpatialService::new(spatial_cfg)
            .map_err(|e| format!("Failed to initialize spatial service: {e}"))?;

        Ok(Arc::new(Self {
            config,
            db_pool,
            cache,
            singleflight: SingleflightGroup::new(),
            metadata_vars_cache: DashMap::new(),
            http_client,
            http_download_client,
            spatial,
        }))
    }
}
