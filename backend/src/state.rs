use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use moka::future::Cache;
use tokio::sync::Mutex;

use crate::cache::redis_cache::RedisCache;
use crate::config::AppConfig;
use crate::engine::nearby::StationCatalogSnapshot;
use crate::services::async_jobs::JobManager;
use crate::services::history::RequestTracker;
use crate::zarr::reader::S3ZarrStore;

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<AppConfig>,
    pub s3_store: Arc<S3ZarrStore>,
    pub redis_cache: RedisCache,
    pub history: Arc<RequestTracker>,
    pub jobs: Arc<JobManager>,
    pub nearby_catalog_cache: Cache<String, Arc<StationCatalogSnapshot>>,
    pub nearby_catalog_lock: Arc<Mutex<()>>,
}

impl AppState {
    pub async fn init(cfg: AppConfig) -> Result<Self> {
        let config = Arc::new(cfg);
        let s3_store = Arc::new(S3ZarrStore::new(&config)?);
        let redis_cache = RedisCache::connect(&config).await;
        let history = Arc::new(RequestTracker::new(redis_cache.raw_connection()));
        let jobs = Arc::new(JobManager::new(
            redis_cache.raw_connection(),
            config.async_job_ttl,
        ));
        let nearby_catalog_cache = Cache::builder()
            .max_capacity(4)
            .time_to_live(Duration::from_secs(config.metadata_cache_ttl.max(1)))
            .build();
        let nearby_catalog_lock = Arc::new(Mutex::new(()));

        Ok(Self {
            config,
            s3_store,
            redis_cache,
            history,
            jobs,
            nearby_catalog_cache,
            nearby_catalog_lock,
        })
    }
}
