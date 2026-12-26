use std::collections::BTreeSet;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    Json,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};

use crate::state::AppState;

#[derive(Debug, Deserialize)]
pub struct ClearCacheQuery {
    pub target: Option<String>,
    pub include_running: Option<String>,
}

#[utoipa::path(get, path = "/internal/cache/status", tag = "Cache", responses((status = 200)))]
pub async fn get_cache_status(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    let redis_status = state.redis_cache.status().await;
    let zarr_meta = state.s3_store.meta_cache_info();
    let chunk_stats = state.s3_store.chunk_cache.stats();
    let jobs_stats = state.jobs.get_stats().await;

    (
        StatusCode::OK,
        Json(json!({
            "status": "success",
            "flask_cache": redis_status,
            "s3_client_cache": {
                "hits": 1,
                "misses": 1,
                "currsize": 1,
                "maxsize": 1
            },
            "zarr_dataset_cache": zarr_meta,
            "zarr_chunk_cache": chunk_stats,
            "async_jobs_cache": jobs_stats,
        })),
    )
}

#[utoipa::path(post, path = "/internal/cache/clear", tag = "Cache", responses((status = 200)))]
pub async fn clear_cache(
    State(state): State<AppState>,
    Query(q): Query<ClearCacheQuery>,
) -> (StatusCode, Json<Value>) {
    let raw_target = q.target.unwrap_or_else(|| "all".to_string()).trim().to_lowercase();
    let targets: BTreeSet<String> = raw_target
        .split(',')
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
        .collect();
    let clear_all = targets.is_empty() || targets.contains("all");
    let include_running = q
        .include_running
        .as_deref()
        .is_some_and(|v| matches!(v.trim().to_lowercase().as_str(), "true" | "1" | "yes"));

    let mut results = Map::new();

    if clear_all || targets.contains("flask") {
        let (ok, err) = state.redis_cache.clear_all_prefixed().await;
        state.nearby_catalog_cache.invalidate_all();
        let mut obj = json!({
            "cleared": ok,
            "type": "RedisCache",
        });
        if let Some(e) = err {
            obj["error"] = json!(e);
        }
        results.insert("flask_cache".to_string(), obj);
    }

    if clear_all || targets.contains("s3") {
        let zarr_removed = state.s3_store.clear_meta_cache();
        let chunks_removed = state.s3_store.chunk_cache.clear();
        results.insert(
            "s3_client_cache".to_string(),
            json!({
                "cleared": true,
                "entries_removed": 0,
                "zarr_entries_removed": zarr_removed,
                "zarr_chunks_removed": chunks_removed,
            }),
        );
    }

    if clear_all || targets.contains("jobs") {
        let removed = state.jobs.clear_jobs(include_running).await;
        results.insert(
            "async_jobs_cache".to_string(),
            json!({
                "cleared": true,
                "entries_removed": removed,
            }),
        );
    }

    (
        StatusCode::OK,
        Json(json!({
            "status": "success",
            "message": "Cache clear operation completed",
            "results": results,
        })),
    )
}
