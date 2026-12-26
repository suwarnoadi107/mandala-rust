use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, StatusCode, Uri};
use axum::response::Response;
use serde::{Deserialize, Serialize};
use tracing::warn;
use utoipa::ToSchema;

use crate::auth::AuthUser;
use crate::cache::{build_normalized_cache_key, wants_html_response, CachedResponse};
use crate::middleware::ResponseMetrics;
use crate::routes::helpers::{
    build_raw_response, parse_query_pairs, upstream_accept_header, upstream_error_response,
};
use crate::state::AppState;

/// Geographic bounding box for gridded datasets (e.g. HF Radar).
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct NearbyStationBounds {
    pub minlon: f64,
    pub maxlon: f64,
    pub minlat: f64,
    pub maxlat: f64,
}

/// Echoed query metadata returned by `/API/nearby-stations`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct NearbyStationsQuery {
    pub lat: f64,
    pub lon: f64,
    pub radius_km: f64,
    /// Query mode: `"latest"` or `"historical"`.
    pub mode: String,
    pub max_age_days: Option<f64>,
    pub starttime: Option<String>,
    pub endtime: Option<String>,
}

/// Observation station (`type: "obs"`) or HF Radar grid (`type: "grid"`) matched within radius.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct NearbyStationItem {
    /// Category: `"obs"` or `"grid"`.
    #[serde(rename = "type")]
    pub station_type: String,
    /// Instrument/source key in lowercase (e.g. `maws`, `vaws`, `svp`, `arvor_i`, `arvor_c`, `hf_radar`).
    pub station: String,
    /// Dataset name used with `/API/metadata1` and `/API/data` (e.g. `vaws`, `bada`, `sega`).
    pub dataname: String,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bmkg_id: Option<String>,
    pub station_id: Option<String>,
    pub station_name: Option<String>,
    pub lon: f64,
    pub lat: f64,
    /// Distance in km to station point (or to nearest grid edge for `grid`; `0.0` if `is_inside_grid`).
    pub distance_km: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub center_distance_km: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_inside_grid: Option<bool>,
    pub is_dynamic: bool,
    pub latest_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub matched_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observation_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bounds: Option<NearbyStationBounds>,
}

/// Response payload from `GET /API/nearby-stations`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct NearbyStationsResponse {
    pub query: NearbyStationsQuery,
    pub count: usize,
    pub stations: Vec<NearbyStationItem>,
}

async fn cached_dashboard_get(
    state: Arc<AppState>,
    headers: HeaderMap,
    uri: Uri,
    upstream_path: &str,
    cache_ttl_secs: u64,
) -> Response {
    let timeout = state.config.upstream_meta_read_timeout;
    cached_dashboard_get_with_timeout(state, headers, uri, upstream_path, cache_ttl_secs, timeout)
        .await
}

async fn cached_dashboard_get_with_timeout(
    state: Arc<AppState>,
    headers: HeaderMap,
    uri: Uri,
    upstream_path: &str,
    cache_ttl_secs: u64,
    read_timeout: Duration,
) -> Response {
    let query_pairs = parse_query_pairs(&uri);
    let wants_html = wants_html_response(headers.get(header::ACCEPT).and_then(|v| v.to_str().ok()));
    let cache_key = build_normalized_cache_key(
        uri.path(),
        &query_pairs,
        wants_html,
        state.config.model_coord_precision,
    );
    let use_cache = !state.cache.is_null();

    if use_cache {
        match state.cache.get_response(&cache_key).await {
            Ok(Some(cached)) => {
                return build_raw_response(
                    StatusCode::from_u16(cached.status).unwrap_or(StatusCode::OK),
                    &cached.content_type,
                    cached.body,
                    &[],
                    ResponseMetrics {
                        cache_status: Some("HIT"),
                        singleflight_status: None,
                        upstream_time_ms: Some(0.0),
                        is_streamed: false,
                    },
                );
            }
            Ok(None) => {}
            Err(e) => warn!("cache_get_failed key={} err={}", cache_key, e),
        }
    }

    let t0 = Instant::now();
    let url = format!("{}{}", state.config.dashboard_server_url, upstream_path);
    let accept = upstream_accept_header(&headers);

    match state
        .http_client
        .get(&url)
        .query(&query_pairs)
        .header(header::ACCEPT, accept)
        .timeout(read_timeout)
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let ct = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/json")
                .to_string();
            let body = match resp.bytes().await {
                Ok(b) => b,
                Err(e) => {
                    let up_ms = t0.elapsed().as_secs_f64() * 1000.0;
                    return upstream_error_response(
                        e,
                        "Dashboard Server",
                        up_ms,
                        Some("MISS"),
                        None,
                    );
                }
            };
            let up_ms = t0.elapsed().as_secs_f64() * 1000.0;

            if use_cache && status == StatusCode::OK {
                let cached = CachedResponse {
                    status: 200,
                    content_type: ct.clone(),
                    body: body.clone(),
                };
                if let Err(e) = state
                    .cache
                    .set_response(&cache_key, &cached, cache_ttl_secs)
                    .await
                {
                    warn!("cache_set_failed key={} err={}", cache_key, e);
                }
            }

            build_raw_response(
                status,
                &ct,
                body,
                &[],
                ResponseMetrics {
                    cache_status: Some("MISS"),
                    singleflight_status: None,
                    upstream_time_ms: Some(up_ms),
                    is_streamed: false,
                },
            )
        }
        Err(e) => {
            let up_ms = t0.elapsed().as_secs_f64() * 1000.0;
            upstream_error_response(e, "Dashboard Server", up_ms, Some("MISS"), None)
        }
    }
}

/// GET /API/metadata1
#[utoipa::path(
    get,
    path = "/API/metadata1",
    tag = "Data & Metadata",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "Dataset metadata1 retrieved"),
        (status = 401, description = "Unauthorized"),
        (status = 502, description = "Dashboard backend unreachable")
    )
)]
pub async fn api_metadata1(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let ttl = state.config.meta_cache_timeout;
    cached_dashboard_get(state, headers, uri, "/internal/metadata1", ttl).await
}

/// GET /API/metadata2
#[utoipa::path(
    get,
    path = "/API/metadata2",
    tag = "Data & Metadata",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "Dataset metadata2 retrieved"),
        (status = 401, description = "Unauthorized"),
        (status = 502, description = "Dashboard backend unreachable")
    )
)]
pub async fn api_metadata2(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let ttl = state.config.meta_cache_timeout;
    cached_dashboard_get(state, headers, uri, "/internal/metadata2", ttl).await
}

/// GET /API/nearby-stations
#[utoipa::path(
    get,
    path = "/API/nearby-stations",
    tag = "Data & Metadata",
    security(("Bearer" = [])),
    params(
        ("lat" = f64, Query, description = "Selected point latitude (-90 to 90)"),
        ("lon" = f64, Query, description = "Selected point longitude (-180 to 180)"),
        ("radius" = Option<f64>, Query, description = "Search radius in km (> 0, default 10; alias: radius_km)"),
        ("radius_km" = Option<f64>, Query, description = "Alias for radius in km (> 0)"),
        ("types" = Option<String>, Query, description = "Comma-separated category filter: obs,grid (default: obs,grid)"),
        ("stations" = Option<String>, Query, description = "Comma-separated lowercase station/location filter: maws,vaws,svp,arvor_i,arvor_c,hf_radar,bada,sega"),
        ("max_age_days" = Option<f64>, Query, description = "For latest mode, include stations with latest_time within the last N days"),
        ("starttime" = Option<String>, Query, description = "ISO-8601 start time for historical mode (must be paired with endtime)"),
        ("endtime" = Option<String>, Query, description = "ISO-8601 end time for historical mode (must be paired with starttime)")
    ),
    responses(
        (status = 200, description = "Nearby observation stations and HF Radar grids sorted by distance_km", body = NearbyStationsResponse),
        (status = 400, description = "Invalid query parameters"),
        (status = 401, description = "Unauthorized"),
        (status = 502, description = "Dashboard backend unreachable"),
        (status = 504, description = "Dashboard backend timed out")
    )
)]
pub async fn api_nearby_stations(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let ttl = state.config.nearby_stations_cache_timeout;
    let timeout = state.config.upstream_data_read_timeout;
    cached_dashboard_get_with_timeout(
        state,
        headers,
        uri,
        "/internal/nearby-stations",
        ttl,
        timeout,
    )
    .await
}

/// GET /API/health (defaults to /health/summary)
#[utoipa::path(
    get,
    path = "/API/health",
    tag = "Health & Monitoring",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "Health summary report"),
        (status = 401, description = "Unauthorized"),
        (status = 502, description = "Dashboard backend unreachable")
    )
)]
pub async fn api_health_default(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let ttl = state.config.health_cache_timeout;
    cached_dashboard_get(state, headers, uri, "/health/summary", ttl).await
}

/// GET /API/health/{*subpath}
#[utoipa::path(
    get,
    path = "/API/health/{subpath}",
    tag = "Health & Monitoring",
    security(("Bearer" = [])),
    params(("subpath" = String, Path, description = "Resource path, e.g. summary, obs/maws, radar/weather, model/forecast, satellite/himawari")),
    responses(
        (status = 200, description = "Health monitoring report retrieved"),
        (status = 401, description = "Unauthorized"),
        (status = 502, description = "Dashboard backend unreachable")
    )
)]
pub async fn api_health_subpath(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    Path(subpath): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let clean = subpath.trim_matches('/');
    let target = if clean.is_empty() {
        "/health/summary".to_string()
    } else {
        format!("/health/{clean}")
    };
    let ttl = state.config.health_cache_timeout;
    cached_dashboard_get(state, headers, uri, &target, ttl).await
}
