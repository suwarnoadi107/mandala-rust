use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;
use tracing::warn;

use crate::auth::AuthUser;
use crate::cache::{build_normalized_cache_key, wants_html_response, CachedResponse};
use crate::middleware::ResponseMetrics;
use crate::routes::helpers::{build_raw_response, parse_query_pairs, upstream_error_response};
use crate::spatial::service::{CachedWmsGatewayResp, WmsGatewayFetchError};
use crate::state::AppState;

/// Strip gateway's JWT `token` query param so it never leaks to upstream WMS server.
fn wms_upstream_params(uri: &Uri) -> Vec<(String, String)> {
    parse_query_pairs(uri)
        .into_iter()
        .filter(|(k, _)| k != "token")
        .collect()
}

/// GET /API/TCFPS/metadata/wms/layers (cached 300s)
#[utoipa::path(
    get,
    path = "/API/TCFPS/metadata/wms/layers",
    tag = "TCFPS WMS Service",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "WMS layers metadata retrieved"),
        (status = 401, description = "Unauthorized"),
        (status = 502, description = "WMS Server is unreachable")
    )
)]
pub async fn api_wms_layers_metadata(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    headers: HeaderMap,
    uri: Uri,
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
    let url = format!("{}/metadata/wms/layers", state.config.wms_server_url);
    let params = wms_upstream_params(&uri);

    match state
        .http_client
        .get(&url)
        .query(&params)
        .header("X-API-Key", &state.config.wms_api_key)
        .timeout(state.config.upstream_meta_read_timeout)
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
                    return upstream_error_response(e, "WMS Server", up_ms, Some("MISS"), None);
                }
            };
            let up_ms = t0.elapsed().as_secs_f64() * 1000.0;

            if use_cache && status == StatusCode::OK {
                let cached = CachedResponse {
                    status: 200,
                    content_type: ct.clone(),
                    body: body.clone(),
                };
                if let Err(e) = state.cache.set_response(&cache_key, &cached, 300).await {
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
            upstream_error_response(e, "WMS Server", up_ms, Some("MISS"), None)
        }
    }
}

async fn proxy_wms_request(
    state: Arc<AppState>,
    method: reqwest::Method,
    upstream_path: &str,
    uri: Uri,
    timeout: Duration,
    default_ct: &str,
    forward_tile_headers: bool,
) -> Response {
    let t0 = Instant::now();
    let url = format!("{}{}", state.config.wms_server_url, upstream_path);
    let params = wms_upstream_params(&uri);

    match state
        .http_client
        .request(method, &url)
        .query(&params)
        .header("X-API-Key", &state.config.wms_api_key)
        .timeout(timeout)
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let ct = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or(default_ct)
                .to_string();

            let mut extra_headers: Vec<(&str, String)> = Vec::new();
            if forward_tile_headers {
                if let Some(cc) = resp
                    .headers()
                    .get(header::CACHE_CONTROL)
                    .and_then(|v| v.to_str().ok())
                {
                    extra_headers.push(("Cache-Control", cc.to_string()));
                }
                if let Some(cd) = resp
                    .headers()
                    .get(header::CONTENT_DISPOSITION)
                    .and_then(|v| v.to_str().ok())
                {
                    extra_headers.push(("Content-Disposition", cd.to_string()));
                }
            }

            let body = match resp.bytes().await {
                Ok(b) => b,
                Err(e) => {
                    let up_ms = t0.elapsed().as_secs_f64() * 1000.0;
                    return upstream_error_response(e, "WMS Server", up_ms, None, None);
                }
            };
            let up_ms = t0.elapsed().as_secs_f64() * 1000.0;

            build_raw_response(
                status,
                &ct,
                body,
                &extra_headers,
                ResponseMetrics {
                    upstream_time_ms: Some(up_ms),
                    ..Default::default()
                },
            )
        }
        Err(e) => {
            let up_ms = t0.elapsed().as_secs_f64() * 1000.0;
            upstream_error_response(e, "WMS Server", up_ms, None, None)
        }
    }
}

async fn proxy_wms_with_moka(
    state: Arc<AppState>,
    namespace: &str,
    upstream_path: &str,
    uri: Uri,
    timeout: Duration,
    default_ct: &str,
    force_long_cache: bool,
) -> Response {
    if !state.config.wms_moka_cache_enabled {
        return proxy_wms_request(
            state,
            reqwest::Method::GET,
            upstream_path,
            uri,
            timeout,
            default_ct,
            true,
        )
        .await;
    }

    let params = wms_upstream_params(&uri);
    let url = format!("{}{}", state.config.wms_server_url, upstream_path);
    let http_client = state.http_client.clone();
    let api_key = state.config.wms_api_key.clone();
    let default_ct_owned = default_ct.to_string();
    let params_for_req = params.clone();

    let res = state
        .spatial
        .get_or_fetch_wms_gateway(namespace, &params, force_long_cache, || async move {
            match http_client
                .get(&url)
                .query(&params_for_req)
                .header("X-API-Key", &api_key)
                .timeout(timeout)
                .send()
                .await
            {
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    let content_type = resp
                        .headers()
                        .get(header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or(&default_ct_owned)
                        .to_string();
                    let cache_control = resp
                        .headers()
                        .get(header::CACHE_CONTROL)
                        .and_then(|v| v.to_str().ok())
                        .map(ToString::to_string);
                    let content_disposition = resp
                        .headers()
                        .get(header::CONTENT_DISPOSITION)
                        .and_then(|v| v.to_str().ok())
                        .map(ToString::to_string);
                    let body = resp.bytes().await.map_err(|e| {
                        if e.is_timeout() {
                            WmsGatewayFetchError::Timeout(e.to_string())
                        } else {
                            WmsGatewayFetchError::Unreachable(e.to_string())
                        }
                    })?;
                    Ok(CachedWmsGatewayResp {
                        status,
                        content_type,
                        cache_control,
                        content_disposition,
                        body,
                    })
                }
                Err(e) => {
                    if e.is_timeout() {
                        Err(WmsGatewayFetchError::Timeout(e.to_string()))
                    } else {
                        Err(WmsGatewayFetchError::Unreachable(e.to_string()))
                    }
                }
            }
        })
        .await;

    match res {
        Ok((cached, cache_status, up_ms)) => {
            let mut extra_headers: Vec<(&str, String)> = Vec::new();
            if let Some(cc) = cached.cache_control {
                extra_headers.push(("Cache-Control", cc));
            }
            if let Some(cd) = cached.content_disposition {
                extra_headers.push(("Content-Disposition", cd));
            }
            build_raw_response(
                StatusCode::from_u16(cached.status).unwrap_or(StatusCode::BAD_GATEWAY),
                &cached.content_type,
                cached.body,
                &extra_headers,
                ResponseMetrics {
                    cache_status: Some(cache_status),
                    singleflight_status: None,
                    upstream_time_ms: Some(up_ms),
                    is_streamed: false,
                },
            )
        }
        Err((WmsGatewayFetchError::Timeout(details), up_ms)) => {
            let mut resp = (
                StatusCode::GATEWAY_TIMEOUT,
                Json(json!({
                    "error": "upstream_timeout",
                    "message": "WMS Server timed out",
                    "details": details
                })),
            )
                .into_response();
            resp.extensions_mut().insert(ResponseMetrics {
                cache_status: Some("MISS"),
                singleflight_status: None,
                upstream_time_ms: Some(up_ms),
                is_streamed: false,
            });
            resp
        }
        Err((WmsGatewayFetchError::Unreachable(details), up_ms)) => {
            let mut resp = (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "error": "WMS Server is unreachable",
                    "details": details
                })),
            )
                .into_response();
            resp.extensions_mut().insert(ResponseMetrics {
                cache_status: Some("MISS"),
                singleflight_status: None,
                upstream_time_ms: Some(up_ms),
                is_streamed: false,
            });
            resp
        }
    }
}

/// GET /API/TCFPS/wms (Moka-cached when WMS_MOKA_CACHE_ENABLED=true)
#[utoipa::path(
    get,
    path = "/API/TCFPS/wms",
    tag = "TCFPS WMS Service",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "WMS map tile image or XML/JSON capabilities (Moka cached)"),
        (status = 401, description = "Unauthorized"),
        (status = 502, description = "WMS Server is unreachable")
    )
)]
pub async fn api_wms_service(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    uri: Uri,
) -> Response {
    let timeout = state.config.upstream_wms_service_read_timeout;
    proxy_wms_with_moka(state, "wms", "/wms", uri, timeout, "image/png", false).await
}

/// GET /API/TCFPS/wms/archive (Moka long-cached when WMS_MOKA_CACHE_ENABLED=true)
#[utoipa::path(
    get,
    path = "/API/TCFPS/wms/archive",
    tag = "TCFPS WMS Service",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "Archive WMS map tile image (Moka cached)"),
        (status = 401, description = "Unauthorized"),
        (status = 502, description = "WMS Server is unreachable")
    )
)]
pub async fn api_wms_archive(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    uri: Uri,
) -> Response {
    let timeout = state.config.upstream_wms_read_timeout;
    proxy_wms_with_moka(
        state,
        "wms_archive",
        "/wms/archive",
        uri,
        timeout,
        "image/png",
        true,
    )
    .await
}

/// GET /API/TCFPS/wms/cache/stats
#[utoipa::path(
    get,
    path = "/API/TCFPS/wms/cache/stats",
    tag = "TCFPS WMS Service",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "WMS cache statistics"),
        (status = 401, description = "Unauthorized"),
        (status = 502, description = "WMS Server is unreachable")
    )
)]
pub async fn api_wms_cache_stats(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    uri: Uri,
) -> Response {
    let timeout = state.config.upstream_meta_read_timeout;
    proxy_wms_request(
        state,
        reqwest::Method::GET,
        "/wms/cache/stats",
        uri,
        timeout,
        "application/json",
        false,
    )
    .await
}

/// POST /API/TCFPS/wms/cache/clear
#[utoipa::path(
    post,
    path = "/API/TCFPS/wms/cache/clear",
    tag = "TCFPS WMS Service",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "WMS caches cleared"),
        (status = 401, description = "Unauthorized"),
        (status = 502, description = "WMS Server is unreachable")
    )
)]
pub async fn api_wms_cache_clear(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    uri: Uri,
) -> Response {
    let timeout = state.config.upstream_meta_read_timeout;
    let resp = proxy_wms_request(
        state.clone(),
        reqwest::Method::POST,
        "/wms/cache/clear",
        uri,
        timeout,
        "application/json",
        false,
    )
    .await;
    if resp.status().is_success() {
        state.spatial.invalidate_wms_caches();
    }
    resp
}

/// GET /API/TCFPS/wms/health
#[utoipa::path(
    get,
    path = "/API/TCFPS/wms/health",
    tag = "TCFPS WMS Service",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "WMS health status"),
        (status = 401, description = "Unauthorized"),
        (status = 502, description = "WMS Server is unreachable")
    )
)]
pub async fn api_wms_health(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    uri: Uri,
) -> Response {
    let timeout = state.config.upstream_meta_read_timeout;
    proxy_wms_request(
        state,
        reqwest::Method::GET,
        "/wms/health",
        uri,
        timeout,
        "application/json",
        false,
    )
    .await
}
