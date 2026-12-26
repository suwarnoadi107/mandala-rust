use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderValue, StatusCode, Uri};
use axum::response::{IntoResponse, Response};

use crate::auth::AuthUser;
use crate::middleware::ResponseMetrics;
use crate::routes::helpers::{build_raw_response, parse_query_pairs, upstream_error_response};
use crate::state::AppState;

/// Build allowlisted upstream query params for TCFPS Lightning endpoints,
/// ignoring client-supplied `token` / `api_key` and injecting server-side `WMS_API_KEY`.
fn lightning_upstream_params(
    uri: &Uri,
    allowed_keys: &[&str],
    wms_api_key: &str,
) -> Vec<(String, String)> {
    let parsed = parse_query_pairs(uri);
    let mut params: Vec<(String, String)> = Vec::new();
    for key in allowed_keys {
        if let Some((_, val)) = parsed.iter().find(|(k, _)| k == key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                params.push(((*key).to_string(), trimmed.to_string()));
            }
        }
    }
    params.push(("api_key".to_string(), wms_api_key.to_string()));
    params
}

/// GET /API/TCFPS/lightning
#[utoipa::path(
    get,
    path = "/API/TCFPS/lightning",
    tag = "TCFPS Lightning Service",
    security(("Bearer" = [])),
    params(
        ("since_id" = Option<i64>, Query, description = "Return strokes with id > cursor"),
        ("start" = Option<String>, Query, description = "Start UTC ISO-8601"),
        ("end" = Option<String>, Query, description = "End UTC ISO-8601"),
        ("bbox" = Option<String>, Query, description = "minLon,minLat,maxLon,maxLat"),
        ("limit" = Option<i64>, Query, description = "Max strokes (1-10000)"),
        ("offset" = Option<i64>, Query, description = "Pagination offset"),
        ("format" = Option<String>, Query, description = "Output format (e.g. geojson)")
    ),
    responses(
        (status = 200, description = "Lightning stroke records retrieved"),
        (status = 401, description = "Unauthorized"),
        (status = 422, description = "Upstream validation error"),
        (status = 502, description = "WMS/Lightning Server unreachable"),
        (status = 504, description = "WMS/Lightning Server timed out")
    )
)]
pub async fn api_lightning(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    uri: Uri,
) -> Response {
    let t0 = Instant::now();
    let params = lightning_upstream_params(
        &uri,
        &[
            "since_id", "start", "end", "bbox", "limit", "offset", "format",
        ],
        &state.config.wms_api_key,
    );
    let url = format!("{}/lightning", state.config.wms_server_url);

    match state
        .http_client
        .get(&url)
        .query(&params)
        .header("X-API-Key", &state.config.wms_api_key)
        .header(header::ACCEPT, "application/json")
        .timeout(state.config.upstream_wms_read_timeout)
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
                    return upstream_error_response(e, "WMS Server", up_ms, None, None);
                }
            };
            let up_ms = t0.elapsed().as_secs_f64() * 1000.0;

            build_raw_response(
                status,
                &ct,
                body,
                &[],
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

/// GET /API/TCFPS/lightning/stream (and alias /API/TCFPS/lightning/streams)
/// True async Server-Sent Events proxy: holds zero OS threads per connected client!
#[utoipa::path(
    get,
    path = "/API/TCFPS/lightning/stream",
    tag = "TCFPS Lightning Service",
    security(("Bearer" = [])),
    params(
        ("since_id" = Option<i64>, Query, description = "Resume after cursor id"),
        ("backfill_minutes" = Option<i64>, Query, description = "Prime with last N minutes (1-1440)"),
        ("bbox" = Option<String>, Query, description = "Spatial filter minLon,minLat,maxLon,maxLat"),
        ("token" = Option<String>, Query, description = "Optional JWT token for browser EventSource")
    ),
    responses(
        (status = 200, description = "Live SSE stream (text/event-stream)"),
        (status = 401, description = "Unauthorized"),
        (status = 422, description = "Upstream validation error"),
        (status = 502, description = "WMS/Lightning Server unreachable"),
        (status = 504, description = "WMS/Lightning Server timed out")
    )
)]
pub async fn api_lightning_stream(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    uri: Uri,
) -> Response {
    let t0 = Instant::now();
    let params = lightning_upstream_params(
        &uri,
        &["since_id", "backfill_minutes", "bbox"],
        &state.config.wms_api_key,
    );
    let url = format!("{}/lightning/stream", state.config.wms_server_url);

    // Connect timeout is set on http_client; intentionally NO read timeout for long-lived SSE!
    match state
        .http_client
        .get(&url)
        .query(&params)
        .header("X-API-Key", &state.config.wms_api_key)
        .header(header::ACCEPT, "text/event-stream")
        .send()
        .await
    {
        Ok(resp) => {
            let up_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let status = resp.status();

            if status != StatusCode::OK {
                let ct = resp
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("application/json")
                    .to_string();
                let body = resp.bytes().await.unwrap_or_default();
                return build_raw_response(
                    status,
                    &ct,
                    body,
                    &[],
                    ResponseMetrics {
                        upstream_time_ms: Some(up_ms),
                        ..Default::default()
                    },
                );
            }

            let ct = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("text/event-stream; charset=utf-8")
                .to_string();

            let stream = resp.bytes_stream();
            let mut builder = Response::builder()
                .status(StatusCode::OK)
                .header(header::CACHE_CONTROL, "no-cache")
                .header("X-Accel-Buffering", "no");

            if let Ok(v) = HeaderValue::from_str(&ct) {
                builder = builder.header(header::CONTENT_TYPE, v);
            }

            let mut out = builder
                .body(Body::from_stream(stream))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
            out.extensions_mut().insert(ResponseMetrics {
                cache_status: None,
                singleflight_status: None,
                upstream_time_ms: Some(up_ms),
                is_streamed: true,
            });
            out
        }
        Err(e) => {
            let up_ms = t0.elapsed().as_secs_f64() * 1000.0;
            upstream_error_response(e, "WMS Server", up_ms, None, None)
        }
    }
}
