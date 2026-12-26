use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures_util::TryStreamExt;
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::auth::AuthUser;
use crate::cache::{
    build_normalized_cache_key, get_data_cache_ttl, wants_html_response, CachedResponse,
    SingleflightAcquire,
};
use crate::middleware::ResponseMetrics;
use crate::routes::helpers::{
    build_raw_response, parse_query_pairs, replace_bytes, upstream_accept_header,
    upstream_error_response,
};
use crate::state::AppState;

/// Fetch & cache valid variable names for a `(datatype, dataname)` pair.
pub async fn get_valid_variables(
    state: &Arc<AppState>,
    datatype: &str,
    dataname: &str,
) -> Option<BTreeSet<String>> {
    if datatype.is_empty() || dataname.is_empty() {
        return None;
    }
    let cache_key = format!("{datatype}_{dataname}").to_lowercase();

    // 1. In-process cache
    if let Some(entry) = state.metadata_vars_cache.get(&cache_key) {
        return Some(entry.value().clone());
    }

    // 2. Redis / shared cache
    let redis_key = format!("meta_vars:{cache_key}");
    if let Ok(Some(raw)) = state.cache.get_raw(&redis_key).await {
        if let Ok(vars) = serde_json::from_slice::<Vec<String>>(&raw) {
            if !vars.is_empty() {
                let set: BTreeSet<String> = vars.into_iter().collect();
                state.metadata_vars_cache.insert(cache_key, set.clone());
                return Some(set);
            }
        }
    }

    // 3. Upstream /internal/metadata1
    let url = format!("{}/internal/metadata1", state.config.dashboard_server_url);
    match state
        .http_client
        .get(&url)
        .query(&[("datatype", datatype), ("dataname", dataname)])
        .header("Accept", "application/json")
        .timeout(state.config.upstream_meta_read_timeout)
        .send()
        .await
    {
        Ok(resp) if resp.status() == StatusCode::OK => {
            if let Ok(meta_json) = resp.json::<Value>().await {
                if let Some(arr) = meta_json.get("variables").and_then(Value::as_array) {
                    let set: BTreeSet<String> = arr
                        .iter()
                        .filter_map(Value::as_str)
                        .map(ToString::to_string)
                        .collect();
                    state.metadata_vars_cache.insert(cache_key, set.clone());
                    let sorted_vec: Vec<&String> = set.iter().collect();
                    if let Ok(bytes) = serde_json::to_vec(&sorted_vec) {
                        let _ = state
                            .cache
                            .set_raw(&redis_key, bytes, state.config.meta_cache_timeout)
                            .await;
                    }
                    return Some(set);
                }
            }
        }
        Ok(_) => {}
        Err(e) => {
            warn!(
                "metadata_vars_fetch_failed datatype={} dataname={} err={}",
                datatype, dataname, e
            );
        }
    }

    None
}

/// Validates requested `var` / `variable` query parameters against dataset metadata.
/// Returns `Some(422 Response)` if invalid variables are present, otherwise `None`.
pub async fn enforce_variable_limits(
    state: &Arc<AppState>,
    query_pairs: &[(String, String)],
) -> Option<Response> {
    let get_param = |name: &str| -> String {
        query_pairs
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
            .unwrap_or_default()
    };

    let datatype = get_param("datatype");
    let dataname = get_param("dataname").to_lowercase();
    let requested_var = {
        let v = get_param("var");
        if !v.is_empty() {
            v
        } else {
            get_param("variable")
        }
    };

    if requested_var.is_empty() || requested_var.eq_ignore_ascii_case("all") {
        return None;
    }

    if let Some(valid_vars) = get_valid_variables(state, &datatype, &dataname).await {
        if !valid_vars.is_empty() {
            let invalid_vars: Vec<String> = requested_var
                .split(',')
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .filter(|v| {
                    !valid_vars.contains(*v)
                        && !v.eq_ignore_ascii_case("all")
                        && !v.to_uppercase().starts_with("VAR_")
                })
                .map(ToString::to_string)
                .collect();

            if !invalid_vars.is_empty() {
                let avail: Vec<&String> = valid_vars.iter().collect();
                return Some(
                    (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        Json(json!({
                            "error": "invalid_variable",
                            "message": format!(
                                "Variabel '{}' tidak valid untuk dataset '{}'. Silakan gunakan variabel yang tersedia.",
                                invalid_vars[0], dataname
                            ),
                            "invalid_variables": invalid_vars,
                            "available_variables": avail
                        })),
                    )
                        .into_response(),
                );
            }
        }
    }

    None
}

/// GET /API/data
#[utoipa::path(
    get,
    path = "/API/data",
    tag = "Data & Metadata",
    security(("Bearer" = [])),
    params(
        ("datatype" = Option<String>, Query, description = "Dataset type (model, obs, grid, radar, satellite)"),
        ("dataname" = Option<String>, Query, description = "Dataset name"),
        ("var" = Option<String>, Query, description = "Comma-separated variables")
    ),
    responses(
        (status = 200, description = "Data payload retrieved"),
        (status = 202, description = "Asynchronous background job accepted"),
        (status = 401, description = "Unauthorized"),
        (status = 422, description = "Invalid variable requested"),
        (status = 502, description = "Dashboard backend unreachable"),
        (status = 504, description = "Dashboard backend timed out")
    )
)]
pub async fn api_data(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let query_pairs = parse_query_pairs(&uri);

    if let Some(err_resp) = enforce_variable_limits(&state, &query_pairs).await {
        return err_resp;
    }

    let wants_html = wants_html_response(headers.get(header::ACCEPT).and_then(|v| v.to_str().ok()));
    let cache_key = build_normalized_cache_key(
        uri.path(),
        &query_pairs,
        wants_html,
        state.config.model_coord_precision,
    );
    let use_cache = !state.cache.is_null();

    // 1. Fast path: check normalized cache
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

    // 2. Async singleflight protection (zero-polling watch channel)
    let mut _sf_guard = None;
    let mut sf_status: Option<&'static str> = None;

    if use_cache && state.config.singleflight_enabled {
        match state.singleflight.acquire(&cache_key) {
            SingleflightAcquire::Leader(guard) => {
                _sf_guard = Some(guard);
                sf_status = Some("LEADER");
            }
            SingleflightAcquire::Follower(mut rx) => {
                let _ = tokio::time::timeout(
                    state.config.singleflight_wait_timeout,
                    rx.wait_for(|done| *done),
                )
                .await;

                if let Ok(Some(cached)) = state.cache.get_response(&cache_key).await {
                    return build_raw_response(
                        StatusCode::from_u16(cached.status).unwrap_or(StatusCode::OK),
                        &cached.content_type,
                        cached.body,
                        &[],
                        ResponseMetrics {
                            cache_status: Some("HIT"),
                            singleflight_status: Some("WAITED"),
                            upstream_time_ms: Some(0.0),
                            is_streamed: false,
                        },
                    );
                }

                // Leader failed or returned non-cacheable status; attempt to become leader
                if let SingleflightAcquire::Leader(guard) = state.singleflight.acquire(&cache_key) {
                    _sf_guard = Some(guard);
                    sf_status = Some("LEADER");
                }
            }
        }
    }

    // 3. Fetch upstream and populate cache ONLY on HTTP 200 OK
    let t0 = Instant::now();
    let url = format!("{}/internal/data", state.config.dashboard_server_url);
    let accept = upstream_accept_header(&headers);

    match state
        .http_client
        .get(&url)
        .query(&query_pairs)
        .header(header::ACCEPT, accept)
        .timeout(state.config.upstream_data_read_timeout)
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let content_type = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/json")
                .to_string();

            let raw_body = match resp.bytes().await {
                Ok(b) => b,
                Err(e) => {
                    let up_ms = t0.elapsed().as_secs_f64() * 1000.0;
                    return upstream_error_response(
                        e,
                        "Dashboard Server",
                        up_ms,
                        Some("MISS"),
                        sf_status,
                    );
                }
            };
            let up_ms = t0.elapsed().as_secs_f64() * 1000.0;

            let content =
                replace_bytes(&raw_body, b"/internal/data/jobs/", b"/API/data/jobs/");

            if use_cache && status == StatusCode::OK {
                let ttl = get_data_cache_ttl(&query_pairs, &state.config);
                let cached = CachedResponse {
                    status: 200,
                    content_type: content_type.clone(),
                    body: content.clone(),
                };
                if let Err(e) = state.cache.set_response(&cache_key, &cached, ttl).await {
                    warn!("cache_set_failed key={} err={}", cache_key, e);
                }
            }

            // Drop singleflight guard AFTER cache population so waiting followers immediately HIT
            drop(_sf_guard);

            build_raw_response(
                status,
                &content_type,
                content,
                &[],
                ResponseMetrics {
                    cache_status: Some("MISS"),
                    singleflight_status: sf_status,
                    upstream_time_ms: Some(up_ms),
                    is_streamed: false,
                },
            )
        }
        Err(e) => {
            let up_ms = t0.elapsed().as_secs_f64() * 1000.0;
            drop(_sf_guard);
            upstream_error_response(e, "Dashboard Server", up_ms, Some("MISS"), sf_status)
        }
    }
}

/// GET /API/data/jobs/{job_id} (and alias /internal/data/jobs/{job_id})
#[utoipa::path(
    get,
    path = "/API/data/jobs/{job_id}",
    tag = "Background Jobs",
    security(("Bearer" = [])),
    params(("job_id" = String, Path, description = "Unique ID of the background data job")),
    responses(
        (status = 200, description = "Current job status"),
        (status = 401, description = "Unauthorized"),
        (status = 404, description = "Job not found"),
        (status = 502, description = "Dashboard backend unreachable")
    )
)]
pub async fn api_job_status(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    Path(job_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let clean_id = job_id.trim_matches('/');
    let query_pairs = parse_query_pairs(&uri);
    let accept = upstream_accept_header(&headers);
    let url = format!(
        "{}/internal/data/jobs/{}",
        state.config.dashboard_server_url, clean_id
    );

    let max_retries = 3;
    let t0 = Instant::now();
    let mut last_resp: Option<(StatusCode, String, bytes::Bytes)> = None;

    for attempt in 0..max_retries {
        match state
            .http_client
            .get(&url)
            .query(&query_pairs)
            .header(header::ACCEPT, &accept)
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
                        return upstream_error_response(e, "Dashboard Server", up_ms, None, None);
                    }
                };
                let up_ms = t0.elapsed().as_secs_f64() * 1000.0;

                if status == StatusCode::OK {
                    let rewritten =
                        replace_bytes(&body, b"/internal/data/jobs/", b"/API/data/jobs/");
                    return build_raw_response(
                        StatusCode::OK,
                        &ct,
                        rewritten,
                        &[],
                        ResponseMetrics {
                            upstream_time_ms: Some(up_ms),
                            ..Default::default()
                        },
                    );
                } else if status == StatusCode::NOT_FOUND && attempt + 1 < max_retries {
                    last_resp = Some((status, ct, body));
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    continue;
                } else {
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
            }
            Err(e) => {
                let up_ms = t0.elapsed().as_secs_f64() * 1000.0;
                return upstream_error_response(e, "Dashboard Server", up_ms, None, None);
            }
        }
    }

    let up_ms = t0.elapsed().as_secs_f64() * 1000.0;
    if let Some((status, ct, body)) = last_resp {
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
    } else {
        (StatusCode::NOT_FOUND, Json(json!({"error": "Job not found"}))).into_response()
    }
}

/// GET /API/data/jobs/{job_id}/result (and alias /internal/data/jobs/{job_id}/result)
#[utoipa::path(
    get,
    path = "/API/data/jobs/{job_id}/result",
    tag = "Background Jobs",
    security(("Bearer" = [])),
    params(("job_id" = String, Path, description = "Unique ID of the completed background data job")),
    responses(
        (status = 200, description = "Query result data retrieved"),
        (status = 401, description = "Unauthorized"),
        (status = 404, description = "Job result not found"),
        (status = 502, description = "Dashboard backend unreachable")
    )
)]
pub async fn api_job_result(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    Path(job_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let clean_id = job_id.trim_matches('/');
    let query_pairs = parse_query_pairs(&uri);
    let accept = upstream_accept_header(&headers);
    let url = format!(
        "{}/internal/data/jobs/{}/result",
        state.config.dashboard_server_url, clean_id
    );

    let max_retries = 3;
    let t0 = Instant::now();
    let mut last_resp: Option<(StatusCode, String, bytes::Bytes)> = None;

    for attempt in 0..max_retries {
        match state
            .http_client
            .get(&url)
            .query(&query_pairs)
            .header(header::ACCEPT, &accept)
            .timeout(state.config.upstream_data_read_timeout)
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
                        return upstream_error_response(e, "Dashboard Server", up_ms, None, None);
                    }
                };
                let up_ms = t0.elapsed().as_secs_f64() * 1000.0;

                if status == StatusCode::OK {
                    return build_raw_response(
                        StatusCode::OK,
                        &ct,
                        body,
                        &[],
                        ResponseMetrics {
                            upstream_time_ms: Some(up_ms),
                            ..Default::default()
                        },
                    );
                } else if status == StatusCode::NOT_FOUND && attempt + 1 < max_retries {
                    last_resp = Some((status, ct, body));
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    continue;
                } else {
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
            }
            Err(e) => {
                let up_ms = t0.elapsed().as_secs_f64() * 1000.0;
                return upstream_error_response(e, "Dashboard Server", up_ms, None, None);
            }
        }
    }

    let up_ms = t0.elapsed().as_secs_f64() * 1000.0;
    if let Some((status, ct, body)) = last_resp {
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
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "Job result not found"})),
        )
            .into_response()
    }
}

/// GET /API/download (true async streaming)
#[utoipa::path(
    get,
    path = "/API/download",
    tag = "Data & Metadata",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "Streamed file download"),
        (status = 401, description = "Unauthorized"),
        (status = 422, description = "Invalid variable"),
        (status = 502, description = "Dashboard backend unreachable"),
        (status = 504, description = "Dashboard backend timed out")
    )
)]
pub async fn api_download(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let query_pairs = parse_query_pairs(&uri);

    if let Some(err_resp) = enforce_variable_limits(&state, &query_pairs).await {
        return err_resp;
    }

    let t0 = Instant::now();
    let url = format!("{}/internal/download", state.config.dashboard_server_url);
    let accept = upstream_accept_header(&headers);
    let datatype_log = query_pairs
        .iter()
        .find(|(k, _)| k == "datatype")
        .map(|(_, v)| v.clone())
        .unwrap_or_else(|| "-".to_string());
    let dataname_log = query_pairs
        .iter()
        .find(|(k, _)| k == "dataname")
        .map(|(_, v)| v.clone())
        .unwrap_or_else(|| "-".to_string());

    info!(
        "download_start datatype={} dataname={} read_timeout_s={}",
        datatype_log,
        dataname_log,
        state.config.upstream_download_read_timeout.as_secs()
    );

    match state
        .http_download_client
        .get(&url)
        .query(&query_pairs)
        .header(header::ACCEPT, accept)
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
                .unwrap_or("application/octet-stream")
                .to_string();
            let content_disposition = resp
                .headers()
                .get(header::CONTENT_DISPOSITION)
                .and_then(|v| v.to_str().ok())
                .map(ToString::to_string);
            let content_length = resp
                .headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .map(ToString::to_string);

            let dt_err = datatype_log.clone();
            let dn_err = dataname_log.clone();
            let stream = resp.bytes_stream().inspect_err(move |e| {
                warn!(
                    "download_stream_error datatype={} dataname={} err={}",
                    dt_err, dn_err, e
                );
            });

            let mut builder = Response::builder().status(status);
            if let Ok(v) = HeaderValue::from_str(&ct) {
                builder = builder.header(header::CONTENT_TYPE, v);
            }
            if let Some(cd) = content_disposition {
                if let Ok(v) = HeaderValue::from_str(&cd) {
                    builder = builder.header(header::CONTENT_DISPOSITION, v);
                }
            }
            if let Some(cl) = content_length {
                if let Ok(v) = HeaderValue::from_str(&cl) {
                    builder = builder.header(header::CONTENT_LENGTH, v);
                }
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
            warn!(
                "download_upstream_error datatype={} dataname={} elapsed_ms={:.1} err={}",
                datatype_log, dataname_log, up_ms, e
            );
            upstream_error_response(e, "Dashboard Server", up_ms, None, None)
        }
    }
}
