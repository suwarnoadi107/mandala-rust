use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{Html, IntoResponse, Response},
    Json,
};
use futures::stream;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::cache::redis_cache::{build_cache_key, get_data_cache_ttl};
use crate::engine::types::{parse_timestamp_ns, QueryParams};
use crate::error::{api_error_to_response, render_error_response, ApiError};
use crate::state::AppState;

const SINGLEFLIGHT_LOCK_TTL: u64 = 60;
const SINGLEFLIGHT_MAX_WAIT_SECS: u64 = 30;

#[derive(Debug, Deserialize)]
pub struct DataQuery {
    pub datatype: Option<String>,
    pub dataname: Option<String>,
    pub lat: Option<String>,
    pub lon: Option<String>,
    pub minlat: Option<f64>,
    pub maxlat: Option<f64>,
    pub minlon: Option<f64>,
    pub maxlon: Option<f64>,
    pub var: Option<String>,
    pub level: Option<String>,
    pub time: Option<String>,
    pub starttime: Option<String>,
    pub endtime: Option<String>,
    pub time_step: Option<String>,
    pub step_time: Option<String>,
    pub bmkgid: Option<String>,
    pub mode: Option<String>,
    #[serde(rename = "async")]
    pub is_async: Option<String>,
    #[serde(rename = "stream")]
    pub is_stream: Option<String>,
}

fn is_empty_obs_error(state: &AppState, datatype: &str, dataname: &str, err: &ApiError) -> bool {
    if !datatype.eq_ignore_ascii_case("obs") {
        return false;
    }
    if !state.config.datasets.is_known_obs(dataname) {
        return false;
    }
    if let ApiError::NotFound(msg) = err {
        let lower = msg.to_lowercase();
        return lower.contains("no data found") || lower.contains("no station data found");
    }
    false
}

fn should_use_async(is_async: Option<&str>, starttime: Option<&str>, endtime: Option<&str>) -> bool {
    if let Some(a) = is_async {
        if matches!(a.trim().to_lowercase().as_str(), "true" | "1" | "yes") {
            return true;
        }
    }
    if let (Some(st), Some(et)) = (starttime, endtime) {
        if let (Some(s_ns), Some(e_ns)) = (parse_timestamp_ns(st), parse_timestamp_ns(et)) {
            let days = (e_ns - s_ns) / (86_400 * 1_000_000_000);
            if days >= 30 {
                return true;
            }
        }
    }
    false
}

fn render_data_response(
    headers: &HeaderMap,
    data: Value,
    cache_status: &str,
    sf_status: Option<&str>,
) -> Response {
    let accept = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    let mut resp = if accept.contains("text/html") && !accept.contains("application/json") {
        let pretty = serde_json::to_string_pretty(&data).unwrap_or_default();
        let html = format!(
            r#"<!DOCTYPE html>
<html>
<head>
    <title>Data Preview | Mandala Data API</title>
    <style>
        body {{ background-color: #0d1117; color: #c9d1d9; font-family: 'JetBrains Mono', monospace; padding: 20px; margin: 0; }}
        .top-nav {{ display: flex; align-items: center; justify-content: space-between; background: #161b22; padding: 12px 24px; border-bottom: 1px solid #30363d; margin-bottom: 20px; font-family: sans-serif; }}
        .brand {{ font-weight: bold; color: #58a6ff; text-decoration: none; font-size: 1.1rem; }}
        .nav-links {{ display: flex; gap: 12px; }}
        .nav-btn {{ background: #21262d; color: #c9d1d9; border: 1px solid #30363d; padding: 6px 14px; border-radius: 6px; text-decoration: none; font-size: 0.9rem; }}
        .nav-btn-primary {{ background: #238636; color: #ffffff; border: none; }}
        pre {{ padding: 0 24px; font-size: 0.9rem; line-height: 1.5; }}
    </style>
</head>
<body>
    <div class="top-nav">
        <a href="/apidocs/" class="brand">Mandala Data API (Rust)</a>
        <div class="nav-links">
            <a href="/history" class="nav-btn nav-btn-primary">Request &amp; Conversion History</a>
            <a href="/apidocs/" class="nav-btn">Swagger Docs</a>
        </div>
    </div>
    <pre>{pretty}</pre>
</body>
</html>"#
        );
        (StatusCode::OK, Html(html)).into_response()
    } else {
        (StatusCode::OK, Json(data)).into_response()
    };

    if let Ok(hv) = HeaderValue::from_str(cache_status) {
        resp.headers_mut().insert("X-Cache", hv);
    }
    if let Some(sf) = sf_status {
        if let Ok(hv) = HeaderValue::from_str(sf) {
            resp.headers_mut().insert("X-Singleflight", hv);
        }
    }
    resp
}

#[utoipa::path(
    get,
    path = "/internal/data",
    tag = "Data",
    responses(
        (status = 200, description = "Data retrieved successfully"),
        (status = 202, description = "Async background job accepted"),
        (status = 404, description = "Data not found")
    )
)]
pub async fn internal_api_data(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<DataQuery>,
) -> Response {
    let datatype = q.datatype.unwrap_or_default().trim().to_lowercase();
    let dataname = q.dataname.unwrap_or_default().trim().to_string();

    if datatype == "weather_radar" {
        return render_error_response(
            &headers,
            StatusCode::BAD_REQUEST,
            "Bad Request",
            Some("Datatype 'weather_radar' from local drive is not supported or disabled."),
            None,
            state.config.debug,
        );
    }

    let params = QueryParams {
        datatype: datatype.clone(),
        dataname: dataname.clone(),
        lat: q.lat,
        lon: q.lon,
        minlat: q.minlat,
        maxlat: q.maxlat,
        minlon: q.minlon,
        maxlon: q.maxlon,
        var: q.var,
        level: q.level,
        time: q.time,
        starttime: q.starttime,
        endtime: q.endtime,
        time_step: q.time_step.or(q.step_time),
        bmkgid: q.bmkgid,
        mode: q.mode,
    };

    // Async job submission
    if should_use_async(
        q.is_async.as_deref(),
        params.starttime.as_deref(),
        params.endtime.as_deref(),
    ) {
        let st = state.clone();
        let p = params.clone();
        let job_id = state
            .jobs
            .submit_job(move || async move {
                match crate::engine::get_data(&st.s3_store, &st.config, &p).await {
                    Ok(ds) => Ok(ds.to_json()),
                    Err(e) if is_empty_obs_error(&st, &p.datatype, &p.dataname, &e) => {
                        Ok(Value::Array(vec![]))
                    }
                    Err(e) => Err(e.to_string()),
                }
            })
            .await;

        return (
            StatusCode::ACCEPTED,
            Json(json!({
                "status": "processing",
                "job_id": job_id,
                "message": "Data query is processing asynchronously in the background.",
                "check_status_url": format!("/internal/data/jobs/{job_id}"),
                "result_url": format!("/internal/data/jobs/{job_id}/result")
            })),
        )
            .into_response();
    }

    // Streaming response
    if q.is_stream
        .as_deref()
        .is_some_and(|s| matches!(s.trim().to_lowercase().as_str(), "true" | "1" | "yes"))
    {
        let data = match crate::engine::get_data(&state.s3_store, &state.config, &params).await {
            Ok(ds) => ds.to_json(),
            Err(e) if is_empty_obs_error(&state, &datatype, &dataname, &e) => Value::Array(vec![]),
            Err(e) => return api_error_to_response(&headers, e, state.config.debug),
        };
        let encoded = serde_json::to_vec(&data).unwrap_or_default();
        let chunks: Vec<Result<Vec<u8>, std::io::Error>> = encoded
            .chunks(4096)
            .map(|c| Ok(c.to_vec()))
            .collect();
        let body = Body::from_stream(stream::iter(chunks));
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .body(body)
            .unwrap();
    }

    // Synchronous path with optional Redis cache + singleflight
    let use_cache = !state.config.disable_data_cache;
    let cache_key = if use_cache {
        let mut map = BTreeMap::new();
        map.insert("datatype".to_string(), Some(params.datatype.clone()));
        map.insert("dataname".to_string(), Some(params.dataname.clone()));
        map.insert("lat".to_string(), params.lat.clone());
        map.insert("lon".to_string(), params.lon.clone());
        map.insert("minlat".to_string(), params.minlat.map(|v| v.to_string()));
        map.insert("maxlat".to_string(), params.maxlat.map(|v| v.to_string()));
        map.insert("minlon".to_string(), params.minlon.map(|v| v.to_string()));
        map.insert("maxlon".to_string(), params.maxlon.map(|v| v.to_string()));
        map.insert("var".to_string(), params.var.clone());
        map.insert("level".to_string(), params.level.clone());
        map.insert("time".to_string(), params.time.clone());
        map.insert("starttime".to_string(), params.starttime.clone());
        map.insert("endtime".to_string(), params.endtime.clone());
        map.insert("time_step".to_string(), params.time_step.clone());
        map.insert("bmkgid".to_string(), params.bmkgid.clone());
        map.insert("mode".to_string(), params.mode.clone());
        Some(build_cache_key("data", &map, state.config.model_coord_precision))
    } else {
        None
    };

    let lock_key = cache_key.as_ref().map(|k| format!("sf_lock:{k}"));
    let mut acquired: Option<bool> = None;
    let mut sf_status: Option<&str> = None;

    if use_cache {
        if let Some(ref ck) = cache_key {
            if let Some(cached) = state.redis_cache.get_json(ck).await {
                return render_data_response(&headers, cached, "HIT", None);
            }
            if let Some(ref lk) = lock_key {
                acquired = state
                    .redis_cache
                    .try_acquire_lock(lk, SINGLEFLIGHT_LOCK_TTL)
                    .await;
                if acquired == Some(false) {
                    let deadline = Instant::now() + Duration::from_secs(SINGLEFLIGHT_MAX_WAIT_SECS);
                    while Instant::now() < deadline {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        if let Some(cached) = state.redis_cache.get_json(ck).await {
                            return render_data_response(&headers, cached, "HIT", Some("WAITED"));
                        }
                        if !state.redis_cache.exists(lk).await {
                            break;
                        }
                    }
                    acquired = state
                        .redis_cache
                        .try_acquire_lock(lk, SINGLEFLIGHT_LOCK_TTL)
                        .await;
                }
                if acquired == Some(true) {
                    sf_status = Some("LEADER");
                }
            }
        }
    }

    let mut is_empty_obs = false;
    let result = match crate::engine::get_data(&state.s3_store, &state.config, &params).await {
        Ok(ds) => Ok(ds.to_json()),
        Err(e) if is_empty_obs_error(&state, &datatype, &dataname, &e) => {
            is_empty_obs = true;
            Ok(Value::Array(vec![]))
        }
        Err(e) => Err(e),
    };

    if acquired == Some(true) {
        if let Some(ref lk) = lock_key {
            state.redis_cache.delete(lk).await;
        }
    }

    match result {
        Ok(data) => {
            if datatype == "obs" && data.as_array().is_some_and(|a| a.is_empty()) {
                is_empty_obs = true;
            }
            if use_cache && !is_empty_obs {
                if let Some(ref ck) = cache_key {
                    let ttl = get_data_cache_ttl(
                        &state.config,
                        &datatype,
                        params.endtime.as_deref(),
                        params.time.as_deref(),
                    );
                    state.redis_cache.set_json(ck, &data, ttl).await;
                }
            }
            let cache_status = if use_cache && !is_empty_obs {
                "MISS"
            } else {
                "BYPASS"
            };
            render_data_response(&headers, data, cache_status, sf_status)
        }
        Err(err) => api_error_to_response(&headers, err, state.config.debug),
    }
}

#[utoipa::path(
    get,
    path = "/internal/data/jobs/{job_id}",
    tag = "Data",
    params(("job_id" = String, Path, description = "Async Job ID")),
    responses((status = 200, description = "Job status"))
)]
pub async fn get_async_job_status(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(job_id): Path<String>,
) -> Response {
    match state.jobs.get_job(&job_id).await {
        Some(info) => (StatusCode::OK, Json(info)).into_response(),
        None => render_error_response(
            &headers,
            StatusCode::NOT_FOUND,
            "Job Not Found",
            Some(&format!("No background job found with ID {job_id}")),
            None,
            state.config.debug,
        ),
    }
}

#[utoipa::path(
    get,
    path = "/internal/data/jobs/{job_id}/result",
    tag = "Data",
    params(("job_id" = String, Path, description = "Async Job ID")),
    responses((status = 200, description = "Completed job payload"))
)]
pub async fn get_async_job_result(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(job_id): Path<String>,
) -> Response {
    match state.jobs.get_result(&job_id).await {
        None => render_error_response(
            &headers,
            StatusCode::NOT_FOUND,
            "Job Not Found",
            Some(&format!("No background job found with ID {job_id}")),
            None,
            state.config.debug,
        ),
        Some((meta, res)) => {
            if meta.status == "processing" {
                return (
                    StatusCode::ACCEPTED,
                    Json(json!({
                        "status": "processing",
                        "message": "Job is still processing. Please try again later.",
                        "check_status_url": format!("/internal/data/jobs/{job_id}")
                    })),
                )
                    .into_response();
            }
            if meta.status == "failed" {
                let err_msg = meta.error.as_deref().unwrap_or("Unknown background error");
                return render_error_response(
                    &headers,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Job Execution Failed",
                    Some(err_msg),
                    None,
                    state.config.debug,
                );
            }
            (StatusCode::OK, Json(res.unwrap_or(Value::Null))).into_response()
        }
    }
}
