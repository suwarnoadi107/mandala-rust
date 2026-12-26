pub mod cache;
pub mod custom_api;
pub mod data;
pub mod download;
pub mod health;
pub mod history;
pub mod metadata;

use std::collections::BTreeMap;
use std::time::Instant;

use axum::{
    extract::{Request, State},
    http::{header, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{Html, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use serde_json::json;
use tower_http::compression::CompressionLayer;
use tower_http::cors::{Any, CorsLayer};
use utoipa::OpenApi;

use crate::error::render_error_response;
use crate::services::history::HistoryRecord;
use crate::state::AppState;

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Mandala Data API (Rust)",
        version = "0.1.0",
        description = "High-performance Rust port of Mandala Data API for accessing Model, Observation, and HF Radar datasets from S3 Zarr v2."
    ),
    paths(
        health_root,
        data::internal_api_data,
        data::get_async_job_status,
        data::get_async_job_result,
        download::internal_api_download,
        metadata::internal_api_metadata1,
        metadata::internal_api_metadata2,
        metadata::internal_api_nearby_stations,
        cache::get_cache_status,
        cache::clear_cache,
        history::get_request_history,
        history::clear_request_history,
        health::health_model_forecast,
        health::health_obs_specific,
        health::health_radar_hf,
        health::health_radar_weather,
        health::health_satellite_himawari,
        health::health_summary,
        custom_api::process_data,
    )
)]
pub struct ApiDoc;

#[utoipa::path(
    get,
    path = "/health",
    tag = "System",
    responses((status = 200, description = "Service healthy"))
)]
pub async fn health_root() -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::OK,
        Json(json!({
            "status": "healthy",
            "service": "mandala-backend-rust"
        })),
    )
}

async fn openapi_spec() -> Json<utoipa::openapi::OpenApi> {
    Json(ApiDoc::openapi())
}

async fn swagger_ui_page() -> Html<&'static str> {
    Html(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <title>Mandala Data API (Rust) - Swagger UI</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css">
</head>
<body>
  <div style="padding:12px 24px;background:#161b22;color:#fff;font-family:sans-serif;display:flex;justify-content:space-between;align-items:center;">
    <strong>Mandala Data API (Rust)</strong>
    <a href="/history" style="padding:6px 14px;background:#3b82f6;color:#fff;border-radius:8px;text-decoration:none;font-weight:600;">View Request &amp; Data Conversion History</a>
  </div>
  <div id="swagger-ui"></div>
  <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
  <script>
    window.onload = () => {
      SwaggerUIBundle({ url: '/apispec_1.json', dom_id: '#swagger-ui' });
    };
  </script>
</body>
</html>"#,
    )
}

pub fn build_router(state: AppState) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    Router::new()
        .route("/apispec_1.json", get(openapi_spec))
        .route("/apidocs", get(swagger_ui_page))
        .route("/apidocs/", get(swagger_ui_page))
        .route("/health", get(health_root))
        .route("/health/model/forecast", get(health::health_model_forecast))
        .route("/health/obs/:obs_type", get(health::health_obs_specific))
        .route("/health/radar/hf", get(health::health_radar_hf))
        .route("/health/radar/weather", get(health::health_radar_weather))
        .route("/health/satellite/himawari", get(health::health_satellite_himawari))
        .route("/health/satellite/hima", get(health::health_satellite_himawari))
        .route("/health/summary", get(health::health_summary))
        .route("/internal/data", get(data::internal_api_data))
        .route("/internal/data/jobs/:job_id", get(data::get_async_job_status))
        .route("/internal/data/jobs/:job_id/result", get(data::get_async_job_result))
        .route("/internal/download", get(download::internal_api_download))
        .route("/internal/metadata1", get(metadata::internal_api_metadata1))
        .route("/internal/metadata2", get(metadata::internal_api_metadata2))
        .route(
            "/internal/nearby-stations",
            get(metadata::internal_api_nearby_stations),
        )
        .route("/history", get(history::get_request_history))
        .route("/internal/history", get(history::get_request_history))
        .route(
            "/history/clear",
            post(history::clear_request_history).delete(history::clear_request_history),
        )
        .route(
            "/internal/history/clear",
            post(history::clear_request_history).delete(history::clear_request_history),
        )
        .route("/internal/cache/status", get(cache::get_cache_status))
        .route("/cache/status", get(cache::get_cache_status))
        .route(
            "/internal/cache/clear",
            post(cache::clear_cache).delete(cache::clear_cache),
        )
        .route(
            "/cache/clear",
            post(cache::clear_cache).delete(cache::clear_cache),
        )
        .route(
            "/api/backend-endpoint",
            get(custom_api::process_data).post(custom_api::process_data),
        )
        .fallback(fallback_not_found)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            request_tracker_middleware,
        ))
        .layer(CompressionLayer::new())
        .layer(cors)
        .with_state(state)
}

async fn fallback_not_found(State(state): State<AppState>, req: Request) -> Response {
    render_error_response(
        req.headers(),
        StatusCode::NOT_FOUND,
        "Not Found",
        Some("The requested URL was not found on the server."),
        None,
        state.config.debug,
    )
}

async fn request_tracker_middleware(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let start = Instant::now();
    let method = req.method().to_string();
    let path = req.uri().path().to_string();
    let query_str = req.uri().query().unwrap_or("").to_string();

    let mut qparams: BTreeMap<String, String> = BTreeMap::new();
    for (k, v) in url::form_urlencoded::parse(query_str.as_bytes()) {
        qparams.insert(k.into_owned(), v.into_owned());
    }

    let client_ip = req
        .headers()
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(',').next().unwrap_or(s).trim().to_string())
        .unwrap_or_else(|| "127.0.0.1".to_string());

    let user_agent = req
        .headers()
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("Unknown")
        .to_string();

    tracing::Span::current().record("client.address", tracing::field::display(&client_ip));
    let _ = user_agent;

    let mut response = next.run(req).await;

    if path.starts_with("/static/") || path.ends_with("/history/clear") || path.starts_with("/apidocs") {
        return response;
    }

    let duration_ms = ((start.elapsed().as_secs_f64() * 1000.0) * 100.0).round() / 100.0;
    if let Ok(hv) = HeaderValue::from_str(&format!("{duration_ms:.2}ms")) {
        response.headers_mut().insert("X-Response-Time", hv);
    }

    let datatype = qparams
        .get("datatype")
        .cloned()
        .unwrap_or_else(|| "-".to_string());
    let dataname = qparams
        .get("dataname")
        .cloned()
        .unwrap_or_else(|| "-".to_string());
    let location = qparams
        .get("location")
        .cloned()
        .unwrap_or_else(|| "-".to_string());
    let default_fmt = if path.ends_with("/download") {
        "netcdf"
    } else {
        "json"
    };
    let fmt = qparams
        .get("format")
        .cloned()
        .unwrap_or_else(|| default_fmt.to_string());

    let status_code = response.status().as_u16();
    let ts = Utc::now().format("%Y-%m-%d %H:%M:%S UTC").to_string();

    let record = HistoryRecord {
        id: 0,
        timestamp: ts.clone(),
        method: method.clone(),
        endpoint: path.clone(),
        query_string: query_str,
        query_params: qparams,
        datatype: datatype.clone(),
        dataname: dataname.clone(),
        location,
        format: fmt,
        status_code,
        duration_ms,
        client_ip: client_ip.clone(),
    };

    let history = state.history.clone();
    tokio::spawn(async move {
        history.add_record(record).await;
    });

    if path.starts_with("/internal/") {
        let cache_hdr = response
            .headers()
            .get("X-Cache")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("-");
        let sf_hdr = response
            .headers()
            .get("X-Singleflight")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("-");
        let content_len = response
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("-");
        println!(
            "[API] ts={ts} method={method} path={path} status={status_code} cache={cache_hdr} sf={sf_hdr} duration_ms={duration_ms:.2} datatype={datatype} dataname={dataname} bytes={content_len} client={client_ip}"
        );
    }

    response
}
