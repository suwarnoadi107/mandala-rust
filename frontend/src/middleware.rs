use std::io::Write;
use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::header::{self, HeaderValue};
use axum::middleware::Next;
use axum::response::Response;
use flate2::write::GzEncoder;
use flate2::Compression;
use http_body_util::BodyExt;
use tracing::info;

use crate::state::AppState;

const GZIP_MIMETYPES: &[&str] = &[
    "application/json",
    "text/plain",
    "text/html",
    "text/csv",
    "application/xml",
    "text/xml",
];

/// Attached to `Response::extensions_mut()` by route handlers so the observability
/// middleware can emit `X-Cache`, `X-Singleflight`, `X-Upstream-Time`, `X-Response-Time`,
/// and apply post-cache Gzip compression selectively.
#[derive(Debug, Clone, Default)]
pub struct ResponseMetrics {
    pub cache_status: Option<&'static str>,
    pub singleflight_status: Option<&'static str>,
    pub upstream_time_ms: Option<f64>,
    pub is_streamed: bool,
}

pub async fn observability_and_gzip_middleware(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Response {
    let t_start = Instant::now();
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let query_str = req.uri().query().unwrap_or("").to_string();
    let client_accepts_gzip = req
        .headers()
        .get(header::ACCEPT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_lowercase().contains("gzip"))
        .unwrap_or(false);

    let mut resp = next.run(req).await;

    let metrics = resp
        .extensions_mut()
        .remove::<ResponseMetrics>()
        .unwrap_or_default();

    if let Some(cache_status) = metrics.cache_status {
        if let Ok(val) = HeaderValue::from_str(cache_status) {
            resp.headers_mut().insert("X-Cache", val);
        }
    }

    if let Some(sf_status) = metrics.singleflight_status {
        if let Ok(val) = HeaderValue::from_str(sf_status) {
            resp.headers_mut().insert("X-Singleflight", val);
        }
    }

    if let Some(up_ms) = metrics.upstream_time_ms {
        if let Ok(val) = HeaderValue::from_str(&format!("{up_ms:.1}ms")) {
            resp.headers_mut().insert("X-Upstream-Time", val);
        }
    }

    // Post-cache Gzip compression for eligible non-streamed 2xx responses
    let mut raw_bytes: Option<usize> = None;
    let mut wire_bytes: Option<usize> = None;
    let mut compressed = false;

    let status_code = resp.status().as_u16();
    let content_type_base = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(';').next().unwrap_or("").trim().to_lowercase())
        .unwrap_or_default();

    let eligible_for_gzip = state.config.gzip_enabled
        && (200..300).contains(&status_code)
        && !metrics.is_streamed
        && !resp.headers().contains_key(header::CONTENT_ENCODING)
        && GZIP_MIMETYPES.contains(&content_type_base.as_str())
        && client_accepts_gzip;

    if eligible_for_gzip {
        let (mut parts, body) = resp.into_parts();
        match body.collect().await {
            Ok(collected) => {
                let body_bytes = collected.to_bytes();
                let raw_len = body_bytes.len();
                raw_bytes = Some(raw_len);
                wire_bytes = Some(raw_len);

                if raw_len >= state.config.gzip_min_size {
                    let mut encoder = GzEncoder::new(
                        Vec::new(),
                        Compression::new(state.config.gzip_compress_level.min(9)),
                    );
                    if encoder.write_all(&body_bytes).is_ok() {
                        if let Ok(gz_bytes) = encoder.finish() {
                            if gz_bytes.len() < raw_len {
                                wire_bytes = Some(gz_bytes.len());
                                compressed = true;
                                parts.headers.insert(
                                    header::CONTENT_ENCODING,
                                    HeaderValue::from_static("gzip"),
                                );
                                if let Ok(cl) = HeaderValue::from_str(&gz_bytes.len().to_string()) {
                                    parts.headers.insert(header::CONTENT_LENGTH, cl);
                                }
                                append_vary_accept_encoding(&mut parts.headers);
                                resp = Response::from_parts(parts, Body::from(gz_bytes));
                            } else {
                                resp = Response::from_parts(parts, Body::from(body_bytes));
                            }
                        } else {
                            resp = Response::from_parts(parts, Body::from(body_bytes));
                        }
                    } else {
                        resp = Response::from_parts(parts, Body::from(body_bytes));
                    }
                } else {
                    resp = Response::from_parts(parts, Body::from(body_bytes));
                }
            }
            Err(_) => {
                resp = Response::from_parts(parts, Body::empty());
            }
        }
    } else if !metrics.is_streamed {
        wire_bytes = resp
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<usize>().ok());
    }

    let total_ms = t_start.elapsed().as_secs_f64() * 1000.0;
    if let Ok(val) = HeaderValue::from_str(&format!("{total_ms:.1}ms")) {
        resp.headers_mut().insert("X-Response-Time", val);
    }

    if path.starts_with("/API/") && !path.starts_with("/API/auth/") {
        let mut datatype = "-".to_string();
        let mut dataname = "-".to_string();
        for (k, v) in url::form_urlencoded::parse(query_str.as_bytes()) {
            if k == "datatype" && !v.is_empty() {
                datatype = v.into_owned();
            } else if k == "dataname" && !v.is_empty() {
                dataname = v.into_owned();
            }
        }
        let upstream_str = metrics
            .upstream_time_ms
            .map(|ms| format!("{ms:.1}"))
            .unwrap_or_else(|| "-".to_string());
        let wire_str = wire_bytes
            .map(|b| b.to_string())
            .unwrap_or_else(|| "-".to_string());
        let raw_str = raw_bytes
            .or(wire_bytes)
            .map(|b| b.to_string())
            .unwrap_or_else(|| "-".to_string());

        info!(
            "api_request method={} path={} status={} cache={} sf={} gzip={} upstream_ms={} total_ms={} datatype={} dataname={} bytes={} raw_bytes={}",
            method,
            path,
            status_code,
            metrics.cache_status.unwrap_or("NONE"),
            metrics.singleflight_status.unwrap_or("-"),
            if compressed { "1" } else { "0" },
            upstream_str,
            format!("{total_ms:.1}"),
            datatype,
            dataname,
            wire_str,
            raw_str,
        );
    }

    resp
}

fn append_vary_accept_encoding(headers: &mut axum::http::HeaderMap) {
    if let Some(existing) = headers.get(header::VARY).and_then(|v| v.to_str().ok()) {
        if existing.to_lowercase().contains("accept-encoding") {
            return;
        }
        if let Ok(val) = HeaderValue::from_str(&format!("{existing}, Accept-Encoding")) {
            headers.insert(header::VARY, val);
        }
    } else {
        headers.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    }
}
