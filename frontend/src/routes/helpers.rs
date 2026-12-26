use axum::body::Body;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use serde_json::json;

use crate::middleware::ResponseMetrics;

/// Parse raw query string preserving duplicate keys and exact ordering.
pub fn parse_query_pairs(uri: &Uri) -> Vec<(String, String)> {
    uri.query()
        .map(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect()
        })
        .unwrap_or_default()
}

/// Build upstream `Accept` header matching `api.py::_get_upstream_headers`.
pub fn upstream_accept_header(headers: &HeaderMap) -> String {
    let client_accept = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .unwrap_or("");
    if client_accept.is_empty() || client_accept == "*/*" {
        "application/json".to_string()
    } else {
        client_accept.to_string()
    }
}

/// Replace all occurrences of a byte needle in a haystack (used for `/internal/data/jobs/` -> `/API/data/jobs/`).
pub fn replace_bytes(haystack: &[u8], needle: &[u8], replacement: &[u8]) -> Bytes {
    if needle.is_empty() || haystack.len() < needle.len() {
        return Bytes::copy_from_slice(haystack);
    }
    let mut out = Vec::with_capacity(haystack.len());
    let mut i = 0;
    while i + needle.len() <= haystack.len() {
        if &haystack[i..i + needle.len()] == needle {
            out.extend_from_slice(replacement);
            i += needle.len();
        } else {
            out.push(haystack[i]);
            i += 1;
        }
    }
    out.extend_from_slice(&haystack[i..]);
    Bytes::from(out)
}

pub fn build_raw_response(
    status: StatusCode,
    content_type: &str,
    body: Bytes,
    extra_headers: &[(&str, String)],
    metrics: ResponseMetrics,
) -> Response {
    let mut builder = Response::builder().status(status);
    if let Ok(ct) = HeaderValue::from_str(content_type) {
        builder = builder.header(header::CONTENT_TYPE, ct);
    }
    for (k, v) in extra_headers {
        if let (Ok(hk), Ok(hv)) = (
            header::HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            builder = builder.header(hk, hv);
        }
    }
    let mut resp = builder
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    resp.extensions_mut().insert(metrics);
    resp
}

pub fn upstream_error_response(
    err: reqwest::Error,
    server_label: &str,
    upstream_ms: f64,
    cache_status: Option<&'static str>,
    singleflight_status: Option<&'static str>,
) -> Response {
    let details = err.to_string();
    let mut resp = if err.is_timeout() {
        (
            StatusCode::GATEWAY_TIMEOUT,
            Json(json!({
                "error": "upstream_timeout",
                "message": format!("{server_label} timed out"),
                "details": details
            })),
        )
            .into_response()
    } else {
        (
            StatusCode::BAD_GATEWAY,
            Json(json!({
                "error": format!("{server_label} is unreachable"),
                "details": details
            })),
        )
            .into_response()
    };

    resp.extensions_mut().insert(ResponseMetrics {
        cache_status,
        singleflight_status,
        upstream_time_ms: Some(upstream_ms),
        is_streamed: false,
    });
    resp
}
