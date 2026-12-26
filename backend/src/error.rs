use axum::{
    http::{header, HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    Json,
};
use chrono::Utc;
use minijinja::{context, Environment};
use serde_json::{json, Map, Value};
use std::sync::OnceLock;
use thiserror::Error;

static ERROR_TEMPLATE_ENV: OnceLock<Environment<'static>> = OnceLock::new();

fn get_error_env() -> &'static Environment<'static> {
    ERROR_TEMPLATE_ENV.get_or_init(|| {
        let mut env = Environment::new();
        let tpl = std::fs::read_to_string("templates/error.html")
            .unwrap_or_else(|_| "<html><body><h1>{{ status_code }} {{ error }}</h1><p>{{ message }}</p></body></html>".to_string());
        let leaked: &'static str = Box::leak(tpl.into_boxed_str());
        let _ = env.add_template("error.html", leaked);
        env
    })
}

#[derive(Debug, Error)]
pub enum ApiError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Internal(String),
}

impl ApiError {
    pub fn not_found(msg: impl Into<String>) -> Self {
        Self::NotFound(msg.into())
    }
    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self::BadRequest(msg.into())
    }
    pub fn internal(msg: impl Into<String>) -> Self {
        Self::Internal(msg.into())
    }
}

pub fn render_error_response(
    headers: &HeaderMap,
    status: StatusCode,
    error: &str,
    message: Option<&str>,
    details: Option<&str>,
    debug: bool,
) -> Response {
    let msg = message.unwrap_or(error);
    let accept = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let wants_html = accept.contains("text/html") && !accept.contains("application/json");

    if wants_html {
        let ts = Utc::now().format("%Y-%m-%d %H:%M:%S UTC").to_string();
        if let Ok(tmpl) = get_error_env().get_template("error.html") {
            let det = if debug { details } else { None };
            if let Ok(html) = tmpl.render(context! {
                status_code => status.as_u16(),
                error => error,
                message => msg,
                details => det,
                timestamp => ts,
            }) {
                return (status, Html(html)).into_response();
            }
        }
    }

    let mut payload = Map::new();
    payload.insert("error".to_string(), Value::String(error.to_string()));
    if !msg.is_empty() && msg != error {
        payload.insert("message".to_string(), Value::String(msg.to_string()));
    }
    if debug {
        if let Some(d) = details {
            if !d.is_empty() {
                payload.insert("details".to_string(), Value::String(d.to_string()));
            }
        }
    }

    (status, Json(Value::Object(payload))).into_response()
}

pub fn api_error_to_response(headers: &HeaderMap, err: ApiError, debug: bool) -> Response {
    match err {
        ApiError::BadRequest(m) => {
            render_error_response(headers, StatusCode::BAD_REQUEST, "Bad Request", Some(&m), None, debug)
        }
        ApiError::NotFound(m) => render_error_response(
            headers,
            StatusCode::NOT_FOUND,
            "Data Not Found",
            Some("Data is unavailable or parameter is not valid."),
            Some(&m),
            debug,
        ),
        ApiError::Internal(m) => {
            tracing::error!("Internal Server Error: {}", m);
            render_error_response(
                headers,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Server Error",
                Some("An unexpected error occurred while processing your request."),
                Some(&m),
                debug,
            )
        }
    }
}

pub fn json_error(status: StatusCode, error: &str, message: &str) -> Response {
    (status, Json(json!({ "error": error, "message": message }))).into_response()
}
