use std::sync::OnceLock;

use axum::{
    extract::{Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    Json,
};
use minijinja::{context, Environment};
use serde::Deserialize;
use serde_json::json;

use crate::state::AppState;

static HISTORY_TEMPLATE_ENV: OnceLock<Environment<'static>> = OnceLock::new();

fn get_history_env() -> &'static Environment<'static> {
    HISTORY_TEMPLATE_ENV.get_or_init(|| {
        let mut env = Environment::new();
        let tpl = std::fs::read_to_string("templates/history.html")
            .unwrap_or_else(|_| "<html><body><h1>Request History</h1></body></html>".to_string());
        let leaked: &'static str = Box::leak(tpl.into_boxed_str());
        let _ = env.add_template("history.html", leaked);
        env
    })
}

#[derive(Debug, Deserialize)]
pub struct HistoryQuery {
    pub limit: Option<usize>,
    pub datatype: Option<String>,
    pub format: Option<String>,
}

#[utoipa::path(get, path = "/history", tag = "History", responses((status = 200)))]
pub async fn get_request_history(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HistoryQuery>,
) -> Response {
    let history = state
        .history
        .get_history(q.limit, q.datatype.as_deref())
        .await;
    let stats = state.history.get_stats().await;

    let accept = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let wants_json = q.format.as_deref() == Some("json")
        || (accept.contains("application/json") && !accept.contains("text/html"));

    if wants_json {
        return (
            StatusCode::OK,
            Json(json!({
                "status": "success",
                "stats": stats,
                "total_records": history.len(),
                "history": history,
            })),
        )
            .into_response();
    }

    let top_format = stats
        .get("format_counts")
        .and_then(|m| m.as_object())
        .and_then(|o| o.keys().next())
        .cloned()
        .unwrap_or_else(|| "JSON".to_string());

    if let Ok(tmpl) = get_history_env().get_template("history.html") {
        if let Ok(html) = tmpl.render(context! {
            history => history,
            stats => stats,
            top_format => top_format,
        }) {
            return (StatusCode::OK, Html(html)).into_response();
        }
    }

    (StatusCode::OK, Json(json!({ "status": "success", "stats": stats, "history": history }))).into_response()
}

#[utoipa::path(post, path = "/history/clear", tag = "History", responses((status = 200)))]
pub async fn clear_request_history(State(state): State<AppState>) -> (StatusCode, Json<serde_json::Value>) {
    state.history.clear().await;
    (
        StatusCode::OK,
        Json(json!({
            "status": "success",
            "message": "History successfully cleared"
        })),
    )
}
