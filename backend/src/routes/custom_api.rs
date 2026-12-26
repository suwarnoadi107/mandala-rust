use axum::{
    http::{HeaderMap, StatusCode},
    Json,
};
use serde_json::{json, Value};

#[utoipa::path(
    post,
    path = "/api/backend-endpoint",
    tag = "Custom API",
    responses((status = 200, description = "Process executed successfully"))
)]
pub async fn process_data(headers: HeaderMap, body: Option<Json<Value>>) -> (StatusCode, Json<Value>) {
    let client_ip = headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(',').next().unwrap_or(s).trim().to_string())
        .unwrap_or_else(|| "unknown".to_string());

    if let Some(Json(payload)) = body {
        let user_id = payload
            .get("user_id")
            .and_then(|v| v.as_str())
            .unwrap_or("guest");
        let action = payload
            .get("action")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown_action");
        tracing::info!(
            client_ip = %client_ip,
            user_id = %user_id,
            action = %action,
            "Processed /api/backend-endpoint"
        );
    }

    (
        StatusCode::OK,
        Json(json!({
            "status": "success",
            "message": "Proses backend selesai"
        })),
    )
}
