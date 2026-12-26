use std::collections::HashSet;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use serde::Deserialize;
use serde_json::{json, Value};
use utoipa::ToSchema;

use crate::auth::{AdminOrCacheKey, AdminUser};
use crate::db::{self, DbError};
use crate::routes::helpers::parse_query_pairs;
use crate::state::AppState;

#[derive(Debug, Deserialize, ToSchema)]
pub struct CreateUserRequest {
    pub username: String,
    pub password: String,
    pub role: Option<String>,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct CacheClearRequest {
    pub target: Option<String>,
    pub include_running: Option<bool>,
}

/// POST /API/admin/users
#[utoipa::path(
    post,
    path = "/API/admin/users",
    tag = "Admin Management",
    security(("Bearer" = [])),
    request_body = CreateUserRequest,
    responses(
        (status = 201, description = "User created"),
        (status = 400, description = "Missing fields or duplicate user"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Admin privileges required")
    )
)]
pub async fn admin_create_user(
    State(state): State<Arc<AppState>>,
    _admin: AdminUser,
    body: Bytes,
) -> Response {
    let payload: Value = serde_json::from_slice(&body).unwrap_or_else(|_| json!({}));
    let username = payload
        .get("username")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let password = payload
        .get("password")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let role = payload
        .get("role")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("user")
        .to_string();

    if username.is_empty() || password.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "Username and password are required"})),
        )
            .into_response();
    }

    let pool = state.db_pool.clone();
    let enc_key = state.config.db_encryption_key.clone();
    let u_clone = username.clone();
    let r_clone = role.clone();

    let res = tokio::task::spawn_blocking(move || {
        db::create_user(&pool, &u_clone, &password, &r_clone, &enc_key)
    })
    .await;

    match res {
        Ok(Ok(())) => (
            StatusCode::CREATED,
            Json(json!({
                "status": "success",
                "message": format!("User '{}' created with role '{}'", username, role)
            })),
        )
            .into_response(),
        Ok(Err(DbError::AlreadyExists)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": format!("User '{}' already exists", username)})),
        )
            .into_response(),
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": "Failed to create user"})),
        )
            .into_response(),
    }
}

/// GET /API/admin/users
#[utoipa::path(
    get,
    path = "/API/admin/users",
    tag = "Admin Management",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "List of registered users"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Admin privileges required")
    )
)]
pub async fn admin_list_users(State(state): State<Arc<AppState>>, _admin: AdminUser) -> Response {
    let pool = state.db_pool.clone();
    let enc_key = state.config.db_encryption_key.clone();

    let res = tokio::task::spawn_blocking(move || db::list_users(&pool, &enc_key)).await;

    match res {
        Ok(Ok(users)) => (
            StatusCode::OK,
            Json(json!({"status": "success", "users": users})),
        )
            .into_response(),
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": "Failed to list users"})),
        )
            .into_response(),
    }
}

/// DELETE /API/admin/users/{username}
#[utoipa::path(
    delete,
    path = "/API/admin/users/{username}",
    tag = "Admin Management",
    security(("Bearer" = [])),
    params(("username" = String, Path, description = "Username to delete")),
    responses(
        (status = 200, description = "User deleted"),
        (status = 400, description = "Cannot delete root admin account"),
        (status = 404, description = "User not found")
    )
)]
pub async fn admin_delete_user(
    State(state): State<Arc<AppState>>,
    _admin: AdminUser,
    Path(username): Path<String>,
) -> Response {
    if state.config.protected_root_users().contains(&username) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "Cannot delete root admin account"})),
        )
            .into_response();
    }

    let pool = state.db_pool.clone();
    let enc_key = state.config.db_encryption_key.clone();
    let u_clone = username.clone();

    let res = tokio::task::spawn_blocking(move || db::delete_user(&pool, &u_clone, &enc_key)).await;

    match res {
        Ok(Ok(())) => (
            StatusCode::OK,
            Json(json!({
                "status": "success",
                "message": format!("User '{}' deleted successfully", username)
            })),
        )
            .into_response(),
        Ok(Err(DbError::NotFound)) => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "User not found"})),
        )
            .into_response(),
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": "Failed to delete user"})),
        )
            .into_response(),
    }
}

/// GET /API/admin/cache/status
#[utoipa::path(
    get,
    path = "/API/admin/cache/status",
    tag = "Admin Management",
    security(("Bearer" = []), ("CacheClearKey" = [])),
    responses(
        (status = 200, description = "Combined cache status from FE gateway and Dashboard backend"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Admin privileges required"),
        (status = 502, description = "Dashboard backend unreachable (partial status returned)")
    )
)]
pub async fn admin_cache_status(
    State(state): State<Arc<AppState>>,
    _auth: AdminOrCacheKey,
    uri: Uri,
) -> Response {
    let mut meta_keys: Vec<String> = state
        .metadata_vars_cache
        .iter()
        .map(|entry| entry.key().clone())
        .collect();
    meta_keys.sort();

    let fe_status = json!({
        "cache_type": state.cache.cache_type_name(),
        "key_prefix": state.config.cache_key_prefix,
        "default_timeout": state.config.cache_default_timeout,
        "redis_host": state.config.redis_host,
        "redis_port": state.config.redis_port,
        "metadata_vars_cache": {
            "entries_count": meta_keys.len(),
            "keys": meta_keys
        }
    });

    let query_pairs = parse_query_pairs(&uri);
    let url = format!("{}/internal/cache/status", state.config.dashboard_server_url);

    let req_res = state
        .http_client
        .get(&url)
        .query(&query_pairs)
        .header("Accept", "application/json")
        .timeout(state.config.upstream_meta_read_timeout)
        .send()
        .await;

    match req_res {
        Ok(resp) => {
            let status_code = resp.status();
            let text = resp.text().await.unwrap_or_default();
            let backend_payload: Value =
                serde_json::from_str(&text).unwrap_or_else(|_| json!({"raw": text}));

            if status_code == StatusCode::OK {
                return (
                    StatusCode::OK,
                    Json(json!({
                        "status": "success",
                        "fe_gateway": fe_status,
                        "dashboard_backend": backend_payload
                    })),
                )
                    .into_response();
            }

            (
                status_code,
                Json(json!({
                    "status": "partial",
                    "fe_gateway": fe_status,
                    "dashboard_backend": {
                        "http_status": status_code.as_u16(),
                        "response": backend_payload
                    }
                })),
            )
                .into_response()
        }
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({
                "status": "partial",
                "error": "Dashboard Server is unreachable",
                "fe_gateway": fe_status,
                "dashboard_backend": {
                    "error": "Dashboard Server is unreachable",
                    "details": e.to_string()
                }
            })),
        )
            .into_response(),
    }
}

/// POST / DELETE /API/admin/cache/clear
#[utoipa::path(
    post,
    path = "/API/admin/cache/clear",
    tag = "Admin Management",
    security(("Bearer" = []), ("CacheClearKey" = [])),
    request_body(content = Option<CacheClearRequest>, description = "Optional JSON target/include_running override"),
    params(
        ("target" = Option<String>, Query, description = "Comma-separated cache targets: all, fe, fe_redis, fe_metadata_vars, flask, s3, jobs"),
        ("include_running" = Option<bool>, Query, description = "Forwarded to Dashboard Backend when clearing async jobs")
    ),
    responses(
        (status = 200, description = "Requested caches cleared"),
        (status = 400, description = "Invalid cache target"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Admin privileges required"),
        (status = 502, description = "Dashboard backend unreachable")
    )
)]
pub async fn admin_clear_cache(
    State(state): State<Arc<AppState>>,
    _auth: AdminOrCacheKey,
    method: Method,
    uri: Uri,
    body: Bytes,
) -> Response {
    let payload: Value = serde_json::from_slice(&body).unwrap_or_else(|_| json!({}));
    let query_pairs = parse_query_pairs(&uri);

    let query_target = query_pairs
        .iter()
        .find(|(k, _)| k == "target")
        .map(|(_, v)| v.clone());

    let mut raw_tokens: Vec<String> = Vec::new();
    if let Some(qt) = query_target {
        for part in qt.split(',') {
            let t = part.trim().to_lowercase();
            if !t.is_empty() {
                raw_tokens.push(t);
            }
        }
    } else if let Some(val) = payload.get("target") {
        match val {
            Value::Array(arr) => {
                for item in arr {
                    if let Some(s) = item.as_str() {
                        let t = s.trim().to_lowercase();
                        if !t.is_empty() {
                            raw_tokens.push(t);
                        }
                    }
                }
            }
            Value::String(s) => {
                for part in s.split(',') {
                    let t = part.trim().to_lowercase();
                    if !t.is_empty() {
                        raw_tokens.push(t);
                    }
                }
            }
            _ => {}
        }
    }

    if raw_tokens.is_empty() {
        raw_tokens.push("all".to_string());
    }

    // Deduplicate preserving order
    let mut seen = HashSet::new();
    let targets: Vec<String> = raw_tokens
        .into_iter()
        .filter(|t| seen.insert(t.clone()))
        .collect();

    let valid_targets = [
        "all",
        "fe",
        "fe_redis",
        "fe_metadata_vars",
        "flask",
        "s3",
        "jobs",
    ];
    let invalid_targets: Vec<String> = targets
        .iter()
        .filter(|t| !valid_targets.contains(&t.as_str()))
        .cloned()
        .collect();

    if !invalid_targets.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "invalid_target",
                "message": format!(
                    "Invalid cache target(s): {}. Allowed: all, fe, fe_redis, fe_metadata_vars, flask, s3, jobs",
                    invalid_targets.join(", ")
                ),
                "invalid_targets": invalid_targets
            })),
        )
            .into_response();
    }

    let clear_fe_redis = targets
        .iter()
        .any(|t| matches!(t.as_str(), "all" | "fe" | "fe_redis"));
    let clear_fe_meta = targets
        .iter()
        .any(|t| matches!(t.as_str(), "all" | "fe" | "fe_metadata_vars"));

    let backend_target_param: Option<String> = if targets.iter().any(|t| t == "all") {
        Some("all".to_string())
    } else {
        let selected: Vec<&str> = targets
            .iter()
            .map(String::as_str)
            .filter(|t| matches!(*t, "flask" | "s3" | "jobs"))
            .collect();
        if selected.is_empty() {
            None
        } else {
            Some(selected.join(","))
        }
    };

    let mut fe_cleared: Vec<String> = Vec::new();
    let mut meta_cleared_count: usize = 0;
    let mut fe_error: Option<String> = None;

    if clear_fe_redis {
        state.spatial.invalidate_all_caches();
        match state.cache.clear().await {
            Ok(_) => fe_cleared.push("fe_redis".to_string()),
            Err(e) => fe_error = Some(e),
        }
    }

    if clear_fe_meta {
        meta_cleared_count = state.metadata_vars_cache.len();
        state.metadata_vars_cache.clear();
        fe_cleared.push("fe_metadata_vars".to_string());
    }

    let mut fe_result = json!({
        "called": clear_fe_redis || clear_fe_meta,
        "cleared": fe_cleared,
        "metadata_vars_entries_cleared": meta_cleared_count
    });
    if let Some(ref err) = fe_error {
        fe_result["error"] = json!(format!("Failed to clear FE Redis cache: {err}"));
    }

    let mut backend_result = json!({"called": false});
    let mut backend_error_status: Option<StatusCode> = None;

    if let Some(bt) = backend_target_param {
        backend_result["called"] = json!(true);
        let mut upstream_params = vec![("target".to_string(), bt)];

        let include_running = query_pairs
            .iter()
            .find(|(k, _)| k == "include_running")
            .map(|(_, v)| v.to_lowercase())
            .or_else(|| {
                payload.get("include_running").map(|v| match v {
                    Value::Bool(b) => b.to_string(),
                    Value::String(s) => {
                        if s.eq_ignore_ascii_case("true") {
                            "true".to_string()
                        } else {
                            "false".to_string()
                        }
                    }
                    _ => "false".to_string(),
                })
            });
        if let Some(ir) = include_running {
            upstream_params.push(("include_running".to_string(), ir));
        }

        let req_method = if method == Method::DELETE {
            reqwest::Method::DELETE
        } else {
            reqwest::Method::POST
        };
        let url = format!("{}/internal/cache/clear", state.config.dashboard_server_url);

        match state
            .http_client
            .request(req_method, &url)
            .query(&upstream_params)
            .header("Accept", "application/json")
            .timeout(state.config.upstream_meta_read_timeout)
            .send()
            .await
        {
            Ok(resp) => {
                let status = resp.status();
                let text = resp.text().await.unwrap_or_default();
                let backend_payload: Value =
                    serde_json::from_str(&text).unwrap_or_else(|_| json!({"raw": text}));
                backend_result["http_status"] = json!(status.as_u16());
                backend_result["response"] = backend_payload;
                if status.as_u16() >= 400 {
                    backend_error_status = Some(status);
                }
            }
            Err(e) => {
                backend_error_status = Some(StatusCode::BAD_GATEWAY);
                backend_result["error"] = json!("Dashboard Server is unreachable");
                backend_result["details"] = json!(e.to_string());
            }
        }
    }

    if fe_error.is_some() || backend_error_status.is_some() {
        let http_status = backend_error_status.unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let has_any_success = !fe_cleared.is_empty()
            || (backend_result.get("called").and_then(Value::as_bool) == Some(true)
                && backend_error_status.is_none());
        let error_label = if fe_error.is_some() && backend_error_status.is_none() {
            "cache_clear_failed".to_string()
        } else {
            backend_result
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("cache_clear_failed")
                .to_string()
        };

        return (
            http_status,
            Json(json!({
                "status": if has_any_success { "partial" } else { "error" },
                "error": error_label,
                "requested_targets": targets,
                "fe_gateway": fe_result,
                "dashboard_backend": backend_result
            })),
        )
            .into_response();
    }

    (
        StatusCode::OK,
        Json(json!({
            "status": "success",
            "message": "Requested caches cleared successfully.",
            "requested_targets": targets,
            "fe_gateway": fe_result,
            "dashboard_backend": backend_result
        })),
    )
        .into_response()
}
