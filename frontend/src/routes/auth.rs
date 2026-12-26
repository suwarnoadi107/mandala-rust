use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use utoipa::ToSchema;

use crate::auth::{create_token, RefreshUser};
use crate::crypto::verify_password_hash;
use crate::db;
use crate::state::AppState;

#[derive(Debug, Deserialize, ToSchema)]
pub struct UserLoginRequest {
    pub username: String,
    pub password: String,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct GuestLoginRequest {
    pub client_id: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct AuthTokenResponse {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    pub role: String,
    pub access_token: String,
    pub refresh_token: String,
    pub access_expires_in: u64,
    pub refresh_expires_in: u64,
    pub token_type: String,
}

/// POST /API/auth/user-login
#[utoipa::path(
    post,
    path = "/API/auth/user-login",
    tag = "Authentication",
    request_body = UserLoginRequest,
    responses(
        (status = 200, description = "User login successful", body = AuthTokenResponse),
        (status = 400, description = "Missing username or password"),
        (status = 401, description = "Invalid username or password"),
        (status = 403, description = "Account is disabled")
    )
)]
pub async fn user_login(State(state): State<Arc<AppState>>, body: Bytes) -> Response {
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

    if username.is_empty() || password.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "Missing username or password"})),
        )
            .into_response();
    }

    let pool = state.db_pool.clone();
    let enc_key = state.config.db_encryption_key.clone();
    let lookup_user = username.clone();
    let lookup_pwd = password.clone();

    // Run SQLite lookup + scrypt password verification on blocking pool so async runtime stays snappy
    let auth_result = tokio::task::spawn_blocking(move || {
        let rec = match db::find_user_for_login(&pool, &lookup_user, &enc_key) {
            Ok(Some(r)) => r,
            Ok(None) => return Err((StatusCode::UNAUTHORIZED, "Invalid username or password")),
            Err(_) => return Err((StatusCode::INTERNAL_SERVER_ERROR, "Database error")),
        };
        if !verify_password_hash(&rec.password_hash, &lookup_pwd) {
            return Err((StatusCode::UNAUTHORIZED, "Invalid username or password"));
        }
        if !rec.is_active {
            return Err((StatusCode::FORBIDDEN, "Account is disabled"));
        }
        Ok(rec.role)
    })
    .await;

    let role = match auth_result {
        Ok(Ok(role)) => role,
        Ok(Err((code, msg))) => return (code, Json(json!({"error": msg}))).into_response(),
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "Internal authentication error"})),
            )
                .into_response()
        }
    };

    let (access_exp, refresh_exp) = state.config.role_token_expires(&role);
    let identity = format!("user_{username}");

    let access_token = match create_token(
        &state.config.jwt_secret_key,
        &identity,
        "access",
        &role,
        Some(username.clone()),
        None,
        access_exp,
    ) {
        Ok(t) => t,
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "Token generation failed"})),
            )
                .into_response()
        }
    };

    let refresh_token = match create_token(
        &state.config.jwt_secret_key,
        &identity,
        "refresh",
        &role,
        Some(username.clone()),
        None,
        refresh_exp,
    ) {
        Ok(t) => t,
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "Token generation failed"})),
            )
                .into_response()
        }
    };

    (
        StatusCode::OK,
        Json(AuthTokenResponse {
            status: "success".to_string(),
            username: Some(username),
            role,
            access_token,
            refresh_token,
            access_expires_in: access_exp,
            refresh_expires_in: refresh_exp,
            token_type: "Bearer".to_string(),
        }),
    )
        .into_response()
}

/// POST /API/auth/guest-login
#[utoipa::path(
    post,
    path = "/API/auth/guest-login",
    tag = "Authentication",
    request_body(content = Option<GuestLoginRequest>, description = "Optional client_id"),
    responses(
        (status = 200, description = "Guest token generated", body = AuthTokenResponse)
    )
)]
pub async fn guest_login(State(state): State<Arc<AppState>>, body: Bytes) -> Response {
    let payload: Value = serde_json::from_slice(&body).unwrap_or_else(|_| json!({}));
    let guest_id = payload
        .get("client_id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| {
            let mut buf = [0u8; 4];
            rand::rngs::OsRng.fill_bytes(&mut buf);
            format!("guest_{}", hex::encode(buf))
        });

    let role = "guest";
    let (access_exp, refresh_exp) = state.config.role_token_expires(role);

    let access_token = match create_token(
        &state.config.jwt_secret_key,
        &guest_id,
        "access",
        role,
        None,
        Some(guest_id.clone()),
        access_exp,
    ) {
        Ok(t) => t,
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "Token generation failed"})),
            )
                .into_response()
        }
    };

    let refresh_token = match create_token(
        &state.config.jwt_secret_key,
        &guest_id,
        "refresh",
        role,
        None,
        Some(guest_id.clone()),
        refresh_exp,
    ) {
        Ok(t) => t,
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "Token generation failed"})),
            )
                .into_response()
        }
    };

    (
        StatusCode::OK,
        Json(AuthTokenResponse {
            status: "success".to_string(),
            username: None,
            role: role.to_string(),
            access_token,
            refresh_token,
            access_expires_in: access_exp,
            refresh_expires_in: refresh_exp,
            token_type: "Bearer".to_string(),
        }),
    )
        .into_response()
}

/// POST /API/auth/refresh
#[utoipa::path(
    post,
    path = "/API/auth/refresh",
    tag = "Authentication",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "Tokens refreshed successfully", body = AuthTokenResponse),
        (status = 401, description = "Missing, invalid, or expired refresh token")
    )
)]
pub async fn refresh_token(
    State(state): State<Arc<AppState>>,
    RefreshUser(claims): RefreshUser,
) -> Response {
    let role = claims.role.clone();
    let (username, guest_id) = if role == "guest" {
        (None, claims.guest_id.clone())
    } else {
        (claims.username.clone(), None)
    };

    let (access_exp, refresh_exp) = state.config.role_token_expires(&role);

    let new_access = match create_token(
        &state.config.jwt_secret_key,
        &claims.sub,
        "access",
        &role,
        username.clone(),
        guest_id.clone(),
        access_exp,
    ) {
        Ok(t) => t,
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "Token generation failed"})),
            )
                .into_response()
        }
    };

    let new_refresh = match create_token(
        &state.config.jwt_secret_key,
        &claims.sub,
        "refresh",
        &role,
        username,
        guest_id,
        refresh_exp,
    ) {
        Ok(t) => t,
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "Token generation failed"})),
            )
                .into_response()
        }
    };

    (
        StatusCode::OK,
        Json(AuthTokenResponse {
            status: "success".to_string(),
            username: None,
            role,
            access_token: new_access,
            refresh_token: new_refresh,
            access_expires_in: access_exp,
            refresh_expires_in: refresh_exp,
            token_type: "Bearer".to_string(),
        }),
    )
        .into_response()
}
