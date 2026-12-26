use std::sync::Arc;

use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::Utc;
use jsonwebtoken::{decode, encode, errors::ErrorKind, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::crypto::constant_time_eq;
use crate::state::AppState;

/// JWT claims structure 100% wire-compatible with Flask-JWT-Extended (HS256).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JwtClaims {
    pub sub: String,
    #[serde(rename = "type")]
    pub token_type: String,
    #[serde(default)]
    pub fresh: bool,
    pub iat: i64,
    pub nbf: i64,
    pub exp: i64,
    pub jti: String,
    #[serde(default = "default_role")]
    pub role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub guest_id: Option<String>,
}

fn default_role() -> String {
    "guest".to_string()
}

pub fn create_token(
    secret: &str,
    identity: &str,
    token_type: &str,
    role: &str,
    username: Option<String>,
    guest_id: Option<String>,
    ttl_seconds: u64,
) -> Result<String, jsonwebtoken::errors::Error> {
    let now = Utc::now().timestamp();
    let claims = JwtClaims {
        sub: identity.to_string(),
        token_type: token_type.to_string(),
        fresh: false,
        iat: now,
        nbf: now,
        exp: now + ttl_seconds as i64,
        jti: Uuid::new_v4().to_string(),
        role: role.to_string(),
        username,
        guest_id,
    };

    encode(
        &Header::new(Algorithm::HS256),
        &claims,
        &EncodingKey::from_secret(secret.as_bytes()),
    )
}

#[derive(Debug)]
pub enum AuthRejection {
    Missing,
    Expired,
    Invalid,
    Forbidden,
    InvalidCacheClearKey,
}

impl IntoResponse for AuthRejection {
    fn into_response(self) -> Response {
        match self {
            AuthRejection::Missing => (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "error": "authorization_required",
                    "message": "Missing or invalid Authorization header. Provide 'Bearer <token>'"
                })),
            )
                .into_response(),
            AuthRejection::Expired => (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "error": "token_expired",
                    "message": "The token has expired. Renew it using /API/auth/refresh"
                })),
            )
                .into_response(),
            AuthRejection::Invalid => (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "error": "invalid_token",
                    "message": "Token signature is invalid or malformed."
                })),
            )
                .into_response(),
            AuthRejection::Forbidden => (
                StatusCode::FORBIDDEN,
                Json(json!({
                    "error": "forbidden",
                    "message": "Admin privileges required"
                })),
            )
                .into_response(),
            AuthRejection::InvalidCacheClearKey => (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "error": "invalid_cache_clear_key",
                    "message": "Invalid or unconfigured X-Cache-Clear-Key header."
                })),
            )
                .into_response(),
        }
    }
}

fn extract_raw_token(parts: &Parts) -> Option<String> {
    // 1. Check Authorization: Bearer <token> header
    if let Some(auth_val) = parts.headers.get(header::AUTHORIZATION) {
        if let Ok(s) = auth_val.to_str() {
            let trimmed = s.trim();
            if let Some(rest) = trimmed.strip_prefix("Bearer ").or_else(|| trimmed.strip_prefix("bearer ")) {
                let tok = rest.trim();
                if !tok.is_empty() {
                    return Some(tok.to_string());
                }
            }
        }
    }

    // 2. Check query string ?token=<token>
    if let Some(query) = parts.uri.query() {
        for (k, v) in url::form_urlencoded::parse(query.as_bytes()) {
            if k == "token" && !v.trim().is_empty() {
                return Some(v.trim().to_string());
            }
        }
    }

    None
}

pub fn decode_jwt(token: &str, secret: &str, expected_type: &str) -> Result<JwtClaims, AuthRejection> {
    let mut validation = Validation::new(Algorithm::HS256);
    validation.validate_exp = true;
    validation.validate_nbf = true;
    validation.leeway = 5;

    match decode::<JwtClaims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &validation,
    ) {
        Ok(data) => {
            if data.claims.token_type != expected_type {
                return Err(AuthRejection::Invalid);
            }
            Ok(data.claims)
        }
        Err(err) => match err.kind() {
            ErrorKind::ExpiredSignature => Err(AuthRejection::Expired),
            _ => Err(AuthRejection::Invalid),
        },
    }
}

pub fn is_admin_role(role: &str) -> bool {
    let norm = role
        .trim()
        .to_lowercase()
        .replace('-', "_")
        .replace(' ', "_");
    matches!(norm.as_str(), "admin" | "super_admin")
}

/// Extractor requiring a valid Access JWT (header or `?token=`).
#[derive(Debug, Clone)]
pub struct AuthUser(pub JwtClaims);

impl FromRequestParts<Arc<AppState>> for AuthUser {
    type Rejection = AuthRejection;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        let token = extract_raw_token(parts).ok_or(AuthRejection::Missing)?;
        let claims = decode_jwt(&token, &state.config.jwt_secret_key, "access")?;
        Ok(AuthUser(claims))
    }
}

/// Extractor requiring a valid Refresh JWT.
#[derive(Debug, Clone)]
pub struct RefreshUser(pub JwtClaims);

impl FromRequestParts<Arc<AppState>> for RefreshUser {
    type Rejection = AuthRejection;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        let token = extract_raw_token(parts).ok_or(AuthRejection::Missing)?;
        let claims = decode_jwt(&token, &state.config.jwt_secret_key, "refresh")?;
        Ok(RefreshUser(claims))
    }
}

/// Extractor requiring a valid Access JWT with `admin` or `super_admin` role.
#[derive(Debug, Clone)]
pub struct AdminUser(pub JwtClaims);

impl FromRequestParts<Arc<AppState>> for AdminUser {
    type Rejection = AuthRejection;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        let AuthUser(claims) = AuthUser::from_request_parts(parts, state).await?;
        if !is_admin_role(&claims.role) {
            return Err(AuthRejection::Forbidden);
        }
        Ok(AdminUser(claims))
    }
}

/// Least-privilege extractor for `/API/admin/cache/*` endpoints:
/// accepts either valid `X-Cache-Clear-Key` header OR Admin Access JWT.
#[derive(Debug, Clone)]
pub struct AdminOrCacheKey;

impl FromRequestParts<Arc<AppState>> for AdminOrCacheKey {
    type Rejection = AuthRejection;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        if let Some(provided_hdr) = parts.headers.get("X-Cache-Clear-Key") {
            let provided = provided_hdr.to_str().unwrap_or("").trim();
            let expected = state.config.cache_clear_api_key.trim();
            if !expected.is_empty() && constant_time_eq(provided, expected) {
                return Ok(AdminOrCacheKey);
            }
            return Err(AuthRejection::InvalidCacheClearKey);
        }

        let _admin = AdminUser::from_request_parts(parts, state).await?;
        Ok(AdminOrCacheKey)
    }
}
