use std::env;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct AppConfig {
    // Server & TLS
    pub host: String,
    pub port: u16,
    pub ssl_cert: String,
    pub ssl_key: String,
    pub log_level: String,

    // Database & Crypto
    pub user_db_path: String,
    pub db_encryption_key: String,

    // Seed Users
    pub default_admin_username: String,
    pub default_admin_password: String,
    pub default_super_admin_username: String,
    pub default_super_admin_password: String,
    pub default_user_username: String,
    pub default_user_password: String,

    // JWT
    pub jwt_secret_key: String,
    pub jwt_access_expire_admin: u64,
    pub jwt_refresh_expire_admin: u64,
    pub jwt_access_expire_guest: u64,
    pub jwt_refresh_expire_guest: u64,
    pub jwt_access_expire_user: u64,
    pub jwt_refresh_expire_user: u64,

    // Upstream Servers
    pub dashboard_server_url: String,
    pub wms_server_url: String,
    pub wms_api_key: String,
    pub cache_clear_api_key: String,

    // HTTP Pool & Timeouts
    pub http_pool_maxsize: usize,
    pub upstream_connect_timeout: Duration,
    pub upstream_data_read_timeout: Duration,
    pub upstream_meta_read_timeout: Duration,
    pub upstream_wms_read_timeout: Duration,
    pub upstream_wms_service_read_timeout: Duration,
    pub upstream_download_read_timeout: Duration,

    // Cache
    pub cache_type: String,
    pub redis_host: String,
    pub redis_port: u16,
    pub cache_key_prefix: String,
    pub cache_default_timeout: u64,
    pub data_cache_timeout: u64,
    pub data_cache_ttl_model: u64,
    pub data_cache_ttl_historical: u64,
    pub data_cache_ttl_obs: u64,
    pub data_cache_ttl_grid: u64,
    pub meta_cache_timeout: u64,
    pub health_cache_timeout: u64,
    pub nearby_stations_cache_timeout: u64,

    // Cache Key Normalization, Singleflight & Gzip
    pub model_coord_precision: usize,
    pub singleflight_enabled: bool,
    pub singleflight_wait_timeout: Duration,
    pub wms_moka_cache_enabled: bool,
    pub gzip_enabled: bool,
    pub gzip_min_size: usize,
    pub gzip_compress_level: u32,
}

fn env_str(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn env_str_raw(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

fn env_u64(key: &str, default: u64) -> u64 {
    env::var(key)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn env_f64(key: &str, default: f64) -> f64 {
    env::var(key)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn env_usize(key: &str, default: usize) -> usize {
    env::var(key)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn env_bool(key: &str, default: bool) -> bool {
    env::var(key)
        .ok()
        .map(|v| v.trim().eq_ignore_ascii_case("true"))
        .unwrap_or(default)
}

impl AppConfig {
    pub fn from_env() -> Self {
        Self {
            host: env_str("HOST", "0.0.0.0"),
            port: env_u64("PORT", 2008) as u16,
            ssl_cert: env_str_raw("SSL_CERT", "").trim().to_string(),
            ssl_key: env_str_raw("SSL_KEY", "").trim().to_string(),
            log_level: env_str("LOG_LEVEL", "INFO"),

            user_db_path: env_str("USER_DB_PATH", "users.db"),
            db_encryption_key: env_str(
                "DB_ENCRYPTION_KEY",
                "change-me-local-demo-db-encryption-key",
            ),

            default_admin_username: env_str("ADMIN_USERNAME", "admin"),
            default_admin_password: env_str("ADMIN_PASSWORD", "demo-admin-pass"),
            default_super_admin_username: env_str("SUPER_ADMIN_USERNAME", "super_admin"),
            default_super_admin_password: env_str("SUPER_ADMIN_PASSWORD", "demo-superadmin-pass"),
            default_user_username: env_str("USER_USERNAME", "user"),
            default_user_password: env_str("USER_PASSWORD", "demo-user-pass"),

            jwt_secret_key: env_str("JWT_SECRET_KEY", "change-me-local-demo-jwt-secret-key-32bytes"),
            jwt_access_expire_admin: env_u64("JWT_ACCESS_EXPIRE_ADMIN", 604800),
            jwt_refresh_expire_admin: env_u64("JWT_REFRESH_EXPIRE_ADMIN", 604800),
            jwt_access_expire_guest: env_u64("JWT_ACCESS_EXPIRE_GUEST", 10800),
            jwt_refresh_expire_guest: env_u64("JWT_REFRESH_EXPIRE_GUEST", 10800),
            jwt_access_expire_user: env_u64("JWT_ACCESS_EXPIRE_USER", 43200),
            jwt_refresh_expire_user: env_u64("JWT_REFRESH_EXPIRE_USER", 43200),

            dashboard_server_url: env_str("DASHBOARD_SERVER_URL", "http://127.0.0.1:8448")
                .trim_end_matches('/')
                .to_string(),
            wms_server_url: env_str("WMS_SERVER_URL", "http://127.0.0.1:8080")
                .trim_end_matches('/')
                .to_string(),
            wms_api_key: env_str_raw("WMS_API_KEY", "").trim().to_string(),
            cache_clear_api_key: env_str_raw("CACHE_CLEAR_API_KEY", "").trim().to_string(),

            http_pool_maxsize: env_usize("HTTP_POOL_MAXSIZE", 64),
            upstream_connect_timeout: Duration::from_secs_f64(env_f64(
                "UPSTREAM_CONNECT_TIMEOUT",
                20.0,
            )),
            upstream_data_read_timeout: Duration::from_secs_f64(env_f64(
                "UPSTREAM_DATA_READ_TIMEOUT",
                45.0,
            )),
            upstream_meta_read_timeout: Duration::from_secs_f64(env_f64(
                "UPSTREAM_META_READ_TIMEOUT",
                10.0,
            )),
            upstream_wms_read_timeout: Duration::from_secs_f64(env_f64(
                "UPSTREAM_WMS_READ_TIMEOUT",
                30.0,
            )),
            upstream_wms_service_read_timeout: Duration::from_secs_f64(env_f64(
                "UPSTREAM_WMS_SERVICE_READ_TIMEOUT",
                120.0,
            )),
            upstream_download_read_timeout: Duration::from_secs_f64(env_f64(
                "UPSTREAM_DOWNLOAD_READ_TIMEOUT",
                120.0,
            )),

            cache_type: env_str("CACHE_TYPE", "RedisCache"),
            redis_host: env_str("REDIS_HOST", "127.0.0.1"),
            redis_port: env_u64("REDIS_PORT", 6379) as u16,
            cache_key_prefix: env_str("CACHE_KEY_PREFIX", "mandala_fe_rs_"),
            cache_default_timeout: env_u64("CACHE_DEFAULT_TIMEOUT", 300),
            data_cache_timeout: env_u64("DATA_CACHE_TIMEOUT", 300),
            data_cache_ttl_model: env_u64("DATA_CACHE_TTL_MODEL", 1800),
            data_cache_ttl_historical: env_u64("DATA_CACHE_TTL_HISTORICAL", 21600),
            data_cache_ttl_obs: env_u64("DATA_CACHE_TTL_OBS", 300),
            data_cache_ttl_grid: env_u64("DATA_CACHE_TTL_GRID", 300),
            meta_cache_timeout: env_u64("META_CACHE_TIMEOUT", 600),
            health_cache_timeout: env_u64("HEALTH_CACHE_TIMEOUT", 60),
            nearby_stations_cache_timeout: env_u64("NEARBY_STATIONS_CACHE_TIMEOUT", 60),

            model_coord_precision: env_usize("MODEL_COORD_PRECISION", 2),
            singleflight_enabled: env_bool("SINGLEFLIGHT_ENABLED", true),
            singleflight_wait_timeout: Duration::from_secs_f64(env_f64(
                "SINGLEFLIGHT_WAIT_TIMEOUT",
                45.0,
            )),
            wms_moka_cache_enabled: env_bool("WMS_MOKA_CACHE_ENABLED", true),
            gzip_enabled: env_bool("GZIP_ENABLED", true),
            gzip_min_size: env_usize("GZIP_MIN_SIZE", 1024),
            gzip_compress_level: env_u64("GZIP_COMPRESS_LEVEL", 6) as u32,
        }
    }

    pub fn role_token_expires(&self, role: &str) -> (u64, u64) {
        let norm = role
            .trim()
            .to_lowercase()
            .replace('_', " ")
            .replace('-', " ");
        match norm.as_str() {
            "admin" | "super admin" | "forecaster" => {
                (self.jwt_access_expire_admin, self.jwt_refresh_expire_admin)
            }
            "guest" => (self.jwt_access_expire_guest, self.jwt_refresh_expire_guest),
            _ => (self.jwt_access_expire_user, self.jwt_refresh_expire_user),
        }
    }

    pub fn protected_root_users(&self) -> Vec<String> {
        vec![
            self.default_admin_username.clone(),
            self.default_super_admin_username.clone(),
            "admin".to_string(),
            "super_admin".to_string(),
        ]
    }
}
