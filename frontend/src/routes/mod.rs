pub mod admin;
pub mod auth;
pub mod data;
pub mod helpers;
pub mod metadata_health;
pub mod tcfps_lightning;
pub mod tcfps_spatial;
pub mod tcfps_wms;

use std::sync::Arc;

use axum::middleware;
use axum::routing::{delete, get, post};
use axum::Router;
use tower_http::cors::{AllowHeaders, AllowMethods, AllowOrigin, CorsLayer};
use utoipa::openapi::security::{ApiKey, ApiKeyValue, HttpAuthScheme, HttpBuilder, SecurityScheme};
use utoipa::{Modify, OpenApi};
use utoipa_swagger_ui::SwaggerUi;

use crate::middleware::observability_and_gzip_middleware;
use crate::state::AppState;

struct SecurityAddon;

impl Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        if let Some(components) = openapi.components.as_mut() {
            components.add_security_scheme(
                "Bearer",
                SecurityScheme::Http(
                    HttpBuilder::new()
                        .scheme(HttpAuthScheme::Bearer)
                        .bearer_format("JWT")
                        .description(Some("Enter JWT token (with Bearer prefix)"))
                        .build(),
                ),
            );
            components.add_security_scheme(
                "CacheClearKey",
                SecurityScheme::ApiKey(ApiKey::Header(ApiKeyValue::with_description(
                    "X-Cache-Clear-Key",
                    "Least-privilege static key for /API/admin/cache/* endpoints only",
                ))),
            );
        }
    }
}

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Mandala MMS Web Dashboard API (Rust Gateway)",
        version = "1.0.0",
        description = "MMS Web Dashboard API Gateway built with Rust (Axum + Tokio + Rustls) — 100% compatible with mandala_lta_fe JWT & AES-256-CBC SQLite users.db"
    ),
    modifiers(&SecurityAddon),
    paths(
        auth::user_login,
        auth::guest_login,
        auth::refresh_token,
        admin::admin_create_user,
        admin::admin_list_users,
        admin::admin_delete_user,
        admin::admin_cache_status,
        admin::admin_clear_cache,
        data::api_data,
        data::api_job_status,
        data::api_job_result,
        data::api_download,
        metadata_health::api_metadata1,
        metadata_health::api_metadata2,
        metadata_health::api_nearby_stations,
        metadata_health::api_health_default,
        metadata_health::api_health_subpath,
        tcfps_wms::api_wms_layers_metadata,
        tcfps_wms::api_wms_service,
        tcfps_wms::api_wms_archive,
        tcfps_wms::api_wms_cache_stats,
        tcfps_wms::api_wms_cache_clear,
        tcfps_wms::api_wms_health,
        tcfps_lightning::api_lightning,
        tcfps_lightning::api_lightning_stream,
        tcfps_spatial::spatial_health_handler,
        tcfps_spatial::spatial_stats_handler,
        tcfps_spatial::spatial_layers_handler,
        tcfps_spatial::spatial_timeseries_handler,
        tcfps_spatial::spatial_xyz_tile_handler,
        tcfps_spatial::spatial_wms_map_handler,
        tcfps_spatial::spatial_wms_legend_handler,
        tcfps_spatial::spatial_raw_wms_proxy_handler
    ),
    components(schemas(
        auth::UserLoginRequest,
        auth::GuestLoginRequest,
        auth::AuthTokenResponse,
        admin::CreateUserRequest,
        admin::CacheClearRequest,
        crate::db::UserInfo,
        metadata_health::NearbyStationBounds,
        metadata_health::NearbyStationItem,
        metadata_health::NearbyStationsQuery,
        metadata_health::NearbyStationsResponse,
        crate::spatial::models::GeoJsonGeometry,
        crate::spatial::models::OutputMode,
        crate::spatial::models::AggregationKind,
        crate::spatial::models::TimeseriesRequest,
        crate::spatial::models::TimeseriesResponse,
        crate::spatial::models::TrajectoryPointOutput,
        crate::spatial::models::ResponseMeta,
        crate::spatial::models::AggregateOutput,
        crate::spatial::models::CellOutput,
        crate::spatial::models::LayerSummary,
        crate::spatial::models::SpatialHealthResponse,
        crate::spatial::models::SpatialStatsResponse
    ))
)]
pub struct ApiDoc;

pub fn build_router(state: Arc<AppState>) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::mirror_request())
        .allow_methods(AllowMethods::mirror_request())
        .allow_headers(AllowHeaders::mirror_request())
        .allow_credentials(true);

    Router::new()
        // --- Authentication ---
        .route("/API/auth/user-login", post(auth::user_login))
        .route("/API/auth/guest-login", post(auth::guest_login))
        .route("/API/auth/refresh", post(auth::refresh_token))
        // --- Admin User Management ---
        .route(
            "/API/admin/users",
            post(admin::admin_create_user).get(admin::admin_list_users),
        )
        .route(
            "/API/admin/users/{username}",
            delete(admin::admin_delete_user),
        )
        // --- Admin Cache Management ---
        .route("/API/admin/cache/status", get(admin::admin_cache_status))
        .route(
            "/API/admin/cache/clear",
            post(admin::admin_clear_cache).delete(admin::admin_clear_cache),
        )
        // --- Data, Background Jobs & Download ---
        .route("/API/data", get(data::api_data))
        .route("/API/data/jobs/{job_id}", get(data::api_job_status))
        .route("/internal/data/jobs/{job_id}", get(data::api_job_status))
        .route(
            "/API/data/jobs/{job_id}/result",
            get(data::api_job_result),
        )
        .route(
            "/internal/data/jobs/{job_id}/result",
            get(data::api_job_result),
        )
        .route("/API/download", get(data::api_download))
        // --- Metadata & Health Monitoring ---
        .route("/API/metadata1", get(metadata_health::api_metadata1))
        .route("/API/metadata2", get(metadata_health::api_metadata2))
        .route(
            "/API/nearby-stations",
            get(metadata_health::api_nearby_stations),
        )
        .route("/API/health", get(metadata_health::api_health_default))
        .route(
            "/API/health/{*subpath}",
            get(metadata_health::api_health_subpath),
        )
        // --- TCFPS WMS Gateway ---
        .route(
            "/API/TCFPS/metadata/wms/layers",
            get(tcfps_wms::api_wms_layers_metadata),
        )
        .route("/API/TCFPS/wms", get(tcfps_wms::api_wms_service))
        .route("/API/TCFPS/wms/archive", get(tcfps_wms::api_wms_archive))
        .route(
            "/API/TCFPS/wms/cache/stats",
            get(tcfps_wms::api_wms_cache_stats),
        )
        .route(
            "/API/TCFPS/wms/cache/clear",
            post(tcfps_wms::api_wms_cache_clear),
        )
        .route("/API/TCFPS/wms/health", get(tcfps_wms::api_wms_health))
        // --- TCFPS Lightning Gateway ---
        .route("/API/TCFPS/lightning", get(tcfps_lightning::api_lightning))
        .route(
            "/API/TCFPS/lightning/stream",
            get(tcfps_lightning::api_lightning_stream),
        )
        .route(
            "/API/TCFPS/lightning/streams",
            get(tcfps_lightning::api_lightning_stream),
        )
        // --- TCFPS Spatial & Tiles Middleware (from mandala_rust, JWT protected) ---
        .route(
            "/API/TCFPS/spatial/health",
            get(tcfps_spatial::spatial_health_handler),
        )
        .route(
            "/API/TCFPS/spatial/stats",
            get(tcfps_spatial::spatial_stats_handler),
        )
        .route(
            "/API/TCFPS/layers",
            get(tcfps_spatial::spatial_layers_handler),
        )
        .route(
            "/API/TCFPS/wms/timeseries",
            post(tcfps_spatial::spatial_timeseries_handler),
        )
        .route(
            "/API/TCFPS/tiles/{layer}/{z}/{x}/{y}",
            get(tcfps_spatial::spatial_xyz_tile_handler),
        )
        .route(
            "/API/TCFPS/wms/map",
            get(tcfps_spatial::spatial_wms_map_handler),
        )
        .route(
            "/API/TCFPS/wms/legend",
            get(tcfps_spatial::spatial_wms_legend_handler),
        )
        .route(
            "/API/TCFPS/wms/cached",
            get(tcfps_spatial::spatial_raw_wms_proxy_handler),
        )
        // --- Backward-compatible /v1/* aliases (JWT protected) ---
        .route("/v1/health", get(tcfps_spatial::spatial_health_handler))
        .route("/v1/stats", get(tcfps_spatial::spatial_stats_handler))
        .route("/v1/layers", get(tcfps_spatial::spatial_layers_handler))
        .route(
            "/v1/wms/timeseries",
            post(tcfps_spatial::spatial_timeseries_handler),
        )
        .route(
            "/v1/tiles/{layer}/{z}/{x}/{y}",
            get(tcfps_spatial::spatial_xyz_tile_handler),
        )
        .route("/v1/wms/map", get(tcfps_spatial::spatial_wms_map_handler))
        .route(
            "/v1/wms/legend",
            get(tcfps_spatial::spatial_wms_legend_handler),
        )
        .route(
            "/v1/wms",
            get(tcfps_spatial::spatial_raw_wms_proxy_handler),
        )
        // --- Swagger UI & OpenAPI JSON ---
        .merge(SwaggerUi::new("/apidocs").url("/apispec_1.json", ApiDoc::openapi()))
        // --- Middleware (observability + post-cache gzip + CORS) ---
        .layer(middleware::from_fn_with_state(
            state.clone(),
            observability_and_gzip_middleware,
        ))
        .layer(cors)
        .with_state(state)
}
