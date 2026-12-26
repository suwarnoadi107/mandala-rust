use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Path, Query, RawQuery, State};
use axum::http::{header, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::auth::AuthUser;
use crate::spatial::models::{
    LayerSummary, SpatialHealthResponse, SpatialStatsResponse, TimeseriesRequest,
    TimeseriesResponse,
};
use crate::spatial::ServiceError;
use crate::state::AppState;

#[derive(Debug, Deserialize)]
pub struct LayersQuery {
    pub q: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct XyzTileQuery {
    pub time: Option<String>,
    pub reference_time: Option<String>,
    pub styles: Option<String>,
    pub tile_size: Option<u32>,
}

#[derive(Debug, Deserialize)]
pub struct WmsMapQuery {
    #[serde(alias = "layers")]
    pub layer: String,
    pub bbox: String,
    #[serde(default = "default_crs")]
    pub crs: String,
    #[serde(default = "default_dim")]
    pub width: u32,
    #[serde(default = "default_dim")]
    pub height: u32,
    pub time: Option<String>,
    pub reference_time: Option<String>,
    pub styles: Option<String>,
    #[serde(default = "default_true")]
    pub transparent: bool,
}

#[derive(Debug, Deserialize)]
pub struct WmsLegendQuery {
    pub layer: String,
    pub style: Option<String>,
    pub width: Option<u32>,
    pub height: Option<u32>,
}

fn default_crs() -> String {
    "EPSG:3857".to_string()
}

fn default_dim() -> u32 {
    512
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Serialize)]
struct SpatialErrorBody {
    error: String,
}

pub struct SpatialApiError(ServiceError);

impl From<ServiceError> for SpatialApiError {
    fn from(value: ServiceError) -> Self {
        Self(value)
    }
}

impl IntoResponse for SpatialApiError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            ServiceError::LayerNotFound(_) => StatusCode::NOT_FOUND,
            ServiceError::NoValidTimes(_) => StatusCode::UNPROCESSABLE_ENTITY,
            ServiceError::InvalidStartTime(_)
            | ServiceError::Spatial(_)
            | ServiceError::BadRequest(_) => StatusCode::BAD_REQUEST,
            ServiceError::Upstream(_) => StatusCode::BAD_GATEWAY,
        };
        (
            status,
            Json(SpatialErrorBody {
                error: self.0.to_string(),
            }),
        )
            .into_response()
    }
}

/// GET /API/TCFPS/spatial/health (alias: /v1/health)
#[utoipa::path(
    get,
    path = "/API/TCFPS/spatial/health",
    tag = "TCFPS Spatial & Tiles (Moka Cache)",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "Spatial middleware health & capabilities sync status", body = SpatialHealthResponse),
        (status = 401, description = "Unauthorized")
    )
)]
pub async fn spatial_health_handler(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
) -> Json<SpatialHealthResponse> {
    Json(state.spatial.health().await)
}

/// GET /API/TCFPS/spatial/stats (alias: /v1/stats)
#[utoipa::path(
    get,
    path = "/API/TCFPS/spatial/stats",
    tag = "TCFPS Spatial & Tiles (Moka Cache)",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "Moka in-memory cache stats, hit ratio, and tracked popular cells", body = SpatialStatsResponse),
        (status = 401, description = "Unauthorized")
    )
)]
pub async fn spatial_stats_handler(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
) -> Json<SpatialStatsResponse> {
    Json(state.spatial.stats().await)
}

/// GET /API/TCFPS/layers (alias: /v1/layers)
#[utoipa::path(
    get,
    path = "/API/TCFPS/layers",
    tag = "TCFPS Spatial & Tiles (Moka Cache)",
    security(("Bearer" = [])),
    params(("q" = Option<String>, Query, description = "Optional case-insensitive layer name filter (e.g. CAWO)")),
    responses(
        (status = 200, description = "Discovered WMS layers with valid reference_time and time steps", body = Vec<LayerSummary>),
        (status = 401, description = "Unauthorized")
    )
)]
pub async fn spatial_layers_handler(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    Query(params): Query<LayersQuery>,
) -> Json<Vec<LayerSummary>> {
    Json(state.spatial.list_layers(params.q.as_deref()).await)
}

/// POST /API/TCFPS/wms/timeseries (alias: /v1/wms/timeseries)
#[utoipa::path(
    post,
    path = "/API/TCFPS/wms/timeseries",
    tag = "TCFPS Spatial & Tiles (Moka Cache)",
    security(("Bearer" = [])),
    request_body = TimeseriesRequest,
    responses(
        (status = 200, description = "Point, LineString (or 4D Trajectory), or Polygon time-series result", body = TimeseriesResponse),
        (status = 400, description = "Invalid geometry or start_time"),
        (status = 401, description = "Unauthorized"),
        (status = 404, description = "Layer not found"),
        (status = 502, description = "Upstream WMS error")
    )
)]
pub async fn spatial_timeseries_handler(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    Json(payload): Json<TimeseriesRequest>,
) -> Result<Json<TimeseriesResponse>, SpatialApiError> {
    let resp = state.spatial.query_timeseries(payload).await?;
    Ok(Json(resp))
}

/// GET /API/TCFPS/tiles/{layer}/{z}/{x}/{y} (alias: /v1/tiles/{layer}/{z}/{x}/{y})
#[utoipa::path(
    get,
    path = "/API/TCFPS/tiles/{layer}/{z}/{x}/{y}",
    tag = "TCFPS Spatial & Tiles (Moka Cache)",
    security(("Bearer" = [])),
    params(
        ("layer" = String, Path, description = "WMS layer name"),
        ("z" = u32, Path, description = "Zoom level (0-20)"),
        ("x" = u32, Path, description = "Tile X coordinate"),
        ("y" = String, Path, description = "Tile Y coordinate (optional .png suffix)"),
        ("time" = Option<String>, Query, description = "Forecast ISO-8601 timestamp"),
        ("reference_time" = Option<String>, Query, description = "Model run reference_time"),
        ("styles" = Option<String>, Query, description = "WMS style"),
        ("tile_size" = Option<u32>, Query, description = "Tile pixel size (64-1024, default 256)"),
        ("token" = Option<String>, Query, description = "Optional JWT token for browser Leaflet/MapLibre")
    ),
    responses(
        (status = 200, description = "Cached XYZ PNG tile (EPSG:3857)"),
        (status = 400, description = "Invalid tile coordinates"),
        (status = 401, description = "Unauthorized"),
        (status = 404, description = "Layer not found")
    )
)]
pub async fn spatial_xyz_tile_handler(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    Path((layer, z, x, y_raw)): Path<(String, u32, u32, String)>,
    Query(q): Query<XyzTileQuery>,
) -> Result<Response, SpatialApiError> {
    let y_clean = y_raw.strip_suffix(".png").unwrap_or(&y_raw);
    let y: u32 = y_clean.parse().map_err(|_| {
        SpatialApiError(ServiceError::BadRequest(format!(
            "Invalid tile y coordinate '{y_raw}'"
        )))
    })?;

    let (png, hit) = state
        .spatial
        .get_xyz_tile(
            &layer,
            z,
            x,
            y,
            q.time.as_deref(),
            q.reference_time.as_deref(),
            q.styles.as_deref(),
            q.tile_size.unwrap_or(256),
        )
        .await?;

    Ok(png_response(png, hit))
}

/// GET /API/TCFPS/wms/map (alias: /v1/wms/map)
#[utoipa::path(
    get,
    path = "/API/TCFPS/wms/map",
    tag = "TCFPS Spatial & Tiles (Moka Cache)",
    security(("Bearer" = [])),
    params(
        ("layer" = String, Query, description = "WMS layer name (alias: layers)"),
        ("bbox" = String, Query, description = "Bounding box minx,miny,maxx,maxy"),
        ("crs" = Option<String>, Query, description = "CRS: EPSG:3857, EPSG:4326, or CRS:84"),
        ("width" = Option<u32>, Query, description = "Width in pixels (default 512)"),
        ("height" = Option<u32>, Query, description = "Height in pixels (default 512)"),
        ("time" = Option<String>, Query, description = "Forecast ISO-8601 timestamp"),
        ("reference_time" = Option<String>, Query, description = "Model run reference_time"),
        ("styles" = Option<String>, Query, description = "WMS style"),
        ("transparent" = Option<bool>, Query, description = "Transparent PNG (default true)"),
        ("token" = Option<String>, Query, description = "Optional JWT token for browser clients")
    ),
    responses(
        (status = 200, description = "Cached WMS GetMap PNG"),
        (status = 400, description = "Invalid CRS or BBOX"),
        (status = 401, description = "Unauthorized"),
        (status = 404, description = "Layer not found")
    )
)]
pub async fn spatial_wms_map_handler(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    Query(q): Query<WmsMapQuery>,
) -> Result<Response, SpatialApiError> {
    let (png, hit) = state
        .spatial
        .get_wms_map(
            &q.layer,
            &q.crs,
            &q.bbox,
            q.width,
            q.height,
            q.time.as_deref(),
            q.reference_time.as_deref(),
            q.styles.as_deref(),
            q.transparent,
        )
        .await?;

    Ok(png_response(png, hit))
}

/// GET /API/TCFPS/wms/legend (alias: /v1/wms/legend)
#[utoipa::path(
    get,
    path = "/API/TCFPS/wms/legend",
    tag = "TCFPS Spatial & Tiles (Moka Cache)",
    security(("Bearer" = [])),
    params(
        ("layer" = String, Query, description = "WMS layer name"),
        ("style" = Option<String>, Query, description = "Optional style"),
        ("width" = Option<u32>, Query, description = "Legend width"),
        ("height" = Option<u32>, Query, description = "Legend height"),
        ("token" = Option<String>, Query, description = "Optional JWT token for browser clients")
    ),
    responses(
        (status = 200, description = "Cached WMS GetLegendGraphic PNG"),
        (status = 401, description = "Unauthorized"),
        (status = 404, description = "Layer not found")
    )
)]
pub async fn spatial_wms_legend_handler(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    Query(q): Query<WmsLegendQuery>,
) -> Result<Response, SpatialApiError> {
    let (png, hit) = state
        .spatial
        .get_wms_legend(&q.layer, q.style.as_deref(), q.width, q.height)
        .await?;

    Ok(png_response(png, hit))
}

/// GET /API/TCFPS/wms/cached (alias: /v1/wms) — Moka-cached 1:1 OGC WMS proxy
#[utoipa::path(
    get,
    path = "/API/TCFPS/wms/cached",
    tag = "TCFPS Spatial & Tiles (Moka Cache)",
    security(("Bearer" = [])),
    responses(
        (status = 200, description = "Moka-cached OGC WMS response"),
        (status = 401, description = "Unauthorized"),
        (status = 502, description = "Upstream WMS error")
    )
)]
pub async fn spatial_raw_wms_proxy_handler(
    State(state): State<Arc<AppState>>,
    _auth: AuthUser,
    RawQuery(raw_query): RawQuery,
) -> Result<Response, SpatialApiError> {
    let query = raw_query.unwrap_or_default();
    let (raw, cache_state) = state.spatial.proxy_raw_wms(&query).await?;

    let status = StatusCode::from_u16(raw.status).unwrap_or(StatusCode::BAD_GATEWAY);
    let ct = HeaderValue::from_str(&raw.content_type)
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    let x_cache = HeaderName::from_static("x-cache");

    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, ct)
        .header(x_cache, HeaderValue::from_static(cache_state));

    if status == StatusCode::OK && cache_state != "BYPASS" {
        builder = builder.header(header::CACHE_CONTROL, "public, max-age=300");
    }

    Ok(builder
        .body(Body::from(raw.body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()))
}

fn png_response(png: Bytes, hit: bool) -> Response {
    let x_cache = HeaderName::from_static("x-cache");
    let cache_val = if hit { "HIT" } else { "MISS" };
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "image/png"),
            (header::CACHE_CONTROL, "public, max-age=3600"),
            (x_cache, cache_val),
        ],
        png,
    )
        .into_response()
}
