use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(tag = "type", content = "coordinates")]
pub enum GeoJsonGeometry {
    Point([f64; 2]),
    LineString(Vec<[f64; 2]>),
    Polygon(Vec<Vec<[f64; 2]>>),
}

impl GeoJsonGeometry {
    pub fn kind_str(&self) -> &'static str {
        match self {
            GeoJsonGeometry::Point(_) => "Point",
            GeoJsonGeometry::LineString(_) => "LineString",
            GeoJsonGeometry::Polygon(_) => "Polygon",
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Default, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum OutputMode {
    #[serde(alias = "per_grid", alias = "actual")]
    Raw,
    Aggregate,
    #[default]
    Both,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum AggregationKind {
    Mean,
    Std,
    Min,
    Max,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct TimeseriesRequest {
    pub layer: String,
    #[serde(default)]
    pub reference_time: Option<String>,
    #[serde(default)]
    pub start_time: Option<String>,
    #[serde(default)]
    pub horizon_hours: Option<usize>,
    pub geometry: GeoJsonGeometry,
    #[serde(default)]
    pub output_mode: OutputMode,
    #[serde(default)]
    pub aggregations: Option<Vec<AggregationKind>>,
    #[serde(default)]
    pub max_cells: Option<usize>,
    #[serde(default)]
    pub min_k: Option<u32>,
    /// Optional per-vertex ISO-8601 timestamps for `LineString` trajectory queries.
    /// Length must match `geometry.coordinates.len()`.
    #[serde(default, alias = "times")]
    pub point_times: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct TimeseriesResponse {
    pub meta: ResponseMeta,
    pub times: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub aggregate: Option<AggregateOutput>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cells: Option<Vec<CellOutput>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trajectory: Option<Vec<TrajectoryPointOutput>>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct TrajectoryPointOutput {
    pub index: usize,
    pub cell_id: String,
    pub input_lat: f64,
    pub input_lon: f64,
    pub lat: f64,
    pub lon: f64,
    pub distance_km: f64,
    pub requested_time: String,
    pub time: String,
    pub value: Option<f64>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ResponseMeta {
    pub layer: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference_time: Option<String>,
    pub geometry_type: String,
    pub grid_level_k: u32,
    pub grid_step_deg: f64,
    pub sampled_cells: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_distance_km: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub distance_range_km: Option<[f64; 2]>,
    pub cache_hit_ratio: f64,
    pub completeness: f64,
    pub elapsed_ms: u64,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Default, ToSchema)]
pub struct AggregateOutput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mean: Option<Vec<Option<f64>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub std: Option<Vec<Option<f64>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<Vec<Option<f64>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<Vec<Option<f64>>>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct CellOutput {
    pub cell_id: String,
    pub lat: f64,
    pub lon: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub distance_km: Option<f64>,
    pub values: Vec<Option<f64>>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct LayerSummary {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_reference_time: Option<String>,
    pub time_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_time: Option<String>,
    pub configured_min_k: u32,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SpatialHealthResponse {
    pub status: String,
    pub wms_base_url: String,
    pub layers_loaded: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_capabilities_sync: Option<String>,
    pub cache_entries: u64,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SpatialStatsResponse {
    pub cache_entries: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub cache_hit_ratio: f64,
    pub tile_cache_entries: u64,
    pub tile_cache_hits: u64,
    pub tile_cache_misses: u64,
    pub upstream_requests: u64,
    pub upstream_errors: u64,
    pub tracked_popular_cells: usize,
    pub layers_loaded: usize,
}
