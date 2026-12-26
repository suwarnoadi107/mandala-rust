pub mod export;
pub mod metadata;
pub mod model_grid;
pub mod nearby;
pub mod obs;
pub mod spatial;
pub mod types;

use std::sync::Arc;

use crate::config::AppConfig;
use crate::error::ApiError;
use crate::zarr::reader::S3ZarrStore;
use types::{ExtractedDataset, QueryParams};

pub async fn get_data(
    store: &Arc<S3ZarrStore>,
    cfg: &AppConfig,
    params: &QueryParams,
) -> Result<ExtractedDataset, ApiError> {
    let dt = params.datatype.trim().to_lowercase();
    match dt.as_str() {
        "model" | "grid" => {
            let ds = model_grid::fetch_model_or_grid(store, cfg, params).await?;
            Ok(ExtractedDataset::Grid(ds))
        }
        "obs" => {
            let ds = obs::fetch_obs(store, cfg, params).await?;
            Ok(ExtractedDataset::Obs(ds))
        }
        "weather_radar" => Err(ApiError::bad_request(
            "Datatype 'weather_radar' from local drive is not supported or disabled.",
        )),
        other => Err(ApiError::not_found(format!(
            "Unsupported or invalid datatype: '{other}'"
        ))),
    }
}
