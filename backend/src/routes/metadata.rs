use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use chrono::Utc;
use serde::Deserialize;
use serde_json::json;

use crate::cache::redis_cache::build_cache_key;
use crate::engine::nearby::{
    build_station_catalog, query_nearby_from_catalog, query_nearby_historical, NearbyQueryParams,
    StationCatalogSnapshot,
};
use crate::engine::types::parse_timestamp_ns;
use crate::error::{render_error_response, ApiError};
use crate::state::AppState;

const NEARBY_CATALOG_CACHE_KEY: &str = "nearby_catalog:v1";

#[derive(Debug, Deserialize)]
pub struct Metadata1Query {
    pub datatype: Option<String>,
    pub dataname: Option<String>,
    pub bmkgid: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Metadata2Query {
    pub datatype: Option<String>,
    pub dataname: Option<String>,
}

#[utoipa::path(
    get,
    path = "/internal/metadata1",
    tag = "Data",
    responses((status = 200, description = "Metadata successfully retrieved"))
)]
pub async fn internal_api_metadata1(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<Metadata1Query>,
) -> Response {
    let datatype = q.datatype.unwrap_or_default().trim().to_lowercase();
    let dataname = q.dataname.unwrap_or_default().trim().to_string();
    let bmkgid = q
        .bmkgid
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    if datatype == "weather_radar" {
        return render_error_response(
            &headers,
            StatusCode::BAD_REQUEST,
            "Bad Request",
            Some("Datatype 'weather_radar' from local drive is not supported or disabled."),
            None,
            state.config.debug,
        );
    }

    let use_cache = !state.config.disable_metadata_cache;
    let cache_key = if use_cache {
        let mut map = BTreeMap::new();
        map.insert("datatype".to_string(), Some(datatype.clone()));
        map.insert("dataname".to_string(), Some(dataname.clone()));
        map.insert("bmkgid".to_string(), bmkgid.clone());
        Some(build_cache_key("meta1", &map, -1))
    } else {
        None
    };

    if use_cache {
        if let Some(ref ck) = cache_key {
            if let Some(cached) = state.redis_cache.get_json(ck).await {
                let mut resp = (StatusCode::OK, Json(cached)).into_response();
                resp.headers_mut()
                    .insert("X-Cache", HeaderValue::from_static("HIT"));
                return resp;
            }
        }
    }

    match crate::engine::metadata::get_metadata1(
        &state.s3_store,
        &state.config,
        &datatype,
        &dataname,
        bmkgid.as_deref(),
    )
    .await
    {
        Ok(Some(res)) => {
            if use_cache {
                if let Some(ref ck) = cache_key {
                    state
                        .redis_cache
                        .set_json(ck, &res, state.config.metadata_cache_ttl)
                        .await;
                }
            }
            let mut resp = (StatusCode::OK, Json(res)).into_response();
            resp.headers_mut().insert(
                "X-Cache",
                HeaderValue::from_static(if use_cache { "MISS" } else { "BYPASS" }),
            );
            resp
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({
                "error": "metadata_not_found",
                "message": format!("Metadata tidak ditemukan untuk datatype='{datatype}', dataname='{dataname}'.")
            })),
        )
            .into_response(),
        Err(ApiError::NotFound(m)) => render_error_response(
            &headers,
            StatusCode::NOT_FOUND,
            "Data Not Found",
            Some(&m),
            None,
            state.config.debug,
        ),
        Err(e) => render_error_response(
            &headers,
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal Server Error",
            Some(&e.to_string()),
            None,
            state.config.debug,
        ),
    }
}

#[utoipa::path(
    get,
    path = "/internal/metadata2",
    tag = "Data",
    responses((status = 200, description = "Raw .zcollection metadata retrieved"))
)]
pub async fn internal_api_metadata2(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<Metadata2Query>,
) -> Response {
    let datatype = q.datatype.unwrap_or_default().trim().to_lowercase();
    let dataname = q.dataname.unwrap_or_default().trim().to_string();

    if datatype == "weather_radar" {
        return render_error_response(
            &headers,
            StatusCode::BAD_REQUEST,
            "Bad Request",
            Some("Datatype 'weather_radar' from local drive is not supported or disabled."),
            None,
            state.config.debug,
        );
    }

    let use_cache = !state.config.disable_metadata_cache;
    let cache_key = if use_cache {
        let mut map = BTreeMap::new();
        map.insert("datatype".to_string(), Some(datatype.clone()));
        map.insert("dataname".to_string(), Some(dataname.clone()));
        Some(build_cache_key("meta2", &map, -1))
    } else {
        None
    };

    if use_cache {
        if let Some(ref ck) = cache_key {
            if let Some(cached) = state.redis_cache.get_json(ck).await {
                let mut resp = (StatusCode::OK, Json(cached)).into_response();
                resp.headers_mut()
                    .insert("X-Cache", HeaderValue::from_static("HIT"));
                return resp;
            }
        }
    }

    match crate::engine::metadata::get_metadata2(
        &state.s3_store,
        &state.config,
        &datatype,
        &dataname,
    )
    .await
    {
        Ok(meta) => {
            if use_cache {
                if let Some(ref ck) = cache_key {
                    state
                        .redis_cache
                        .set_json(ck, &meta, state.config.metadata_cache_ttl)
                        .await;
                }
            }
            let mut resp = (StatusCode::OK, Json(meta)).into_response();
            resp.headers_mut().insert(
                "X-Cache",
                HeaderValue::from_static(if use_cache { "MISS" } else { "BYPASS" }),
            );
            resp
        }
        Err(e) => render_error_response(
            &headers,
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal Server Error",
            Some(&e.to_string()),
            None,
            state.config.debug,
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct NearbyStationsQuery {
    pub lat: Option<String>,
    pub lon: Option<String>,
    pub radius: Option<String>,
    pub radius_km: Option<String>,
    pub types: Option<String>,
    pub stations: Option<String>,
    pub max_age_days: Option<String>,
    pub starttime: Option<String>,
    pub endtime: Option<String>,
}

fn parse_nearby_query(q: &NearbyStationsQuery) -> Result<NearbyQueryParams, String> {
    let lat_raw = q
        .lat
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Parameter 'lat' is required.".to_string())?;
    let lon_raw = q
        .lon
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Parameter 'lon' is required.".to_string())?;

    let lat = lat_raw
        .parse::<f64>()
        .map_err(|_| format!("Invalid 'lat' value: '{lat_raw}'"))?;
    let lon = lon_raw
        .parse::<f64>()
        .map_err(|_| format!("Invalid 'lon' value: '{lon_raw}'"))?;

    if !lat.is_finite() || !(-90.0..=90.0).contains(&lat) {
        return Err("Parameter 'lat' must be between -90 and 90.".to_string());
    }
    if !lon.is_finite() || !(-180.0..=180.0).contains(&lon) {
        return Err("Parameter 'lon' must be between -180 and 180.".to_string());
    }

    let radius_raw = q
        .radius
        .as_deref()
        .or(q.radius_km.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let radius_km = match radius_raw {
        Some(raw) => raw
            .parse::<f64>()
            .map_err(|_| format!("Invalid 'radius' value: '{raw}'"))?,
        None => 10.0,
    };
    if !radius_km.is_finite() || radius_km <= 0.0 {
        return Err("Parameter 'radius' must be a positive number (in km).".to_string());
    }

    let (include_obs, include_grid) = match q
        .types
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None => (true, true),
        Some(raw) => {
            let mut inc_obs = false;
            let mut inc_grid = false;
            for tok in raw.split(',').map(|s| s.trim().to_lowercase()) {
                if tok.is_empty() {
                    continue;
                }
                match tok.as_str() {
                    "obs" => inc_obs = true,
                    "grid" => inc_grid = true,
                    other => {
                        return Err(format!(
                            "Invalid type '{other}' in 'types'. Allowed values: obs, grid."
                        ));
                    }
                }
            }
            if !inc_obs && !inc_grid {
                return Err("Parameter 'types' must include at least 'obs' or 'grid'.".to_string());
            }
            (inc_obs, inc_grid)
        }
    };

    let station_filters: Option<BTreeSet<String>> = q
        .stations
        .as_deref()
        .map(|raw| {
            raw.split(',')
                .map(|s| s.trim().to_lowercase())
                .filter(|s| !s.is_empty())
                .collect::<BTreeSet<_>>()
        })
        .filter(|set| !set.is_empty());

    let max_age_days = match q
        .max_age_days
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None => None,
        Some(raw) => {
            let val = raw
                .parse::<f64>()
                .map_err(|_| format!("Invalid 'max_age_days' value: '{raw}'"))?;
            if !val.is_finite() || val < 0.0 {
                return Err("Parameter 'max_age_days' must be a non-negative number.".to_string());
            }
            Some(val)
        }
    };

    let starttime = q
        .starttime
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);
    let endtime = q
        .endtime
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    let (start_ns, end_ns) = match (&starttime, &endtime) {
        (None, None) => (None, None),
        (Some(st), Some(et)) => {
            let s_ns = parse_timestamp_ns(st)
                .ok_or_else(|| format!("Invalid 'starttime' format: '{st}'"))?;
            let e_ns = parse_timestamp_ns(et)
                .ok_or_else(|| format!("Invalid 'endtime' format: '{et}'"))?;
            if s_ns > e_ns {
                return Err("Parameter 'starttime' must be earlier than or equal to 'endtime'.".to_string());
            }
            (Some(s_ns), Some(e_ns))
        }
        _ => {
            return Err(
                "Parameters 'starttime' and 'endtime' must both be provided together.".to_string(),
            );
        }
    };

    Ok(NearbyQueryParams {
        lat,
        lon,
        radius_km,
        include_obs,
        include_grid,
        station_filters,
        max_age_days,
        starttime,
        endtime,
        start_ns,
        end_ns,
    })
}

#[utoipa::path(
    get,
    path = "/internal/nearby-stations",
    tag = "Data",
    params(
        ("lat" = f64, Query, description = "Target latitude (-90 to 90)"),
        ("lon" = f64, Query, description = "Target longitude (-180 to 180)"),
        ("radius" = Option<f64>, Query, description = "Search radius in km (default 10, e.g. 1, 5, 10, or custom)"),
        ("types" = Option<String>, Query, description = "Comma-separated types: obs,grid (default obs,grid)"),
        ("stations" = Option<String>, Query, description = "Optional comma-separated filter (e.g. maws,vaws,svp,arvor_i,arvor_c,hf_radar,bada,sega)"),
        ("max_age_days" = Option<f64>, Query, description = "Optional max age in days for latest mode"),
        ("starttime" = Option<String>, Query, description = "Optional ISO-8601 start time (paired with endtime) for historical trajectory radius search"),
        ("endtime" = Option<String>, Query, description = "Optional ISO-8601 end time (paired with starttime) for historical trajectory radius search")
    ),
    responses(
        (status = 200, description = "Nearby observation stations and HF Radar grids within radius"),
        (status = 400, description = "Invalid query parameters")
    )
)]
pub async fn internal_api_nearby_stations(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<NearbyStationsQuery>,
) -> Response {
    let params = match parse_nearby_query(&q) {
        Ok(p) => p,
        Err(msg) => {
            return render_error_response(
                &headers,
                StatusCode::BAD_REQUEST,
                "Bad Request",
                Some(&msg),
                None,
                state.config.debug,
            );
        }
    };

    let use_cache = !state.config.disable_metadata_cache;

    // Historical / trajectory mode when starttime & endtime are provided
    if params.start_ns.is_some() && params.end_ns.is_some() {
        let hist_cache_key = if use_cache {
            let mut map = BTreeMap::new();
            map.insert("lat".to_string(), Some(format!("{:.4}", params.lat)));
            map.insert("lon".to_string(), Some(format!("{:.4}", params.lon)));
            map.insert("radius".to_string(), Some(format!("{:.3}", params.radius_km)));
            map.insert(
                "types".to_string(),
                Some(format!("{},{}", params.include_obs, params.include_grid)),
            );
            map.insert(
                "stations".to_string(),
                params
                    .station_filters
                    .as_ref()
                    .map(|s| s.iter().cloned().collect::<Vec<_>>().join(",")),
            );
            map.insert("starttime".to_string(), params.starttime.clone());
            map.insert("endtime".to_string(), params.endtime.clone());
            Some(build_cache_key("nearby_hist", &map, -1))
        } else {
            None
        };

        if use_cache {
            if let Some(ref ck) = hist_cache_key {
                if let Some(cached) = state.redis_cache.get_json(ck).await {
                    let mut resp = (StatusCode::OK, Json(cached)).into_response();
                    resp.headers_mut()
                        .insert("X-Cache", HeaderValue::from_static("HIT"));
                    return resp;
                }
            }
        }

        return match query_nearby_historical(&state.s3_store, &state.config, &params).await {
            Ok(result) => {
                if use_cache {
                    if let Some(ref ck) = hist_cache_key {
                        if let Ok(val) = serde_json::to_value(&result) {
                            state
                                .redis_cache
                                .set_json(ck, &val, state.config.metadata_cache_ttl)
                                .await;
                        }
                    }
                }
                let mut resp = (StatusCode::OK, Json(result)).into_response();
                resp.headers_mut().insert(
                    "X-Cache",
                    HeaderValue::from_static(if use_cache { "MISS" } else { "BYPASS" }),
                );
                resp
            }
            Err(ApiError::BadRequest(m)) => render_error_response(
                &headers,
                StatusCode::BAD_REQUEST,
                "Bad Request",
                Some(&m),
                None,
                state.config.debug,
            ),
            Err(e) => render_error_response(
                &headers,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Server Error",
                Some(&e.to_string()),
                None,
                state.config.debug,
            ),
        };
    }

    // Default mode: latest valid position from cached StationCatalogSnapshot
    let (catalog_res, cache_status): (Result<Arc<StationCatalogSnapshot>, ApiError>, &'static str) =
        if use_cache {
            if let Some(mem_hit) = state
                .nearby_catalog_cache
                .get(NEARBY_CATALOG_CACHE_KEY)
                .await
            {
                (Ok(mem_hit), "HIT")
            } else if let Some(redis_val) = state
                .redis_cache
                .get_json(NEARBY_CATALOG_CACHE_KEY)
                .await
            {
                if let Ok(snap) = serde_json::from_value::<StationCatalogSnapshot>(redis_val) {
                    let arc = Arc::new(snap);
                    state
                        .nearby_catalog_cache
                        .insert(NEARBY_CATALOG_CACHE_KEY.to_string(), arc.clone())
                        .await;
                    (Ok(arc), "HIT")
                } else {
                    load_catalog_singleflight(&state, true).await
                }
            } else {
                load_catalog_singleflight(&state, true).await
            }
        } else {
            match build_station_catalog(&state.s3_store, &state.config).await {
                Ok(snap) => (Ok(Arc::new(snap)), "BYPASS"),
                Err(e) => (Err(e), "BYPASS"),
            }
        };

    match catalog_res {
        Ok(catalog) => {
            let result = query_nearby_from_catalog(&catalog, &params, Utc::now());
            let mut resp = (StatusCode::OK, Json(result)).into_response();
            resp.headers_mut()
                .insert("X-Cache", HeaderValue::from_static(cache_status));
            resp
        }
        Err(e) => render_error_response(
            &headers,
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal Server Error",
            Some(&e.to_string()),
            None,
            state.config.debug,
        ),
    }
}

async fn load_catalog_singleflight(
    state: &AppState,
    use_cache: bool,
) -> (Result<Arc<StationCatalogSnapshot>, ApiError>, &'static str) {
    let _guard = state.nearby_catalog_lock.lock().await;
    if use_cache {
        if let Some(mem_hit) = state
            .nearby_catalog_cache
            .get(NEARBY_CATALOG_CACHE_KEY)
            .await
        {
            return (Ok(mem_hit), "HIT");
        }
        if let Some(redis_val) = state
            .redis_cache
            .get_json(NEARBY_CATALOG_CACHE_KEY)
            .await
        {
            if let Ok(snap) = serde_json::from_value::<StationCatalogSnapshot>(redis_val) {
                let arc = Arc::new(snap);
                state
                    .nearby_catalog_cache
                    .insert(NEARBY_CATALOG_CACHE_KEY.to_string(), arc.clone())
                    .await;
                return (Ok(arc), "HIT");
            }
        }
    }

    match build_station_catalog(&state.s3_store, &state.config).await {
        Ok(snap) => {
            if use_cache {
                if let Ok(val) = serde_json::to_value(&snap) {
                    state
                        .redis_cache
                        .set_json(
                            NEARBY_CATALOG_CACHE_KEY,
                            &val,
                            state.config.metadata_cache_ttl,
                        )
                        .await;
                }
                let arc = Arc::new(snap);
                state
                    .nearby_catalog_cache
                    .insert(NEARBY_CATALOG_CACHE_KEY.to_string(), arc.clone())
                    .await;
                (Ok(arc), "MISS")
            } else {
                (Ok(Arc::new(snap)), "BYPASS")
            }
        }
        Err(e) => (Err(e), "MISS"),
    }
}
