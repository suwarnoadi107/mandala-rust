use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Datelike, Duration as ChronoDuration, Utc};
use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};

use crate::config::AppConfig;
use crate::engine::spatial::{bbox_edge_distance_km, haversine_km, is_valid_geo_coord};
use crate::engine::types::{ns_to_datetime_utc, round4};
use crate::error::ApiError;
use crate::zarr::codec::{
    decode_bytes_to_f64_with_fill, decode_bytes_to_i64, decode_bytes_to_strings,
};
use crate::zarr::metadata::{ZarrArrayMeta, ZarrDtype, ZarrGroupMeta};
use crate::zarr::reader::S3ZarrStore;

/// Minimum valid observation timestamp: 2000-01-01T00:00:00Z in nanoseconds.
pub const MIN_VALID_TIME_NS: i64 = 946_684_800_000_000_000;
/// Future timestamp tolerance (12 hours) to account for WIB/WITA/WIT offsets while rejecting corrupted years like 2068.
pub const FUTURE_TOLERANCE_HOURS: i64 = 12;

pub const DEFAULT_OBS_COLLECTIONS: &[&str] = &["maws", "vaws", "svp", "arvor_i", "arvor_c"];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GridBounds {
    pub minlon: f64,
    pub maxlon: f64,
    pub minlat: f64,
    pub maxlat: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObsStationCatalogEntry {
    pub dataname: String,
    pub bmkg_id: String,
    pub station_id: Option<String>,
    pub station_name: Option<String>,
    pub lon: f64,
    pub lat: f64,
    pub is_dynamic: bool,
    pub latest_time_ns: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GridRadarCatalogEntry {
    pub dataname: String,
    pub station_name: String,
    pub center_lon: f64,
    pub center_lat: f64,
    pub bounds: GridBounds,
    pub latest_time_ns: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StationCatalogSnapshot {
    pub generated_at_ns: i64,
    pub obs_stations: Vec<ObsStationCatalogEntry>,
    pub grid_radars: Vec<GridRadarCatalogEntry>,
}

#[derive(Debug, Clone)]
pub struct NearbyQueryParams {
    pub lat: f64,
    pub lon: f64,
    pub radius_km: f64,
    pub include_obs: bool,
    pub include_grid: bool,
    pub station_filters: Option<BTreeSet<String>>,
    pub max_age_days: Option<f64>,
    pub starttime: Option<String>,
    pub endtime: Option<String>,
    pub start_ns: Option<i64>,
    pub end_ns: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NearbyQuerySummary {
    pub lat: f64,
    pub lon: f64,
    pub radius_km: f64,
    pub mode: String,
    pub max_age_days: Option<f64>,
    pub starttime: Option<String>,
    pub endtime: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NearbyStationItem {
    #[serde(rename = "type")]
    pub item_type: String,
    pub station: String,
    pub dataname: String,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bmkg_id: Option<String>,
    pub station_id: Option<String>,
    pub station_name: Option<String>,
    pub lon: f64,
    pub lat: f64,
    pub distance_km: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub center_distance_km: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_inside_grid: Option<bool>,
    pub is_dynamic: bool,
    pub latest_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub matched_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observation_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bounds: Option<GridBounds>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NearbyStationsResponse {
    pub query: NearbyQuerySummary,
    pub count: usize,
    pub stations: Vec<NearbyStationItem>,
}

pub fn round3(v: f64) -> f64 {
    if !v.is_finite() {
        return v;
    }
    let r = (v * 1000.0).round() / 1000.0;
    if r == 0.0 {
        0.0
    } else {
        r
    }
}

pub fn format_ns_utc_z(ns: i64) -> Option<String> {
    ns_to_datetime_utc(ns).map(|dt| dt.format("%Y-%m-%dT%H:%M:%SZ").to_string())
}

pub fn max_valid_time_ns(now: DateTime<Utc>) -> i64 {
    (now + ChronoDuration::hours(FUTURE_TOLERANCE_HOURS))
        .timestamp_nanos_opt()
        .unwrap_or(i64::MAX)
}

pub fn is_valid_obs_time_ns(ts_ns: i64, max_valid_ns: i64) -> bool {
    ts_ns != i64::MIN && ts_ns >= MIN_VALID_TIME_NS && ts_ns <= max_valid_ns
}

pub fn is_dynamic_obs(dataname: &str) -> bool {
    !dataname.eq_ignore_ascii_case("maws")
}

fn clean_opt_str(raw: &str) -> Option<String> {
    let s = raw.trim();
    if s.is_empty()
        || s.eq_ignore_ascii_case("nan")
        || s.eq_ignore_ascii_case("none")
        || s.eq_ignore_ascii_case("<na>")
        || s.eq_ignore_ascii_case("null")
    {
        None
    } else {
        Some(s.to_string())
    }
}

fn title_case_radar_name(dataname: &str) -> String {
    let pretty = dataname
        .split(['_', '-'])
        .filter(|p| !p.is_empty())
        .map(|part| {
            let mut chars = part.chars();
            match chars.next() {
                Some(first) => format!("{}{}", first.to_uppercase(), chars.as_str().to_lowercase()),
                None => String::new(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ");
    format!("HF Radar {pretty}")
}

fn obs_collection_names(cfg: &AppConfig) -> Vec<String> {
    if cfg.datasets.obs.is_empty() {
        return DEFAULT_OBS_COLLECTIONS
            .iter()
            .map(|s| s.to_string())
            .collect();
    }
    let mut names: Vec<String> = cfg.datasets.obs.keys().map(|k| k.to_lowercase()).collect();
    names.sort();
    names
}

fn matches_station_filter(
    filters: Option<&BTreeSet<String>>,
    station: &str,
    dataname: &str,
) -> bool {
    match filters {
        None => true,
        Some(set) => {
            set.contains(&station.to_lowercase()) || set.contains(&dataname.to_lowercase())
        }
    }
}

fn sort_nearby_items(items: &mut [NearbyStationItem]) {
    items.sort_by(|a, b| {
        a.distance_km
            .partial_cmp(&b.distance_km)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.item_type.cmp(&b.item_type))
            .then_with(|| a.station.cmp(&b.station))
            .then_with(|| a.id.cmp(&b.id))
    });
}

/// Evaluates a radius query purely in memory against a cached `StationCatalogSnapshot`.
pub fn query_nearby_from_catalog(
    catalog: &StationCatalogSnapshot,
    params: &NearbyQueryParams,
    now: DateTime<Utc>,
) -> NearbyStationsResponse {
    let mut stations = Vec::new();
    let cutoff_ns = params.max_age_days.map(|days| {
        let secs = (days * 86_400.0).round() as i64;
        (now - ChronoDuration::seconds(secs))
            .timestamp_nanos_opt()
            .unwrap_or(i64::MIN)
    });

    if params.include_obs {
        for entry in &catalog.obs_stations {
            let dn = entry.dataname.to_lowercase();
            if !matches_station_filter(params.station_filters.as_ref(), &dn, &dn) {
                continue;
            }
            if let Some(min_ns) = cutoff_ns {
                if entry.latest_time_ns < min_ns {
                    continue;
                }
            }
            let dist = haversine_km(params.lon, params.lat, entry.lon, entry.lat);
            if dist <= params.radius_km {
                stations.push(NearbyStationItem {
                    item_type: "obs".to_string(),
                    station: dn.clone(),
                    dataname: dn,
                    id: entry.bmkg_id.clone(),
                    bmkg_id: Some(entry.bmkg_id.clone()),
                    station_id: entry.station_id.clone(),
                    station_name: entry.station_name.clone(),
                    lon: round4(entry.lon),
                    lat: round4(entry.lat),
                    distance_km: round3(dist),
                    center_distance_km: None,
                    is_inside_grid: None,
                    is_dynamic: entry.is_dynamic,
                    latest_time: format_ns_utc_z(entry.latest_time_ns),
                    matched_time: None,
                    observation_count: None,
                    bounds: None,
                });
            }
        }
    }

    if params.include_grid {
        for radar in &catalog.grid_radars {
            let dn = radar.dataname.to_lowercase();
            if !matches_station_filter(params.station_filters.as_ref(), "hf_radar", &dn) {
                continue;
            }
            if let Some(min_ns) = cutoff_ns {
                if let Some(lt) = radar.latest_time_ns {
                    if lt < min_ns {
                        continue;
                    }
                }
            }
            let (edge_dist, is_inside) = bbox_edge_distance_km(
                params.lon,
                params.lat,
                radar.bounds.minlon,
                radar.bounds.maxlon,
                radar.bounds.minlat,
                radar.bounds.maxlat,
            );
            if edge_dist <= params.radius_km {
                let center_dist =
                    haversine_km(params.lon, params.lat, radar.center_lon, radar.center_lat);
                stations.push(NearbyStationItem {
                    item_type: "grid".to_string(),
                    station: "hf_radar".to_string(),
                    dataname: dn.clone(),
                    id: dn,
                    bmkg_id: None,
                    station_id: None,
                    station_name: Some(radar.station_name.clone()),
                    lon: round4(radar.center_lon),
                    lat: round4(radar.center_lat),
                    distance_km: round3(edge_dist),
                    center_distance_km: Some(round3(center_dist)),
                    is_inside_grid: Some(is_inside),
                    is_dynamic: false,
                    latest_time: radar.latest_time_ns.and_then(format_ns_utc_z),
                    matched_time: None,
                    observation_count: None,
                    bounds: Some(GridBounds {
                        minlon: round4(radar.bounds.minlon),
                        maxlon: round4(radar.bounds.maxlon),
                        minlat: round4(radar.bounds.minlat),
                        maxlat: round4(radar.bounds.maxlat),
                    }),
                });
            }
        }
    }

    sort_nearby_items(&mut stations);
    let count = stations.len();
    NearbyStationsResponse {
        query: NearbyQuerySummary {
            lat: params.lat,
            lon: params.lon,
            radius_km: params.radius_km,
            mode: "latest".to_string(),
            max_age_days: params.max_age_days,
            starttime: None,
            endtime: None,
        },
        count,
        stations,
    }
}

/// Builds a fresh spatial catalog snapshot of all observation stations (latest valid positions)
/// and configured HF Radar grids from S3 Zarr.
pub async fn build_station_catalog(
    store: &Arc<S3ZarrStore>,
    cfg: &AppConfig,
) -> Result<StationCatalogSnapshot, ApiError> {
    let now = Utc::now();
    let max_valid_ns = max_valid_time_ns(now);
    let max_valid_year = (now + ChronoDuration::hours(FUTURE_TOLERANCE_HOURS)).year();

    let obs_names = obs_collection_names(cfg);
    let obs_futures = stream::iter(obs_names)
        .map(|dn| {
            let store = store.clone();
            let worker_obs = cfg.s3_worker_obs;
            async move {
                scan_obs_collection_latest(&store, &dn, worker_obs, max_valid_year, max_valid_ns)
                    .await
            }
        })
        .buffer_unordered(5)
        .collect::<Vec<_>>()
        .await;

    let mut obs_stations = Vec::new();
    for mut list in obs_futures {
        obs_stations.append(&mut list);
    }
    obs_stations.sort_by(|a, b| {
        a.dataname
            .cmp(&b.dataname)
            .then_with(|| a.bmkg_id.cmp(&b.bmkg_id))
    });

    let grid_radars = build_grid_radar_catalog(store, cfg, max_valid_ns).await;

    Ok(StationCatalogSnapshot {
        generated_at_ns: now.timestamp_nanos_opt().unwrap_or(0),
        obs_stations,
        grid_radars,
    })
}

async fn build_grid_radar_catalog(
    store: &Arc<S3ZarrStore>,
    cfg: &AppConfig,
    max_valid_ns: i64,
) -> Vec<GridRadarCatalogEntry> {
    let mut grid_entries: Vec<(String, crate::config::GridDatasetConfig)> = cfg
        .datasets
        .grids
        .iter()
        .map(|(k, v)| (k.to_lowercase(), v.clone()))
        .collect();
    grid_entries.sort_by(|a, b| a.0.cmp(&b.0));

    let results = stream::iter(grid_entries)
        .map(|(dn, gc)| {
            let store = store.clone();
            async move {
                let latest_time_ns = fetch_grid_latest_time_ns(&store, &dn, max_valid_ns).await;
                let center_lon = (gc.lon_min + gc.lon_max) / 2.0;
                let center_lat = (gc.lat_min + gc.lat_max) / 2.0;
                GridRadarCatalogEntry {
                    station_name: title_case_radar_name(&dn),
                    dataname: dn,
                    center_lon,
                    center_lat,
                    bounds: GridBounds {
                        minlon: gc.lon_min,
                        maxlon: gc.lon_max,
                        minlat: gc.lat_min,
                        maxlat: gc.lat_max,
                    },
                    latest_time_ns,
                }
            }
        })
        .buffered(4)
        .collect::<Vec<_>>()
        .await;

    results
}

async fn fetch_grid_latest_time_ns(
    store: &Arc<S3ZarrStore>,
    dataname: &str,
    max_valid_ns: i64,
) -> Option<i64> {
    let now = Utc::now();
    let current_prefix = format!(
        "datalake/grid/collections/radar/{dataname}/year={}/month={:02}",
        now.year(),
        now.month()
    );
    let group = match store.open_group(&current_prefix).await {
        Ok(g) => Some(g),
        Err(_) => open_latest_grid_partition(store, dataname, 6).await,
    }?;

    let time_key = if group.arrays.contains_key("time") {
        "time"
    } else if group.arrays.contains_key("TSTEP") {
        "TSTEP"
    } else {
        return None;
    };

    let arr = &group.arrays[time_key];
    let raw = store.read_array_full_raw(&group, arr).await.ok()?;
    let vals = decode_bytes_to_i64(&raw, &arr.dtype).ok()?;
    vals.into_iter()
        .filter(|&t| is_valid_obs_time_ns(t, max_valid_ns))
        .max()
}

async fn open_latest_grid_partition(
    store: &Arc<S3ZarrStore>,
    dataname: &str,
    max_attempts: usize,
) -> Option<Arc<ZarrGroupMeta>> {
    let base = format!("datalake/grid/collections/radar/{dataname}");
    let mut attempts = 0usize;
    for year_p in store.list_sorted_partitions(&base, "year=").await {
        for month_p in store.list_sorted_partitions(&year_p, "month=").await {
            attempts += 1;
            if let Ok(g) = store.open_group(&month_p).await {
                return Some(g);
            }
            if attempts >= max_attempts {
                return None;
            }
        }
    }
    None
}

async fn scan_obs_collection_latest(
    store: &Arc<S3ZarrStore>,
    dataname: &str,
    worker_obs: usize,
    max_valid_year: i32,
    max_valid_ns: i64,
) -> Vec<ObsStationCatalogEntry> {
    let base_prefix = format!("datalake/obs/collections/{dataname}");
    let year_paths = store.list_sorted_partitions(&base_prefix, "year=").await;
    let years: Vec<i32> = year_paths
        .iter()
        .filter_map(|p| {
            p.rsplit('/')
                .next()
                .and_then(|s| s.strip_prefix("year="))
                .and_then(|y| y.parse::<i32>().ok())
        })
        .filter(|&y| (2000..=max_valid_year).contains(&y))
        .collect();

    if years.is_empty() {
        return Vec::new();
    }

    let per_year_maps: Vec<BTreeMap<String, ObsStationCatalogEntry>> = stream::iter(years)
        .map(|yr| {
            let store = store.clone();
            let dn = dataname.to_string();
            async move {
                for attempt in 0..2 {
                    match scan_obs_year_latest_once(&store, &dn, yr, max_valid_ns).await {
                        Ok(map) => return map,
                        Err(e)
                            if attempt == 0
                                && e.to_string().to_lowercase().contains("cannot reshape") =>
                        {
                            tracing::warn!(
                                "Transient reshape mismatch scanning obs/{dn}/year={yr}, retrying: {e}"
                            );
                            tokio::time::sleep(Duration::from_millis(300)).await;
                        }
                        Err(e) => {
                            tracing::warn!("Skipping obs/{dn}/year={yr} during catalog scan: {e}");
                            return BTreeMap::new();
                        }
                    }
                }
                BTreeMap::new()
            }
        })
        .buffered(worker_obs.max(1))
        .collect()
        .await;

    let mut merged: BTreeMap<String, ObsStationCatalogEntry> = BTreeMap::new();
    for yr_map in per_year_maps {
        for (id, entry) in yr_map {
            match merged.get(&id) {
                Some(existing) if existing.latest_time_ns >= entry.latest_time_ns => {}
                _ => {
                    merged.insert(id, entry);
                }
            }
        }
    }

    merged.into_values().collect()
}

async fn scan_obs_year_latest_once(
    store: &Arc<S3ZarrStore>,
    dataname: &str,
    year: i32,
    max_valid_ns: i64,
) -> Result<BTreeMap<String, ObsStationCatalogEntry>, ApiError> {
    let prefix = format!("datalake/obs/collections/{dataname}/year={year}");
    let group = match store.open_group(&prefix).await {
        Ok(g) => g,
        Err(_) => return Ok(BTreeMap::new()),
    };

    let Some(id_key) = detect_id_key(&group) else {
        return Ok(BTreeMap::new());
    };
    let Some(time_key) = detect_time_key(&group) else {
        return Ok(BTreeMap::new());
    };
    if !group.arrays.contains_key("lon") || !group.arrays.contains_key("lat") {
        return Ok(BTreeMap::new());
    }

    let (times, ids, lons, lats) = read_core_obs_arrays(store, &group, time_key, id_key).await?;
    let n = times.len().min(ids.len()).min(lons.len()).min(lats.len());
    if n == 0 {
        return Ok(BTreeMap::new());
    }

    // Track best row index per bmkg_id
    let mut best_row: BTreeMap<String, (i64, usize)> = BTreeMap::new();
    for i in 0..n {
        let t = times[i];
        if !is_valid_obs_time_ns(t, max_valid_ns) {
            continue;
        }
        let lon = lons[i];
        let lat = lats[i];
        if !is_valid_geo_coord(lon, lat) {
            continue;
        }
        let Some(id) = clean_opt_str(&ids[i]) else {
            continue;
        };
        match best_row.get(&id) {
            Some(&(best_t, _)) if best_t >= t => {}
            _ => {
                best_row.insert(id, (t, i));
            }
        }
    }

    if best_row.is_empty() {
        return Ok(BTreeMap::new());
    }

    // Read optional station_id / station_name only at the needed indices
    let needed_indices: Vec<usize> = best_row.values().map(|&(_, idx)| idx).collect();
    let station_ids = read_optional_string_column_at(store, &group, "station_id", &needed_indices)
        .await
        .unwrap_or_default();
    let station_names = if id_key != "station_name" {
        read_optional_string_column_at(store, &group, "station_name", &needed_indices)
            .await
            .unwrap_or_default()
    } else {
        BTreeMap::new()
    };

    let dn = dataname.to_lowercase();
    let dynamic = is_dynamic_obs(&dn);
    let mut out = BTreeMap::new();
    for (id, (t, idx)) in best_row {
        out.insert(
            id.clone(),
            ObsStationCatalogEntry {
                dataname: dn.clone(),
                bmkg_id: id,
                station_id: station_ids.get(&idx).and_then(|s| clean_opt_str(s)),
                station_name: station_names.get(&idx).and_then(|s| clean_opt_str(s)),
                lon: lons[idx],
                lat: lats[idx],
                is_dynamic: dynamic,
                latest_time_ns: t,
            },
        );
    }

    Ok(out)
}

/// Historical / trajectory radius query: finds all observation stations that had at least one
/// valid observation inside `radius_km` during `[starttime, endtime]`, plus matching HF Radar grids.
pub async fn query_nearby_historical(
    store: &Arc<S3ZarrStore>,
    cfg: &AppConfig,
    params: &NearbyQueryParams,
) -> Result<NearbyStationsResponse, ApiError> {
    let start_ns = params
        .start_ns
        .ok_or_else(|| ApiError::bad_request("Missing valid 'starttime'"))?;
    let end_ns = params
        .end_ns
        .ok_or_else(|| ApiError::bad_request("Missing valid 'endtime'"))?;

    let start_year = ns_to_datetime_utc(start_ns)
        .ok_or_else(|| ApiError::bad_request("Invalid 'starttime'"))?
        .year();
    let end_year = ns_to_datetime_utc(end_ns)
        .ok_or_else(|| ApiError::bad_request("Invalid 'endtime'"))?
        .year();

    let now = Utc::now();
    let max_valid_ns = max_valid_time_ns(now);
    let mut stations: Vec<NearbyStationItem> = Vec::new();

    if params.include_obs {
        let target_obs: Vec<String> = obs_collection_names(cfg)
            .into_iter()
            .filter(|dn| matches_station_filter(params.station_filters.as_ref(), dn, dn))
            .collect();

        let obs_results = stream::iter(target_obs)
            .map(|dn| {
                let store = store.clone();
                let worker_obs = cfg.s3_worker_obs;
                let params = params.clone();
                async move {
                    scan_obs_collection_historical(
                        &store,
                        &dn,
                        worker_obs,
                        start_year,
                        end_year,
                        start_ns,
                        end_ns,
                        max_valid_ns,
                        &params,
                    )
                    .await
                }
            })
            .buffer_unordered(5)
            .collect::<Vec<_>>()
            .await;

        for mut list in obs_results {
            stations.append(&mut list);
        }
    }

    if params.include_grid {
        let radars = build_grid_radar_catalog(store, cfg, max_valid_ns).await;
        for radar in radars {
            let dn = radar.dataname.to_lowercase();
            if !matches_station_filter(params.station_filters.as_ref(), "hf_radar", &dn) {
                continue;
            }
            let (edge_dist, is_inside) = bbox_edge_distance_km(
                params.lon,
                params.lat,
                radar.bounds.minlon,
                radar.bounds.maxlon,
                radar.bounds.minlat,
                radar.bounds.maxlat,
            );
            if edge_dist <= params.radius_km {
                let center_dist =
                    haversine_km(params.lon, params.lat, radar.center_lon, radar.center_lat);
                stations.push(NearbyStationItem {
                    item_type: "grid".to_string(),
                    station: "hf_radar".to_string(),
                    dataname: dn.clone(),
                    id: dn,
                    bmkg_id: None,
                    station_id: None,
                    station_name: Some(radar.station_name),
                    lon: round4(radar.center_lon),
                    lat: round4(radar.center_lat),
                    distance_km: round3(edge_dist),
                    center_distance_km: Some(round3(center_dist)),
                    is_inside_grid: Some(is_inside),
                    is_dynamic: false,
                    latest_time: radar.latest_time_ns.and_then(format_ns_utc_z),
                    matched_time: None,
                    observation_count: None,
                    bounds: Some(GridBounds {
                        minlon: round4(radar.bounds.minlon),
                        maxlon: round4(radar.bounds.maxlon),
                        minlat: round4(radar.bounds.minlat),
                        maxlat: round4(radar.bounds.maxlat),
                    }),
                });
            }
        }
    }

    sort_nearby_items(&mut stations);
    let count = stations.len();
    Ok(NearbyStationsResponse {
        query: NearbyQuerySummary {
            lat: params.lat,
            lon: params.lon,
            radius_km: params.radius_km,
            mode: "historical".to_string(),
            max_age_days: None,
            starttime: params.starttime.clone(),
            endtime: params.endtime.clone(),
        },
        count,
        stations,
    })
}

#[derive(Debug, Clone)]
struct HistoricalMatchAcc {
    closest_dist_km: f64,
    closest_lon: f64,
    closest_lat: f64,
    closest_time_ns: i64,
    latest_matched_ns: i64,
    observation_count: usize,
    station_id: Option<String>,
    station_name: Option<String>,
}

#[allow(clippy::too_many_arguments)]
async fn scan_obs_collection_historical(
    store: &Arc<S3ZarrStore>,
    dataname: &str,
    worker_obs: usize,
    start_year: i32,
    end_year: i32,
    start_ns: i64,
    end_ns: i64,
    max_valid_ns: i64,
    params: &NearbyQueryParams,
) -> Vec<NearbyStationItem> {
    let years: Vec<i32> = (start_year..=end_year).collect();
    let per_year_maps: Vec<BTreeMap<String, HistoricalMatchAcc>> = stream::iter(years)
        .map(|yr| {
            let store = store.clone();
            let dn = dataname.to_string();
            let params = params.clone();
            async move {
                for attempt in 0..2 {
                    match scan_obs_year_historical_once(
                        &store,
                        &dn,
                        yr,
                        start_ns,
                        end_ns,
                        max_valid_ns,
                        &params,
                    )
                    .await
                    {
                        Ok(map) => return map,
                        Err(e)
                            if attempt == 0
                                && e.to_string().to_lowercase().contains("cannot reshape") =>
                        {
                            tokio::time::sleep(Duration::from_millis(300)).await;
                        }
                        Err(e) => {
                            tracing::warn!(
                                "Skipping obs/{dn}/year={yr} during historical nearby scan: {e}"
                            );
                            return BTreeMap::new();
                        }
                    }
                }
                BTreeMap::new()
            }
        })
        .buffered(worker_obs.max(1))
        .collect()
        .await;

    let mut merged: BTreeMap<String, HistoricalMatchAcc> = BTreeMap::new();
    for yr_map in per_year_maps {
        for (id, acc) in yr_map {
            match merged.get_mut(&id) {
                None => {
                    merged.insert(id, acc);
                }
                Some(existing) => {
                    existing.observation_count += acc.observation_count;
                    if acc.latest_matched_ns > existing.latest_matched_ns {
                        existing.latest_matched_ns = acc.latest_matched_ns;
                    }
                    let is_closer = acc.closest_dist_km < existing.closest_dist_km
                        || ((acc.closest_dist_km - existing.closest_dist_km).abs() < 1e-9
                            && acc.closest_time_ns > existing.closest_time_ns);
                    if is_closer {
                        existing.closest_dist_km = acc.closest_dist_km;
                        existing.closest_lon = acc.closest_lon;
                        existing.closest_lat = acc.closest_lat;
                        existing.closest_time_ns = acc.closest_time_ns;
                        if acc.station_id.is_some() {
                            existing.station_id = acc.station_id;
                        }
                        if acc.station_name.is_some() {
                            existing.station_name = acc.station_name;
                        }
                    }
                }
            }
        }
    }

    let dn = dataname.to_lowercase();
    let dynamic = is_dynamic_obs(&dn);
    merged
        .into_iter()
        .map(|(id, acc)| NearbyStationItem {
            item_type: "obs".to_string(),
            station: dn.clone(),
            dataname: dn.clone(),
            id: id.clone(),
            bmkg_id: Some(id),
            station_id: acc.station_id,
            station_name: acc.station_name,
            lon: round4(acc.closest_lon),
            lat: round4(acc.closest_lat),
            distance_km: round3(acc.closest_dist_km),
            center_distance_km: None,
            is_inside_grid: None,
            is_dynamic: dynamic,
            latest_time: format_ns_utc_z(acc.latest_matched_ns),
            matched_time: format_ns_utc_z(acc.closest_time_ns),
            observation_count: Some(acc.observation_count),
            bounds: None,
        })
        .collect()
}

async fn scan_obs_year_historical_once(
    store: &Arc<S3ZarrStore>,
    dataname: &str,
    year: i32,
    start_ns: i64,
    end_ns: i64,
    max_valid_ns: i64,
    params: &NearbyQueryParams,
) -> Result<BTreeMap<String, HistoricalMatchAcc>, ApiError> {
    let prefix = format!("datalake/obs/collections/{dataname}/year={year}");
    let group = match store.open_group(&prefix).await {
        Ok(g) => g,
        Err(_) => return Ok(BTreeMap::new()),
    };

    let Some(id_key) = detect_id_key(&group) else {
        return Ok(BTreeMap::new());
    };
    let Some(time_key) = detect_time_key(&group) else {
        return Ok(BTreeMap::new());
    };
    if !group.arrays.contains_key("lon") || !group.arrays.contains_key("lat") {
        return Ok(BTreeMap::new());
    }

    // 1. Read time array first and narrow to overlapping indices
    let time_arr = &group.arrays[time_key];
    let time_raw = store
        .read_array_full_raw(&group, time_arr)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let full_times = decode_bytes_to_i64(&time_raw, &time_arr.dtype)
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut time_indices = Vec::new();
    for (i, &t) in full_times.iter().enumerate() {
        if is_valid_obs_time_ns(t, max_valid_ns) && t >= start_ns && t <= end_ns {
            time_indices.push(i);
        }
    }
    if time_indices.is_empty() {
        return Ok(BTreeMap::new());
    }

    let min_i = *time_indices.first().unwrap();
    let max_i = *time_indices.last().unwrap() + 1;

    // 2. Read lon, lat, id only on contiguous span [min_i..max_i)
    let lon_arr = &group.arrays["lon"];
    let lat_arr = &group.arrays["lat"];
    let id_arr = &group.arrays[id_key];

    let span = [(min_i, max_i)];
    let (lon_raw, lat_raw, id_raw) = tokio::try_join!(
        store.read_array_subset_raw(&group, lon_arr, &span),
        store.read_array_subset_raw(&group, lat_arr, &span),
        store.read_array_subset_raw(&group, id_arr, &span),
    )
    .map_err(|e| ApiError::internal(e.to_string()))?;

    let lons = decode_bytes_to_f64_with_fill(&lon_raw, &lon_arr.dtype, &lon_arr.fill_value)
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let lats = decode_bytes_to_f64_with_fill(&lat_raw, &lat_arr.dtype, &lat_arr.fill_value)
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let ids = decode_any_to_strings(&id_raw, id_arr)?;

    // Coarse lat/lon pre-filter box
    let dlat = (params.radius_km / 110.5) + 0.05;
    let cos_lat = params.lat.to_radians().cos().abs().max(0.05);
    let dlon = (params.radius_km / (110.5 * cos_lat)) + 0.05;

    let mut matched: BTreeMap<String, (HistoricalMatchAcc, usize)> = BTreeMap::new();
    for &abs_i in &time_indices {
        let rel = abs_i - min_i;
        if rel >= lons.len() || rel >= lats.len() || rel >= ids.len() {
            continue;
        }
        let lon = lons[rel];
        let lat = lats[rel];
        if !is_valid_geo_coord(lon, lat) {
            continue;
        }
        if (lat - params.lat).abs() > dlat {
            continue;
        }
        if dlon < 180.0 && (lon - params.lon).abs() > dlon {
            continue;
        }
        let dist = haversine_km(params.lon, params.lat, lon, lat);
        if dist > params.radius_km {
            continue;
        }
        let Some(id) = clean_opt_str(&ids[rel]) else {
            continue;
        };
        let t = full_times[abs_i];
        match matched.get_mut(&id) {
            None => {
                matched.insert(
                    id,
                    (
                        HistoricalMatchAcc {
                            closest_dist_km: dist,
                            closest_lon: lon,
                            closest_lat: lat,
                            closest_time_ns: t,
                            latest_matched_ns: t,
                            observation_count: 1,
                            station_id: None,
                            station_name: None,
                        },
                        abs_i,
                    ),
                );
            }
            Some((acc, best_idx)) => {
                acc.observation_count += 1;
                if t > acc.latest_matched_ns {
                    acc.latest_matched_ns = t;
                }
                let is_closer = dist < acc.closest_dist_km
                    || ((dist - acc.closest_dist_km).abs() < 1e-9 && t > acc.closest_time_ns);
                if is_closer {
                    acc.closest_dist_km = dist;
                    acc.closest_lon = lon;
                    acc.closest_lat = lat;
                    acc.closest_time_ns = t;
                    *best_idx = abs_i;
                }
            }
        }
    }

    if matched.is_empty() {
        return Ok(BTreeMap::new());
    }

    let needed_indices: Vec<usize> = matched.values().map(|&(_, idx)| idx).collect();
    let station_ids = read_optional_string_column_at(store, &group, "station_id", &needed_indices)
        .await
        .unwrap_or_default();
    let station_names = if id_key != "station_name" {
        read_optional_string_column_at(store, &group, "station_name", &needed_indices)
            .await
            .unwrap_or_default()
    } else {
        BTreeMap::new()
    };

    let mut out = BTreeMap::new();
    for (id, (mut acc, best_idx)) in matched {
        acc.station_id = station_ids.get(&best_idx).and_then(|s| clean_opt_str(s));
        acc.station_name = station_names.get(&best_idx).and_then(|s| clean_opt_str(s));
        out.insert(id, acc);
    }
    Ok(out)
}

fn detect_id_key(group: &ZarrGroupMeta) -> Option<&'static str> {
    if group.arrays.contains_key("bmkg_id") {
        Some("bmkg_id")
    } else if group.arrays.contains_key("station_name") {
        Some("station_name")
    } else {
        None
    }
}

fn detect_time_key(group: &ZarrGroupMeta) -> Option<&'static str> {
    if group.arrays.contains_key("dat") {
        Some("dat")
    } else if group.arrays.contains_key("cycle_time") {
        Some("cycle_time")
    } else if group.arrays.contains_key("time") {
        Some("time")
    } else {
        None
    }
}

async fn read_core_obs_arrays(
    store: &Arc<S3ZarrStore>,
    group: &ZarrGroupMeta,
    time_key: &str,
    id_key: &str,
) -> Result<(Vec<i64>, Vec<String>, Vec<f64>, Vec<f64>), ApiError> {
    let time_arr = &group.arrays[time_key];
    let id_arr = &group.arrays[id_key];
    let lon_arr = &group.arrays["lon"];
    let lat_arr = &group.arrays["lat"];

    let (time_raw, id_raw, lon_raw, lat_raw) = tokio::try_join!(
        store.read_array_full_raw(group, time_arr),
        store.read_array_full_raw(group, id_arr),
        store.read_array_full_raw(group, lon_arr),
        store.read_array_full_raw(group, lat_arr),
    )
    .map_err(|e| ApiError::internal(e.to_string()))?;

    let times = decode_bytes_to_i64(&time_raw, &time_arr.dtype)
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let ids = decode_any_to_strings(&id_raw, id_arr)?;
    let lons = decode_bytes_to_f64_with_fill(&lon_raw, &lon_arr.dtype, &lon_arr.fill_value)
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let lats = decode_bytes_to_f64_with_fill(&lat_raw, &lat_arr.dtype, &lat_arr.fill_value)
        .map_err(|e| ApiError::internal(e.to_string()))?;

    Ok((times, ids, lons, lats))
}

async fn read_optional_string_column_at(
    store: &Arc<S3ZarrStore>,
    group: &ZarrGroupMeta,
    col_name: &str,
    indices: &[usize],
) -> Option<BTreeMap<usize, String>> {
    let arr = group.arrays.get(col_name)?;
    if indices.is_empty() || arr.shape.len() != 1 || arr.shape[0] == 0 {
        return Some(BTreeMap::new());
    }
    let arr_len = arr.shape[0];
    let chunk_size = arr.chunks.first().copied().unwrap_or(arr_len).max(1);

    // Group needed indices by chunk so we only fetch chunks that contain target rows
    let mut by_chunk: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for &idx in indices {
        if idx < arr_len {
            by_chunk.entry(idx / chunk_size).or_default().push(idx);
        }
    }

    let chunk_groups: Vec<Vec<usize>> = by_chunk.into_values().collect();
    let results: Vec<Vec<(usize, String)>> = stream::iter(chunk_groups)
        .map(|mut idxs| {
            let store = store.clone();
            async move {
                idxs.sort_unstable();
                idxs.dedup();
                let lo = *idxs.first().unwrap();
                let hi = (*idxs.last().unwrap() + 1).min(arr_len);
                let span = [(lo, hi)];
                let Ok(raw) = store.read_array_subset_raw(group, arr, &span).await else {
                    return Vec::new();
                };
                let Ok(decoded) = decode_any_to_strings(&raw, arr) else {
                    return Vec::new();
                };
                let mut pairs = Vec::with_capacity(idxs.len());
                for idx in idxs {
                    let rel = idx - lo;
                    if rel < decoded.len() {
                        pairs.push((idx, decoded[rel].clone()));
                    }
                }
                pairs
            }
        })
        .buffer_unordered(8)
        .collect()
        .await;

    let mut map = BTreeMap::new();
    for pairs in results {
        for (idx, val) in pairs {
            map.insert(idx, val);
        }
    }
    Some(map)
}

fn decode_any_to_strings(raw: &[u8], arr: &ZarrArrayMeta) -> Result<Vec<String>, ApiError> {
    match &arr.dtype {
        ZarrDtype::FixedUnicode(_) | ZarrDtype::FixedBytes(_) => {
            decode_bytes_to_strings(raw, &arr.dtype).map_err(|e| ApiError::internal(e.to_string()))
        }
        ZarrDtype::I8 | ZarrDtype::I16 | ZarrDtype::I32 | ZarrDtype::I64 => {
            let vals =
                decode_bytes_to_i64(raw, &arr.dtype).map_err(|e| ApiError::internal(e.to_string()))?;
            let fv = arr.fill_value.as_i64();
            Ok(vals
                .into_iter()
                .map(|v| {
                    if fv.is_some_and(|f| v == f) {
                        String::new()
                    } else {
                        v.to_string()
                    }
                })
                .collect())
        }
        ZarrDtype::F32 | ZarrDtype::F64 | ZarrDtype::U8 | ZarrDtype::U16 | ZarrDtype::U32 | ZarrDtype::U64 => {
            let vals = decode_bytes_to_f64_with_fill(raw, &arr.dtype, &arr.fill_value)
                .map_err(|e| ApiError::internal(e.to_string()))?;
            Ok(vals
                .into_iter()
                .map(|v| {
                    if !v.is_finite() {
                        String::new()
                    } else if v.fract() == 0.0 {
                        format!("{}", v as i64)
                    } else {
                        v.to_string()
                    }
                })
                .collect())
        }
        ZarrDtype::Datetime64Ns => {
            let vals =
                decode_bytes_to_i64(raw, &arr.dtype).map_err(|e| ApiError::internal(e.to_string()))?;
            Ok(vals
                .into_iter()
                .map(|v| format_ns_utc_z(v).unwrap_or_default())
                .collect())
        }
        ZarrDtype::Bool => Ok(raw
            .iter()
            .map(|&b| if b != 0 { "true".to_string() } else { "false".to_string() })
            .collect()),
    }
}
