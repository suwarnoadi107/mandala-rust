use std::collections::BTreeSet;
use std::sync::Arc;

use chrono::{Datelike, Utc};
use futures::stream::{self, StreamExt};
use serde_json::{json, Value};

use crate::config::AppConfig;
use crate::engine::spatial::linspace;
use crate::engine::types::ns_to_datetime_utc;
use crate::error::ApiError;
use crate::zarr::codec::{decode_bytes_to_i64, decode_bytes_to_strings};
use crate::zarr::metadata::ZarrGroupMeta;
use crate::zarr::reader::S3ZarrStore;

pub async fn get_metadata1(
    store: &Arc<S3ZarrStore>,
    cfg: &AppConfig,
    datatype: &str,
    dataname: &str,
    bmkgid: Option<&str>,
) -> Result<Option<Value>, ApiError> {
    let dt = datatype.trim().to_lowercase();
    let dn = dataname.trim();

    if dt == "model" || dt == "grid" {
        let now = Utc::now();
        let today_prefix = if dt == "model" {
            format!(
                "datalake/model/collections/{dn}/year={}/month={:02}/day={:02}",
                now.year(),
                now.month(),
                now.day()
            )
        } else {
            format!(
                "datalake/grid/collections/radar/{dn}/year={}/month={:02}",
                now.year(),
                now.month()
            )
        };

        let group_opt = match store.open_group(&today_prefix).await {
            Ok(g) => Some(g),
            Err(_) => open_latest_partition(store, &dt, dn, 10).await,
        };

        let Some(group) = group_opt else {
            return Ok(None);
        };

        let grid_cfg = cfg.datasets.find_model_or_grid(&dt, dn);

        let coord_names: BTreeSet<&str> = [
            "TSTEP", "time", "ROW", "COL", "LAY", "lat", "lon", "latitude", "longitude", "depth",
            "level",
        ]
        .into_iter()
        .collect();

        let mut vars: Vec<String> = group
            .arrays
            .keys()
            .filter(|k| !coord_names.contains(k.as_str()))
            .cloned()
            .collect();
        vars.sort();

        let (minlat, maxlat, minlon, maxlon, levels, starttime) = if let Some(gc) = grid_cfg {
            let ny = group.dim_size(&gc.lat_dim).unwrap_or(2);
            let nx = group.dim_size(&gc.lon_dim).unwrap_or(2);
            let lats = linspace(gc.lat_min, gc.lat_max, ny);
            let lons = linspace(gc.lon_min, gc.lon_max, nx);
            (
                lats.first().copied(),
                lats.last().copied(),
                lons.first().copied(),
                lons.last().copied(),
                gc.levels.clone(),
                format_rfc2822_or_iso(&gc.starttime),
            )
        } else {
            (None, None, None, None, None, Value::Null)
        };

        return Ok(Some(json!({
            "dataname": dn,
            "starttime": starttime,
            "variables": vars,
            "minlon": minlon,
            "maxlon": maxlon,
            "minlat": minlat,
            "maxlat": maxlat,
            "levels": levels,
        })));
    }

    if dt == "obs" {
        let base_prefix = format!("datalake/obs/collections/{dn}");
        let year_paths = store.list_sorted_partitions(&base_prefix, "year=").await;
        let mut years: Vec<i32> = year_paths
            .iter()
            .filter_map(|p| {
                p.rsplit('/')
                    .next()
                    .and_then(|s| s.strip_prefix("year="))
                    .and_then(|y| y.parse::<i32>().ok())
            })
            .collect();
        years.sort();

        if years.is_empty() {
            return Err(ApiError::not_found(format!(
                "No valid datasets found for {dn}"
            )));
        }

        let groups: Vec<Arc<ZarrGroupMeta>> = stream::iter(years.iter().copied())
            .map(|yr| {
                let store = store.clone();
                let prefix = format!("datalake/obs/collections/{dn}/year={yr}");
                async move { store.open_group(&prefix).await.ok() }
            })
            .buffered(cfg.s3_worker_obs)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .flatten()
            .collect();

        if groups.is_empty() {
            return Err(ApiError::not_found(format!(
                "No valid datasets found for {dn}"
            )));
        }

        let last_group = groups.last().unwrap();
        let skip: BTreeSet<&str> = ["time", "dat", "cycle_time", "ID", "bmkg_id", "station_name"]
            .into_iter()
            .collect();
        let mut vars: Vec<String> = last_group
            .arrays
            .keys()
            .filter(|k| !skip.contains(k.as_str()))
            .cloned()
            .collect();
        vars.sort();
        if cfg.datasets.is_known_obs(dn) && !vars.iter().any(|v| v == "status_data") {
            vars.push("status_data".to_string());
        }

        let mut unique_ids: BTreeSet<String> = BTreeSet::new();
        let mut min_t: Option<i64> = None;
        let mut max_t: Option<i64> = None;

        for grp in &groups {
            let id_key = if grp.arrays.contains_key("bmkg_id") {
                Some("bmkg_id")
            } else if grp.arrays.contains_key("station_name") {
                Some("station_name")
            } else {
                None
            };
            let time_key = if grp.arrays.contains_key("dat") {
                Some("dat")
            } else if grp.arrays.contains_key("cycle_time") {
                Some("cycle_time")
            } else if grp.arrays.contains_key("time") {
                Some("time")
            } else {
                None
            };

            let ids_vec: Option<Vec<String>> = if let Some(ik) = id_key {
                if let Ok(raw) = store.read_array_full_raw(grp, &grp.arrays[ik]).await {
                    decode_bytes_to_strings(&raw, &grp.arrays[ik].dtype).ok()
                } else {
                    None
                }
            } else {
                None
            };

            if let Some(ref iv) = ids_vec {
                for id in iv {
                    let s = id.trim();
                    if !s.is_empty()
                        && !s.eq_ignore_ascii_case("nan")
                        && !s.eq_ignore_ascii_case("none")
                        && !s.eq_ignore_ascii_case("<na>")
                    {
                        unique_ids.insert(s.to_string());
                    }
                }
            }

            if let Some(tk) = time_key {
                if let Ok(raw) = store.read_array_full_raw(grp, &grp.arrays[tk]).await {
                    if let Ok(tvals) = decode_bytes_to_i64(&raw, &grp.arrays[tk].dtype) {
                        for (idx, &t) in tvals.iter().enumerate() {
                            if t == i64::MIN {
                                continue;
                            }
                            if let Some(req_id) = bmkgid {
                                let matches = ids_vec
                                    .as_ref()
                                    .and_then(|v| v.get(idx))
                                    .is_some_and(|s| s.trim() == req_id);
                                if !matches {
                                    continue;
                                }
                            }
                            min_t = Some(min_t.map_or(t, |cur| cur.min(t)));
                            max_t = Some(max_t.map_or(t, |cur| cur.max(t)));
                        }
                    }
                }
            }
        }

        let bmkgid_list: Vec<String> = if let Some(req_id) = bmkgid {
            if unique_ids.contains(req_id) {
                vec![req_id.to_string()]
            } else {
                return Err(ApiError::not_found(format!(
                    "The BMKG ID: '{req_id}' is not found"
                )));
            }
        } else {
            unique_ids.into_iter().collect()
        };

        let starttime_val = min_t
            .and_then(ns_to_datetime_utc)
            .map(|dt| Value::String(dt.to_rfc2822()))
            .or_else(|| {
                cfg.datasets
                    .find_obs(dn)
                    .map(|c| format_rfc2822_or_iso(&c.starttime))
            })
            .unwrap_or(Value::Null);

        let time_update_val = max_t
            .and_then(ns_to_datetime_utc)
            .map(|dt| Value::String(dt.to_rfc2822()))
            .unwrap_or(Value::Null);

        return Ok(Some(json!({
            "dataname": dn,
            "starttime": starttime_val,
            "time_update": time_update_val,
            "bmkgid_list": bmkgid_list,
            "variables": vars,
        })));
    }

    Ok(None)
}

pub async fn get_metadata2(
    store: &Arc<S3ZarrStore>,
    cfg: &AppConfig,
    datatype: &str,
    dataname: &str,
) -> Result<Value, ApiError> {
    let dt = datatype.trim().to_lowercase();
    let dn = dataname.trim();
    let key = match dt.as_str() {
        "model" | "obs" => format!("datalake/{dt}/collections/{dn}/.zcollection"),
        "grid" => format!("datalake/grid/collections/radar/{dn}/.zcollection"),
        _ => return Err(ApiError::bad_request(format!("Invalid datatype: {dt}"))),
    };

    let bytes = store
        .get_raw_object(&key)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::not_found(format!(".zcollection not found for {dt}/{dn}")))?;

    let mut meta: Value = serde_json::from_slice(&bytes)
        .map_err(|e| ApiError::internal(format!("Invalid JSON in .zcollection: {e}")))?;

    if dt == "obs" && cfg.datasets.is_known_obs(dn) {
        if let Some(vars) = meta
            .get_mut("dataset")
            .and_then(|d| d.get_mut("variables"))
            .and_then(|v| v.as_array_mut())
        {
            let has_status = vars
                .iter()
                .any(|v| v.get("name").and_then(|n| n.as_str()) == Some("status_data"));
            if !has_status {
                vars.push(json!({
                    "name": "status_data",
                    "dimensions": ["dat"],
                    "dtype": "<U15",
                    "comment": "Calculated status data"
                }));
            }
        }
    }

    Ok(meta)
}

async fn open_latest_partition(
    store: &Arc<S3ZarrStore>,
    datatype: &str,
    dataname: &str,
    max_attempts: usize,
) -> Option<Arc<ZarrGroupMeta>> {
    let base = if datatype == "model" {
        format!("datalake/model/collections/{dataname}")
    } else if datatype == "grid" {
        format!("datalake/grid/collections/radar/{dataname}")
    } else {
        return None;
    };

    let mut attempts = 0usize;
    for year_p in store.list_sorted_partitions(&base, "year=").await {
        for month_p in store.list_sorted_partitions(&year_p, "month=").await {
            if datatype == "grid" {
                attempts += 1;
                if let Ok(g) = store.open_group(&month_p).await {
                    return Some(g);
                }
                if attempts >= max_attempts {
                    return None;
                }
            } else {
                for day_p in store.list_sorted_partitions(&month_p, "day=").await {
                    attempts += 1;
                    if let Ok(g) = store.open_group(&day_p).await {
                        return Some(g);
                    }
                    if attempts >= max_attempts {
                        return None;
                    }
                }
            }
        }
    }
    None
}

fn format_rfc2822_or_iso(iso: &str) -> Value {
    if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(iso, "%Y-%m-%dT%H:%M:%S") {
        return Value::String(ndt.and_utc().to_rfc2822());
    }
    Value::String(iso.to_string())
}
