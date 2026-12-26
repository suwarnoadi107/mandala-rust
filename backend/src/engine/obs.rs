use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::Datelike;
use futures::stream::{self, StreamExt};

use crate::config::AppConfig;
use crate::engine::model_grid::apply_time_step;
use crate::engine::spatial::nearest_index_i64;
use crate::engine::types::{
    ns_to_datetime_utc, parse_coords, parse_timestamp_ns, round4, CoordInput, ObsColumn,
    ObsDataset, QueryParams,
};
use crate::error::ApiError;
use crate::zarr::codec::{
    decode_bytes_to_f64_with_fill, decode_bytes_to_i64, decode_bytes_to_strings,
};
use crate::zarr::metadata::{ZarrArrayMeta, ZarrDtype, ZarrGroupMeta};
use crate::zarr::reader::S3ZarrStore;

pub async fn fetch_obs(
    store: &Arc<S3ZarrStore>,
    cfg: &AppConfig,
    params: &QueryParams,
) -> Result<ObsDataset, ApiError> {
    let dataname = params.dataname.trim().to_string();
    let dn_lower = dataname.to_lowercase();
    if dataname.is_empty() {
        return Err(ApiError::not_found("Parameter 'dataname' is required."));
    }

    let mut single_time_ns: Option<i64> = None;
    let mut start_ns: Option<i64> = None;
    let mut end_ns: Option<i64> = None;
    let mut year_set: BTreeSet<i32> = BTreeSet::new();

    if let Some(t_raw) = params.time.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        if t_raw.contains(',') {
            for part in t_raw.split(',') {
                if let Some(ns) = parse_timestamp_ns(part) {
                    if let Some(dt) = ns_to_datetime_utc(ns) {
                        year_set.insert(dt.year());
                    }
                    if single_time_ns.is_none() {
                        single_time_ns = Some(ns);
                    }
                }
            }
        } else if let Some(ns) = parse_timestamp_ns(t_raw) {
            if let Some(dt) = ns_to_datetime_utc(ns) {
                year_set.insert(dt.year());
            }
            single_time_ns = Some(ns);
        } else {
            return Err(ApiError::not_found(format!("Invalid time: {t_raw}")));
        }
    }

    if let (Some(st_raw), Some(et_raw)) = (
        params.starttime.as_deref().map(str::trim).filter(|s| !s.is_empty()),
        params.endtime.as_deref().map(str::trim).filter(|s| !s.is_empty()),
    ) {
        let s_ns = parse_timestamp_ns(st_raw)
            .ok_or_else(|| ApiError::not_found(format!("Invalid starttime: {st_raw}")))?;
        let e_ns = parse_timestamp_ns(et_raw)
            .ok_or_else(|| ApiError::not_found(format!("Invalid endtime: {et_raw}")))?;
        let sy = ns_to_datetime_utc(s_ns)
            .ok_or_else(|| ApiError::not_found("Invalid starttime"))?
            .year();
        let ey = ns_to_datetime_utc(e_ns)
            .ok_or_else(|| ApiError::not_found("Invalid endtime"))?
            .year();
        year_set.clear();
        for y in sy..=ey {
            year_set.insert(y);
        }
        start_ns = Some(s_ns);
        end_ns = Some(e_ns);
    }

    if year_set.is_empty() {
        return Err(ApiError::not_found(
            "Parameter 'time' or both 'starttime' and 'endtime' must be provided.",
        ));
    }

    let years: Vec<i32> = year_set.into_iter().collect();
    let var_filter: Option<Vec<String>> = params.var.as_deref().map(|v| {
        v.split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    });
    let bmkgid = params
        .bmkgid
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    let obs_cfg = cfg.datasets.find_obs(&dataname).cloned();

    // Process each year concurrently with retry on transient live-append mismatch
    let results: Vec<Result<Option<ObsDataset>, ApiError>> = stream::iter(years)
        .map(|yr| {
            let store = store.clone();
            let dataname = dataname.clone();
            let dn_lower = dn_lower.clone();
            let var_filter = var_filter.clone();
            let bmkgid = bmkgid.clone();
            let obs_cfg = obs_cfg.clone();
            async move {
                for attempt in 0..2 {
                    match process_obs_year_once(
                        &store,
                        &dataname,
                        &dn_lower,
                        yr,
                        start_ns,
                        end_ns,
                        bmkgid.as_deref(),
                        var_filter.as_deref(),
                        obs_cfg.as_ref(),
                    )
                    .await
                    {
                        Ok(v) => return Ok(v),
                        Err(e) if attempt == 0 && e.to_string().to_lowercase().contains("cannot reshape") => {
                            tracing::warn!(
                                "Detected concurrent Zarr append reshape mismatch on obs/{}/year={}, retrying: {}",
                                dataname,
                                yr,
                                e
                            );
                            tokio::time::sleep(Duration::from_millis(300)).await;
                        }
                        Err(e) => return Err(e),
                    }
                }
                Ok(None)
            }
        })
        .buffered(cfg.s3_worker_obs)
        .collect()
        .await;

    let mut datasets: Vec<ObsDataset> = Vec::new();
    for r in results {
        match r {
            Ok(Some(d)) if d.row_count > 0 => datasets.push(d),
            Ok(_) => {}
            Err(e) => return Err(e),
        }
    }

    if datasets.is_empty() {
        return Err(ApiError::not_found(
            "No data found for the requested time range.",
        ));
    }

    // Concatenate datasets across years
    let mut combined = datasets.remove(0);
    for ds in datasets {
        combined.row_count += ds.row_count;
        for (k, col) in ds.columns {
            if let Some(existing) = combined.columns.get_mut(&k) {
                existing.extend_from(col);
            }
        }
    }

    if combined.row_count == 0 {
        return Err(ApiError::not_found(
            "No station data found matching the requested spatial bounds.",
        ));
    }

    // Single `time` nearest match
    if let Some(t_ns) = single_time_ns {
        if let Some(ObsColumn::TimeNs(tvals)) = combined.columns.get("time") {
            let nearest_idx = nearest_index_i64(tvals, t_ns).ok_or_else(|| {
                ApiError::not_found("No data found for the requested time range after spatial filtering.")
            })?;
            let target_t = tvals[nearest_idx];
            let keep: Vec<usize> = tvals
                .iter()
                .enumerate()
                .filter(|(_, &t)| t == target_t)
                .map(|(i, _)| i)
                .collect();
            combined = filter_obs_rows(combined, &keep);
        }
    }

    // Spatial point / bbox filters
    let lat_in = parse_coords(params.lat.as_deref());
    let lon_in = parse_coords(params.lon.as_deref());

    match (lat_in, lon_in) {
        (Some(CoordInput::Single(la)), Some(CoordInput::Single(lo))) => {
            if let (Some(ObsColumn::Float(lats)), Some(ObsColumn::Float(lons))) =
                (combined.columns.get("lat"), combined.columns.get("lon"))
            {
                if let Some((best_i, _)) = lats
                    .iter()
                    .zip(lons.iter())
                    .enumerate()
                    .min_by(|(_, (a_la, a_lo)), (_, (b_la, b_lo))| {
                        let da = (*a_la - la).powi(2) + (*a_lo - lo).powi(2);
                        let db = (*b_la - la).powi(2) + (*b_lo - lo).powi(2);
                        da.partial_cmp(&db).unwrap_or(std::cmp::Ordering::Equal)
                    })
                {
                    combined = filter_obs_rows(combined, &[best_i]);
                }
            }
        }
        (Some(CoordInput::Single(la)), None) => {
            if let Some(ObsColumn::Float(lats)) = combined.columns.get("lat") {
                if let Some((best_i, _)) = lats.iter().enumerate().min_by(|(_, a), (_, b)| {
                    (*a - la)
                        .abs()
                        .partial_cmp(&(*b - la).abs())
                        .unwrap_or(std::cmp::Ordering::Equal)
                }) {
                    combined = filter_obs_rows(combined, &[best_i]);
                }
            }
        }
        (None, Some(CoordInput::Single(lo))) => {
            if let Some(ObsColumn::Float(lons)) = combined.columns.get("lon") {
                if let Some((best_i, _)) = lons.iter().enumerate().min_by(|(_, a), (_, b)| {
                    (*a - lo)
                        .abs()
                        .partial_cmp(&(*b - lo).abs())
                        .unwrap_or(std::cmp::Ordering::Equal)
                }) {
                    combined = filter_obs_rows(combined, &[best_i]);
                }
            }
        }
        _ => {}
    }

    if params.minlat.is_some() || params.maxlat.is_some() {
        if let Some(ObsColumn::Float(lats)) = combined.columns.get("lat") {
            let (lo, hi) = match (params.minlat, params.maxlat) {
                (Some(a), Some(b)) => (Some(a.min(b)), Some(a.max(b))),
                (a, b) => (a, b),
            };
            let keep: Vec<usize> = lats
                .iter()
                .enumerate()
                .filter(|(_, &v)| lo.is_none_or(|m| v >= m) && hi.is_none_or(|m| v <= m))
                .map(|(i, _)| i)
                .collect();
            combined = filter_obs_rows(combined, &keep);
        }
    }

    if params.minlon.is_some() || params.maxlon.is_some() {
        if let Some(ObsColumn::Float(lons)) = combined.columns.get("lon") {
            let (lo, hi) = match (params.minlon, params.maxlon) {
                (Some(a), Some(b)) => (Some(a.min(b)), Some(a.max(b))),
                (a, b) => (a, b),
            };
            let keep: Vec<usize> = lons
                .iter()
                .enumerate()
                .filter(|(_, &v)| lo.is_none_or(|m| v >= m) && hi.is_none_or(|m| v <= m))
                .map(|(i, _)| i)
                .collect();
            combined = filter_obs_rows(combined, &keep);
        }
    }

    // Apply time_step filter
    if let Some(ObsColumn::TimeNs(tvals)) = combined.columns.get("time").cloned() {
        let (_, keep) = apply_time_step(&tvals, params.time_step.as_deref(), &mut combined.attrs);
        if keep.len() != tvals.len() {
            combined = filter_obs_rows(combined, &keep);
        }
    }

    // Round floating columns to 4 decimals (excluding imei, seqnumber)
    for (col_name, col) in combined.columns.iter_mut() {
        if matches!(col_name.as_str(), "imei" | "seqnumber") {
            continue;
        }
        if let ObsColumn::Float(vals) = col {
            for v in vals.iter_mut() {
                *v = round4(*v);
            }
        }
    }

    Ok(combined)
}

#[allow(clippy::too_many_arguments)]
async fn process_obs_year_once(
    store: &Arc<S3ZarrStore>,
    dataname: &str,
    dn_lower: &str,
    year: i32,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    bmkgid: Option<&str>,
    var_filter: Option<&[String]>,
    obs_cfg: Option<&crate::config::ObsDatasetConfig>,
) -> Result<Option<ObsDataset>, ApiError> {
    let prefix = format!("datalake/obs/collections/{dataname}/year={year}");
    let group = match store.open_group(&prefix).await {
        Ok(g) => g,
        Err(e) => {
            tracing::debug!("Skipping obs partition {prefix}: {e}");
            return Ok(None);
        }
    };

    // Detect time column (`dat` > `cycle_time` > `time`)
    let raw_time_key = if group.arrays.contains_key("dat") {
        "dat"
    } else if group.arrays.contains_key("cycle_time") {
        "cycle_time"
    } else if group.arrays.contains_key("time") {
        "time"
    } else {
        return Ok(None);
    };

    let time_arr = &group.arrays[raw_time_key];
    let time_raw = store
        .read_array_full_raw(&group, time_arr)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let full_times = decode_bytes_to_i64(&time_raw, &time_arr.dtype)
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let n_total = full_times.len();
    if n_total == 0 {
        return Ok(None);
    }

    // 1. Early time-range filtering
    let mut keep_idx: Vec<usize> = if let (Some(s_ns), Some(e_ns)) = (start_ns, end_ns) {
        full_times
            .iter()
            .enumerate()
            .filter(|(_, &t)| t != i64::MIN && t >= s_ns && t <= e_ns)
            .map(|(i, _)| i)
            .collect()
    } else {
        (0..n_total).collect()
    };

    if keep_idx.is_empty() {
        return Ok(None);
    }

    // 2. Early bmkgid filtering & non-empty bmkg_id check
    let id_key = if group.arrays.contains_key("bmkg_id") {
        Some("bmkg_id")
    } else if group.arrays.contains_key("station_name") {
        Some("station_name")
    } else {
        None
    };

    let mut preloaded_cols: BTreeMap<String, ObsColumn> = BTreeMap::new();
    if let Some(ik) = id_key {
        let col = read_obs_column_indexed(store, &group, &group.arrays[ik], &keep_idx).await?;
        if let ObsColumn::Str(ref vals) = col {
            let mut local_keep = Vec::new();
            for (pos, s) in vals.iter().enumerate() {
                let s_trim = s.trim();
                let not_empty = !s_trim.is_empty() && !s_trim.eq_ignore_ascii_case("nan");
                let id_ok = bmkgid.is_none_or(|req| s_trim == req);
                if (ik != "bmkg_id" || not_empty) && id_ok {
                    local_keep.push(pos);
                }
            }
            if local_keep.is_empty() {
                return Ok(None);
            }
            keep_idx = local_keep.iter().map(|&p| keep_idx[p]).collect();
            preloaded_cols.insert(ik.to_string(), col.take_indices(&local_keep));
        }
    }

    // 3. Coordinate validity filtering (drop rows with NaN lon or lat)
    for coord_k in ["lon", "lat"] {
        if let Some(arr) = group.arrays.get(coord_k) {
            let col = read_obs_column_indexed(store, &group, arr, &keep_idx).await?;
            if let ObsColumn::Float(ref vals) = col {
                let local_keep: Vec<usize> = vals
                    .iter()
                    .enumerate()
                    .filter(|(_, &v)| v.is_finite())
                    .map(|(p, _)| p)
                    .collect();
                if local_keep.is_empty() {
                    return Ok(None);
                }
                if local_keep.len() != keep_idx.len() {
                    keep_idx = local_keep.iter().map(|&p| keep_idx[p]).collect();
                    for existing in preloaded_cols.values_mut() {
                        *existing = existing.take_indices(&local_keep);
                    }
                    preloaded_cols.insert(coord_k.to_string(), col.take_indices(&local_keep));
                } else {
                    preloaded_cols.insert(coord_k.to_string(), col);
                }
            }
        }
    }

    let n_kept = keep_idx.len();
    let kept_times: Vec<i64> = keep_idx.iter().map(|&i| full_times[i]).collect();

    // 4. Compute status_data according to obs dataset rules
    let status_col = compute_status_data(store, &group, dn_lower, obs_cfg, &keep_idx).await?;

    // 5. Determine which remaining columns to read
    let mut cols_to_read: Vec<String> = if let Some(vf) = var_filter {
        let mut keep_set: BTreeSet<String> = vf
            .iter()
            .filter(|v| group.arrays.contains_key(v.as_str()))
            .cloned()
            .collect();
        for req_k in ["bmkg_id", "lon", "lat", "cycle_time"] {
            if req_k != raw_time_key && group.arrays.contains_key(req_k) {
                keep_set.insert(req_k.to_string());
            }
        }
        // Only keep preloaded columns that are in keep_set (e.g. drop station_name when var filter active)
        preloaded_cols.retain(|k, _| keep_set.contains(k));
        keep_set.into_iter().collect()
    } else {
        group
            .arrays
            .keys()
            .filter(|k| k.as_str() != raw_time_key)
            .cloned()
            .collect()
    };

    cols_to_read.retain(|k| !preloaded_cols.contains_key(k) && k != "time" && k != "status_data");
    cols_to_read.sort();

    // Read needed columns concurrently
    let read_results: Vec<Result<(String, ObsColumn), ApiError>> = stream::iter(cols_to_read)
        .map(|col_name| {
            let store = store.clone();
            let group = group.clone();
            let keep_idx = keep_idx.clone();
            async move {
                let arr = &group.arrays[&col_name];
                // Skip non-1D arrays if any exist
                if arr.shape.len() != 1 || arr.shape[0] != n_total {
                    return Ok((col_name, ObsColumn::Str(vec![String::new(); keep_idx.len()])));
                }
                let col = read_obs_column_indexed(&store, &group, arr, &keep_idx).await?;
                Ok((col_name, col))
            }
        })
        .buffer_unordered(16)
        .collect()
        .await;

    let mut columns = preloaded_cols;
    columns.insert("time".to_string(), ObsColumn::TimeNs(kept_times));
    if let Some(sc) = status_col {
        columns.insert("status_data".to_string(), sc);
    }
    for r in read_results {
        let (k, col) = r?;
        columns.insert(k, col);
    }

    Ok(Some(ObsDataset {
        row_count: n_kept,
        columns,
        attrs: BTreeMap::new(),
    }))
}

async fn read_obs_column_indexed(
    store: &Arc<S3ZarrStore>,
    group: &ZarrGroupMeta,
    arr: &ZarrArrayMeta,
    keep_idx: &[usize],
) -> Result<ObsColumn, ApiError> {
    if keep_idx.is_empty() {
        return Ok(ObsColumn::Float(Vec::new()));
    }
    let min_i = *keep_idx.iter().min().unwrap();
    let max_i = *keep_idx.iter().max().unwrap() + 1;
    let raw = store
        .read_array_subset_raw(group, arr, &[(min_i, max_i)])
        .await
        .map_err(|e| ApiError::internal(format!("Failed reading obs array {}: {e}", arr.name)))?;

    let rel_indices: Vec<usize> = keep_idx.iter().map(|&i| i - min_i).collect();
    let col = match &arr.dtype {
        ZarrDtype::Datetime64Ns => {
            let v = decode_bytes_to_i64(&raw, &arr.dtype)
                .map_err(|e| ApiError::internal(e.to_string()))?;
            ObsColumn::TimeNs(rel_indices.iter().map(|&i| v[i]).collect())
        }
        ZarrDtype::F32 | ZarrDtype::F64 => {
            let v = decode_bytes_to_f64_with_fill(&raw, &arr.dtype, &arr.fill_value)
                .map_err(|e| ApiError::internal(e.to_string()))?;
            ObsColumn::Float(rel_indices.iter().map(|&i| v[i]).collect())
        }
        ZarrDtype::I8 | ZarrDtype::I16 | ZarrDtype::I32 | ZarrDtype::I64 => {
            let v = decode_bytes_to_i64(&raw, &arr.dtype)
                .map_err(|e| ApiError::internal(e.to_string()))?;
            let fv = arr.fill_value.as_i64();
            ObsColumn::Int(
                rel_indices
                    .iter()
                    .map(|&i| {
                        let x = v[i];
                        if fv.is_some_and(|f| x == f) {
                            None
                        } else {
                            Some(x)
                        }
                    })
                    .collect(),
            )
        }
        ZarrDtype::U8 | ZarrDtype::U16 | ZarrDtype::U32 | ZarrDtype::U64 => {
            let v = decode_bytes_to_f64_with_fill(&raw, &arr.dtype, &arr.fill_value)
                .map_err(|e| ApiError::internal(e.to_string()))?;
            let fv = arr.fill_value.as_u64();
            ObsColumn::UInt(
                rel_indices
                    .iter()
                    .map(|&i| {
                        let raw_val = v[i];
                        if !raw_val.is_finite() {
                            return None;
                        }
                        let x = raw_val as u64;
                        if fv.is_some_and(|f| x == f) {
                            None
                        } else {
                            Some(x)
                        }
                    })
                    .collect(),
            )
        }
        ZarrDtype::Bool => {
            ObsColumn::Bool(rel_indices.iter().map(|&i| raw.get(i).copied().unwrap_or(0) != 0).collect())
        }
        ZarrDtype::FixedUnicode(_) | ZarrDtype::FixedBytes(_) => {
            let v = decode_bytes_to_strings(&raw, &arr.dtype)
                .map_err(|e| ApiError::internal(e.to_string()))?;
            ObsColumn::Str(rel_indices.iter().map(|&i| v[i].clone()).collect())
        }
    };
    Ok(col)
}

async fn compute_status_data(
    store: &Arc<S3ZarrStore>,
    group: &ZarrGroupMeta,
    dn_lower: &str,
    obs_cfg: Option<&crate::config::ObsDatasetConfig>,
    keep_idx: &[usize],
) -> Result<Option<ObsColumn>, ApiError> {
    let n = keep_idx.len();
    let rule = obs_cfg
        .map(|c| c.status_rule.as_str())
        .unwrap_or(match dn_lower {
            "maws" | "vaws" => "qc_vars",
            "svp" => "svp",
            "arvor_i" | "arvor_c" => "arvor",
            _ => return Ok(None),
        });

    match rule {
        "qc_vars" => {
            let qc_list: Vec<String> = obs_cfg
                .map(|c| c.qc_vars.clone())
                .unwrap_or_default()
                .into_iter()
                .filter(|v| group.arrays.contains_key(v))
                .collect();

            if qc_list.is_empty() {
                return Ok(Some(ObsColumn::Str(vec!["no data".to_string(); n])));
            }

            let mut qc_vecs: Vec<Vec<f64>> = Vec::with_capacity(qc_list.len());
            for qv in &qc_list {
                let col = read_obs_column_indexed(store, group, &group.arrays[qv], keep_idx).await?;
                let floats = col_to_f64(&col);
                qc_vecs.push(floats);
            }

            let mut out = Vec::with_capacity(n);
            for i in 0..n {
                let mut all_1 = true;
                let mut all_9 = true;
                let mut has_bad = false;
                for qv in &qc_vecs {
                    let v = qv[i];
                    if v != 1.0 {
                        all_1 = false;
                    }
                    if v != 9.0 {
                        all_9 = false;
                    }
                    if v != 1.0 && v != 9.0 {
                        has_bad = true;
                    }
                }
                let status = if has_bad {
                    "bad data"
                } else if all_1 {
                    "good data"
                } else if all_9 {
                    "no data"
                } else {
                    "missing data"
                };
                out.push(status.to_string());
            }
            Ok(Some(ObsColumn::Str(out)))
        }
        "svp" => {
            if let Some(arr) = group.arrays.get("spd") {
                let col = read_obs_column_indexed(store, group, arr, keep_idx).await?;
                let spds = col_to_f64(&col);
                let out = spds
                    .into_iter()
                    .map(|v| {
                        if v.is_finite() && v > 0.0 {
                            "good speed".to_string()
                        } else {
                            "bad speed".to_string()
                        }
                    })
                    .collect();
                Ok(Some(ObsColumn::Str(out)))
            } else {
                Ok(Some(ObsColumn::Str(vec!["no speed".to_string(); n])))
            }
        }
        "arvor" => {
            if let (Some(lon_qc_arr), Some(lat_qc_arr)) =
                (group.arrays.get("lon_QC"), group.arrays.get("lat_QC"))
            {
                let lon_q = col_to_f64(&read_obs_column_indexed(store, group, lon_qc_arr, keep_idx).await?);
                let lat_q = col_to_f64(&read_obs_column_indexed(store, group, lat_qc_arr, keep_idx).await?);
                let out = lon_q
                    .into_iter()
                    .zip(lat_q)
                    .map(|(lo, la)| {
                        if lo == 1.0 && la == 1.0 {
                            "good position".to_string()
                        } else {
                            "bad position".to_string()
                        }
                    })
                    .collect();
                Ok(Some(ObsColumn::Str(out)))
            } else {
                Ok(Some(ObsColumn::Str(vec!["unknown position".to_string(); n])))
            }
        }
        _ => Ok(None),
    }
}

fn col_to_f64(col: &ObsColumn) -> Vec<f64> {
    match col {
        ObsColumn::Float(v) => v.clone(),
        ObsColumn::Int(v) => v.iter().map(|x| x.map(|n| n as f64).unwrap_or(f64::NAN)).collect(),
        ObsColumn::UInt(v) => v.iter().map(|x| x.map(|n| n as f64).unwrap_or(f64::NAN)).collect(),
        ObsColumn::Bool(v) => v.iter().map(|&x| if x { 1.0 } else { 0.0 }).collect(),
        ObsColumn::TimeNs(v) => v.iter().map(|&x| x as f64).collect(),
        ObsColumn::Str(v) => v.iter().map(|s| s.parse().unwrap_or(f64::NAN)).collect(),
    }
}

fn filter_obs_rows(ds: ObsDataset, keep: &[usize]) -> ObsDataset {
    let columns = ds
        .columns
        .into_iter()
        .map(|(k, col)| (k, col.take_indices(keep)))
        .collect();
    ObsDataset {
        row_count: keep.len(),
        columns,
        attrs: ds.attrs,
    }
}
