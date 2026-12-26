use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chrono::{Datelike, Duration as ChronoDuration, NaiveDate, Timelike};
use futures::stream::{self, StreamExt};

use crate::config::AppConfig;
use crate::engine::spatial::{
    bilinear_interp, build_polygon, compute_polygon_pixel_mask, haversine_km, interpolate_polyline,
    linspace, median_diff, nearest_index_f64, nearest_index_i64, slice_bounds_ascending,
    trilinear_interp,
};
use crate::engine::types::{
    ns_to_datetime_utc, parse_coords, parse_timestamp_ns, CoordInput, DimCoord, GridDataset,
    GridVar, QueryParams, ScalarCoord,
};
use crate::error::ApiError;
use crate::zarr::codec::{decode_bytes_to_f64, decode_bytes_to_f64_with_fill, decode_bytes_to_i64};
use crate::zarr::metadata::ZarrDtype;
use crate::zarr::reader::S3ZarrStore;

#[derive(Debug, Clone)]
struct VarSliceData {
    data: Vec<f64>,
    is_f32_source: bool,
    has_level: bool,
}

#[derive(Debug, Clone)]
struct PartitionSlice {
    times: Vec<i64>,
    levels: Option<Vec<f64>>,
    lats: Vec<f64>,
    lons: Vec<f64>,
    /// Variables normalized to shape `[nt, nl_or_1, ny, nx]` (or reduced when squeezed).
    vars: BTreeMap<String, VarSliceData>,
    has_level_dim: bool,
    level_has_coord: bool,
    squeeze_lat: Option<f64>,
    squeeze_lon: Option<f64>,
    scalar_lat: Option<f64>,
    scalar_lon: Option<f64>,
    extra_attrs: BTreeMap<String, String>,
}

pub async fn fetch_model_or_grid(
    store: &Arc<S3ZarrStore>,
    cfg: &AppConfig,
    params: &QueryParams,
) -> Result<GridDataset, ApiError> {
    let datatype = params.datatype.trim().to_lowercase();
    let dataname = params.dataname.trim().to_string();
    if dataname.is_empty() {
        return Err(ApiError::not_found("Parameter 'dataname' is required."));
    }

    let lat_in = parse_coords(params.lat.as_deref());
    let lon_in = parse_coords(params.lon.as_deref());
    let mode = params
        .mode
        .as_deref()
        .map(|m| m.trim().to_lowercase())
        .filter(|m| !m.is_empty());

    // Parse time / starttime / endtime
    let mut single_time_ns: Option<i64> = None;
    let mut time_list_ns: Option<Vec<i64>> = None;
    let mut start_ns: Option<i64> = None;
    let mut end_ns: Option<i64> = None;

    let mut date_range: Vec<NaiveDate> = Vec::new();
    let mut month_range: Vec<(i32, u32)> = Vec::new();

    if let Some(t_raw) = params.time.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        if t_raw.contains(',') {
            let parsed: Option<Vec<i64>> = t_raw.split(',').map(parse_timestamp_ns).collect();
            let list = parsed.ok_or_else(|| ApiError::not_found("Invalid time list parameter."))?;
            if list.is_empty() {
                return Err(ApiError::not_found("Empty time list parameter."));
            }
            let min_t = *list.iter().min().unwrap();
            let max_t = *list.iter().max().unwrap();
            let sd = ns_to_datetime_utc(min_t)
                .ok_or_else(|| ApiError::not_found("Invalid start timestamp"))?
                .date_naive();
            let ed = ns_to_datetime_utc(max_t)
                .ok_or_else(|| ApiError::not_found("Invalid end timestamp"))?
                .date_naive();
            date_range = build_date_range(sd, ed);
            month_range = build_month_range(sd, ed);
            time_list_ns = Some(list);
        } else {
            let t_ns = parse_timestamp_ns(t_raw)
                .ok_or_else(|| ApiError::not_found(format!("Invalid time parameter: {t_raw}")))?;
            let d = ns_to_datetime_utc(t_ns)
                .ok_or_else(|| ApiError::not_found("Invalid timestamp"))?
                .date_naive();
            date_range = vec![d];
            month_range = vec![(d.year(), d.month())];
            single_time_ns = Some(t_ns);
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
        let sd = ns_to_datetime_utc(s_ns)
            .ok_or_else(|| ApiError::not_found("Invalid starttime"))?
            .date_naive();
        let ed = ns_to_datetime_utc(e_ns)
            .ok_or_else(|| ApiError::not_found("Invalid endtime"))?
            .date_naive();
        date_range = build_date_range(sd, ed);
        month_range = build_month_range(sd, ed);
        start_ns = Some(s_ns);
        end_ns = Some(e_ns);
    }

    let partition_prefixes: Vec<String> = if datatype == "model" {
        if date_range.is_empty() {
            return Err(ApiError::not_found(
                "Parameter 'time' or both 'starttime' and 'endtime' must be provided.",
            ));
        }
        date_range
            .iter()
            .map(|d| {
                format!(
                    "datalake/model/collections/{dataname}/year={}/month={:02}/day={:02}",
                    d.year(),
                    d.month(),
                    d.day()
                )
            })
            .collect()
    } else {
        if month_range.is_empty() {
            return Err(ApiError::not_found(
                "Parameter 'time' or both 'starttime' and 'endtime' must be provided.",
            ));
        }
        month_range
            .iter()
            .map(|(y, m)| {
                format!("datalake/grid/collections/radar/{dataname}/year={y}/month={m:02}")
            })
            .collect()
    };

    let var_filter: Option<Vec<String>> = params.var.as_deref().map(|v| {
        v.split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    });

    let level_filter: Option<Vec<f64>> = match params.level.as_deref().map(str::trim) {
        Some(l) if !l.is_empty() => {
            let parsed: Option<Vec<f64>> = l
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| s.parse::<f64>().ok())
                .collect();
            Some(parsed.ok_or_else(|| ApiError::not_found("Invalid level parameter."))?)
        }
        _ => None,
    };

    // Validate list length early
    if let (Some(CoordInput::List(la)), Some(CoordInput::List(lo))) = (&lat_in, &lon_in) {
        if la.len() != lo.len() {
            return Err(ApiError::not_found(format!(
                "Latitude and Longitude lists must have the same length. Got {} lats and {} lons.",
                la.len(),
                lo.len()
            )));
        }
    }

    let grid_cfg = cfg.datasets.find_model_or_grid(&datatype, &dataname).cloned();

    // Fetch all partitions concurrently while keeping chronological order
    let results: Vec<Result<Option<PartitionSlice>, ApiError>> = stream::iter(partition_prefixes)
        .map(|prefix| {
            let store = store.clone();
            let grid_cfg = grid_cfg.clone();
            let var_filter = var_filter.clone();
            let level_filter = level_filter.clone();
            let lat_in = lat_in.clone();
            let lon_in = lon_in.clone();
            let mode = mode.clone();
            let minlat = params.minlat;
            let maxlat = params.maxlat;
            let minlon = params.minlon;
            let maxlon = params.maxlon;
            async move {
                process_partition(
                    &store,
                    &prefix,
                    grid_cfg.as_ref(),
                    var_filter.as_deref(),
                    level_filter.as_deref(),
                    lat_in.as_ref(),
                    lon_in.as_ref(),
                    minlat,
                    maxlat,
                    minlon,
                    maxlon,
                    start_ns,
                    end_ns,
                    mode.as_deref(),
                )
                .await
            }
        })
        .buffered(cfg.s3_worker_model)
        .collect()
        .await;

    let mut slices: Vec<PartitionSlice> = Vec::new();
    for r in results {
        match r {
            Ok(Some(ps)) => slices.push(ps),
            Ok(None) => {}
            Err(e) => return Err(e),
        }
    }

    if slices.is_empty() {
        return Err(ApiError::not_found(
            "No data found for the requested time range.",
        ));
    }

    // Concatenate along time, remove NaT and duplicate timestamps
    let first = &slices[0];
    let has_level_dim = first.has_level_dim;
    let level_has_coord = first.level_has_coord;
    let levels = first.levels.clone();
    let lats = first.lats.clone();
    let lons = first.lons.clone();
    let squeeze_lat = first.squeeze_lat;
    let squeeze_lon = first.squeeze_lon;
    let scalar_lat = first.scalar_lat;
    let scalar_lon = first.scalar_lon;
    let mut attrs = first.extra_attrs.clone();

    let nl = levels.as_ref().map(|v| v.len()).unwrap_or(1);
    let ny = lats.len().max(1);
    let nx = lons.len().max(1);
    let spatial_plane = nl * ny * nx;

    let mut all_times: Vec<i64> = Vec::new();
    let var_names: Vec<String> = first.vars.keys().cloned().collect();
    let mut concat_vars: BTreeMap<String, VarSliceData> = var_names
        .iter()
        .map(|vn| {
            let fv = &first.vars[vn];
            (
                vn.clone(),
                VarSliceData {
                    data: Vec::new(),
                    is_f32_source: fv.is_f32_source,
                    has_level: fv.has_level,
                },
            )
        })
        .collect();

    for ps in &slices {
        all_times.extend_from_slice(&ps.times);
        for vn in &var_names {
            if let Some(vsd) = ps.vars.get(vn) {
                concat_vars.get_mut(vn).unwrap().data.extend_from_slice(&vsd.data);
            }
        }
    }

    // Clean NaT and deduplicate times (preserving first occurrence, sorted by time like np.unique)
    let mut seen_times: BTreeMap<i64, usize> = BTreeMap::new();
    for (idx, &t) in all_times.iter().enumerate() {
        if t != i64::MIN {
            seen_times.entry(t).or_insert(idx);
        }
    }
    let unique_indices: Vec<usize> = seen_times.values().copied().collect();
    let times: Vec<i64> = seen_times.keys().copied().collect();
    for (_, vsd) in concat_vars.iter_mut() {
        let mut filtered = Vec::with_capacity(unique_indices.len() * spatial_plane);
        for &ti in &unique_indices {
            let off = ti * spatial_plane;
            filtered.extend_from_slice(&vsd.data[off..off + spatial_plane]);
        }
        vsd.data = filtered;
    }

    // Mode-specific post-concat processing (trajectory / tracktime / normal time selection)
    if mode.as_deref() == Some("trajectory") {
        let (Some(CoordInput::List(req_lats)), Some(CoordInput::List(req_lons))) = (&lat_in, &lon_in)
        else {
            return Err(ApiError::not_found(
                "For trajectory mode, lat and lon lists with >= 2 elements are required.",
            ));
        };
        if req_lats.len() < 2 || req_lats.len() != req_lons.len() {
            return Err(ApiError::not_found(
                "For trajectory mode, lat and lon lists must have the same length (>= 2).",
            ));
        }

        let res_lon = if lons.len() > 1 { median_diff(&lons) } else { 0.05 };
        let res_lat = if lats.len() > 1 { median_diff(&lats) } else { 0.05 };
        let mut res_spatial = (res_lon + res_lat) / 2.0;
        if res_spatial <= 0.0 || !res_spatial.is_finite() {
            res_spatial = 0.05;
        }

        let (_, _, line_len_deg, _) = interpolate_polyline(req_lons, req_lats, 2);
        let num_samples = if line_len_deg == 0.0 {
            1
        } else {
            ((line_len_deg / res_spatial).round() as usize + 1).max(2)
        };
        let (samp_lons, samp_lats, _, _) = interpolate_polyline(req_lons, req_lats, num_samples);

        let mut distances = Vec::with_capacity(num_samples);
        distances.push(0.0);
        let mut cum = 0.0;
        for i in 1..num_samples {
            cum += haversine_km(samp_lons[i - 1], samp_lats[i - 1], samp_lons[i], samp_lats[i]);
            distances.push(cum);
        }

        // Apply time filter on trajectory
        let time_sel_idx = select_time_indices_trajectory(
            &times,
            start_ns,
            end_ns,
            single_time_ns,
            time_list_ns.as_deref(),
        );
        let sel_times: Vec<i64> = time_sel_idx.iter().map(|&i| times[i]).collect();

        // Apply time_step filter
        let (final_times, step_mask) = apply_time_step(&sel_times, params.time_step.as_deref(), &mut attrs);
        let final_time_indices: Vec<usize> = step_mask.iter().map(|&i| time_sel_idx[i]).collect();

        let mut out_vars = BTreeMap::new();
        for (vn, vsd) in &concat_vars {
            let v_has_lvl = has_level_dim && vsd.has_level;
            let v_nl = if v_has_lvl { nl } else { 1 };
            let mut out = Vec::with_capacity(final_time_indices.len() * v_nl * num_samples);
            let plane_2d = ny * nx;
            for &ti in &final_time_indices {
                for li in 0..v_nl {
                    let base = ti * spatial_plane + li * plane_2d;
                    let slice_2d = &vsd.data[base..base + plane_2d];
                    for s in 0..num_samples {
                        out.push(bilinear_interp(&lats, &lons, slice_2d, samp_lats[s], samp_lons[s]));
                    }
                }
            }
            let (vdims, vshape) = if v_has_lvl {
                (
                    vec!["time".to_string(), "level".to_string(), "distance".to_string()],
                    vec![final_times.len(), nl, num_samples],
                )
            } else {
                (
                    vec!["time".to_string(), "distance".to_string()],
                    vec![final_times.len(), num_samples],
                )
            };
            out_vars.insert(
                vn.clone(),
                GridVar {
                    dims: vdims,
                    shape: vshape,
                    data: out,
                    is_f32_source: vsd.is_f32_source,
                },
            );
        }

        attrs.insert("extraction_mode".to_string(), "Trajectory Line".to_string());
        attrs.insert("spatial_resolution_deg".to_string(), res_spatial.to_string());

        let mut dims = vec![("time".to_string(), DimCoord::TimeNs(final_times))];
        if has_level_dim {
            let lvl_coord = if level_has_coord {
                DimCoord::Float(levels.unwrap_or_default())
            } else {
                DimCoord::IndexOnly(nl)
            };
            dims.push(("level".to_string(), lvl_coord));
        }
        dims.push(("distance".to_string(), DimCoord::Float(distances)));

        let mut traj_coords = BTreeMap::new();
        traj_coords.insert("lat".to_string(), ScalarCoord::FloatList(samp_lats));
        traj_coords.insert("lon".to_string(), ScalarCoord::FloatList(samp_lons));

        return Ok(GridDataset {
            dims,
            scalar_coords: traj_coords,
            variables: out_vars,
            attrs,
        });
    }

    if mode.as_deref() == Some("tracktime") {
        let (
            Some(CoordInput::List(req_lats)),
            Some(CoordInput::List(req_lons)),
            Some(req_times),
        ) = (&lat_in, &lon_in, &time_list_ns)
        else {
            return Err(ApiError::not_found(
                "For tracktime mode, lat, lon, and time lists must be provided and have the exact same number of elements.",
            ));
        };
        if !(req_lats.len() == req_lons.len() && req_lons.len() == req_times.len()) {
            return Err(ApiError::not_found(
                "For tracktime mode, lat, lon, and time lists must be provided and have the exact same number of elements.",
            ));
        }

        let n_traj = req_times.len();
        let nt = times.len();
        let plane_2d = ny * nx;
        let mut out_vars = BTreeMap::new();

        for (vn, vsd) in &concat_vars {
            let v_has_lvl = has_level_dim && vsd.has_level;
            let mut out = Vec::with_capacity(n_traj * if v_has_lvl { nl } else { 1 });
            if v_has_lvl {
                let mut level_bufs: Vec<Vec<f64>> = vec![Vec::with_capacity(nt * plane_2d); nl];
                for ti in 0..nt {
                    for li in 0..nl {
                        let base = ti * spatial_plane + li * plane_2d;
                        level_bufs[li].extend_from_slice(&vsd.data[base..base + plane_2d]);
                    }
                }
                for li in 0..nl {
                    for p in 0..n_traj {
                        out.push(trilinear_interp(
                            &times,
                            &lats,
                            &lons,
                            &level_bufs[li],
                            req_times[p],
                            req_lats[p],
                            req_lons[p],
                        ));
                    }
                }
                out_vars.insert(
                    vn.clone(),
                    GridVar {
                        dims: vec!["level".to_string(), "trajectory".to_string()],
                        shape: vec![nl, n_traj],
                        data: out,
                        is_f32_source: vsd.is_f32_source,
                    },
                );
            } else {
                // Extract first level plane across all times for 2D var
                let mut buf_2d = Vec::with_capacity(nt * plane_2d);
                for ti in 0..nt {
                    let base = ti * spatial_plane;
                    buf_2d.extend_from_slice(&vsd.data[base..base + plane_2d]);
                }
                for p in 0..n_traj {
                    out.push(trilinear_interp(
                        &times,
                        &lats,
                        &lons,
                        &buf_2d,
                        req_times[p],
                        req_lats[p],
                        req_lons[p],
                    ));
                }
                out_vars.insert(
                    vn.clone(),
                    GridVar {
                        dims: vec!["trajectory".to_string()],
                        shape: vec![n_traj],
                        data: out,
                        is_f32_source: vsd.is_f32_source,
                    },
                );
            }
        }

        attrs.insert("extraction_mode".to_string(), "TrackTime".to_string());
        let mut dims = Vec::new();
        if has_level_dim {
            let lvl_coord = if level_has_coord {
                DimCoord::Float(levels.unwrap_or_default())
            } else {
                DimCoord::IndexOnly(nl)
            };
            dims.push(("level".to_string(), lvl_coord));
        }
        dims.push(("trajectory".to_string(), DimCoord::IndexOnly(n_traj)));

        let mut tt_coords = BTreeMap::new();
        tt_coords.insert("lat".to_string(), ScalarCoord::FloatList(req_lats.clone()));
        tt_coords.insert("lon".to_string(), ScalarCoord::FloatList(req_lons.clone()));
        tt_coords.insert("time".to_string(), ScalarCoord::TimeNsList(req_times.clone()));

        return Ok(GridDataset {
            dims,
            scalar_coords: tt_coords,
            variables: out_vars,
            attrs,
        });
    }

    // Standard mode: time selection (nearest for single time, slice for starttime..endtime)
    let mut squeeze_time: Option<i64> = None;
    let time_indices: Vec<usize> = if let Some(t_ns) = single_time_ns.or_else(|| {
        time_list_ns
            .as_ref()
            .and_then(|l| l.first().copied())
    }) {
        let idx = nearest_index_i64(&times, t_ns)
            .ok_or_else(|| ApiError::not_found("No valid time values found."))?;
        squeeze_time = Some(times[idx]);
        vec![idx]
    } else if let (Some(s_ns), Some(e_ns)) = (start_ns, end_ns) {
        times
            .iter()
            .enumerate()
            .filter(|(_, &t)| t >= s_ns && t <= e_ns)
            .map(|(i, _)| i)
            .collect()
    } else {
        (0..times.len()).collect()
    };

    let filtered_times: Vec<i64> = time_indices.iter().map(|&i| times[i]).collect();
    let (final_times, step_idx) = if squeeze_time.is_none() {
        apply_time_step(&filtered_times, params.time_step.as_deref(), &mut attrs)
    } else {
        (filtered_times.clone(), (0..filtered_times.len()).collect())
    };
    let final_time_orig_indices: Vec<usize> = step_idx.iter().map(|&i| time_indices[i]).collect();

    // Build final dims, scalar coords, and variables
    let mut dims: Vec<(String, DimCoord)> = Vec::new();
    let mut scalar_coords: BTreeMap<String, ScalarCoord> = BTreeMap::new();

    if let Some(st) = squeeze_time {
        scalar_coords.insert("time".to_string(), ScalarCoord::TimeNs(st));
    } else {
        dims.push(("time".to_string(), DimCoord::TimeNs(final_times.clone())));
    }

    if has_level_dim {
        let lvl_coord = if level_has_coord {
            DimCoord::Float(levels.clone().unwrap_or_default())
        } else {
            DimCoord::IndexOnly(nl)
        };
        dims.push(("level".to_string(), lvl_coord));
    }

    if let Some(slat) = squeeze_lat.or(scalar_lat) {
        scalar_coords.insert("lat".to_string(), ScalarCoord::Float(slat));
    } else {
        dims.push(("lat".to_string(), DimCoord::Float(lats.clone())));
    }

    if let Some(slon) = squeeze_lon.or(scalar_lon) {
        scalar_coords.insert("lon".to_string(), ScalarCoord::Float(slon));
    } else {
        dims.push(("lon".to_string(), DimCoord::Float(lons.clone())));
    }

    let mut out_vars = BTreeMap::new();
    let plane_2d = ny * nx;
    for (vn, vsd) in concat_vars {
        let v_has_lvl = has_level_dim && vsd.has_level;
        let (v_dims, v_shape): (Vec<String>, Vec<usize>) = dims
            .iter()
            .filter(|(k, _)| v_has_lvl || k != "level")
            .map(|(k, c)| (k.clone(), c.len()))
            .unzip();

        let mut sliced = if v_has_lvl || !has_level_dim {
            let mut s = Vec::with_capacity(final_time_orig_indices.len() * spatial_plane);
            for &ti in &final_time_orig_indices {
                let off = ti * spatial_plane;
                s.extend_from_slice(&vsd.data[off..off + spatial_plane]);
            }
            s
        } else {
            // 2D variable inside a 3D dataset (e.g. `zeta` in `inaflows`): take plane li=0 only
            let mut s = Vec::with_capacity(final_time_orig_indices.len() * plane_2d);
            for &ti in &final_time_orig_indices {
                let off = ti * spatial_plane;
                s.extend_from_slice(&vsd.data[off..off + plane_2d]);
            }
            s
        };

        // Ensure sliced length matches product of v_shape
        let expected: usize = v_shape.iter().product::<usize>().max(1);
        if sliced.len() > expected {
            sliced.truncate(expected);
        }

        out_vars.insert(
            vn,
            GridVar {
                dims: v_dims,
                shape: v_shape,
                data: sliced,
                is_f32_source: vsd.is_f32_source,
            },
        );
    }

    Ok(GridDataset {
        dims,
        scalar_coords,
        variables: out_vars,
        attrs,
    })
}

#[allow(clippy::too_many_arguments)]
async fn process_partition(
    store: &Arc<S3ZarrStore>,
    prefix: &str,
    grid_cfg: Option<&crate::config::GridDatasetConfig>,
    var_filter: Option<&[String]>,
    level_filter: Option<&[f64]>,
    lat_in: Option<&CoordInput>,
    lon_in: Option<&CoordInput>,
    minlat: Option<f64>,
    maxlat: Option<f64>,
    minlon: Option<f64>,
    maxlon: Option<f64>,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    mode: Option<&str>,
) -> Result<Option<PartitionSlice>, ApiError> {
    let group = match store.open_group(prefix).await {
        Ok(g) => g,
        Err(e) => {
            tracing::debug!("Skipping unavailable partition {prefix}: {e}");
            return Ok(None);
        }
    };

    // Detect raw dimension names
    let raw_time_dim = if group.arrays.contains_key("TSTEP") {
        "TSTEP"
    } else if group.arrays.contains_key("time") {
        "time"
    } else {
        return Ok(None);
    };

    let raw_lat_dim = grid_cfg
        .map(|c| c.lat_dim.as_str())
        .filter(|d| group.dim_size(d).is_some())
        .or_else(|| {
            ["ROW", "lat", "latitude"]
                .into_iter()
                .find(|d| group.dim_size(d).is_some())
        })
        .ok_or_else(|| ApiError::internal(format!("Latitude dim not found in {prefix}")))?;

    let raw_lon_dim = grid_cfg
        .map(|c| c.lon_dim.as_str())
        .filter(|d| group.dim_size(d).is_some())
        .or_else(|| {
            ["COL", "lon", "longitude"]
                .into_iter()
                .find(|d| group.dim_size(d).is_some())
        })
        .ok_or_else(|| ApiError::internal(format!("Longitude dim not found in {prefix}")))?;

    let raw_level_dim: Option<&str> = grid_cfg
        .and_then(|c| c.level_dim.as_deref())
        .filter(|d| group.dim_size(d).is_some())
        .or_else(|| {
            ["LAY", "depth", "level"]
                .into_iter()
                .find(|d| group.dim_size(d).is_some())
        });

    let ny_full = group.dim_size(raw_lat_dim).unwrap_or(0);
    let nx_full = group.dim_size(raw_lon_dim).unwrap_or(0);

    // Build coordinate arrays
    let mut full_lats: Vec<f64> = if let Some(gc) = grid_cfg {
        linspace(gc.lat_min, gc.lat_max, ny_full)
    } else if let Some(arr) = group.arrays.get(raw_lat_dim) {
        let raw = store
            .read_array_full_raw(&group, arr)
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?;
        decode_bytes_to_f64(&raw, &arr.dtype).map_err(|e| ApiError::internal(e.to_string()))?
    } else {
        (0..ny_full).map(|i| i as f64).collect()
    };

    let flip_lat_data = grid_cfg.map(|c| c.flip_lat).unwrap_or(false);
    // Note: in Python `sega`, `lat_values = linspace(-8.7734, -8.4389)` then `isel(lat=::-1)` then `sortby("lat", ascending=True)`!
    // Wait: `isel(lat=::-1)` reverses BOTH lat coords AND data rows, then `sortby("lat", ascending=True)` sorts BOTH back!
    // So net effect on `sega` after `sortby("lat", ascending=True)` is actually identity if `linspace` is already ascending!
    // We still check monotonicity below for general datasets.
    let mut lat_reversed = false;
    if full_lats.len() > 1 && full_lats[0] > full_lats[full_lats.len() - 1] {
        full_lats.reverse();
        lat_reversed = true;
    }
    let _ = flip_lat_data;

    let mut full_lons: Vec<f64> = if let Some(gc) = grid_cfg {
        linspace(gc.lon_min, gc.lon_max, nx_full)
    } else if let Some(arr) = group.arrays.get(raw_lon_dim) {
        let raw = store
            .read_array_full_raw(&group, arr)
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?;
        decode_bytes_to_f64(&raw, &arr.dtype).map_err(|e| ApiError::internal(e.to_string()))?
    } else {
        (0..nx_full).map(|i| i as f64).collect()
    };
    let mut lon_reversed = false;
    if full_lons.len() > 1 && full_lons[0] > full_lons[full_lons.len() - 1] {
        full_lons.reverse();
        lon_reversed = true;
    }

    let (full_levels, level_has_coord): (Option<Vec<f64>>, bool) = if let Some(ld) = raw_level_dim {
        let nl_full = group.dim_size(ld).unwrap_or(0);
        if let Some(lvls) = grid_cfg.and_then(|c| c.levels.as_ref()) {
            if lvls.len() == nl_full {
                (Some(lvls.clone()), true)
            } else {
                (Some((0..nl_full).map(|i| i as f64).collect()), false)
            }
        } else if let Some(arr) = group.arrays.get(ld) {
            let raw = store
                .read_array_full_raw(&group, arr)
                .await
                .map_err(|e| ApiError::internal(e.to_string()))?;
            (
                Some(
                    decode_bytes_to_f64(&raw, &arr.dtype)
                        .map_err(|e| ApiError::internal(e.to_string()))?,
                ),
                true,
            )
        } else {
            (Some((0..nl_full).map(|i| i as f64).collect()), false)
        }
    } else {
        (None, false)
    };

    // Read time coordinate array
    let time_arr = group
        .arrays
        .get(raw_time_dim)
        .ok_or_else(|| ApiError::internal(format!("Missing time array {raw_time_dim}")))?;
    let time_raw = store
        .read_array_full_raw(&group, time_arr)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let full_times = decode_bytes_to_i64(&time_raw, &time_arr.dtype)
        .map_err(|e| ApiError::internal(e.to_string()))?;

    // Early time-slice filtering (unless tracktime needs full day for interpolation)
    let time_indices: Vec<usize> =
        if let (Some(s_ns), Some(e_ns)) = (start_ns, end_ns) {
            if mode != Some("tracktime") {
                let matched: Vec<usize> = full_times
                    .iter()
                    .enumerate()
                    .filter(|(_, &t)| t != i64::MIN && t >= s_ns && t <= e_ns)
                    .map(|(i, _)| i)
                    .collect();
                if matched.is_empty() {
                    (0..full_times.len()).collect()
                } else {
                    matched
                }
            } else {
                (0..full_times.len()).collect()
            }
        } else {
            (0..full_times.len()).collect()
        };

    let (t_slice_start, t_slice_end) = if time_indices.is_empty() {
        return Ok(None);
    } else {
        (
            *time_indices.iter().min().unwrap(),
            *time_indices.iter().max().unwrap() + 1,
        )
    };
    let slice_times: Vec<i64> = time_indices.iter().map(|&i| full_times[i]).collect();

    // Identify spatial data variables
    let coord_names: BTreeSet<&str> = [
        "TSTEP", "time", "ROW", "COL", "LAY", "lat", "lon", "latitude", "longitude", "depth",
        "level",
    ]
    .into_iter()
    .collect();

    let mut candidate_vars: Vec<String> = group
        .arrays
        .iter()
        .filter(|(name, arr)| {
            !coord_names.contains(name.as_str())
                && arr.dims.iter().any(|d| d == raw_lat_dim)
                && arr.dims.iter().any(|d| d == raw_lon_dim)
        })
        .map(|(name, _)| name.clone())
        .collect();
    candidate_vars.sort();

    if let Some(vf) = var_filter {
        let allowed: BTreeSet<&str> = vf.iter().map(String::as_str).collect();
        candidate_vars.retain(|v| allowed.contains(v.as_str()));
        if candidate_vars.is_empty() {
            return Err(ApiError::not_found("No valid variables found"));
        }
    }

    // Level selection
    let (sel_level_indices, sel_levels, has_level_dim) = if let Some(lf) = level_filter {
        let Some(ref flvls) = full_levels else {
            return Err(ApiError::not_found("level coordinate not found in dataset"));
        };
        let idxs: Vec<usize> = lf
            .iter()
            .filter_map(|&lv| nearest_index_f64(flvls, lv))
            .collect();
        let vals: Vec<f64> = idxs.iter().map(|&i| flvls[i]).collect();
        (idxs, Some(vals), true)
    } else if let Some(ref flvls) = full_levels {
        // Check if any selected variable actually has raw_level_dim
        let any_has_lvl = raw_level_dim.is_some_and(|ld| {
            candidate_vars
                .iter()
                .any(|vn| group.arrays[vn].dims.iter().any(|d| d == ld))
        });
        if any_has_lvl {
            ((0..flvls.len()).collect(), Some(flvls.clone()), true)
        } else {
            (vec![0], None, false)
        }
    } else {
        (vec![0], None, false)
    };

    // Determine spatial subset [y_start..y_end), [x_start..x_end) BEFORE reading S3 chunks!
    let mut y_start = 0usize;
    let mut y_end = ny_full;
    let mut x_start = 0usize;
    let mut x_end = nx_full;
    let mut squeeze_lat: Option<f64> = None;
    let mut squeeze_lon: Option<f64> = None;

    let is_traj_or_track = matches!(mode, Some("trajectory" | "tracktime"));
    if is_traj_or_track {
        if let (Some(CoordInput::List(la)), Some(CoordInput::List(lo))) = (lat_in, lon_in) {
            let miny = la.iter().copied().fold(f64::INFINITY, f64::min) - 0.1;
            let maxy = la.iter().copied().fold(f64::NEG_INFINITY, f64::max) + 0.1;
            let minx = lo.iter().copied().fold(f64::INFINITY, f64::min) - 0.1;
            let maxx = lo.iter().copied().fold(f64::NEG_INFINITY, f64::max) + 0.1;
            let (ys, ye) = slice_bounds_ascending(&full_lats, Some(miny), Some(maxy));
            let (xs, xe) = slice_bounds_ascending(&full_lons, Some(minx), Some(maxx));
            if ys < ye && xs < xe {
                y_start = ys;
                y_end = ye;
                x_start = xs;
                x_end = xe;
            }
        }
    } else {
        match (lat_in, lon_in) {
            (Some(CoordInput::Single(la)), Some(CoordInput::Single(lo))) => {
                if let Some(iy) = nearest_index_f64(&full_lats, *la) {
                    y_start = iy;
                    y_end = iy + 1;
                    squeeze_lat = Some(full_lats[iy]);
                }
                if let Some(ix) = nearest_index_f64(&full_lons, *lo) {
                    x_start = ix;
                    x_end = ix + 1;
                    squeeze_lon = Some(full_lons[ix]);
                }
            }
            (Some(CoordInput::Single(la)), None) => {
                if let Some(iy) = nearest_index_f64(&full_lats, *la) {
                    y_start = iy;
                    y_end = iy + 1;
                    squeeze_lat = Some(full_lats[iy]);
                }
            }
            (None, Some(CoordInput::Single(lo))) => {
                if let Some(ix) = nearest_index_f64(&full_lons, *lo) {
                    x_start = ix;
                    x_end = ix + 1;
                    squeeze_lon = Some(full_lons[ix]);
                }
            }
            (Some(CoordInput::List(la)), Some(CoordInput::List(lo))) if la.len() >= 2 => {
                let pad = 0.2;
                let miny = la.iter().copied().fold(f64::INFINITY, f64::min) - pad;
                let maxy = la.iter().copied().fold(f64::NEG_INFINITY, f64::max) + pad;
                let minx = lo.iter().copied().fold(f64::INFINITY, f64::min) - pad;
                let maxx = lo.iter().copied().fold(f64::NEG_INFINITY, f64::max) + pad;
                let (ys, ye) = slice_bounds_ascending(&full_lats, Some(miny), Some(maxy));
                let (xs, xe) = slice_bounds_ascending(&full_lons, Some(minx), Some(maxx));
                if ys < ye && xs < xe {
                    y_start = ys;
                    y_end = ye;
                    x_start = xs;
                    x_end = xe;
                }
            }
            _ => {}
        }

        // Apply minlat/maxlat/minlon/maxlon bounding box
        if minlat.is_some() || maxlat.is_some() {
            let (lo, hi) = match (minlat, maxlat) {
                (Some(a), Some(b)) => (Some(a.min(b)), Some(a.max(b))),
                (a, b) => (a, b),
            };
            let (ys, ye) = slice_bounds_ascending(&full_lats[y_start..y_end], lo, hi);
            y_end = y_start + ye;
            y_start += ys;
        }
        if minlon.is_some() || maxlon.is_some() {
            let (lo, hi) = match (minlon, maxlon) {
                (Some(a), Some(b)) => (Some(a.min(b)), Some(a.max(b))),
                (a, b) => (a, b),
            };
            let (xs, xe) = slice_bounds_ascending(&full_lons[x_start..x_end], lo, hi);
            x_end = x_start + xe;
            x_start += xs;
        }
    }

    if y_start >= y_end || x_start >= x_end {
        return Ok(None);
    }

    // Map ascending slice indices back to raw storage indices if reversed
    let raw_y_range = if lat_reversed {
        (ny_full - y_end, ny_full - y_start)
    } else {
        (y_start, y_end)
    };
    let raw_x_range = if lon_reversed {
        (nx_full - x_end, nx_full - x_start)
    } else {
        (x_start, x_end)
    };

    let (l_slice_start, l_slice_end) = if has_level_dim && !sel_level_indices.is_empty() {
        (
            *sel_level_indices.iter().min().unwrap(),
            *sel_level_indices.iter().max().unwrap() + 1,
        )
    } else {
        (0, 1)
    };

    let sub_lats: Vec<f64> = full_lats[y_start..y_end].to_vec();
    let sub_lons: Vec<f64> = full_lons[x_start..x_end].to_vec();
    let ny_sub = sub_lats.len();
    let nx_sub = sub_lons.len();
    let nt_sub = slice_times.len();
    let nl_sub = if has_level_dim {
        sel_level_indices.len()
    } else {
        1
    };

    // Fetch all requested variables concurrently
    let var_futs: Vec<_> = candidate_vars
        .into_iter()
        .map(|vn| {
            let store = store.clone();
            let group = group.clone();
            let time_indices = time_indices.clone();
            let sel_level_indices = sel_level_indices.clone();
            let raw_time_dim = raw_time_dim.to_string();
            let raw_lat_dim = raw_lat_dim.to_string();
            let raw_lon_dim = raw_lon_dim.to_string();
            let raw_level_dim = raw_level_dim.map(String::from);
            async move {
                let arr = &group.arrays[&vn];
                let mut slices = Vec::with_capacity(arr.dims.len());
                let mut dim_roles = Vec::with_capacity(arr.dims.len());
                for (d_idx, dname) in arr.dims.iter().enumerate() {
                    if dname == &raw_time_dim {
                        slices.push((t_slice_start, t_slice_end));
                        dim_roles.push(0u8); // time
                    } else if raw_level_dim.as_deref() == Some(dname.as_str()) {
                        let s = l_slice_start.min(arr.shape[d_idx]);
                        let e = l_slice_end.min(arr.shape[d_idx]).max(s);
                        slices.push((s, e));
                        dim_roles.push(1u8); // level
                    } else if dname == &raw_lat_dim {
                        slices.push(raw_y_range);
                        dim_roles.push(2u8); // lat
                    } else if dname == &raw_lon_dim {
                        slices.push(raw_x_range);
                        dim_roles.push(3u8); // lon
                    } else {
                        slices.push((0, arr.shape[d_idx]));
                        dim_roles.push(4u8); // extra
                    }
                }

                let raw_bytes = store
                    .read_array_subset_raw(&group, arr, &slices)
                    .await
                    .map_err(|e| ApiError::internal(format!("Failed reading {vn}: {e}")))?;
                let flat = decode_bytes_to_f64_with_fill(&raw_bytes, &arr.dtype, &arr.fill_value)
                    .map_err(|e| ApiError::internal(format!("Failed decoding {vn}: {e}")))?;

                let raw_shape: Vec<usize> = slices.iter().map(|(s, e)| e - s).collect();
                let raw_strides = c_strides(&raw_shape);

                // Reorder into canonical `[nt_sub, nl_sub, ny_sub, nx_sub]`
                let mut canonical = vec![f64::NAN; nt_sub * nl_sub * ny_sub * nx_sub];
                let t_pos = dim_roles.iter().position(|&r| r == 0);
                let l_pos = dim_roles.iter().position(|&r| r == 1);
                let y_pos = dim_roles.iter().position(|&r| r == 2);
                let x_pos = dim_roles.iter().position(|&r| r == 3);

                for (ti_out, &ti_orig) in time_indices.iter().enumerate() {
                    let ti_rel = ti_orig - t_slice_start;
                    for (li_out, &li_orig) in sel_level_indices.iter().enumerate() {
                        let li_rel = if has_level_dim {
                            li_orig - l_slice_start
                        } else {
                            0
                        };
                        for yi_out in 0..ny_sub {
                            let yi_raw = if lat_reversed { ny_sub - 1 - yi_out } else { yi_out };
                            for xi_out in 0..nx_sub {
                                let xi_raw = if lon_reversed { nx_sub - 1 - xi_out } else { xi_out };
                                let mut src_idx = 0usize;
                                if let Some(p) = t_pos {
                                    src_idx += ti_rel * raw_strides[p];
                                }
                                if let Some(p) = l_pos {
                                    if li_rel < raw_shape[p] {
                                        src_idx += li_rel * raw_strides[p];
                                    }
                                }
                                if let Some(p) = y_pos {
                                    src_idx += yi_raw * raw_strides[p];
                                }
                                if let Some(p) = x_pos {
                                    src_idx += xi_raw * raw_strides[p];
                                }
                                let dst_idx =
                                    ((ti_out * nl_sub + li_out) * ny_sub + yi_out) * nx_sub + xi_out;
                                if src_idx < flat.len() {
                                    canonical[dst_idx] = flat[src_idx];
                                }
                            }
                        }
                    }
                }

                let is_f32 = arr.dtype == ZarrDtype::F32;
                let var_has_level = l_pos.is_some();
                Ok::<_, ApiError>((
                    vn,
                    VarSliceData {
                        data: canonical,
                        is_f32_source: is_f32,
                        has_level: var_has_level,
                    },
                ))
            }
        })
        .collect();

    let fetched_vars: BTreeMap<String, VarSliceData> = stream::iter(var_futs)
        .buffer_unordered(8)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<BTreeMap<_, _>, _>>()?;

    // Handle Line / Polygon extraction per slice (matching Python `s3_utils.py`)
    let mut extra_attrs = BTreeMap::new();
    if !is_traj_or_track {
        if let (Some(CoordInput::List(la)), Some(CoordInput::List(lo))) = (lat_in, lon_in) {
            if la.len() == 2 && lo.len() == 2 {
                // Line average
                let res_lon = median_diff(&sub_lons);
                let res_lat = median_diff(&sub_lats);
                let avg_res = (res_lon + res_lat) / 2.0;
                let (_, _, line_len, (cx, cy)) = interpolate_polyline(lo, la, 2);
                let num_samples = (((line_len / avg_res).ceil() as usize) * 4).max(2);
                let (slons, slats, _, _) = interpolate_polyline(lo, la, num_samples);

                let mut reduced_vars = BTreeMap::new();
                let plane_2d = ny_sub * nx_sub;
                for (vn, vsd) in fetched_vars {
                    let mut out = Vec::with_capacity(nt_sub * nl_sub);
                    for ti in 0..nt_sub {
                        for li in 0..nl_sub {
                            let base = (ti * nl_sub + li) * plane_2d;
                            let grid_2d = &vsd.data[base..base + plane_2d];
                            let mut sum = 0.0;
                            let mut cnt = 0usize;
                            for s in 0..num_samples {
                                let v = bilinear_interp(&sub_lats, &sub_lons, grid_2d, slats[s], slons[s]);
                                if v.is_finite() {
                                    sum += v;
                                    cnt += 1;
                                }
                            }
                            out.push(if cnt > 0 { sum / cnt as f64 } else { f64::NAN });
                        }
                    }
                    reduced_vars.insert(
                        vn,
                        VarSliceData {
                            data: out,
                            is_f32_source: vsd.is_f32_source,
                            has_level: vsd.has_level,
                        },
                    );
                }

                extra_attrs.insert("title".to_string(), "Extracted Sub-data".to_string());
                extra_attrs.insert("extraction_mode".to_string(), "Line".to_string());
                extra_attrs.insert("lonlat".to_string(), "Centroid value".to_string());
                extra_attrs.insert(
                    "description".to_string(),
                    "Spatially averaged Line from original NetCDF".to_string(),
                );

                return Ok(Some(PartitionSlice {
                    times: slice_times,
                    levels: sel_levels,
                    lats: vec![cy],
                    lons: vec![cx],
                    vars: reduced_vars,
                    has_level_dim,
                    level_has_coord,
                    squeeze_lat: Some(cy),
                    squeeze_lon: Some(cx),
                    scalar_lat: Some(cy),
                    scalar_lon: Some(cx),
                    extra_attrs,
                }));
            } else if la.len() > 2 && lo.len() > 2 {
                if let Some(pm) = build_polygon(lo, la) {
                    let mask = compute_polygon_pixel_mask(&pm.polygon, &sub_lats, &sub_lons);
                    let any_in = mask.iter().any(|&b| b);
                    let plane_2d = ny_sub * nx_sub;

                    if mode == Some("masking") {
                        let mut masked_vars = BTreeMap::new();
                        for (vn, mut vsd) in fetched_vars {
                            if any_in {
                                for ti in 0..nt_sub {
                                    for li in 0..nl_sub {
                                        let base = (ti * nl_sub + li) * plane_2d;
                                        for p in 0..plane_2d {
                                            if !mask[p] {
                                                vsd.data[base + p] = f64::NAN;
                                            }
                                        }
                                    }
                                }
                            }
                            masked_vars.insert(vn, vsd);
                        }
                        extra_attrs.insert("title".to_string(), "Masked Sub-data".to_string());
                        extra_attrs.insert(
                            "extraction_mode".to_string(),
                            if any_in {
                                "Polygon Masking"
                            } else {
                                "Polygon Masking Fallback"
                            }
                            .to_string(),
                        );
                        extra_attrs.insert(
                            "description".to_string(),
                            "Spatially masked polygon region from original NetCDF".to_string(),
                        );

                        return Ok(Some(PartitionSlice {
                            times: slice_times,
                            levels: sel_levels,
                            lats: sub_lats,
                            lons: sub_lons,
                            vars: masked_vars,
                            has_level_dim,
                            level_has_coord,
                            squeeze_lat: None,
                            squeeze_lon: None,
                            scalar_lat: None,
                            scalar_lon: None,
                            extra_attrs,
                        }));
                    } else {
                        // Cosine-latitude weighted spatial average over polygon (with centroid fallback)
                        let (cx, cy) = pm.centroid;
                        let cos_w: Vec<f64> = sub_lats.iter().map(|&lat| lat.to_radians().cos()).collect();
                        let mut reduced_vars = BTreeMap::new();
                        let fallback_iy = nearest_index_f64(&sub_lats, cy).unwrap_or(0);
                        let fallback_ix = nearest_index_f64(&sub_lons, cx).unwrap_or(0);

                        for (vn, vsd) in fetched_vars {
                            let mut out = Vec::with_capacity(nt_sub * nl_sub);
                            for ti in 0..nt_sub {
                                for li in 0..nl_sub {
                                    let base = (ti * nl_sub + li) * plane_2d;
                                    if any_in {
                                        let mut w_sum = 0.0;
                                        let mut w_tot = 0.0;
                                        for iy in 0..ny_sub {
                                            let w = cos_w[iy];
                                            for ix in 0..nx_sub {
                                                let p = iy * nx_sub + ix;
                                                if mask[p] {
                                                    let v = vsd.data[base + p];
                                                    if v.is_finite() {
                                                        w_sum += v * w;
                                                        w_tot += w;
                                                    }
                                                }
                                            }
                                        }
                                        out.push(if w_tot > 0.0 { w_sum / w_tot } else { f64::NAN });
                                    } else {
                                        out.push(vsd.data[base + fallback_iy * nx_sub + fallback_ix]);
                                    }
                                }
                            }
                            reduced_vars.insert(
                                vn,
                                VarSliceData {
                                    data: out,
                                    is_f32_source: vsd.is_f32_source,
                                    has_level: vsd.has_level,
                                },
                            );
                        }

                        let mode_str = if any_in {
                            "Polygon"
                        } else {
                            "Polygon Centroid Fallback"
                        };
                        extra_attrs.insert("title".to_string(), "Extracted Sub-data".to_string());
                        extra_attrs.insert("extraction_mode".to_string(), mode_str.to_string());
                        extra_attrs.insert("lonlat".to_string(), "Centroid value".to_string());
                        extra_attrs.insert(
                            "description".to_string(),
                            format!("Spatially averaged {mode_str} from original NetCDF"),
                        );

                        return Ok(Some(PartitionSlice {
                            times: slice_times,
                            levels: sel_levels,
                            lats: vec![cy],
                            lons: vec![cx],
                            vars: reduced_vars,
                            has_level_dim,
                            level_has_coord,
                            squeeze_lat: Some(cy),
                            squeeze_lon: Some(cx),
                            scalar_lat: Some(cy),
                            scalar_lon: Some(cx),
                            extra_attrs,
                        }));
                    }
                }
            }
        }
    }

    Ok(Some(PartitionSlice {
        times: slice_times,
        levels: sel_levels,
        lats: sub_lats,
        lons: sub_lons,
        vars: fetched_vars,
        has_level_dim,
        level_has_coord,
        squeeze_lat,
        squeeze_lon,
        scalar_lat: None,
        scalar_lon: None,
        extra_attrs,
    }))
}

fn build_date_range(start: NaiveDate, end: NaiveDate) -> Vec<NaiveDate> {
    if start > end {
        return vec![start];
    }
    let mut out = Vec::new();
    let mut cur = start;
    while cur <= end {
        out.push(cur);
        cur += ChronoDuration::days(1);
    }
    out
}

fn build_month_range(start: NaiveDate, end: NaiveDate) -> Vec<(i32, u32)> {
    let mut y = start.year();
    let mut m = start.month();
    let ey = end.year();
    let em = end.month();
    let mut out = Vec::new();
    while (y, m) <= (ey, em) {
        out.push((y, m));
        if m == 12 {
            y += 1;
            m = 1;
        } else {
            m += 1;
        }
    }
    if out.is_empty() {
        out.push((start.year(), start.month()));
    }
    out
}

fn select_time_indices_trajectory(
    times: &[i64],
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    single_time_ns: Option<i64>,
    time_list_ns: Option<&[i64]>,
) -> Vec<usize> {
    if let (Some(s), Some(e)) = (start_ns, end_ns) {
        return times
            .iter()
            .enumerate()
            .filter(|(_, &t)| t >= s && t <= e)
            .map(|(i, _)| i)
            .collect();
    }
    if let Some(list) = time_list_ns {
        let set: BTreeSet<i64> = list.iter().copied().collect();
        let matched: Vec<usize> = times
            .iter()
            .enumerate()
            .filter(|(_, &t)| set.contains(&t))
            .map(|(i, _)| i)
            .collect();
        if !matched.is_empty() {
            return matched;
        }
    } else if let Some(t) = single_time_ns {
        if let Some(idx) = nearest_index_i64(times, t) {
            return vec![idx];
        }
    }
    (0..times.len()).collect()
}

pub fn apply_time_step(
    times: &[i64],
    time_step: Option<&str>,
    attrs: &mut BTreeMap<String, String>,
) -> (Vec<i64>, Vec<usize>) {
    let Some(raw) = time_step.map(str::trim).filter(|s| !s.is_empty()) else {
        return (times.to_vec(), (0..times.len()).collect());
    };
    let clean = raw.to_lowercase().replace('h', "");
    let Ok(step_val) = clean.trim().parse::<u32>() else {
        return (times.to_vec(), (0..times.len()).collect());
    };
    if step_val == 0 || times.is_empty() {
        return (times.to_vec(), (0..times.len()).collect());
    }

    let matched: Vec<usize> = times
        .iter()
        .enumerate()
        .filter(|(_, &ns)| {
            ns_to_datetime_utc(ns)
                .map(|dt| dt.hour() % step_val == 0)
                .unwrap_or(false)
        })
        .map(|(i, _)| i)
        .collect();

    attrs.insert("time_step".to_string(), format!("{step_val}-hourly"));
    attrs.insert(
        "time_step_filter".to_string(),
        format!("Filtered by hour multiple of {step_val} (kelipatan {step_val} jam)"),
    );

    if matched.is_empty() {
        (times.to_vec(), (0..times.len()).collect())
    } else {
        let filtered_times = matched.iter().map(|&i| times[i]).collect();
        (filtered_times, matched)
    }
}

fn c_strides(shape: &[usize]) -> Vec<usize> {
    let mut s = vec![1usize; shape.len()];
    for i in (0..shape.len().saturating_sub(1)).rev() {
        s[i] = s[i + 1] * shape[i + 1];
    }
    s
}
