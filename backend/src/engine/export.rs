use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Result};
use serde_json::{json, Value};
use tempfile::Builder;

use crate::engine::types::{
    format_ns_iso, round4, DimCoord, ExtractedDataset, GridDataset, ObsColumn, ObsDataset,
    ScalarCoord,
};
use crate::zarr::writer::{write_zarr_zip, ZarrVarWrite};

pub const TEMP_FILE_PREFIX: &str = "mandala_dl_";
static NETCDF_WRITE_LOCK: Mutex<()> = Mutex::new(());
static LAST_STALE_CLEANUP_SECS: AtomicU64 = AtomicU64::new(0);

/// RAII guard that removes a temporary file automatically on Drop.
pub struct TempFileGuard {
    pub path: PathBuf,
    armed: bool,
}

impl TempFileGuard {
    pub fn create(dir: Option<&str>, suffix: &str) -> Result<Self> {
        let mut builder = Builder::new();
        builder.prefix(TEMP_FILE_PREFIX).suffix(suffix);
        let named = match dir {
            Some(d) => {
                let _ = fs::create_dir_all(d);
                builder.tempfile_in(d)?
            }
            None => builder.tempfile()?,
        };
        let (_, path) = named.keep()?;
        Ok(Self { path, armed: true })
    }

    pub fn disarm(mut self) -> PathBuf {
        self.armed = false;
        self.path.clone()
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub fn cleanup_stale_temp_files(dir: Option<&str>, max_age_sec: u64, force: bool) {
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs();

    if !force {
        let prev = LAST_STALE_CLEANUP_SECS.load(Ordering::Relaxed);
        if now_secs.saturating_sub(prev) < 300 {
            return;
        }
        LAST_STALE_CLEANUP_SECS.store(now_secs, Ordering::Relaxed);
    }

    let target_dir = dir
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);

    let Ok(rd) = fs::read_dir(&target_dir) else {
        return;
    };
    for entry in rd.flatten() {
        let name = entry.file_name();
        let name_s = name.to_string_lossy();
        if !name_s.starts_with(TEMP_FILE_PREFIX) {
            continue;
        }
        if let Ok(meta) = entry.metadata() {
            if meta.is_file() {
                if let Ok(mtime) = meta.modified() {
                    let age = SystemTime::now()
                        .duration_since(mtime)
                        .unwrap_or(Duration::ZERO)
                        .as_secs();
                    if age > max_age_sec {
                        let _ = fs::remove_file(entry.path());
                    }
                }
            }
        }
    }
}

pub async fn export_dataset_to_file(
    ds: ExtractedDataset,
    format: &str,
    temp_dir: Option<String>,
) -> Result<(PathBuf, &'static str, &'static str)> {
    let fmt = format.trim().to_lowercase();
    let is_obs = matches!(ds, ExtractedDataset::Obs(_));

    let effective_fmt = if fmt == "zarr" {
        "zarr"
    } else if fmt == "csv" || (fmt.is_empty() && is_obs) {
        "csv"
    } else {
        "netcdf"
    };

    let (suffix, mime, ext) = match effective_fmt {
        "zarr" => (".zarr.zip", "application/zip", ".zarr.zip"),
        "csv" => (".csv", "text/csv", ".csv"),
        _ => (".nc", "application/x-netcdf", ".nc"),
    };

    let path = tokio::task::spawn_blocking(move || -> Result<PathBuf> {
        let guard = TempFileGuard::create(temp_dir.as_deref(), suffix)?;
        match (effective_fmt, ds) {
            ("csv", ExtractedDataset::Obs(obs)) => write_obs_csv(&guard.path, &obs)?,
            ("csv", ExtractedDataset::Grid(grid)) => write_grid_csv(&guard.path, &grid)?,
            ("zarr", ExtractedDataset::Grid(grid)) => write_grid_zarr(&guard.path, &grid)?,
            ("zarr", ExtractedDataset::Obs(obs)) => write_obs_zarr(&guard.path, &obs)?,
            (_, ExtractedDataset::Grid(grid)) => write_grid_netcdf(&guard.path, &grid)?,
            (_, ExtractedDataset::Obs(obs)) => write_obs_netcdf(&guard.path, &obs)?,
        }
        Ok(guard.disarm())
    })
    .await??;

    Ok((path, mime, ext))
}

fn write_obs_csv(path: &Path, obs: &ObsDataset) -> Result<()> {
    let file = File::create(path)?;
    let mut wtr = csv::Writer::from_writer(file);

    let headers: Vec<&String> = obs.columns.keys().collect();
    wtr.write_record(&headers)?;

    let mut row_buf: Vec<String> = Vec::with_capacity(headers.len());
    for i in 0..obs.row_count {
        row_buf.clear();
        for col_name in &headers {
            let exclude_round = matches!(col_name.as_str(), "imei" | "seqnumber");
            let cell = match &obs.columns[*col_name] {
                ObsColumn::TimeNs(v) => format_ns_iso(v[i]).unwrap_or_default(),
                ObsColumn::Float(v) => {
                    let x = v[i];
                    if x.is_finite() {
                        let y = if exclude_round { x } else { round4(x) };
                        y.to_string()
                    } else {
                        String::new()
                    }
                }
                ObsColumn::Int(v) => v[i].map(|x| x.to_string()).unwrap_or_default(),
                ObsColumn::UInt(v) => v[i].map(|x| x.to_string()).unwrap_or_default(),
                ObsColumn::Bool(v) => v[i].to_string(),
                ObsColumn::Str(v) => v[i].clone(),
            };
            row_buf.push(cell);
        }
        wtr.write_record(&row_buf)?;
    }
    wtr.flush()?;
    Ok(())
}

fn write_grid_csv(path: &Path, grid: &GridDataset) -> Result<()> {
    let file = File::create(path)?;
    let mut wtr = csv::Writer::from_writer(file);

    let dim_names: Vec<&String> = grid.dims.iter().map(|(k, _)| k).collect();
    let scalar_names: Vec<&String> = grid.scalar_coords.keys().collect();
    let var_names: Vec<&String> = grid.variables.keys().collect();

    let mut header: Vec<String> = Vec::new();
    for d in &dim_names {
        header.push((*d).clone());
    }
    for s in &scalar_names {
        header.push((*s).clone());
    }
    for v in &var_names {
        header.push((*v).clone());
    }
    wtr.write_record(&header)?;

    let shape: Vec<usize> = grid.dims.iter().map(|(_, c)| c.len()).collect();
    let total_rows: usize = shape.iter().product::<usize>().max(1);
    let mut strides = vec![1usize; shape.len()];
    for i in (0..shape.len().saturating_sub(1)).rev() {
        strides[i] = strides[i + 1] * shape[i + 1];
    }

    let scalar_strs: Vec<String> = scalar_names
        .iter()
        .map(|k| match &grid.scalar_coords[*k] {
            ScalarCoord::TimeNs(ns) => format_ns_iso(*ns).unwrap_or_default(),
            ScalarCoord::Float(v) => {
                if v.is_finite() {
                    v.to_string()
                } else {
                    String::new()
                }
            }
            ScalarCoord::Text(s) => s.clone(),
            ScalarCoord::FloatList(_) | ScalarCoord::TimeNsList(_) => String::new(),
        })
        .collect();

    let mut row_buf: Vec<String> = Vec::with_capacity(header.len());
    for flat_i in 0..total_rows {
        row_buf.clear();
        for (d_idx, (_, coord)) in grid.dims.iter().enumerate() {
            let idx = if shape[d_idx] > 0 {
                (flat_i / strides[d_idx]) % shape[d_idx]
            } else {
                0
            };
            let s = match coord {
                DimCoord::TimeNs(v) => format_ns_iso(v[idx]).unwrap_or_default(),
                DimCoord::Float(v) => v[idx].to_string(),
                DimCoord::IndexOnly(_) => idx.to_string(),
            };
            row_buf.push(s);
        }
        row_buf.extend(scalar_strs.iter().cloned());
        for vn in &var_names {
            let gv = &grid.variables[*vn];
            let val = gv.data.get(flat_i).copied().unwrap_or(f64::NAN);
            row_buf.push(if val.is_finite() {
                val.to_string()
            } else {
                String::new()
            });
        }
        wtr.write_record(&row_buf)?;
    }

    wtr.flush()?;
    Ok(())
}

fn write_grid_netcdf(path: &Path, grid: &GridDataset) -> Result<()> {
    let _guard = NETCDF_WRITE_LOCK
        .lock()
        .map_err(|_| anyhow!("NetCDF write mutex poisoned"))?;

    let mut file = netcdf::create(path)?;

    for (k, v) in &grid.attrs {
        let _ = file.add_attribute(k, v.as_str());
    }

    for (dim_name, coord) in &grid.dims {
        let len = coord.len();
        file.add_dimension(dim_name, len)?;
        match coord {
            DimCoord::TimeNs(vals) => {
                let mut v = file.add_variable::<i64>(dim_name, &[dim_name.as_str()])?;
                let secs: Vec<i64> = vals.iter().map(|&ns| ns / 1_000_000_000).collect();
                v.put_values(&secs, ..)?;
                v.put_attribute("units", "seconds since 1970-01-01 00:00:00")?;
                v.put_attribute("calendar", "proleptic_gregorian")?;
            }
            DimCoord::Float(vals) => {
                let mut v = file.add_variable::<f64>(dim_name, &[dim_name.as_str()])?;
                v.put_values(vals, ..)?;
                if dim_name == "distance" {
                    v.put_attribute("units", "km")?;
                    v.put_attribute("long_name", "Distance along trajectory line")?;
                }
            }
            DimCoord::IndexOnly(_) => {}
        }
    }

    let mut scalar_coord_names: Vec<&str> = Vec::new();
    for (name, sc) in &grid.scalar_coords {
        match sc {
            ScalarCoord::Float(val) => {
                let mut v = file.add_variable::<f64>(name, &[])?;
                v.put_value(*val, ())?;
                scalar_coord_names.push(name.as_str());
            }
            ScalarCoord::TimeNs(ns) => {
                let mut v = file.add_variable::<i64>(name, &[])?;
                v.put_value(ns / 1_000_000_000, ())?;
                v.put_attribute("units", "seconds since 1970-01-01 00:00:00")?;
                v.put_attribute("calendar", "proleptic_gregorian")?;
                scalar_coord_names.push(name.as_str());
            }
            ScalarCoord::Text(s) => {
                let _ = file.add_attribute(name, s.as_str());
            }
            ScalarCoord::FloatList(_) | ScalarCoord::TimeNsList(_) => {}
        }
    }
    let coords_attr = scalar_coord_names.join(" ");

    for (var_name, gv) in &grid.variables {
        let dim_refs: Vec<&str> = gv.dims.iter().map(String::as_str).collect();
        let exclude_f32 = matches!(
            var_name.as_str(),
            "lat" | "lon" | "latitude" | "longitude" | "level" | "depth" | "distance" | "imei" | "seqnumber"
        );
        if exclude_f32 {
            let mut v = file.add_variable::<f64>(var_name, &dim_refs)?;
            let _ = v.set_compression(1, true);
            let _ = v.set_fill_value(f64::NAN);
            if !coords_attr.is_empty() {
                let _ = v.put_attribute("coordinates", coords_attr.as_str());
            }
            v.put_values(&gv.data, ..)?;
        } else {
            let mut v = file.add_variable::<f32>(var_name, &dim_refs)?;
            let _ = v.set_compression(1, true);
            let _ = v.set_fill_value(f32::NAN);
            if !coords_attr.is_empty() {
                let _ = v.put_attribute("coordinates", coords_attr.as_str());
            }
            let f32_vals: Vec<f32> = gv.data.iter().map(|&x| x as f32).collect();
            v.put_values(&f32_vals, ..)?;
        }
    }

    file.sync()?;
    Ok(())
}

fn write_obs_netcdf(path: &Path, obs: &ObsDataset) -> Result<()> {
    let _guard = NETCDF_WRITE_LOCK
        .lock()
        .map_err(|_| anyhow!("NetCDF write mutex poisoned"))?;

    let mut file = netcdf::create(path)?;
    for (k, v) in &obs.attrs {
        let _ = file.add_attribute(k, v.as_str());
    }

    file.add_dimension("time", obs.row_count)?;

    for (col_name, col) in &obs.columns {
        let exclude_f32 = matches!(
            col_name.as_str(),
            "lat" | "lon" | "latitude" | "longitude" | "level" | "depth" | "distance" | "imei" | "seqnumber"
        );
        match col {
            ObsColumn::TimeNs(vals) => {
                let mut v = file.add_variable::<i64>(col_name, &["time"])?;
                let secs: Vec<i64> = vals.iter().map(|&ns| ns / 1_000_000_000).collect();
                v.put_values(&secs, ..)?;
                v.put_attribute("units", "seconds since 1970-01-01 00:00:00")?;
                v.put_attribute("calendar", "proleptic_gregorian")?;
            }
            ObsColumn::Float(vals) => {
                if exclude_f32 {
                    let mut v = file.add_variable::<f64>(col_name, &["time"])?;
                    let _ = v.set_compression(1, true);
                    let _ = v.set_fill_value(f64::NAN);
                    v.put_values(vals, ..)?;
                } else {
                    let mut v = file.add_variable::<f32>(col_name, &["time"])?;
                    let _ = v.set_compression(1, true);
                    let _ = v.set_fill_value(f32::NAN);
                    let f32_vals: Vec<f32> = vals.iter().map(|&x| x as f32).collect();
                    v.put_values(&f32_vals, ..)?;
                }
            }
            ObsColumn::Int(vals) => {
                let mut v = file.add_variable::<i64>(col_name, &["time"])?;
                let _ = v.set_compression(1, true);
                let flat: Vec<i64> = vals.iter().map(|x| x.unwrap_or(i64::MIN)).collect();
                v.put_values(&flat, ..)?;
            }
            ObsColumn::UInt(vals) => {
                let mut v = file.add_variable::<u64>(col_name, &["time"])?;
                let _ = v.set_compression(1, true);
                let flat: Vec<u64> = vals.iter().map(|x| x.unwrap_or(u64::MAX)).collect();
                v.put_values(&flat, ..)?;
            }
            ObsColumn::Bool(vals) => {
                let mut v = file.add_variable::<u8>(col_name, &["time"])?;
                let _ = v.set_compression(1, true);
                let bytes: Vec<u8> = vals.iter().map(|&b| u8::from(b)).collect();
                v.put_values(&bytes, ..)?;
            }
            ObsColumn::Str(vals) => {
                let mut v = file.add_variable_with_type(
                    col_name,
                    &["time"],
                    &netcdf::types::NcVariableType::String,
                )?;
                for (idx, s) in vals.iter().enumerate() {
                    v.put_string(s, idx)?;
                }
            }
        }
    }

    file.sync()?;
    Ok(())
}

fn write_grid_zarr(path: &Path, grid: &GridDataset) -> Result<()> {
    let mut vars: Vec<ZarrVarWrite<'_>> = Vec::new();

    for (dim_name, coord) in &grid.dims {
        match coord {
            DimCoord::TimeNs(vals) => {
                let mut bytes = Vec::with_capacity(vals.len() * 8);
                for &ns in vals {
                    bytes.extend_from_slice(&(ns / 1_000_000_000).to_le_bytes());
                }
                let mut attrs = BTreeMap::new();
                attrs.insert("units".to_string(), json!("seconds since 1970-01-01 00:00:00"));
                attrs.insert("calendar".to_string(), json!("proleptic_gregorian"));
                vars.push(ZarrVarWrite {
                    name: dim_name,
                    dims: vec![dim_name.clone()],
                    shape: vec![vals.len()],
                    dtype: "<i8",
                    fill_value: Value::Null,
                    data: bytes,
                    attrs,
                });
            }
            DimCoord::Float(vals) => {
                let mut bytes = Vec::with_capacity(vals.len() * 8);
                for &x in vals {
                    bytes.extend_from_slice(&x.to_le_bytes());
                }
                vars.push(ZarrVarWrite {
                    name: dim_name,
                    dims: vec![dim_name.clone()],
                    shape: vec![vals.len()],
                    dtype: "<f8",
                    fill_value: json!("NaN"),
                    data: bytes,
                    attrs: BTreeMap::new(),
                });
            }
            DimCoord::IndexOnly(_) => {}
        }
    }

    for (var_name, gv) in &grid.variables {
        let mut bytes = Vec::with_capacity(gv.data.len() * 4);
        for &x in &gv.data {
            bytes.extend_from_slice(&(x as f32).to_le_bytes());
        }
        vars.push(ZarrVarWrite {
            name: var_name,
            dims: gv.dims.clone(),
            shape: gv.shape.clone(),
            dtype: "<f4",
            fill_value: json!("NaN"),
            data: bytes,
            attrs: BTreeMap::new(),
        });
    }

    write_zarr_zip(path, &grid.attrs, &vars)
}

fn write_obs_zarr(path: &Path, obs: &ObsDataset) -> Result<()> {
    let mut vars: Vec<ZarrVarWrite<'_>> = Vec::new();
    let mut owned_dtypes: Vec<String> = Vec::new();

    // First compute string dtypes so lifetimes outlive `vars`
    for col in obs.columns.values() {
        if let ObsColumn::Str(vals) = col {
            let max_chars = vals
                .iter()
                .map(|s| s.chars().count())
                .max()
                .unwrap_or(1)
                .max(1);
            owned_dtypes.push(format!("<U{max_chars}"));
        }
    }
    let mut str_dtype_idx = 0usize;

    for (col_name, col) in &obs.columns {
        match col {
            ObsColumn::TimeNs(vals) => {
                let mut bytes = Vec::with_capacity(vals.len() * 8);
                for &ns in vals {
                    bytes.extend_from_slice(&(ns / 1_000_000_000).to_le_bytes());
                }
                let mut attrs = BTreeMap::new();
                attrs.insert("units".to_string(), json!("seconds since 1970-01-01 00:00:00"));
                attrs.insert("calendar".to_string(), json!("proleptic_gregorian"));
                vars.push(ZarrVarWrite {
                    name: col_name,
                    dims: vec!["time".to_string()],
                    shape: vec![vals.len()],
                    dtype: "<i8",
                    fill_value: Value::Null,
                    data: bytes,
                    attrs,
                });
            }
            ObsColumn::Float(vals) => {
                let mut bytes = Vec::with_capacity(vals.len() * 8);
                for &x in vals {
                    bytes.extend_from_slice(&x.to_le_bytes());
                }
                vars.push(ZarrVarWrite {
                    name: col_name,
                    dims: vec!["time".to_string()],
                    shape: vec![vals.len()],
                    dtype: "<f8",
                    fill_value: json!("NaN"),
                    data: bytes,
                    attrs: BTreeMap::new(),
                });
            }
            ObsColumn::Int(vals) => {
                let mut bytes = Vec::with_capacity(vals.len() * 8);
                for x in vals {
                    bytes.extend_from_slice(&x.unwrap_or(0).to_le_bytes());
                }
                vars.push(ZarrVarWrite {
                    name: col_name,
                    dims: vec!["time".to_string()],
                    shape: vec![vals.len()],
                    dtype: "<i8",
                    fill_value: json!(0),
                    data: bytes,
                    attrs: BTreeMap::new(),
                });
            }
            ObsColumn::UInt(vals) => {
                let mut bytes = Vec::with_capacity(vals.len() * 8);
                for x in vals {
                    bytes.extend_from_slice(&x.unwrap_or(0).to_le_bytes());
                }
                vars.push(ZarrVarWrite {
                    name: col_name,
                    dims: vec!["time".to_string()],
                    shape: vec![vals.len()],
                    dtype: "<u8",
                    fill_value: json!(0),
                    data: bytes,
                    attrs: BTreeMap::new(),
                });
            }
            ObsColumn::Bool(vals) => {
                let bytes: Vec<u8> = vals.iter().map(|&b| u8::from(b)).collect();
                vars.push(ZarrVarWrite {
                    name: col_name,
                    dims: vec!["time".to_string()],
                    shape: vec![vals.len()],
                    dtype: "|b1",
                    fill_value: json!(false),
                    data: bytes,
                    attrs: BTreeMap::new(),
                });
            }
            ObsColumn::Str(vals) => {
                let dt_str = &owned_dtypes[str_dtype_idx];
                str_dtype_idx += 1;
                let max_chars: usize = dt_str[2..].parse().unwrap_or(1);
                let mut bytes = Vec::with_capacity(vals.len() * max_chars * 4);
                for s in vals {
                    let mut count = 0usize;
                    for ch in s.chars().take(max_chars) {
                        bytes.extend_from_slice(&(ch as u32).to_le_bytes());
                        count += 1;
                    }
                    for _ in count..max_chars {
                        bytes.extend_from_slice(&0u32.to_le_bytes());
                    }
                }
                vars.push(ZarrVarWrite {
                    name: col_name,
                    dims: vec!["time".to_string()],
                    shape: vec![vals.len()],
                    dtype: dt_str,
                    fill_value: json!(""),
                    data: bytes,
                    attrs: BTreeMap::new(),
                });
            }
        }
    }

    write_zarr_zip(path, &obs.attrs, &vars)
}
