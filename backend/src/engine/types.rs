use std::collections::BTreeMap;

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Number, Value};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QueryParams {
    pub datatype: String,
    pub dataname: String,
    pub lat: Option<String>,
    pub lon: Option<String>,
    pub minlat: Option<f64>,
    pub maxlat: Option<f64>,
    pub minlon: Option<f64>,
    pub maxlon: Option<f64>,
    pub var: Option<String>,
    pub level: Option<String>,
    pub time: Option<String>,
    pub starttime: Option<String>,
    pub endtime: Option<String>,
    pub time_step: Option<String>,
    pub bmkgid: Option<String>,
    pub mode: Option<String>,
}

#[derive(Debug, Clone)]
pub enum CoordInput {
    Single(f64),
    List(Vec<f64>),
}

pub fn parse_coords(raw: Option<&str>) -> Option<CoordInput> {
    let s = raw?.trim();
    if s.is_empty() {
        return None;
    }
    let parts: Vec<&str> = s.split(',').map(str::trim).filter(|p| !p.is_empty()).collect();
    if parts.is_empty() {
        return None;
    }
    if parts.len() == 1 {
        parts[0].parse::<f64>().ok().map(CoordInput::Single)
    } else {
        let vals: Option<Vec<f64>> = parts.iter().map(|p| p.parse::<f64>().ok()).collect();
        vals.map(CoordInput::List)
    }
}

/// Parses ISO-8601 or space-separated timestamps into UTC nanoseconds since Unix epoch.
pub fn parse_timestamp_ns(s: &str) -> Option<i64> {
    let clean = s.trim();
    if clean.is_empty() {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(clean) {
        return dt.timestamp_nanos_opt();
    }
    let no_z = clean.trim_end_matches('Z');
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(no_z, fmt) {
            return ndt.and_utc().timestamp_nanos_opt();
        }
    }
    if let Ok(nd) = NaiveDate::parse_from_str(no_z, "%Y-%m-%d") {
        return nd.and_hms_opt(0, 0, 0)?.and_utc().timestamp_nanos_opt();
    }
    None
}

pub fn ns_to_datetime_utc(ns: i64) -> Option<DateTime<Utc>> {
    if ns == i64::MIN {
        return None;
    }
    Some(DateTime::from_timestamp_nanos(ns))
}

pub fn format_ns_iso(ns: i64) -> Option<String> {
    ns_to_datetime_utc(ns).map(|dt| dt.format("%Y-%m-%dT%H:%M:%S").to_string())
}

pub fn round4(v: f64) -> f64 {
    if !v.is_finite() {
        return v;
    }
    (v * 10_000.0).round() / 10_000.0
}

#[derive(Debug, Clone)]
pub enum DimCoord {
    TimeNs(Vec<i64>),
    Float(Vec<f64>),
    /// Dimension without explicit coordinate values (e.g. length-1 `LAY` in 2D WRF/Ocean models).
    IndexOnly(usize),
}

impl DimCoord {
    pub fn len(&self) -> usize {
        match self {
            Self::TimeNs(v) => v.len(),
            Self::Float(v) => v.len(),
            Self::IndexOnly(n) => *n,
        }
    }

    pub fn has_coord(&self) -> bool {
        !matches!(self, Self::IndexOnly(_))
    }

    pub fn to_json(&self) -> Value {
        match self {
            Self::TimeNs(v) => Value::Array(v.iter().map(|&x| json!(x)).collect()),
            Self::Float(v) => Value::Array(
                v.iter()
                    .map(|&x| {
                        if x.is_finite() {
                            Number::from_f64(x).map(Value::Number).unwrap_or(Value::Null)
                        } else {
                            Value::Null
                        }
                    })
                    .collect(),
            ),
            Self::IndexOnly(n) => Value::Array((0..*n).map(|i| json!(i)).collect()),
        }
    }
}

#[derive(Debug, Clone)]
pub enum ScalarCoord {
    TimeNs(i64),
    Float(f64),
    Text(String),
    FloatList(Vec<f64>),
    TimeNsList(Vec<i64>),
}

impl ScalarCoord {
    pub fn to_json(&self) -> Value {
        match self {
            Self::TimeNs(x) => ns_to_datetime_utc(*x)
                .map(|dt| Value::String(dt.format("%Y-%m-%dT%H:%M:%S.%9f").to_string()))
                .unwrap_or_else(|| json!(x)),
            Self::Float(x) => {
                if x.is_finite() {
                    Number::from_f64(*x)
                        .map(Value::Number)
                        .unwrap_or(Value::Null)
                } else {
                    Value::Null
                }
            }
            Self::Text(s) => Value::String(s.clone()),
            Self::FloatList(vals) => Value::Array(
                vals.iter()
                    .map(|&x| {
                        if x.is_finite() {
                            Number::from_f64(x).map(Value::Number).unwrap_or(Value::Null)
                        } else {
                            Value::Null
                        }
                    })
                    .collect(),
            ),
            Self::TimeNsList(vals) => Value::Array(vals.iter().map(|&x| json!(x)).collect()),
        }
    }
}

#[derive(Debug, Clone)]
pub struct GridVar {
    pub dims: Vec<String>,
    pub shape: Vec<usize>,
    pub data: Vec<f64>,
    pub is_f32_source: bool,
}

#[derive(Debug, Clone)]
pub struct GridDataset {
    pub dims: Vec<(String, DimCoord)>,
    pub scalar_coords: BTreeMap<String, ScalarCoord>,
    pub variables: BTreeMap<String, GridVar>,
    pub attrs: BTreeMap<String, String>,
}

impl GridDataset {
    pub fn to_json(&self) -> Value {
        let mut dims_obj = Map::new();
        for (name, coord) in &self.dims {
            if coord.has_coord() {
                dims_obj.insert(name.clone(), coord.to_json());
            }
        }

        let mut coords_obj = Map::new();
        for (k, v) in &self.scalar_coords {
            coords_obj.insert(k.clone(), v.to_json());
        }

        let mut vars_obj = Map::new();
        for (name, gv) in &self.variables {
            let nested = flat_to_nested_json(&gv.data, &gv.shape);
            vars_obj.insert(
                name.clone(),
                json!({
                    "dims": gv.dims,
                    "shape": gv.shape,
                    "data": nested,
                }),
            );
        }

        let mut attrs_obj = Map::new();
        for (k, v) in &self.attrs {
            attrs_obj.insert(k.clone(), Value::String(v.clone()));
        }

        json!({
            "dimensions": dims_obj,
            "coordinates": coords_obj,
            "variables": vars_obj,
            "attributes": attrs_obj,
        })
    }
}

fn flat_to_nested_json(data: &[f64], shape: &[usize]) -> Value {
    fn f64_val(x: f64) -> Value {
        if x.is_finite() {
            Number::from_f64(x)
                .map(Value::Number)
                .unwrap_or(Value::Null)
        } else {
            Value::Null
        }
    }

    if shape.is_empty() {
        return data.first().copied().map(f64_val).unwrap_or(Value::Null);
    }
    if shape.len() == 1 {
        return Value::Array(data.iter().copied().map(f64_val).collect());
    }

    let stride: usize = shape[1..].iter().product();
    let mut out = Vec::with_capacity(shape[0]);
    for i in 0..shape[0] {
        let start = i * stride;
        let end = (start + stride).min(data.len());
        out.push(flat_to_nested_json(&data[start..end], &shape[1..]));
    }
    Value::Array(out)
}

#[derive(Debug, Clone)]
pub enum ObsColumn {
    TimeNs(Vec<i64>),
    Float(Vec<f64>),
    Int(Vec<Option<i64>>),
    UInt(Vec<Option<u64>>),
    Bool(Vec<bool>),
    Str(Vec<String>),
}

impl ObsColumn {
    pub fn len(&self) -> usize {
        match self {
            Self::TimeNs(v) => v.len(),
            Self::Float(v) => v.len(),
            Self::Int(v) => v.len(),
            Self::UInt(v) => v.len(),
            Self::Bool(v) => v.len(),
            Self::Str(v) => v.len(),
        }
    }

    pub fn take_indices(&self, idx: &[usize]) -> Self {
        match self {
            Self::TimeNs(v) => Self::TimeNs(idx.iter().map(|&i| v[i]).collect()),
            Self::Float(v) => Self::Float(idx.iter().map(|&i| v[i]).collect()),
            Self::Int(v) => Self::Int(idx.iter().map(|&i| v[i]).collect()),
            Self::UInt(v) => Self::UInt(idx.iter().map(|&i| v[i]).collect()),
            Self::Bool(v) => Self::Bool(idx.iter().map(|&i| v[i]).collect()),
            Self::Str(v) => Self::Str(idx.iter().map(|&i| v[i].clone()).collect()),
        }
    }

    pub fn extend_from(&mut self, other: Self) {
        match (self, other) {
            (Self::TimeNs(a), Self::TimeNs(b)) => a.extend(b),
            (Self::Float(a), Self::Float(b)) => a.extend(b),
            (Self::Int(a), Self::Int(b)) => a.extend(b),
            (Self::UInt(a), Self::UInt(b)) => a.extend(b),
            (Self::Bool(a), Self::Bool(b)) => a.extend(b),
            (Self::Str(a), Self::Str(b)) => a.extend(b),
            _ => {}
        }
    }
}

#[derive(Debug, Clone)]
pub struct ObsDataset {
    pub row_count: usize,
    pub columns: BTreeMap<String, ObsColumn>,
    pub attrs: BTreeMap<String, String>,
}

impl ObsDataset {
    pub fn to_json(&self) -> Value {
        let mut records = Vec::with_capacity(self.row_count);
        for row_idx in 0..self.row_count {
            let mut obj = Map::new();
            for (col_name, col) in &self.columns {
                let exclude_round = matches!(col_name.as_str(), "imei" | "seqnumber");
                let val = match col {
                    ObsColumn::TimeNs(v) => format_ns_iso(v[row_idx])
                        .map(Value::String)
                        .unwrap_or(Value::Null),
                    ObsColumn::Float(v) => {
                        let x = v[row_idx];
                        if x.is_finite() {
                            let y = if exclude_round { x } else { round4(x) };
                            Number::from_f64(y).map(Value::Number).unwrap_or(Value::Null)
                        } else {
                            Value::Null
                        }
                    }
                    ObsColumn::Int(v) => v[row_idx].map(|x| json!(x)).unwrap_or(Value::Null),
                    ObsColumn::UInt(v) => v[row_idx].map(|x| json!(x)).unwrap_or(Value::Null),
                    ObsColumn::Bool(v) => json!(v[row_idx]),
                    ObsColumn::Str(v) => {
                        let s = &v[row_idx];
                        if s.is_empty() || s.eq_ignore_ascii_case("nan") {
                            Value::Null
                        } else {
                            Value::String(s.clone())
                        }
                    }
                };
                obj.insert(col_name.clone(), val);
            }
            records.push(Value::Object(obj));
        }
        Value::Array(records)
    }
}

#[derive(Debug, Clone)]
pub enum ExtractedDataset {
    Grid(GridDataset),
    Obs(ObsDataset),
}

impl ExtractedDataset {
    pub fn to_json(&self) -> Value {
        match self {
            Self::Grid(ds) => ds.to_json(),
            Self::Obs(ds) => ds.to_json(),
        }
    }
}
