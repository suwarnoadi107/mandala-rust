use std::collections::HashMap;

use anyhow::{anyhow, Result};
use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ZarrDtype {
    F32,
    F64,
    I8,
    U8,
    I16,
    U16,
    I32,
    U32,
    I64,
    U64,
    Bool,
    Datetime64Ns,
    FixedUnicode(usize), // number of UTF-32LE code points (<U20 => 20)
    FixedBytes(usize),   // |S{n}
}

impl ZarrDtype {
    pub fn parse(s: &str) -> Result<Self> {
        let s = s.trim();
        match s {
            "<f4" | "f4" | "=f4" => Ok(Self::F32),
            "<f8" | "f8" | "=f8" => Ok(Self::F64),
            "|i1" | "i1" | "<i1" => Ok(Self::I8),
            "|u1" | "u1" | "<u1" => Ok(Self::U8),
            "<i2" | "i2" | "=i2" => Ok(Self::I16),
            "<u2" | "u2" | "=u2" => Ok(Self::U16),
            "<i4" | "i4" | "=i4" => Ok(Self::I32),
            "<u4" | "u4" | "=u4" => Ok(Self::U32),
            "<i8" | "i8" | "=i8" => Ok(Self::I64),
            "<u8" | "u8" | "=u8" => Ok(Self::U64),
            "|b1" | "b1" | "?" => Ok(Self::Bool),
            "<M8[ns]" | "M8[ns]" => Ok(Self::Datetime64Ns),
            _ if s.starts_with("<U") || s.starts_with("|U") => {
                let n: usize = s[2..]
                    .parse()
                    .map_err(|_| anyhow!("Invalid unicode dtype: {s}"))?;
                Ok(Self::FixedUnicode(n))
            }
            _ if s.starts_with("|S") || s.starts_with("<S") => {
                let n: usize = s[2..]
                    .parse()
                    .map_err(|_| anyhow!("Invalid bytes dtype: {s}"))?;
                Ok(Self::FixedBytes(n))
            }
            _ => Err(anyhow!("Unsupported Zarr dtype: {s}")),
        }
    }

    pub fn element_size(&self) -> usize {
        match self {
            Self::I8 | Self::U8 | Self::Bool => 1,
            Self::I16 | Self::U16 => 2,
            Self::F32 | Self::I32 | Self::U32 => 4,
            Self::F64 | Self::I64 | Self::U64 | Self::Datetime64Ns => 8,
            Self::FixedUnicode(n) => n * 4,
            Self::FixedBytes(n) => *n,
        }
    }

    pub fn is_float(&self) -> bool {
        matches!(self, Self::F32 | Self::F64)
    }

    pub fn is_string(&self) -> bool {
        matches!(self, Self::FixedUnicode(_) | Self::FixedBytes(_))
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ZarrCompressor {
    pub id: String,
    #[serde(default)]
    pub cname: Option<String>,
    #[serde(default)]
    pub clevel: Option<i32>,
    #[serde(default)]
    pub shuffle: Option<i32>,
    #[serde(default)]
    pub blocksize: Option<usize>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ZarrFilter {
    pub id: String,
    #[serde(default)]
    pub dtype: Option<String>,
    #[serde(default)]
    pub astype: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ZarrArrayMeta {
    pub name: String,
    pub shape: Vec<usize>,
    pub chunks: Vec<usize>,
    pub dtype: ZarrDtype,
    pub raw_dtype: String,
    pub fill_value: Value,
    pub order: String,
    pub dimension_separator: String,
    pub compressor: Option<ZarrCompressor>,
    pub filters: Vec<ZarrFilter>,
    pub dims: Vec<String>,
    pub attrs: HashMap<String, Value>,
}

#[derive(Debug, Clone)]
pub struct ZarrGroupMeta {
    pub root_prefix: String,
    pub arrays: HashMap<String, ZarrArrayMeta>,
    pub group_attrs: HashMap<String, Value>,
}

impl ZarrGroupMeta {
    pub fn from_consolidated_json(root_prefix: &str, bytes: &[u8]) -> Result<Self> {
        let root: Value = serde_json::from_slice(bytes)?;
        let metadata = root
            .get("metadata")
            .and_then(|v| v.as_object())
            .ok_or_else(|| anyhow!("Missing 'metadata' object in .zmetadata"))?;

        let group_attrs: HashMap<String, Value> = metadata
            .get(".zattrs")
            .and_then(|v| v.as_object())
            .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default();

        let mut attrs_map: HashMap<String, HashMap<String, Value>> = HashMap::new();
        for (k, v) in metadata {
            if let Some(arr_name) = k.strip_suffix("/.zattrs") {
                if let Some(obj) = v.as_object() {
                    attrs_map.insert(
                        arr_name.to_string(),
                        obj.iter().map(|(ak, av)| (ak.clone(), av.clone())).collect(),
                    );
                }
            }
        }

        let mut arrays = HashMap::new();
        for (k, v) in metadata {
            if let Some(arr_name) = k.strip_suffix("/.zarray") {
                let shape: Vec<usize> = serde_json::from_value(
                    v.get("shape").cloned().unwrap_or(Value::Array(vec![])),
                )?;
                let chunks: Vec<usize> = serde_json::from_value(
                    v.get("chunks").cloned().unwrap_or(Value::Array(vec![])),
                )?;
                let raw_dtype = v
                    .get("dtype")
                    .and_then(|d| d.as_str())
                    .ok_or_else(|| anyhow!("Missing dtype for array {arr_name}"))?
                    .to_string();
                let dtype = ZarrDtype::parse(&raw_dtype)?;
                let fill_value = v.get("fill_value").cloned().unwrap_or(Value::Null);
                let order = v
                    .get("order")
                    .and_then(|o| o.as_str())
                    .unwrap_or("C")
                    .to_string();
                let dimension_separator = v
                    .get("dimension_separator")
                    .and_then(|s| s.as_str())
                    .unwrap_or(".")
                    .to_string();
                let compressor: Option<ZarrCompressor> = match v.get("compressor") {
                    Some(Value::Null) | None => None,
                    Some(c) => Some(serde_json::from_value(c.clone())?),
                };
                let filters: Vec<ZarrFilter> = match v.get("filters") {
                    Some(Value::Null) | None => Vec::new(),
                    Some(f) => serde_json::from_value(f.clone())?,
                };

                let mut attrs = attrs_map.remove(arr_name).unwrap_or_default();
                let dims: Vec<String> = attrs
                    .remove("_ARRAY_DIMENSIONS")
                    .and_then(|d| serde_json::from_value(d).ok())
                    .unwrap_or_default();

                arrays.insert(
                    arr_name.to_string(),
                    ZarrArrayMeta {
                        name: arr_name.to_string(),
                        shape,
                        chunks,
                        dtype,
                        raw_dtype,
                        fill_value,
                        order,
                        dimension_separator,
                        compressor,
                        filters,
                        dims,
                        attrs,
                    },
                );
            }
        }

        Ok(Self {
            root_prefix: root_prefix.trim_end_matches('/').to_string(),
            arrays,
            group_attrs,
        })
    }

    pub fn dim_size(&self, dim_name: &str) -> Option<usize> {
        for arr in self.arrays.values() {
            for (d, &sz) in arr.dims.iter().zip(arr.shape.iter()) {
                if d == dim_name {
                    return Some(sz);
                }
            }
        }
        None
    }
}
