use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::path::Path;

use anyhow::Result;
use serde_json::{json, Map, Value};
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipWriter};

pub struct ZarrVarWrite<'a> {
    pub name: &'a str,
    pub dims: Vec<String>,
    pub shape: Vec<usize>,
    pub dtype: &'a str,
    pub fill_value: Value,
    pub data: Vec<u8>,
    pub attrs: BTreeMap<String, Value>,
}

/// Writes a consolidated Zarr v2 ZipStore archive compatible with Python xarray/zarr.
pub fn write_zarr_zip(
    path: &Path,
    dataset_attrs: &BTreeMap<String, String>,
    vars: &[ZarrVarWrite<'_>],
) -> Result<()> {
    let file = File::create(path)?;
    let mut zip = ZipWriter::new(file);
    let opts = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);

    let mut consolidated = Map::new();

    let zgroup = json!({ "zarr_format": 2 });
    zip.start_file(".zgroup", opts)?;
    zip.write_all(&serde_json::to_vec_pretty(&zgroup)?)?;
    consolidated.insert(".zgroup".to_string(), zgroup);

    let mut root_attrs = Map::new();
    for (k, v) in dataset_attrs {
        root_attrs.insert(k.clone(), Value::String(v.clone()));
    }
    let root_attrs_val = Value::Object(root_attrs);
    zip.start_file(".zattrs", opts)?;
    zip.write_all(&serde_json::to_vec_pretty(&root_attrs_val)?)?;
    consolidated.insert(".zattrs".to_string(), root_attrs_val);

    for v in vars {
        let chunks: Vec<usize> = v.shape.iter().map(|&s| s.max(1)).collect();
        let zarray = json!({
            "chunks": chunks,
            "compressor": null,
            "dtype": v.dtype,
            "fill_value": v.fill_value,
            "filters": null,
            "order": "C",
            "shape": v.shape,
            "zarr_format": 2
        });
        let zarray_key = format!("{}/.zarray", v.name);
        zip.start_file(&zarray_key, opts)?;
        zip.write_all(&serde_json::to_vec_pretty(&zarray)?)?;
        consolidated.insert(zarray_key, zarray);

        let mut vattrs = Map::new();
        for (k, val) in &v.attrs {
            vattrs.insert(k.clone(), val.clone());
        }
        vattrs.insert(
            "_ARRAY_DIMENSIONS".to_string(),
            Value::Array(v.dims.iter().cloned().map(Value::String).collect()),
        );
        let vattrs_val = Value::Object(vattrs);
        let zattrs_key = format!("{}/.zattrs", v.name);
        zip.start_file(&zattrs_key, opts)?;
        zip.write_all(&serde_json::to_vec_pretty(&vattrs_val)?)?;
        consolidated.insert(zattrs_key, vattrs_val);

        let chunk_name = if v.shape.is_empty() {
            "0".to_string()
        } else {
            vec!["0"; v.shape.len()].join(".")
        };
        let chunk_key = format!("{}/{}", v.name, chunk_name);
        zip.start_file(&chunk_key, opts)?;
        zip.write_all(&v.data)?;
    }

    let zmeta = json!({
        "metadata": Value::Object(consolidated),
        "zarr_consolidated_format": 1
    });
    zip.start_file(".zmetadata", opts)?;
    zip.write_all(&serde_json::to_vec_pretty(&zmeta)?)?;

    zip.finish()?;
    Ok(())
}
