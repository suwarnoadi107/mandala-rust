use std::ffi::c_void;
use std::io::Read;
use std::os::raw::c_int;

use anyhow::{anyhow, Result};
use flate2::read::{GzDecoder, ZlibDecoder};
use serde_json::Value;

use crate::zarr::metadata::{ZarrArrayMeta, ZarrCompressor, ZarrDtype, ZarrFilter};

extern "C" {
    fn blosc_cbuffer_sizes(
        cbuffer: *const c_void,
        nbytes: *mut usize,
        cbytes: *mut usize,
        blocksize: *mut usize,
    );
    fn blosc_decompress(src: *const c_void, dest: *mut c_void, destsize: usize) -> c_int;
}

pub fn decompress_blosc(src: &[u8]) -> Result<Vec<u8>> {
    if src.len() < 16 {
        return Err(anyhow!("Blosc buffer too short ({} bytes)", src.len()));
    }
    let mut nbytes: usize = 0;
    let mut cbytes: usize = 0;
    let mut blocksize: usize = 0;
    unsafe {
        blosc_cbuffer_sizes(
            src.as_ptr() as *const c_void,
            &mut nbytes,
            &mut cbytes,
            &mut blocksize,
        );
    }
    if nbytes == 0 {
        return Ok(Vec::new());
    }
    let mut out = vec![0u8; nbytes];
    let ret = unsafe {
        blosc_decompress(
            src.as_ptr() as *const c_void,
            out.as_mut_ptr() as *mut c_void,
            nbytes,
        )
    };
    if ret < 0 {
        return Err(anyhow!("blosc_decompress failed with code {ret}"));
    }
    out.truncate(ret as usize);
    Ok(out)
}

pub fn decompress_chunk(raw: &[u8], compressor: Option<&ZarrCompressor>) -> Result<Vec<u8>> {
    let Some(comp) = compressor else {
        return Ok(raw.to_vec());
    };
    match comp.id.as_str() {
        "blosc" => decompress_blosc(raw),
        "zlib" => {
            let mut dec = ZlibDecoder::new(raw);
            let mut out = Vec::new();
            dec.read_to_end(&mut out)?;
            Ok(out)
        }
        "gzip" => {
            let mut dec = GzDecoder::new(raw);
            let mut out = Vec::new();
            dec.read_to_end(&mut out)?;
            Ok(out)
        }
        other => Err(anyhow!("Unsupported Zarr compressor: {other}")),
    }
}

/// Applies inverse Zarr v2 filters in reverse order (only `delta` is used across Mandala S3 collections).
pub fn decode_filters(mut buf: Vec<u8>, filters: &[ZarrFilter]) -> Result<Vec<u8>> {
    for f in filters.iter().rev() {
        match f.id.as_str() {
            "delta" => {
                let dtype_str = f
                    .dtype
                    .as_deref()
                    .ok_or_else(|| anyhow!("Delta filter missing dtype"))?;
                let astype_str = f.astype.as_deref().unwrap_or(dtype_str);
                buf = decode_delta(buf, dtype_str, astype_str)?;
            }
            other => return Err(anyhow!("Unsupported Zarr filter: {other}")),
        }
    }
    Ok(buf)
}

fn decode_delta(buf: Vec<u8>, dtype_str: &str, astype_str: &str) -> Result<Vec<u8>> {
    let enc_dt = ZarrDtype::parse(astype_str)?;
    let out_dt = ZarrDtype::parse(dtype_str)?;

    match (enc_dt, out_dt) {
        (ZarrDtype::I64, ZarrDtype::I64) | (ZarrDtype::Datetime64Ns, ZarrDtype::Datetime64Ns) => {
            if buf.len() % 8 != 0 {
                return Err(anyhow!("Delta i64 buffer length {} not divisible by 8", buf.len()));
            }
            let mut out = Vec::with_capacity(buf.len());
            let mut acc: i64 = 0;
            for chunk in buf.chunks_exact(8) {
                let v = i64::from_le_bytes(chunk.try_into().unwrap());
                acc = acc.wrapping_add(v);
                out.extend_from_slice(&acc.to_le_bytes());
            }
            Ok(out)
        }
        (ZarrDtype::U16, ZarrDtype::U16) => {
            if buf.len() % 2 != 0 {
                return Err(anyhow!("Delta u16 buffer length {} not divisible by 2", buf.len()));
            }
            let mut out = Vec::with_capacity(buf.len());
            let mut acc: u16 = 0;
            for chunk in buf.chunks_exact(2) {
                let v = u16::from_le_bytes(chunk.try_into().unwrap());
                acc = acc.wrapping_add(v);
                out.extend_from_slice(&acc.to_le_bytes());
            }
            Ok(out)
        }
        (ZarrDtype::I32, ZarrDtype::I32) => {
            if buf.len() % 4 != 0 {
                return Err(anyhow!("Delta i32 buffer length {} not divisible by 4", buf.len()));
            }
            let mut out = Vec::with_capacity(buf.len());
            let mut acc: i32 = 0;
            for chunk in buf.chunks_exact(4) {
                let v = i32::from_le_bytes(chunk.try_into().unwrap());
                acc = acc.wrapping_add(v);
                out.extend_from_slice(&acc.to_le_bytes());
            }
            Ok(out)
        }
        (ZarrDtype::U32, ZarrDtype::U32) => {
            if buf.len() % 4 != 0 {
                return Err(anyhow!("Delta u32 buffer length {} not divisible by 4", buf.len()));
            }
            let mut out = Vec::with_capacity(buf.len());
            let mut acc: u32 = 0;
            for chunk in buf.chunks_exact(4) {
                let v = u32::from_le_bytes(chunk.try_into().unwrap());
                acc = acc.wrapping_add(v);
                out.extend_from_slice(&acc.to_le_bytes());
            }
            Ok(out)
        }
        (ZarrDtype::I16, ZarrDtype::I16) => {
            if buf.len() % 2 != 0 {
                return Err(anyhow!("Delta i16 buffer length {} not divisible by 2", buf.len()));
            }
            let mut out = Vec::with_capacity(buf.len());
            let mut acc: i16 = 0;
            for chunk in buf.chunks_exact(2) {
                let v = i16::from_le_bytes(chunk.try_into().unwrap());
                acc = acc.wrapping_add(v);
                out.extend_from_slice(&acc.to_le_bytes());
            }
            Ok(out)
        }
        (ZarrDtype::I32, ZarrDtype::I64) => {
            if buf.len() % 4 != 0 {
                return Err(anyhow!("Delta i32->i64 buffer length {} not divisible by 4", buf.len()));
            }
            let mut out = Vec::with_capacity(buf.len() * 2);
            let mut acc: i64 = 0;
            for chunk in buf.chunks_exact(4) {
                let v = i32::from_le_bytes(chunk.try_into().unwrap()) as i64;
                acc = acc.wrapping_add(v);
                out.extend_from_slice(&acc.to_le_bytes());
            }
            Ok(out)
        }
        (e, o) => Err(anyhow!("Unsupported delta filter dtype pair: astype={e:?}, dtype={o:?}")),
    }
}

/// Produces the exact element bytes for a Zarr v2 `fill_value`.
pub fn fill_value_bytes(meta: &ZarrArrayMeta) -> Vec<u8> {
    let fv = &meta.fill_value;
    match &meta.dtype {
        ZarrDtype::F32 => {
            let v: f32 = match fv {
                Value::String(s) if s == "NaN" => f32::NAN,
                Value::String(s) if s == "Infinity" => f32::INFINITY,
                Value::String(s) if s == "-Infinity" => f32::NEG_INFINITY,
                Value::Number(n) => n.as_f64().unwrap_or(f64::NAN) as f32,
                Value::Null => f32::NAN,
                _ => f32::NAN,
            };
            v.to_le_bytes().to_vec()
        }
        ZarrDtype::F64 => {
            let v: f64 = match fv {
                Value::String(s) if s == "NaN" => f64::NAN,
                Value::String(s) if s == "Infinity" => f64::INFINITY,
                Value::String(s) if s == "-Infinity" => f64::NEG_INFINITY,
                Value::Number(n) => n.as_f64().unwrap_or(f64::NAN),
                Value::Null => f64::NAN,
                _ => f64::NAN,
            };
            v.to_le_bytes().to_vec()
        }
        ZarrDtype::I8 => vec![fv.as_i64().unwrap_or(0) as i8 as u8],
        ZarrDtype::U8 => vec![fv.as_u64().unwrap_or(0) as u8],
        ZarrDtype::Bool => vec![u8::from(fv.as_bool().unwrap_or(false))],
        ZarrDtype::I16 => (fv.as_i64().unwrap_or(0) as i16).to_le_bytes().to_vec(),
        ZarrDtype::U16 => (fv.as_u64().unwrap_or(0) as u16).to_le_bytes().to_vec(),
        ZarrDtype::I32 => (fv.as_i64().unwrap_or(0) as i32).to_le_bytes().to_vec(),
        ZarrDtype::U32 => (fv.as_u64().unwrap_or(0) as u32).to_le_bytes().to_vec(),
        ZarrDtype::I64 => fv.as_i64().unwrap_or(0).to_le_bytes().to_vec(),
        ZarrDtype::U64 => fv.as_u64().unwrap_or(0).to_le_bytes().to_vec(),
        ZarrDtype::Datetime64Ns => {
            // NaT in numpy datetime64[ns] is i64::MIN
            let v = fv.as_i64().unwrap_or(i64::MIN);
            v.to_le_bytes().to_vec()
        }
        ZarrDtype::FixedUnicode(n) => vec![0u8; n * 4],
        ZarrDtype::FixedBytes(n) => vec![0u8; *n],
    }
}

pub fn decode_bytes_to_f64_with_fill(
    raw: &[u8],
    dtype: &ZarrDtype,
    fill_value: &Value,
) -> Result<Vec<f64>> {
    let mut vals = decode_bytes_to_f64(raw, dtype)?;
    if let Some(fv) = fill_value.as_f64() {
        if fv.is_finite() {
            match dtype {
                ZarrDtype::F32 => {
                    let fv32 = fv as f32;
                    for v in &mut vals {
                        if (*v as f32) == fv32 {
                            *v = f64::NAN;
                        }
                    }
                }
                ZarrDtype::F64 => {
                    for v in &mut vals {
                        if *v == fv {
                            *v = f64::NAN;
                        }
                    }
                }
                _ => {}
            }
        }
    }
    Ok(vals)
}

pub fn decode_bytes_to_f64(raw: &[u8], dtype: &ZarrDtype) -> Result<Vec<f64>> {
    match dtype {
        ZarrDtype::F32 => Ok(raw
            .chunks_exact(4)
            .map(|c| f32::from_le_bytes(c.try_into().unwrap()) as f64)
            .collect()),
        ZarrDtype::F64 => Ok(raw
            .chunks_exact(8)
            .map(|c| f64::from_le_bytes(c.try_into().unwrap()))
            .collect()),
        ZarrDtype::I8 => Ok(raw.iter().map(|&b| (b as i8) as f64).collect()),
        ZarrDtype::U8 => Ok(raw.iter().map(|&b| b as f64).collect()),
        ZarrDtype::I16 => Ok(raw
            .chunks_exact(2)
            .map(|c| i16::from_le_bytes(c.try_into().unwrap()) as f64)
            .collect()),
        ZarrDtype::U16 => Ok(raw
            .chunks_exact(2)
            .map(|c| u16::from_le_bytes(c.try_into().unwrap()) as f64)
            .collect()),
        ZarrDtype::I32 => Ok(raw
            .chunks_exact(4)
            .map(|c| i32::from_le_bytes(c.try_into().unwrap()) as f64)
            .collect()),
        ZarrDtype::U32 => Ok(raw
            .chunks_exact(4)
            .map(|c| u32::from_le_bytes(c.try_into().unwrap()) as f64)
            .collect()),
        ZarrDtype::I64 => Ok(raw
            .chunks_exact(8)
            .map(|c| i64::from_le_bytes(c.try_into().unwrap()) as f64)
            .collect()),
        ZarrDtype::U64 => Ok(raw
            .chunks_exact(8)
            .map(|c| u64::from_le_bytes(c.try_into().unwrap()) as f64)
            .collect()),
        ZarrDtype::Bool => Ok(raw.iter().map(|&b| if b != 0 { 1.0 } else { 0.0 }).collect()),
        _ => Err(anyhow!("Cannot decode {dtype:?} as f64")),
    }
}

pub fn decode_bytes_to_i64(raw: &[u8], dtype: &ZarrDtype) -> Result<Vec<i64>> {
    match dtype {
        ZarrDtype::I64 | ZarrDtype::Datetime64Ns => Ok(raw
            .chunks_exact(8)
            .map(|c| i64::from_le_bytes(c.try_into().unwrap()))
            .collect()),
        ZarrDtype::I32 => Ok(raw
            .chunks_exact(4)
            .map(|c| i32::from_le_bytes(c.try_into().unwrap()) as i64)
            .collect()),
        ZarrDtype::U32 => Ok(raw
            .chunks_exact(4)
            .map(|c| u32::from_le_bytes(c.try_into().unwrap()) as i64)
            .collect()),
        ZarrDtype::I16 => Ok(raw
            .chunks_exact(2)
            .map(|c| i16::from_le_bytes(c.try_into().unwrap()) as i64)
            .collect()),
        ZarrDtype::U16 => Ok(raw
            .chunks_exact(2)
            .map(|c| u16::from_le_bytes(c.try_into().unwrap()) as i64)
            .collect()),
        ZarrDtype::I8 => Ok(raw.iter().map(|&b| (b as i8) as i64).collect()),
        ZarrDtype::U8 => Ok(raw.iter().map(|&b| b as i64).collect()),
        ZarrDtype::Bool => Ok(raw.iter().map(|&b| i64::from(b != 0)).collect()),
        _ => Err(anyhow!("Cannot decode {dtype:?} as i64")),
    }
}

pub fn decode_bytes_to_strings(raw: &[u8], dtype: &ZarrDtype) -> Result<Vec<String>> {
    match dtype {
        ZarrDtype::FixedUnicode(n) => {
            let elem_bytes = n * 4;
            let mut out = Vec::with_capacity(raw.len() / elem_bytes.max(1));
            for elem in raw.chunks_exact(elem_bytes) {
                let mut s = String::with_capacity(*n);
                for code_bytes in elem.chunks_exact(4) {
                    let cp = u32::from_le_bytes(code_bytes.try_into().unwrap());
                    if cp == 0 {
                        break;
                    }
                    if let Some(ch) = char::from_u32(cp) {
                        s.push(ch);
                    }
                }
                out.push(s);
            }
            Ok(out)
        }
        ZarrDtype::FixedBytes(n) => {
            let mut out = Vec::with_capacity(raw.len() / (*n).max(1));
            for elem in raw.chunks_exact(*n) {
                let end = elem.iter().position(|&b| b == 0).unwrap_or(elem.len());
                out.push(String::from_utf8_lossy(&elem[..end]).into_owned());
            }
            Ok(out)
        }
        _ => Err(anyhow!("Cannot decode {dtype:?} as strings")),
    }
}
