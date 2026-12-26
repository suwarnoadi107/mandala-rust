use std::collections::HashSet;

use geo::{Area, BoundingRect, Contains, Coord, InteriorPoint, LineString, Point, Polygon, Simplify};
use thiserror::Error;

use crate::spatial::models::GeoJsonGeometry;

const MAX_GRID_LEVEL_K: u32 = 14; // 0.0005 * 2^14 = 8.192 deg

#[derive(Debug, Error)]
pub enum SpatialError {
    #[error("Invalid coordinate (lat={0}, lon={1}): must be finite and within [-90,90] x [-180,180]")]
    InvalidCoordinate(f64, f64),
    #[error("LineString must have at least 2 coordinates")]
    TooFewLinePoints,
    #[error("Polygon must have an exterior ring with at least 3 distinct coordinates")]
    InvalidPolygon,
    #[error("Geometry has {0} vertices, exceeding hard safety limit ({1})")]
    TooManyVertices(usize, usize),
    #[error("Invalid XYZ tile coordinate z={0} x={1} y={2}")]
    InvalidTile(u32, u32, u32),
}

/// Compact 64-bit canonical cell identifier packing signed `(ix, iy)` base-grid indices.
/// With `BASE = 0.0005 deg`, `ix ∈ [-360_000, +360_000]` and `iy ∈ [-180_000, +180_000]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CellKey(pub u64);

impl CellKey {
    #[inline]
    pub fn new(ix: i32, iy: i32) -> Self {
        let hi = (ix as u32) as u64;
        let lo = (iy as u32) as u64;
        Self((hi << 32) | lo)
    }

    #[inline]
    pub fn ix(self) -> i32 {
        (self.0 >> 32) as u32 as i32
    }

    #[inline]
    pub fn iy(self) -> i32 {
        (self.0 & 0xFFFF_FFFF) as u32 as i32
    }

    #[inline]
    pub fn to_lat_lon(self, base_step: f64) -> (f64, f64) {
        let lat = round_6(self.iy() as f64 * base_step);
        let lon = round_6(self.ix() as f64 * base_step);
        (lat, lon)
    }

    #[inline]
    pub fn id_string(self) -> String {
        format!("{}:{}", self.ix(), self.iy())
    }
}

#[derive(Debug, Clone)]
pub struct SampledCell {
    pub key: CellKey,
    pub lat: f64,
    pub lon: f64,
    pub distance_km: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct SamplingResult {
    pub cells: Vec<SampledCell>,
    pub grid_level_k: u32,
    pub grid_step_deg: f64,
    pub total_distance_km: Option<f64>,
    pub warnings: Vec<String>,
}

#[inline]
pub fn step_for_level(base_step: f64, k: u32) -> f64 {
    base_step * (1u64 << k) as f64
}

#[inline]
pub fn snap_to_level(lat: f64, lon: f64, base_step: f64, k: u32) -> CellKey {
    let mult = 1i32 << k;
    let step = base_step * (mult as f64);
    let gx = (lon / step).round() as i32;
    let gy = (lat / step).round() as i32;
    CellKey::new(gx.saturating_mul(mult), gy.saturating_mul(mult))
}

#[inline]
fn round_6(v: f64) -> f64 {
    (v * 1_000_000.0).round() / 1_000_000.0
}

#[inline]
fn validate_lon_lat(lon: f64, lat: f64) -> Result<(), SpatialError> {
    if !lat.is_finite()
        || !lon.is_finite()
        || !(-90.0..=90.0).contains(&lat)
        || !(-180.0..=180.0).contains(&lon)
    {
        return Err(SpatialError::InvalidCoordinate(lat, lon));
    }
    Ok(())
}

pub fn haversine_km(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    const R_KM: f64 = 6371.0088;
    let dlat = (lat2 - lat1).to_radians();
    let dlon = (lon2 - lon1).to_radians();
    let lat1_r = lat1.to_radians();
    let lat2_r = lat2.to_radians();
    let a = (dlat / 2.0).sin().powi(2) + lat1_r.cos() * lat2_r.cos() * (dlon / 2.0).sin().powi(2);
    let c = 2.0 * a.sqrt().min(1.0).asin();
    R_KM * c
}

/// Converts standard Slippy/XYZ tile `(z, x, y)` to Web Mercator (`EPSG:3857`)
/// WMS 1.3.0 BBOX `(min_x, min_y, max_x, max_y)` in meters.
pub fn xyz_to_epsg3857_bbox(z: u32, x: u32, y: u32) -> Result<(f64, f64, f64, f64), SpatialError> {
    const ORIGIN_SHIFT: f64 = 20_037_508.342_789_244;
    if z > 20 {
        return Err(SpatialError::InvalidTile(z, x, y));
    }
    let n = 1u32 << z;
    if x >= n || y >= n {
        return Err(SpatialError::InvalidTile(z, x, y));
    }
    let tile_span = (2.0 * ORIGIN_SHIFT) / (n as f64);
    let min_x = -ORIGIN_SHIFT + (x as f64) * tile_span;
    let max_x = min_x + tile_span;
    let max_y = ORIGIN_SHIFT - (y as f64) * tile_span;
    let min_y = max_y - tile_span;
    Ok((min_x, min_y, max_x, max_y))
}

pub fn sample_geometry(
    geometry: &GeoJsonGeometry,
    base_step: f64,
    min_k: u32,
    max_cells: usize,
    max_vertices: usize,
) -> Result<SamplingResult, SpatialError> {
    let min_k = min_k.min(MAX_GRID_LEVEL_K);
    let max_cells = max_cells.max(1);

    match geometry {
        GeoJsonGeometry::Point([lon, lat]) => {
            validate_lon_lat(*lon, *lat)?;
            let key = snap_to_level(*lat, *lon, base_step, min_k);
            let (slat, slon) = key.to_lat_lon(base_step);
            Ok(SamplingResult {
                cells: vec![SampledCell {
                    key,
                    lat: slat,
                    lon: slon,
                    distance_km: None,
                }],
                grid_level_k: min_k,
                grid_step_deg: step_for_level(base_step, min_k),
                total_distance_km: None,
                warnings: Vec::new(),
            })
        }
        GeoJsonGeometry::LineString(coords) => {
            sample_linestring(coords, base_step, min_k, max_cells, max_vertices)
        }
        GeoJsonGeometry::Polygon(rings) => {
            sample_polygon(rings, base_step, min_k, max_cells, max_vertices)
        }
    }
}

fn sample_linestring(
    coords: &[[f64; 2]],
    base_step: f64,
    min_k: u32,
    max_cells: usize,
    max_vertices: usize,
) -> Result<SamplingResult, SpatialError> {
    if coords.len() < 2 {
        return Err(SpatialError::TooFewLinePoints);
    }
    let hard_limit = max_vertices.saturating_mul(10).max(10_000);
    if coords.len() > hard_limit {
        return Err(SpatialError::TooManyVertices(coords.len(), hard_limit));
    }

    let mut warnings = Vec::new();
    let mut pts: Vec<Coord<f64>> = Vec::with_capacity(coords.len());
    for &[lon, lat] in coords {
        validate_lon_lat(lon, lat)?;
        pts.push(Coord { x: lon, y: lat });
    }

    if pts.len() > max_vertices {
        let ls = LineString::from(pts);
        let simplified = ls.simplify(&(base_step * 2.0));
        warnings.push(format!(
            "LineString simplified from {} to {} vertices",
            coords.len(),
            simplified.0.len()
        ));
        pts = simplified.0;
    }

    let mut total_deg = 0.0f64;
    for w in pts.windows(2) {
        let dx = w[1].x - w[0].x;
        let dy = w[1].y - w[0].y;
        total_deg += (dx * dx + dy * dy).sqrt();
    }

    let mut k = min_k;
    while k < MAX_GRID_LEVEL_K {
        let est = (total_deg / step_for_level(base_step, k)).ceil() as usize + 1;
        if est <= max_cells {
            break;
        }
        k += 1;
    }

    loop {
        let step = step_for_level(base_step, k);
        let sample_interval = (step * 0.5).max(base_step * 0.5);
        let mut seen = HashSet::new();
        let mut cells = Vec::new();
        let mut cum_km = 0.0f64;

        let start_key = snap_to_level(pts[0].y, pts[0].x, base_step, k);
        let (slat, slon) = start_key.to_lat_lon(base_step);
        seen.insert(start_key);
        cells.push(SampledCell {
            key: start_key,
            lat: slat,
            lon: slon,
            distance_km: Some(0.0),
        });

        for seg in pts.windows(2) {
            let a = seg[0];
            let b = seg[1];
            let seg_deg = ((b.x - a.x).powi(2) + (b.y - a.y).powi(2)).sqrt();
            let seg_km = haversine_km(a.y, a.x, b.y, b.x);
            let n_sub = (seg_deg / sample_interval).ceil().max(1.0) as usize;

            for s in 1..=n_sub {
                let frac = s as f64 / n_sub as f64;
                let lon = a.x + (b.x - a.x) * frac;
                let lat = a.y + (b.y - a.y) * frac;
                let dist_here = cum_km + seg_km * frac;
                let key = snap_to_level(lat, lon, base_step, k);
                if seen.insert(key) {
                    let (clat, clon) = key.to_lat_lon(base_step);
                    cells.push(SampledCell {
                        key,
                        lat: clat,
                        lon: clon,
                        distance_km: Some((dist_here * 100.0).round() / 100.0),
                    });
                }
            }
            cum_km += seg_km;
        }

        if cells.len() <= max_cells || k >= MAX_GRID_LEVEL_K {
            let total_km = (cum_km * 100.0).round() / 100.0;
            let truncated = cells.len() > max_cells;
            if truncated {
                cells.truncate(max_cells);
                warnings.push(format!(
                    "LineString truncated to max_cells={} at max grid level k={}",
                    max_cells, k
                ));
            } else if cells.len() >= 2 {
                if let Some(last) = cells.last_mut() {
                    last.distance_km = Some(total_km);
                }
            }
            return Ok(SamplingResult {
                cells,
                grid_level_k: k,
                grid_step_deg: step,
                total_distance_km: Some(total_km),
                warnings,
            });
        }
        k += 1;
    }
}

fn sample_polygon(
    rings: &[Vec<[f64; 2]>],
    base_step: f64,
    min_k: u32,
    max_cells: usize,
    max_vertices: usize,
) -> Result<SamplingResult, SpatialError> {
    if rings.is_empty() || rings[0].len() < 3 {
        return Err(SpatialError::InvalidPolygon);
    }

    let total_vertices: usize = rings.iter().map(|r| r.len()).sum();
    let hard_limit = max_vertices.saturating_mul(10).max(10_000);
    if total_vertices > hard_limit {
        return Err(SpatialError::TooManyVertices(total_vertices, hard_limit));
    }

    let mut warnings = Vec::new();
    let to_ring = |raw: &[[f64; 2]]| -> Result<LineString<f64>, SpatialError> {
        let mut pts = Vec::with_capacity(raw.len() + 1);
        for &[lon, lat] in raw {
            validate_lon_lat(lon, lat)?;
            pts.push(Coord { x: lon, y: lat });
        }
        if let (Some(&first), Some(&last)) = (pts.first(), pts.last()) {
            if first != last {
                pts.push(first);
            }
        }
        Ok(LineString::from(pts))
    };

    let exterior = to_ring(&rings[0])?;
    let mut interiors = Vec::with_capacity(rings.len().saturating_sub(1));
    for hole in &rings[1..] {
        if hole.len() >= 3 {
            interiors.push(to_ring(hole)?);
        }
    }

    let mut poly = Polygon::new(exterior, interiors);
    if total_vertices > max_vertices {
        poly = poly.simplify(&(base_step * 2.0));
        warnings.push(format!(
            "Polygon simplified from {} vertices for performance",
            total_vertices
        ));
    }

    let bbox = poly.bounding_rect().ok_or(SpatialError::InvalidPolygon)?;
    let area = poly.unsigned_area();

    let mut k = min_k;
    if area > 0.0 {
        let ideal_step = (area / max_cells as f64).sqrt();
        while k < MAX_GRID_LEVEL_K && step_for_level(base_step, k) < ideal_step * 0.75 {
            k += 1;
        }
    }

    let mut chosen_cells: Vec<SampledCell>;
    let mut chosen_k = k;

    loop {
        let mult = 1i32 << chosen_k;
        let step = base_step * (mult as f64);

        let gx_min = (bbox.min().x / step).floor() as i32;
        let gx_max = (bbox.max().x / step).ceil() as i32;
        let gy_min = (bbox.min().y / step).floor() as i32;
        let gy_max = (bbox.max().y / step).ceil() as i32;

        let candidate_count =
            ((gx_max - gx_min + 1) as i64).saturating_mul((gy_max - gy_min + 1) as i64);
        if candidate_count > 50_000 && chosen_k < MAX_GRID_LEVEL_K {
            chosen_k += 1;
            continue;
        }

        let mut hits = Vec::new();
        let mut exceeded = false;

        'outer: for gy in gy_min..=gy_max {
            let lat = gy as f64 * step;
            for gx in gx_min..=gx_max {
                let lon = gx as f64 * step;
                if poly.contains(&Point::new(lon, lat)) {
                    let key = CellKey::new(gx.saturating_mul(mult), gy.saturating_mul(mult));
                    let (clat, clon) = key.to_lat_lon(base_step);
                    hits.push(SampledCell {
                        key,
                        lat: clat,
                        lon: clon,
                        distance_km: None,
                    });
                    if hits.len() > max_cells && chosen_k < MAX_GRID_LEVEL_K {
                        exceeded = true;
                        break 'outer;
                    }
                }
            }
        }

        if exceeded {
            chosen_k += 1;
            continue;
        }

        chosen_cells = hits;
        break;
    }

    if chosen_cells.is_empty() {
        let fallback_pt = poly.interior_point().unwrap_or_else(|| {
            let c = bbox.center();
            Point::new(c.x, c.y)
        });
        let key = snap_to_level(fallback_pt.y(), fallback_pt.x(), base_step, min_k);
        let (clat, clon) = key.to_lat_lon(base_step);
        chosen_cells.push(SampledCell {
            key,
            lat: clat,
            lon: clon,
            distance_km: None,
        });
        chosen_k = min_k;
        warnings.push(
            "Polygon did not contain any grid center at selected spacing; fell back to interior point"
                .to_string(),
        );
    } else if chosen_cells.len() > max_cells {
        chosen_cells.truncate(max_cells);
        warnings.push(format!(
            "Polygon truncated to max_cells={} at max grid level k={}",
            max_cells, chosen_k
        ));
    }

    Ok(SamplingResult {
        cells: chosen_cells,
        grid_level_k: chosen_k,
        grid_step_deg: step_for_level(base_step, chosen_k),
        total_distance_km: None,
        warnings,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: f64 = 0.0005;

    #[test]
    fn test_cell_key_pack_unpack_negative_and_positive() {
        let key = snap_to_level(-6.2088, 106.8456, BASE, 0);
        let unpacked = CellKey::new(key.ix(), key.iy());
        assert_eq!(key, unpacked);
        let (lat, lon) = key.to_lat_lon(BASE);
        assert!((lat - (-6.209)).abs() < 0.0005);
        assert!((lon - 106.8455).abs() < 0.0005);
    }

    #[test]
    fn test_power_of_two_cross_scale_alignment() {
        let k0 = snap_to_level(-1.6, 108.8, BASE, 0);
        let k5 = snap_to_level(-1.6, 108.8, BASE, 5);
        let k6 = snap_to_level(-1.6, 108.8, BASE, 6);
        assert_eq!(k0, k5);
        assert_eq!(k5, k6);
    }

    #[test]
    fn test_point_sampling() {
        let g = GeoJsonGeometry::Point([108.5, -1.5]);
        let res = sample_geometry(&g, BASE, 5, 20, 1000).unwrap();
        assert_eq!(res.cells.len(), 1);
        assert_eq!(res.grid_level_k, 5);
        assert!((res.grid_step_deg - 0.016).abs() < 1e-9);
    }

    #[test]
    fn test_short_and_long_linestring() {
        let short = GeoJsonGeometry::LineString(vec![[108.5000, -1.5000], [108.5002, -1.5001]]);
        let res_short = sample_geometry(&short, BASE, 0, 20, 1000).unwrap();
        assert_eq!(res_short.cells.len(), 1);
        assert!(res_short.total_distance_km.unwrap() > 0.0);

        let long = GeoJsonGeometry::LineString(vec![[105.0, -6.0], [115.0, -7.0]]);
        let res_long = sample_geometry(&long, BASE, 5, 20, 1000).unwrap();
        assert!(!res_long.cells.is_empty());
        assert!(res_long.cells.len() <= 20);
        assert_eq!(res_long.cells[0].distance_km, Some(0.0));
        let total = res_long.total_distance_km.unwrap();
        assert!(total > 1000.0);
        assert_eq!(res_long.cells.last().unwrap().distance_km, Some(total));
    }

    #[test]
    fn test_polygon_normal_huge_and_tiny_fallback() {
        let poly = GeoJsonGeometry::Polygon(vec![vec![
            [108.4, -1.6],
            [108.7, -1.6],
            [108.7, -1.3],
            [108.4, -1.3],
            [108.4, -1.6],
        ]]);
        let res = sample_geometry(&poly, BASE, 5, 20, 1000).unwrap();
        assert!(!res.cells.is_empty());
        assert!(res.cells.len() <= 20);

        let huge = GeoJsonGeometry::Polygon(vec![vec![
            [108.0, -4.0],
            [118.0, -4.0],
            [118.0, 4.0],
            [108.0, 4.0],
            [108.0, -4.0],
        ]]);
        let res_huge = sample_geometry(&huge, BASE, 0, 20, 1000).unwrap();
        assert!(!res_huge.cells.is_empty());
        assert!(res_huge.cells.len() <= 20);

        let tiny = GeoJsonGeometry::Polygon(vec![vec![
            [108.501, -1.501],
            [108.502, -1.501],
            [108.502, -1.502],
            [108.501, -1.502],
            [108.501, -1.501],
        ]]);
        let res_tiny = sample_geometry(&tiny, BASE, 5, 20, 1000).unwrap();
        assert_eq!(res_tiny.cells.len(), 1);
        assert!(!res_tiny.warnings.is_empty());
    }

    #[test]
    fn test_xyz_to_epsg3857_bbox() {
        let (min_x, min_y, max_x, max_y) = xyz_to_epsg3857_bbox(1, 1, 1).unwrap();
        assert!(min_x.abs() < 1e-6);
        assert!(max_y.abs() < 1e-6);
        assert!(max_x > 20_037_500.0);
        assert!(min_y < -20_037_500.0);
        assert!(xyz_to_epsg3857_bbox(2, 4, 0).is_err());
        assert!(xyz_to_epsg3857_bbox(21, 0, 0).is_err());
    }
}
