use geo::{BoundingRect, Centroid, Contains, Coord, LineString, Point, Polygon};

/// Exact equivalent of `numpy.linspace(start, end, num)`.
pub fn linspace(start: f64, end: f64, num: usize) -> Vec<f64> {
    if num == 0 {
        return Vec::new();
    }
    if num == 1 {
        return vec![start];
    }
    let step = (end - start) / (num - 1) as f64;
    (0..num).map(|i| start + step * i as f64).collect()
}

/// Returns index of element closest to `target` (works on sorted ascending or arbitrary arrays).
pub fn nearest_index_f64(vals: &[f64], target: f64) -> Option<usize> {
    if vals.is_empty() {
        return None;
    }
    let mut best_idx = 0;
    let mut best_dist = (vals[0] - target).abs();
    for (i, &v) in vals.iter().enumerate().skip(1) {
        let d = (v - target).abs();
        if d < best_dist {
            best_dist = d;
            best_idx = i;
        }
    }
    Some(best_idx)
}

pub fn nearest_index_i64(vals: &[i64], target: i64) -> Option<usize> {
    if vals.is_empty() {
        return None;
    }
    let mut best_idx = 0;
    let mut best_dist = (vals[0] as i128 - target as i128).abs();
    for (i, &v) in vals.iter().enumerate().skip(1) {
        let d = (v as i128 - target as i128).abs();
        if d < best_dist {
            best_dist = d;
            best_idx = i;
        }
    }
    Some(best_idx)
}

/// Returns inclusive slice `[start..end)` of a monotonically increasing coordinate array
/// matching `min_val <= v <= max_val`.
pub fn slice_bounds_ascending(vals: &[f64], min_v: Option<f64>, max_v: Option<f64>) -> (usize, usize) {
    if vals.is_empty() {
        return (0, 0);
    }
    let start = match min_v {
        Some(lo) => vals.partition_point(|&v| v < lo),
        None => 0,
    };
    let end = match max_v {
        Some(hi) => vals.partition_point(|&v| v <= hi),
        None => vals.len(),
    };
    if start >= end {
        (start.min(vals.len()), start.min(vals.len()))
    } else {
        (start, end)
    }
}

pub fn median_diff(vals: &[f64]) -> f64 {
    if vals.len() < 2 {
        return 0.05;
    }
    let mut diffs: Vec<f64> = vals.windows(2).map(|w| (w[1] - w[0]).abs()).collect();
    diffs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let mid = diffs.len() / 2;
    if diffs.len() % 2 == 0 {
        (diffs[mid - 1] + diffs[mid]) / 2.0
    } else {
        diffs[mid]
    }
}

/// Haversine distance in kilometers (R = 6371.0 km), matching Python `s3_utils.py`.
pub fn haversine_km(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
    const R: f64 = 6371.0;
    let phi1 = lat1.to_radians();
    let phi2 = lat2.to_radians();
    let dphi = (lat2 - lat1).to_radians();
    let dlambda = (lon2 - lon1).to_radians();
    let a = (dphi / 2.0).sin().powi(2) + phi1.cos() * phi2.cos() * (dlambda / 2.0).sin().powi(2);
    let c = 2.0 * a.sqrt().atan2((1.0 - a).max(0.0).sqrt());
    R * c
}

/// Validates geographic coordinates (finite, within [-180..180] x [-90..90], and not dummy (0, 0)).
pub fn is_valid_geo_coord(lon: f64, lat: f64) -> bool {
    lon.is_finite()
        && lat.is_finite()
        && (-180.0..=180.0).contains(&lon)
        && (-90.0..=90.0).contains(&lat)
        && !(lon == 0.0 && lat == 0.0)
}

/// Computes the minimum Haversine distance (in km) from `(lon, lat)` to the outer boundary
/// of axis-aligned geographic bounding box `[minlon..=maxlon] x [minlat..=maxlat]`.
/// Returns `(distance_km, is_inside)` where `distance_km == 0.0` when inside the box.
pub fn bbox_edge_distance_km(
    lon: f64,
    lat: f64,
    minlon: f64,
    maxlon: f64,
    minlat: f64,
    maxlat: f64,
) -> (f64, bool) {
    let lo_x = minlon.min(maxlon);
    let hi_x = minlon.max(maxlon);
    let lo_y = minlat.min(maxlat);
    let hi_y = minlat.max(maxlat);

    let is_inside = lon >= lo_x && lon <= hi_x && lat >= lo_y && lat <= hi_y;
    if is_inside {
        return (0.0, true);
    }

    let clamped_lon = lon.clamp(lo_x, hi_x);
    let clamped_lat = lat.clamp(lo_y, hi_y);
    (haversine_km(lon, lat, clamped_lon, clamped_lat), false)
}

/// Samples `num_samples` evenly spaced points along a polyline in Euclidean degree space
/// (matching Shapely `LineString.length` & `LineString.interpolate(d)`).
pub fn interpolate_polyline(lons: &[f64], lats: &[f64], num_samples: usize) -> (Vec<f64>, Vec<f64>, f64, (f64, f64)) {
    let coords: Vec<Coord<f64>> = lons
        .iter()
        .zip(lats.iter())
        .map(|(&x, &y)| Coord { x, y })
        .collect();
    let ls = LineString::new(coords.clone());
    let centroid = ls
        .centroid()
        .map(|p| (p.x(), p.y()))
        .unwrap_or_else(|| (lons[0], lats[0]));

    let mut seg_lens = Vec::with_capacity(coords.len().saturating_sub(1));
    let mut total_len = 0.0;
    for w in coords.windows(2) {
        let dx = w[1].x - w[0].x;
        let dy = w[1].y - w[0].y;
        let l = (dx * dx + dy * dy).sqrt();
        seg_lens.push(l);
        total_len += l;
    }

    if total_len == 0.0 || num_samples <= 1 {
        return (vec![lons[0]], vec![lats[0]], total_len, centroid);
    }

    let mut out_lons = Vec::with_capacity(num_samples);
    let mut out_lats = Vec::with_capacity(num_samples);

    for i in 0..num_samples {
        let target_d = total_len * (i as f64) / ((num_samples - 1) as f64);
        let mut accum = 0.0;
        let mut placed = false;
        for (s_idx, &sl) in seg_lens.iter().enumerate() {
            if target_d <= accum + sl || s_idx == seg_lens.len() - 1 {
                let frac = if sl > 0.0 {
                    ((target_d - accum) / sl).clamp(0.0, 1.0)
                } else {
                    0.0
                };
                let p0 = coords[s_idx];
                let p1 = coords[s_idx + 1];
                out_lons.push(p0.x + frac * (p1.x - p0.x));
                out_lats.push(p0.y + frac * (p1.y - p0.y));
                placed = true;
                break;
            }
            accum += sl;
        }
        if !placed {
            let last = coords.last().unwrap();
            out_lons.push(last.x);
            out_lats.push(last.y);
        }
    }

    (out_lons, out_lats, total_len, centroid)
}

/// Bilinear interpolation on ascending `lats` (len NY) x `lons` (len NX) grid.
/// Returns `f64::NAN` if out of bounds or if any contributing corner is NaN.
pub fn bilinear_interp(
    lats: &[f64],
    lons: &[f64],
    grid: &[f64], // row-major [ny * nx]
    y: f64,
    x: f64,
) -> f64 {
    let ny = lats.len();
    let nx = lons.len();
    if ny == 0 || nx == 0 {
        return f64::NAN;
    }
    if y < lats[0] || y > lats[ny - 1] || x < lons[0] || x > lons[nx - 1] {
        return f64::NAN;
    }

    let (iy0, iy1, ty) = bracket_ascending(lats, y);
    let (ix0, ix1, tx) = bracket_ascending(lons, x);

    let q00 = grid[iy0 * nx + ix0];
    let q01 = grid[iy0 * nx + ix1];
    let q10 = grid[iy1 * nx + ix0];
    let q11 = grid[iy1 * nx + ix1];

    if ty == 0.0 && tx == 0.0 {
        return q00;
    }
    if ty == 0.0 {
        return q00 * (1.0 - tx) + q01 * tx;
    }
    if tx == 0.0 {
        return q00 * (1.0 - ty) + q10 * ty;
    }

    let r0 = q00 * (1.0 - tx) + q01 * tx;
    let r1 = q10 * (1.0 - tx) + q11 * tx;
    r0 * (1.0 - ty) + r1 * ty
}

/// Trilinear interpolation across ascending `times` (i64 ns), `lats` (f64), `lons` (f64).
pub fn trilinear_interp(
    times: &[i64],
    lats: &[f64],
    lons: &[f64],
    grid: &[f64], // [nt * ny * nx]
    t: i64,
    y: f64,
    x: f64,
) -> f64 {
    let nt = times.len();
    let ny = lats.len();
    let nx = lons.len();
    if nt == 0 || ny == 0 || nx == 0 {
        return f64::NAN;
    }
    if t < times[0] || t > times[nt - 1] {
        return f64::NAN;
    }
    let times_f: Vec<f64> = times.iter().map(|&v| v as f64).collect();
    let (it0, it1, tt) = bracket_ascending(&times_f, t as f64);
    let plane = ny * nx;
    let v0 = bilinear_interp(lats, lons, &grid[it0 * plane..(it0 + 1) * plane], y, x);
    if tt == 0.0 || it0 == it1 {
        return v0;
    }
    let v1 = bilinear_interp(lats, lons, &grid[it1 * plane..(it1 + 1) * plane], y, x);
    v0 * (1.0 - tt) + v1 * tt
}

fn bracket_ascending(arr: &[f64], target: f64) -> (usize, usize, f64) {
    let n = arr.len();
    if n == 1 || target <= arr[0] {
        return (0, 0, 0.0);
    }
    if target >= arr[n - 1] {
        return (n - 1, n - 1, 0.0);
    }
    let hi = arr.partition_point(|&v| v < target);
    if (arr[hi] - target).abs() == 0.0 {
        return (hi, hi, 0.0);
    }
    let lo = hi - 1;
    let denom = arr[hi] - arr[lo];
    let frac = if denom > 0.0 {
        (target - arr[lo]) / denom
    } else {
        0.0
    };
    (lo, hi, frac)
}

pub struct PolygonMaskResult {
    pub centroid: (f64, f64),
    pub bbox: (f64, f64, f64, f64), // (minx, miny, maxx, maxy)
    pub polygon: Polygon<f64>,
}

pub fn build_polygon(lons: &[f64], lats: &[f64]) -> Option<PolygonMaskResult> {
    if lons.len() < 3 || lons.len() != lats.len() {
        return None;
    }
    let coords: Vec<Coord<f64>> = lons
        .iter()
        .zip(lats.iter())
        .map(|(&x, &y)| Coord { x, y })
        .collect();
    let poly = Polygon::new(LineString::new(coords), vec![]);
    let centroid = poly
        .centroid()
        .map(|p| (p.x(), p.y()))
        .unwrap_or((lons[0], lats[0]));
    let rect = poly.bounding_rect()?;
    let bbox = (rect.min().x, rect.min().y, rect.max().x, rect.max().y);
    Some(PolygonMaskResult {
        centroid,
        bbox,
        polygon: poly,
    })
}

/// Computes boolean mask `[ny * nx]` where pixel center `(lon, lat)` lies inside `poly`.
pub fn compute_polygon_pixel_mask(
    poly: &Polygon<f64>,
    lats: &[f64],
    lons: &[f64],
) -> Vec<bool> {
    let ny = lats.len();
    let nx = lons.len();
    let mut mask = vec![false; ny * nx];
    for (iy, &lat) in lats.iter().enumerate() {
        for (ix, &lon) in lons.iter().enumerate() {
            if poly.contains(&Point::new(lon, lat)) {
                mask[iy * nx + ix] = true;
            }
        }
    }
    mask
}
