use std::collections::BTreeMap;

use chrono::{TimeZone, Utc};
use mandala_backend_rust::cache::redis_cache::build_cache_key;
use mandala_backend_rust::engine::export::{
    cleanup_stale_temp_files, export_dataset_to_file, TempFileGuard, TEMP_FILE_PREFIX,
};
use mandala_backend_rust::engine::nearby::{
    is_valid_obs_time_ns, max_valid_time_ns, query_nearby_from_catalog, GridBounds,
    GridRadarCatalogEntry, NearbyQueryParams, ObsStationCatalogEntry, StationCatalogSnapshot,
};
use mandala_backend_rust::engine::spatial::{
    bbox_edge_distance_km, bilinear_interp, build_polygon, compute_polygon_pixel_mask,
    haversine_km, is_valid_geo_coord, linspace, nearest_index_f64, slice_bounds_ascending,
    trilinear_interp,
};
use mandala_backend_rust::engine::types::{
    DimCoord, ExtractedDataset, GridDataset, GridVar, ObsColumn, ObsDataset,
};
use mandala_backend_rust::routes::health::format_borderless_table;
use mandala_backend_rust::zarr::codec::{
    decode_bytes_to_f64, decode_bytes_to_i64, decode_bytes_to_strings, decode_filters,
};
use mandala_backend_rust::zarr::metadata::{ZarrDtype, ZarrFilter, ZarrGroupMeta};

#[test]
fn test_zarr_metadata_and_dtype_decoding() {
    let raw = br#"{
        "zarr_consolidated_format": 1,
        "metadata": {
            ".zgroup": {"zarr_format": 2},
            "hs/.zarray": {
                "chunks": [8, 10, 10],
                "compressor": {"id": "blosc", "cname": "zstd", "clevel": 1, "shuffle": 2, "blocksize": 131072},
                "dtype": "<f4",
                "fill_value": "NaN",
                "filters": null,
                "order": "C",
                "shape": [8, 20, 30],
                "zarr_format": 2
            },
            "hs/.zattrs": {"_ARRAY_DIMENSIONS": ["time", "lat", "lon"]},
            "time/.zarray": {
                "chunks": [8],
                "compressor": null,
                "dtype": "<M8[ns]",
                "fill_value": null,
                "filters": null,
                "order": "C",
                "shape": [8],
                "zarr_format": 2
            },
            "time/.zattrs": {"_ARRAY_DIMENSIONS": ["time"]}
        }
    }"#;

    let grp = ZarrGroupMeta::from_consolidated_json("datalake/model/collections/inawaves", raw).unwrap();
    assert_eq!(grp.dim_size("time"), Some(8));
    assert_eq!(grp.dim_size("lat"), Some(20));
    assert_eq!(grp.dim_size("lon"), Some(30));
    assert_eq!(grp.arrays["hs"].dtype, ZarrDtype::F32);
    assert_eq!(grp.arrays["time"].dtype, ZarrDtype::Datetime64Ns);
}

#[test]
fn test_delta_filter_and_unicode_decoding() {
    // Delta encoded [100, +5, +10] -> [100, 105, 115]
    let mut raw = Vec::new();
    for v in [100i64, 5i64, 10i64] {
        raw.extend_from_slice(&v.to_le_bytes());
    }
    let filter = ZarrFilter {
        id: "delta".to_string(),
        dtype: Some("<i8".to_string()),
        astype: Some("<i8".to_string()),
    };
    let decoded = decode_filters(raw, &[filter]).unwrap();
    let vals = decode_bytes_to_i64(&decoded, &ZarrDtype::I64).unwrap();
    assert_eq!(vals, vec![100, 105, 115]);

    // Fixed Unicode <U4: "BMKG" and "ID\0\0"
    let mut u_bytes = Vec::new();
    for ch in ['B', 'M', 'K', 'G', 'I', 'D', '\0', '\0'] {
        u_bytes.extend_from_slice(&(ch as u32).to_le_bytes());
    }
    let strs = decode_bytes_to_strings(&u_bytes, &ZarrDtype::FixedUnicode(4)).unwrap();
    assert_eq!(strs, vec!["BMKG", "ID"]);

    // Float decoding
    let f_raw: Vec<u8> = [1.5f32, f32::NAN]
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    let fvals = decode_bytes_to_f64(&f_raw, &ZarrDtype::F32).unwrap();
    assert!((fvals[0] - 1.5).abs() < 1e-6);
    assert!(fvals[1].is_nan());
}

#[test]
fn test_spatial_math_and_polygon() {
    let lats = linspace(-15.0, 15.0, 31);
    assert_eq!(lats.len(), 31);
    assert!((lats[0] - (-15.0)).abs() < 1e-12);
    assert!((lats[30] - 15.0).abs() < 1e-12);
    assert_eq!(nearest_index_f64(&lats, -5.8), Some(9));
    assert_eq!(slice_bounds_ascending(&lats, Some(-5.0), Some(5.0)), (10, 21));

    // Bilinear interpolation on z = lat + 2*lon
    let gy = vec![0.0, 1.0];
    let gx = vec![0.0, 1.0];
    let grid = vec![0.0, 2.0, 1.0, 3.0];
    let z = bilinear_interp(&gy, &gx, &grid, 0.5, 0.5);
    assert!((z - 1.5).abs() < 1e-12);

    // Trilinear interpolation
    let times = vec![0i64, 100i64];
    let grid3d = vec![0.0, 2.0, 1.0, 3.0, 10.0, 12.0, 11.0, 13.0];
    let z3 = trilinear_interp(&times, &gy, &gx, &grid3d, 50, 0.5, 0.5);
    assert!((z3 - 6.5).abs() < 1e-12);

    // Haversine 1 deg along equator ~ 111.195 km
    let d_km = haversine_km(100.0, 0.0, 101.0, 0.0);
    assert!((d_km - 111.195).abs() < 0.2);

    // Polygon mask
    let poly = build_polygon(&[0.0, 2.0, 2.0, 0.0], &[0.0, 0.0, 2.0, 2.0]).unwrap();
    let mask = compute_polygon_pixel_mask(&poly.polygon, &[0.5, 1.5, 3.0], &[0.5, 1.5, 3.0]);
    assert!(mask[0]); // (0.5, 0.5) inside
    assert!(mask[4]); // (1.5, 1.5) inside
    assert!(!mask[8]); // (3.0, 3.0) outside
}

#[test]
fn test_cache_key_normalization_and_borderless_table() {
    let mut p1 = BTreeMap::new();
    p1.insert("datatype".to_string(), Some("model".to_string()));
    p1.insert("var".to_string(), Some("b, a".to_string()));
    p1.insert("lat".to_string(), Some("-6.201".to_string()));
    p1.insert("lon".to_string(), Some("106.849".to_string()));

    let mut p2 = BTreeMap::new();
    p2.insert("datatype".to_string(), Some("model".to_string()));
    p2.insert("var".to_string(), Some("a,b".to_string()));
    p2.insert("lat".to_string(), Some("-6.204".to_string()));
    p2.insert("lon".to_string(), Some("106.851".to_string()));

    assert_eq!(build_cache_key("data", &p1, 2), build_cache_key("data", &p2, 2));

    let headers = vec!["col1".to_string(), "col2".to_string()];
    let mut row = BTreeMap::new();
    row.insert("col1".to_string(), "abc".to_string());
    row.insert("col2".to_string(), "123".to_string());
    let tbl = format_borderless_table(&headers, &[row], 4);
    assert!(tbl.contains("col1    col2"));
    assert!(tbl.contains("abc     123"));
}

#[tokio::test]
async fn test_exports_and_temp_cleanup() {
    let tmp = tempfile::tempdir().unwrap();
    let tmp_str = tmp.path().to_string_lossy().to_string();

    // Test RAII drop cleans up temp file automatically
    let leaked_path = {
        let g = TempFileGuard::create(Some(&tmp_str), ".nc").unwrap();
        assert!(g.path.exists());
        g.path.clone()
    };
    assert!(!leaked_path.exists());

    // Build mock GridDataset and export NetCDF, CSV, Zarr Zip
    let mut vars = BTreeMap::new();
    vars.insert(
        "hs".to_string(),
        GridVar {
            dims: vec!["time".to_string(), "lat".to_string(), "lon".to_string()],
            shape: vec![2, 1, 2],
            data: vec![0.5, 0.75, 1.0, f64::NAN],
            is_f32_source: true,
        },
    );
    let ds = ExtractedDataset::Grid(GridDataset {
        dims: vec![
            ("time".to_string(), DimCoord::TimeNs(vec![1_796_515_200_000_000_000, 1_796_526_000_000_000_000])),
            ("lat".to_string(), DimCoord::Float(vec![-6.0])),
            ("lon".to_string(), DimCoord::Float(vec![106.0, 107.0])),
        ],
        scalar_coords: BTreeMap::new(),
        variables: vars,
        attrs: BTreeMap::new(),
    });

    for fmt in ["netcdf", "csv", "zarr"] {
        let (path, _, _) = export_dataset_to_file(ds.clone(), fmt, Some(tmp_str.clone()))
            .await
            .unwrap();
        assert!(path.exists());
        assert!(std::fs::metadata(&path).unwrap().len() > 0);
        std::fs::remove_file(&path).unwrap();
    }

    // Build mock ObsDataset and verify strict JSON NaN->null & 4-dec rounding
    let mut cols = BTreeMap::new();
    cols.insert("time".to_string(), ObsColumn::TimeNs(vec![1_796_515_200_000_000_000]));
    cols.insert("temp".to_string(), ObsColumn::Float(vec![25.123456]));
    cols.insert("bad".to_string(), ObsColumn::Float(vec![f64::NAN]));
    cols.insert("bmkg_id".to_string(), ObsColumn::Str(vec!["96017".to_string()]));
    let obs = ObsDataset {
        row_count: 1,
        columns: cols,
        attrs: BTreeMap::new(),
    };
    let j = obs.to_json();
    assert_eq!(j[0]["temp"], 25.1235);
    assert!(j[0]["bad"].is_null());
    assert_eq!(j[0]["bmkg_id"], "96017");

    // Stale file sweeper test
    let stale_file = tmp.path().join(format!("{TEMP_FILE_PREFIX}old.nc"));
    std::fs::write(&stale_file, b"test").unwrap();
    cleanup_stale_temp_files(Some(&tmp_str), 0, true);
    // max_age=0: file created same second may have age 0 (strict >), check no panic
    let _ = std::fs::remove_file(&stale_file);
}

#[test]
fn test_nearby_bbox_edge_distance_and_catalog_filtering() {
    assert!(is_valid_geo_coord(106.0, -6.0));
    assert!(!is_valid_geo_coord(0.0, 0.0));
    assert!(!is_valid_geo_coord(f64::NAN, -6.0));
    assert!(!is_valid_geo_coord(200.0, -6.0));

    // Timestamp sanitization rejects corrupted 2068 future dates
    let now = Utc.with_ymd_and_hms(2026, 12, 16, 5, 0, 0).unwrap();
    let max_ns = max_valid_time_ns(now);
    let valid_ns = Utc.with_ymd_and_hms(2026, 12, 15, 12, 0, 0)
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let corrupt_2068_ns = Utc.with_ymd_and_hms(2068, 8, 12, 3, 40, 0)
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    assert!(is_valid_obs_time_ns(valid_ns, max_ns));
    assert!(!is_valid_obs_time_ns(corrupt_2068_ns, max_ns));

    // HF Radar Bada bounds: lat [-6.0045, -5.7151], lon [105.7273, 105.9982]
    let (d_inside, inside) = bbox_edge_distance_km(105.85, -5.85, 105.7273, 105.9982, -6.0045, -5.7151);
    assert!(inside);
    assert_eq!(d_inside, 0.0);

    // Point ~1.68 km north of Bada northern edge (-5.70, 105.86), while center is ~17.8 km away
    let (d_edge, inside_edge) = bbox_edge_distance_km(105.86, -5.70, 105.7273, 105.9982, -6.0045, -5.7151);
    assert!(!inside_edge);
    assert!(d_edge > 1.0 && d_edge < 2.5);

    let old_ns = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0)
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();

    let catalog = StationCatalogSnapshot {
        generated_at_ns: valid_ns,
        obs_stations: vec![
            ObsStationCatalogEntry {
                dataname: "maws".to_string(),
                bmkg_id: "MRK".to_string(),
                station_id: Some("wigos:1".to_string()),
                station_name: Some("MERAK".to_string()),
                lon: 105.86,
                lat: -5.695, // ~0.56 km from (-5.70, 105.86)
                is_dynamic: false,
                latest_time_ns: valid_ns,
            },
            ObsStationCatalogEntry {
                dataname: "svp".to_string(),
                bmkg_id: "DRIFT1".to_string(),
                station_id: None,
                station_name: None,
                lon: 105.86,
                lat: -5.68, // ~2.22 km from (-5.70, 105.86), stale 2024
                is_dynamic: true,
                latest_time_ns: old_ns,
            },
        ],
        grid_radars: vec![GridRadarCatalogEntry {
            dataname: "bada".to_string(),
            station_name: "HF Radar Bada".to_string(),
            center_lon: (105.7273 + 105.9982) / 2.0,
            center_lat: (-6.0045 + -5.7151) / 2.0,
            bounds: GridBounds {
                minlon: 105.7273,
                maxlon: 105.9982,
                minlat: -6.0045,
                maxlat: -5.7151,
            },
            latest_time_ns: Some(valid_ns),
        }],
    };

    // Radius 1 km: only MRK (~0.56 km), not bada (~1.68 km) or svp (~2.22 km)
    let res_1km = query_nearby_from_catalog(
        &catalog,
        &NearbyQueryParams {
            lat: -5.70,
            lon: 105.86,
            radius_km: 1.0,
            include_obs: true,
            include_grid: true,
            station_filters: None,
            max_age_days: None,
            starttime: None,
            endtime: None,
            start_ns: None,
            end_ns: None,
        },
        now,
    );
    assert_eq!(res_1km.count, 1);
    assert_eq!(res_1km.stations[0].id, "MRK");
    assert_eq!(res_1km.stations[0].station, "maws");
    assert_eq!(res_1km.stations[0].item_type, "obs");

    // Ensure serialized JSON omits parameters field
    let json_val = serde_json::to_value(&res_1km).unwrap();
    assert!(json_val["stations"][0].get("parameters").is_none());

    // Radius 5 km: MRK + bada (detected via outer edge, reports center lon/lat) + DRIFT1
    let res_5km = query_nearby_from_catalog(
        &catalog,
        &NearbyQueryParams {
            lat: -5.70,
            lon: 105.86,
            radius_km: 5.0,
            include_obs: true,
            include_grid: true,
            station_filters: None,
            max_age_days: None,
            starttime: None,
            endtime: None,
            start_ns: None,
            end_ns: None,
        },
        now,
    );
    assert_eq!(res_5km.count, 3);
    let bada_item = res_5km.stations.iter().find(|s| s.id == "bada").unwrap();
    assert_eq!(bada_item.item_type, "grid");
    assert_eq!(bada_item.station, "hf_radar");
    assert_eq!(bada_item.is_inside_grid, Some(false));
    assert!((bada_item.lon - 105.8628).abs() < 1e-3);
    assert!((bada_item.lat - (-5.8598)).abs() < 1e-3);
    assert!(bada_item.center_distance_km.unwrap() > 15.0);

    // max_age_days=30 filters out stale 2024 SVP drifter
    let res_fresh = query_nearby_from_catalog(
        &catalog,
        &NearbyQueryParams {
            lat: -5.70,
            lon: 105.86,
            radius_km: 5.0,
            include_obs: true,
            include_grid: true,
            station_filters: None,
            max_age_days: Some(30.0),
            starttime: None,
            endtime: None,
            start_ns: None,
            end_ns: None,
        },
        now,
    );
    assert_eq!(res_fresh.count, 2);
    assert!(res_fresh.stations.iter().all(|s| s.id != "DRIFT1"));
}
