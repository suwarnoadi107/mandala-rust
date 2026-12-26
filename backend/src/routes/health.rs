use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::path::{Path as FsPath, PathBuf};

use axum::{
    extract::{Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    Json,
};
use serde_json::json;

use crate::state::AppState;

pub fn format_borderless_table(
    headers: &[String],
    rows: &[BTreeMap<String, String>],
    col_spacing: usize,
) -> String {
    if rows.is_empty() {
        return "No data available.".to_string();
    }
    let mut widths: HashMap<&str, usize> = headers
        .iter()
        .map(|h| (h.as_str(), h.chars().count()))
        .collect();
    for r in rows {
        for h in headers {
            let vlen = r.get(h).map(|s| s.chars().count()).unwrap_or(0);
            let e = widths.entry(h.as_str()).or_insert(0);
            if vlen > *e {
                *e = vlen;
            }
        }
    }

    let spacing = " ".repeat(col_spacing);
    let mut lines = Vec::with_capacity(rows.len() + 1);
    let header_line = headers
        .iter()
        .map(|h| format!("{h:<width$}", width = widths[h.as_str()]))
        .collect::<Vec<_>>()
        .join(&spacing)
        .trim_end()
        .to_string();
    lines.push(header_line);

    for r in rows {
        let row_line = headers
            .iter()
            .map(|h| {
                let v = r.get(h).map(String::as_str).unwrap_or("");
                format!("{v:<width$}", width = widths[h.as_str()])
            })
            .collect::<Vec<_>>()
            .join(&spacing)
            .trim_end()
            .to_string();
        lines.push(row_line);
    }

    lines.join("\n")
}

fn load_health_csv(
    dir: &str,
    filename: &str,
) -> Result<(Vec<String>, Vec<BTreeMap<String, String>>), String> {
    let mut filepath = PathBuf::from(dir).join(filename);
    if !filepath.exists() {
        let alt = PathBuf::from(dir).join(filename.replace(".csv", ""));
        if alt.exists() {
            filepath = alt;
        } else {
            return Err(format!(
                "File health data tidak ditemukan: {}",
                filepath.display()
            ));
        }
    }

    let file = File::open(&filepath)
        .map_err(|e| format!("Gagal membuka {}: {e}", filepath.display()))?;
    let mut rdr = csv::Reader::from_reader(file);
    let headers: Vec<String> = rdr
        .headers()
        .map_err(|e| e.to_string())?
        .iter()
        .map(String::from)
        .collect();

    let mut rows = Vec::new();
    for rec in rdr.records().flatten() {
        let mut map = BTreeMap::new();
        for (i, h) in headers.iter().enumerate() {
            map.insert(h.clone(), rec.get(i).unwrap_or("").to_string());
        }
        rows.push(map);
    }

    Ok((headers, rows))
}

fn create_health_response(
    req_headers: &HeaderMap,
    query: &HashMap<String, String>,
    category: &str,
    resource: &str,
    filename: &str,
    headers: Vec<String>,
    rows: Vec<BTreeMap<String, String>>,
) -> Response {
    let mut filtered = rows;
    for (k, v) in query {
        if !v.is_empty() && headers.iter().any(|h| h == k) {
            let v_low = v.to_lowercase();
            filtered.retain(|r| r.get(k).map(|s| s.to_lowercase()).unwrap_or_default() == v_low);
        }
    }

    let table_text = format_borderless_table(&headers, &filtered, 4);
    let req_format = query
        .get("format")
        .map(|s| s.to_lowercase())
        .unwrap_or_default();
    let accept = req_headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    if req_format == "json" || (accept.contains("application/json") && !accept.contains("text/html"))
    {
        let payload = json!({
            "status": "success",
            "category": category,
            "resource": resource,
            "source_file": filename,
            "total_records": filtered.len(),
            "columns": headers,
            "table": table_text,
            "data": filtered
        });
        let pretty = serde_json::to_string_pretty(&payload).unwrap_or_default();
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
            .body(axum::body::Body::from(pretty))
            .unwrap();
    }

    if accept.contains("text/html") && !matches!(req_format.as_str(), "text" | "plain" | "raw") {
        let html = format!(
            r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Health {category} - {resource}</title>
<style>
  :root {{ --bg-color: #0d1117; --text-color: #e6edf3; }}
  @media (prefers-color-scheme: light) {{ :root {{ --bg-color: #ffffff; --text-color: #1f2328; }} }}
  body {{ background-color: var(--bg-color); color: var(--text-color); margin: 0; padding: 24px; font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; font-size: 14px; line-height: 1.5; }}
  pre {{ margin: 0; white-space: pre; font-family: inherit; }}
</style>
</head>
<body>
<pre>{table_text}</pre>
</body>
</html>"#
        );
        return (StatusCode::OK, Html(html)).into_response();
    }

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(axum::body::Body::from(table_text))
        .unwrap()
}

#[utoipa::path(get, path = "/health/model/forecast", tag = "Data Health", responses((status = 200)))]
pub async fn health_model_forecast(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    match load_health_csv(&state.config.data_health_dir, "health_model.csv") {
        Ok((h, r)) => create_health_response(
            &req_headers,
            &query,
            "model",
            "forecast",
            "health_model.csv",
            h,
            r,
        ),
        Err(e) => (StatusCode::NOT_FOUND, Json(json!({ "status": "error", "message": e }))).into_response(),
    }
}

#[utoipa::path(
    get,
    path = "/health/obs/{obs_type}",
    tag = "Data Health",
    params(("obs_type" = String, Path, description = "Observation type")),
    responses((status = 200))
)]
pub async fn health_obs_specific(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Path(obs_type): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let clean_obs = obs_type.trim().to_lowercase();
    let filename = format!("health_{clean_obs}.csv");
    if let Ok((h, r)) = load_health_csv(&state.config.data_health_dir, &filename) {
        return create_health_response(
            &req_headers,
            &query,
            "observation",
            &clean_obs,
            &filename,
            h,
            r,
        );
    }

    if let Ok((h, all_rows)) = load_health_csv(&state.config.data_health_dir, "health_obs.csv") {
        let filtered: Vec<_> = all_rows
            .into_iter()
            .filter(|r| r.get("obs").map(|s| s.to_lowercase()).unwrap_or_default() == clean_obs)
            .collect();
        if !filtered.is_empty() {
            return create_health_response(
                &req_headers,
                &query,
                "observation",
                &clean_obs,
                "health_obs.csv",
                h,
                filtered,
            );
        }
    }

    (
        StatusCode::NOT_FOUND,
        Json(json!({
            "status": "error",
            "message": format!("Data observasi '{}' tidak ditemukan di {}", obs_type, state.config.data_health_dir)
        })),
    )
        .into_response()
}

#[utoipa::path(get, path = "/health/radar/hf", tag = "Data Health", responses((status = 200)))]
pub async fn health_radar_hf(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    match load_health_csv(&state.config.data_health_dir, "health_radar_hf.csv") {
        Ok((h, r)) => create_health_response(
            &req_headers,
            &query,
            "radar",
            "hf",
            "health_radar_hf.csv",
            h,
            r,
        ),
        Err(e) => (StatusCode::NOT_FOUND, Json(json!({ "status": "error", "message": e }))).into_response(),
    }
}

#[utoipa::path(get, path = "/health/radar/weather", tag = "Data Health", responses((status = 200)))]
pub async fn health_radar_weather(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    match load_health_csv(&state.config.data_health_dir, "health_radar_weather.csv") {
        Ok((h, r)) => create_health_response(
            &req_headers,
            &query,
            "radar",
            "weather",
            "health_radar_weather.csv",
            h,
            r,
        ),
        Err(e) => (StatusCode::NOT_FOUND, Json(json!({ "status": "error", "message": e }))).into_response(),
    }
}

#[utoipa::path(get, path = "/health/satellite/himawari", tag = "Data Health", responses((status = 200)))]
pub async fn health_satellite_himawari(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let loaded = load_health_csv(&state.config.data_health_dir, "health_satellite_hima.csv")
        .map(|(h, r)| (h, r, "health_satellite_hima.csv"))
        .or_else(|_| {
            load_health_csv(&state.config.data_health_dir, "health_satellite_himawari.csv")
                .map(|(h, r)| (h, r, "health_satellite_himawari.csv"))
        });

    match loaded {
        Ok((h, r, src)) => {
            create_health_response(&req_headers, &query, "satellite", "himawari", src, h, r)
        }
        Err(e) => (StatusCode::NOT_FOUND, Json(json!({ "status": "error", "message": e }))).into_response(),
    }
}

#[utoipa::path(get, path = "/health/summary", tag = "Data Health", responses((status = 200)))]
pub async fn health_summary(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let datasets = [
        ("model", "forecast", "health_model.csv", "/health/model/forecast"),
        ("radar", "hf", "health_radar_hf.csv", "/health/radar/hf"),
        ("radar", "weather", "health_radar_weather.csv", "/health/radar/weather"),
        ("satellite", "himawari", "health_satellite_hima.csv", "/health/satellite/himawari"),
        ("observation", "maws", "health_maws.csv", "/health/obs/maws"),
        ("observation", "vaws", "health_vaws.csv", "/health/obs/vaws"),
        ("observation", "svp", "health_svp.csv", "/health/obs/svp"),
        ("observation", "arvor_i", "health_arvor_i.csv", "/health/obs/arvor_i"),
        ("observation", "arvor_c", "health_arvor_c.csv", "/health/obs/arvor_c"),
    ];

    let headers: Vec<String> = [
        "category",
        "resource",
        "file_status",
        "total_records",
        "endpoint",
    ]
    .into_iter()
    .map(String::from)
    .collect();

    let mut rows = Vec::new();
    for (cat, res, fn_name, ep) in datasets {
        let fp = FsPath::new(&state.config.data_health_dir).join(fn_name);
        let (status_str, count) = if fp.exists() {
            match File::open(&fp) {
                Ok(f) => {
                    let rdr = csv::Reader::from_reader(f);
                    let cnt = rdr.into_records().count();
                    ("AVAILABLE", cnt)
                }
                Err(_) => ("ERROR", 0),
            }
        } else {
            ("MISSING", 0)
        };
        let mut row = BTreeMap::new();
        row.insert("category".to_string(), cat.to_string());
        row.insert("resource".to_string(), res.to_string());
        row.insert("file_status".to_string(), status_str.to_string());
        row.insert("total_records".to_string(), count.to_string());
        row.insert("endpoint".to_string(), ep.to_string());
        rows.push(row);
    }

    create_health_response(&req_headers, &query, "system", "summary", "catalog", headers, rows)
}
