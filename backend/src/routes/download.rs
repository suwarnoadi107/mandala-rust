use std::path::PathBuf;
use std::pin::Pin;
use std::task::{Context, Poll};

use axum::{
    body::Body,
    extract::{Query, State},
    http::{header, HeaderMap, StatusCode},
    response::Response,
};
use bytes::Bytes;
use futures::Stream;
use serde::Deserialize;
use tokio_util::io::ReaderStream;

use crate::engine::export::{cleanup_stale_temp_files, export_dataset_to_file};
use crate::engine::types::QueryParams;
use crate::error::{api_error_to_response, render_error_response, ApiError};
use crate::state::AppState;

#[derive(Debug, Deserialize)]
pub struct DownloadQuery {
    pub datatype: Option<String>,
    pub dataname: Option<String>,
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
    pub step_time: Option<String>,
    pub bmkgid: Option<String>,
    pub mode: Option<String>,
    pub format: Option<String>,
}

/// Streams a temp file and removes it from disk unconditionally on Drop
/// (whether streaming completes normally OR the client disconnects early).
struct CleanupFileStream {
    inner: ReaderStream<tokio::fs::File>,
    path: PathBuf,
}

impl Stream for CleanupFileStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

impl Drop for CleanupFileStream {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn opt_disp(v: Option<&str>) -> &str {
    v.unwrap_or("None")
}

fn opt_f64_disp(v: Option<f64>) -> String {
    v.map(|x| x.to_string()).unwrap_or_else(|| "None".to_string())
}

#[utoipa::path(
    get,
    path = "/internal/download",
    tag = "Data",
    responses(
        (status = 200, description = "File downloaded successfully (.nc, .csv, or .zarr.zip)"),
        (status = 404, description = "Data not found"),
        (status = 500, description = "Internal Server Error")
    )
)]
pub async fn internal_api_download(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<DownloadQuery>,
) -> Response {
    cleanup_stale_temp_files(
        state.config.download_temp_dir.as_deref(),
        state.config.download_temp_max_age_sec,
        false,
    );

    let datatype = q.datatype.unwrap_or_default().trim().to_lowercase();
    let dataname = q.dataname.unwrap_or_default().trim().to_string();

    if datatype == "weather_radar" {
        return render_error_response(
            &headers,
            StatusCode::BAD_REQUEST,
            "Bad Request",
            Some("Datatype 'weather_radar' from local drive is not supported or disabled."),
            None,
            state.config.debug,
        );
    }

    let data_format = q.format.unwrap_or_default().trim().to_lowercase();

    let params = QueryParams {
        datatype: datatype.clone(),
        dataname: dataname.clone(),
        lat: q.lat.clone(),
        lon: q.lon.clone(),
        minlat: q.minlat,
        maxlat: q.maxlat,
        minlon: q.minlon,
        maxlon: q.maxlon,
        var: q.var.clone(),
        level: q.level.clone(),
        time: q.time.clone(),
        starttime: q.starttime.clone(),
        endtime: q.endtime.clone(),
        time_step: q.time_step.or(q.step_time),
        bmkgid: q.bmkgid.clone(),
        mode: q.mode.clone(),
    };

    let ds = match crate::engine::get_data(&state.s3_store, &state.config, &params).await {
        Ok(d) => d,
        Err(e) => return api_error_to_response(&headers, e, state.config.debug),
    };

    let (temp_path, mime, ext) = match export_dataset_to_file(
        ds,
        &data_format,
        state.config.download_temp_dir.clone(),
    )
    .await
    {
        Ok(res) => res,
        Err(e) => {
            return api_error_to_response(
                &headers,
                ApiError::internal(format!("Failed exporting download file: {e}")),
                state.config.debug,
            );
        }
    };

    let download_name = if ext == ".csv" {
        format!(
            "datatype_{datatype}ANDdataname_{dataname}ANDtime_{}ANDstarttime_{}ANDendtime_{}ANDvar_{}ANDlevel_{}ANDbmkgid_{}.csv",
            opt_disp(q.time.as_deref()),
            opt_disp(q.starttime.as_deref()),
            opt_disp(q.endtime.as_deref()),
            opt_disp(q.var.as_deref()),
            opt_disp(q.level.as_deref()),
            opt_disp(q.bmkgid.as_deref()),
        )
    } else {
        format!(
            "datatype_{datatype}ANDdataname_{dataname}ANDtime_{}ANDstarttime_{}ANDendtime_{}ANDlat_{}ANDlon_{}ANDminlat_{}ANDmaxlat_{}ANDminlon_{}ANDmaxlon_{}ANDvar_{}ANDlevel_{}{ext}",
            opt_disp(q.time.as_deref()),
            opt_disp(q.starttime.as_deref()),
            opt_disp(q.endtime.as_deref()),
            opt_disp(q.lat.as_deref()),
            opt_disp(q.lon.as_deref()),
            opt_f64_disp(q.minlat),
            opt_f64_disp(q.maxlat),
            opt_f64_disp(q.minlon),
            opt_f64_disp(q.maxlon),
            opt_disp(q.var.as_deref()),
            opt_disp(q.level.as_deref()),
        )
    };

    let file_len = std::fs::metadata(&temp_path).map(|m| m.len()).ok();
    let file = match tokio::fs::File::open(&temp_path).await {
        Ok(f) => f,
        Err(e) => {
            let _ = std::fs::remove_file(&temp_path);
            return api_error_to_response(
                &headers,
                ApiError::internal(format!("Failed opening exported file: {e}")),
                state.config.debug,
            );
        }
    };

    let stream = CleanupFileStream {
        inner: ReaderStream::with_capacity(file, 64 * 1024),
        path: temp_path,
    };

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, mime)
        .header(
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{download_name}\""),
        );
    if let Some(len) = file_len {
        builder = builder.header(header::CONTENT_LENGTH, len.to_string());
    }

    builder.body(Body::from_stream(stream)).unwrap()
}
