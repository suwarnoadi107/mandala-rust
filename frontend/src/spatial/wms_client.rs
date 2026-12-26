use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use reqwest::Client;
use serde_json::Value;
use tokio::sync::Semaphore;
use tracing::warn;

use crate::spatial::config::SpatialConfig;

#[derive(Debug, Clone)]
pub struct FeatureSample {
    pub value: Option<f64>,
    pub unit: Option<Arc<str>>,
}

#[derive(Debug, Clone)]
pub struct RawWmsResponse {
    pub status: u16,
    pub content_type: Arc<str>,
    pub body: Bytes,
}

#[derive(Clone)]
pub struct WmsClient {
    http: Client,
    config: Arc<SpatialConfig>,
    semaphore: Arc<Semaphore>,
    upstream_requests: Arc<AtomicU64>,
    upstream_errors: Arc<AtomicU64>,
}

impl WmsClient {
    pub fn new(config: Arc<SpatialConfig>) -> Result<Self> {
        let http = Client::builder()
            .pool_max_idle_per_host(config.global_concurrency * 2)
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Duration::from_secs(60))
            .timeout(Duration::from_millis(config.wms_request_timeout_ms))
            .danger_accept_invalid_certs(true)
            .build()
            .context("Failed to build spatial reqwest HTTP client")?;

        let semaphore = Arc::new(Semaphore::new(config.global_concurrency));

        Ok(Self {
            http,
            config,
            semaphore,
            upstream_requests: Arc::new(AtomicU64::new(0)),
            upstream_errors: Arc::new(AtomicU64::new(0)),
        })
    }

    pub fn raw_http(&self) -> &Client {
        &self.http
    }

    pub fn metrics(&self) -> (u64, u64) {
        (
            self.upstream_requests.load(Ordering::Relaxed),
            self.upstream_errors.load(Ordering::Relaxed),
        )
    }

    fn apply_upstream_auth(&self, mut req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if let Some(key) = &self.config.wms_api_key {
            req = req.header("X-API-Key", key);
        }
        if let Some(tok) = &self.config.wms_bearer_token {
            req = req.bearer_auth(tok);
        }
        req
    }

    pub async fn fetch_feature_info(
        &self,
        layer: &str,
        lat: f64,
        lon: f64,
        time_str: &str,
        reference_time: Option<&str>,
    ) -> Result<FeatureSample> {
        let d = self.config.bbox_delta_deg;
        let bbox = format!(
            "{:.6},{:.6},{:.6},{:.6}",
            lat - d,
            lon - d,
            lat + d,
            lon + d
        );
        let w = self.config.wms_tile_width.to_string();
        let h = self.config.wms_tile_height.to_string();
        let i = self.config.wms_tile_i.to_string();
        let j = self.config.wms_tile_j.to_string();

        let mut query: Vec<(&str, &str)> = vec![
            ("SERVICE", "WMS"),
            ("VERSION", "1.3.0"),
            ("REQUEST", "GetFeatureInfo"),
            ("LAYERS", layer),
            ("QUERY_LAYERS", layer),
            ("CRS", "EPSG:4326"),
            ("BBOX", &bbox),
            ("WIDTH", &w),
            ("HEIGHT", &h),
            ("I", &i),
            ("J", &j),
            ("INFO_FORMAT", "application/json"),
            ("TIME", time_str),
        ];
        if let Some(rt) = reference_time {
            if !rt.is_empty() {
                query.push(("REFERENCE_TIME", rt));
            }
        }

        let max_attempts = self.config.wms_max_retries + 1;
        let mut last_err = anyhow::anyhow!("Unknown WMS fetch error");

        for attempt in 0..max_attempts {
            let result = {
                let _permit = self
                    .semaphore
                    .acquire()
                    .await
                    .context("Global WMS semaphore closed")?;
                self.upstream_requests.fetch_add(1, Ordering::Relaxed);

                let req = self.apply_upstream_auth(self.http.get(&self.config.wms_base_url).query(&query));

                match req.send().await {
                    Ok(resp) => {
                        let status = resp.status();
                        if status.is_success() {
                            match resp.bytes().await {
                                Ok(bytes) => parse_feature_json(&bytes),
                                Err(e) => Err(anyhow::anyhow!("Failed reading WMS body: {e}")),
                            }
                        } else if status.as_u16() == 429 || status.is_server_error() {
                            Err(anyhow::anyhow!("Transient WMS HTTP {status}"))
                        } else {
                            self.upstream_errors.fetch_add(1, Ordering::Relaxed);
                            anyhow::bail!("WMS returned HTTP {status}");
                        }
                    }
                    Err(e) => Err(anyhow::anyhow!("WMS network error: {e}")),
                }
            };

            match result {
                Ok(sample) => return Ok(sample),
                Err(e) => {
                    last_err = e;
                    if attempt + 1 < max_attempts {
                        let backoff_ms = 150u64 * (1u64 << attempt) + ((attempt as u64) * 37);
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    }
                }
            }
        }

        self.upstream_errors.fetch_add(1, Ordering::Relaxed);
        warn!(layer, lat, lon, time = time_str, err = %last_err, "WMS fetch failed after retries");
        Err(last_err)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn fetch_map_png(
        &self,
        layer: &str,
        crs: &str,
        bbox: &str,
        width: u32,
        height: u32,
        time_str: Option<&str>,
        reference_time: Option<&str>,
        styles: Option<&str>,
        transparent: bool,
    ) -> Result<Bytes> {
        let w = width.to_string();
        let h = height.to_string();
        let transp = if transparent { "TRUE" } else { "FALSE" };
        let styles_val = styles.unwrap_or("");

        let mut query: Vec<(&str, &str)> = vec![
            ("SERVICE", "WMS"),
            ("VERSION", "1.3.0"),
            ("REQUEST", "GetMap"),
            ("LAYERS", layer),
            ("STYLES", styles_val),
            ("CRS", crs),
            ("BBOX", bbox),
            ("WIDTH", &w),
            ("HEIGHT", &h),
            ("FORMAT", "image/png"),
            ("TRANSPARENT", transp),
        ];
        if let Some(t) = time_str {
            if !t.is_empty() {
                query.push(("TIME", t));
            }
        }
        if let Some(rt) = reference_time {
            if !rt.is_empty() {
                query.push(("REFERENCE_TIME", rt));
            }
        }

        self.fetch_png_with_retries(&query, "GetMap", layer).await
    }

    pub async fn fetch_legend_png(
        &self,
        layer: &str,
        style: Option<&str>,
        width: Option<u32>,
        height: Option<u32>,
    ) -> Result<Bytes> {
        let w = width.map(|v| v.to_string());
        let h = height.map(|v| v.to_string());

        let mut query: Vec<(&str, &str)> = vec![
            ("SERVICE", "WMS"),
            ("VERSION", "1.3.0"),
            ("REQUEST", "GetLegendGraphic"),
            ("LAYER", layer),
            ("FORMAT", "image/png"),
        ];
        if let Some(s) = style {
            if !s.is_empty() {
                query.push(("STYLE", s));
            }
        }
        if let Some(ref wv) = w {
            query.push(("WIDTH", wv));
        }
        if let Some(ref hv) = h {
            query.push(("HEIGHT", hv));
        }

        self.fetch_png_with_retries(&query, "GetLegendGraphic", layer)
            .await
    }

    pub async fn fetch_raw_wms(&self, raw_query: &str) -> Result<RawWmsResponse> {
        let url = if raw_query.is_empty() {
            self.config.wms_base_url.clone()
        } else {
            let sep = if self.config.wms_base_url.contains('?') {
                "&"
            } else {
                "?"
            };
            format!("{}{sep}{raw_query}", self.config.wms_base_url)
        };

        let max_attempts = self.config.wms_max_retries + 1;
        let mut last_err = anyhow::anyhow!("Unknown raw WMS proxy error");

        for attempt in 0..max_attempts {
            let result = {
                let _permit = self
                    .semaphore
                    .acquire()
                    .await
                    .context("Global WMS semaphore closed")?;
                self.upstream_requests.fetch_add(1, Ordering::Relaxed);

                let req = self.apply_upstream_auth(self.http.get(&url));

                match req.send().await {
                    Ok(resp) => {
                        let status = resp.status();
                        let content_type = resp
                            .headers()
                            .get(reqwest::header::CONTENT_TYPE)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("application/octet-stream")
                            .to_string();

                        if (status.as_u16() == 429 || status.is_server_error())
                            && attempt + 1 < max_attempts
                        {
                            Err(anyhow::anyhow!("Transient raw WMS HTTP {status}"))
                        } else {
                            match resp.bytes().await {
                                Ok(body) => Ok(RawWmsResponse {
                                    status: status.as_u16(),
                                    content_type: Arc::from(content_type),
                                    body,
                                }),
                                Err(e) => Err(anyhow::anyhow!("Failed reading raw WMS body: {e}")),
                            }
                        }
                    }
                    Err(e) => Err(anyhow::anyhow!("Raw WMS network error: {e}")),
                }
            };

            match result {
                Ok(raw) => return Ok(raw),
                Err(e) => {
                    last_err = e;
                    if attempt + 1 < max_attempts {
                        let backoff_ms = 150u64 * (1u64 << attempt) + ((attempt as u64) * 37);
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    }
                }
            }
        }

        self.upstream_errors.fetch_add(1, Ordering::Relaxed);
        warn!(err = %last_err, "Raw WMS passthrough failed after retries");
        Err(last_err)
    }

    async fn fetch_png_with_retries(
        &self,
        query: &[(&str, &str)],
        op: &str,
        layer: &str,
    ) -> Result<Bytes> {
        const PNG_SIG: &[u8] = b"\x89PNG\r\n\x1a\n";
        let max_attempts = self.config.wms_max_retries + 1;
        let mut last_err = anyhow::anyhow!("Unknown WMS PNG fetch error");

        for attempt in 0..max_attempts {
            let result = {
                let _permit = self
                    .semaphore
                    .acquire()
                    .await
                    .context("Global WMS semaphore closed")?;
                self.upstream_requests.fetch_add(1, Ordering::Relaxed);

                let req = self.apply_upstream_auth(self.http.get(&self.config.wms_base_url).query(query));

                match req.send().await {
                    Ok(resp) => {
                        let status = resp.status();
                        if status.is_success() {
                            match resp.bytes().await {
                                Ok(bytes) if bytes.starts_with(PNG_SIG) => Ok(bytes),
                                Ok(bytes) => {
                                    let preview =
                                        String::from_utf8_lossy(&bytes[..bytes.len().min(200)]);
                                    self.upstream_errors.fetch_add(1, Ordering::Relaxed);
                                    anyhow::bail!("WMS {op} did not return valid PNG: {preview}");
                                }
                                Err(e) => Err(anyhow::anyhow!("Failed reading WMS PNG body: {e}")),
                            }
                        } else if status.as_u16() == 429 || status.is_server_error() {
                            Err(anyhow::anyhow!("Transient WMS {op} HTTP {status}"))
                        } else {
                            self.upstream_errors.fetch_add(1, Ordering::Relaxed);
                            anyhow::bail!("WMS {op} returned HTTP {status}");
                        }
                    }
                    Err(e) => Err(anyhow::anyhow!("WMS {op} network error: {e}")),
                }
            };

            match result {
                Ok(png) => return Ok(png),
                Err(e) => {
                    last_err = e;
                    if attempt + 1 < max_attempts {
                        let backoff_ms = 150u64 * (1u64 << attempt) + ((attempt as u64) * 37);
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    }
                }
            }
        }

        self.upstream_errors.fetch_add(1, Ordering::Relaxed);
        warn!(op, layer, err = %last_err, "WMS PNG fetch failed after retries");
        Err(last_err)
    }
}

fn parse_feature_json(bytes: &[u8]) -> Result<FeatureSample> {
    let root: Value =
        serde_json::from_slice(bytes).context("Invalid JSON from WMS GetFeatureInfo")?;
    let first = root
        .get("features")
        .and_then(|f| f.as_array())
        .and_then(|arr| arr.first());

    let Some(feat) = first else {
        return Ok(FeatureSample {
            value: None,
            unit: None,
        });
    };

    let props = feat.get("properties");
    let value = props.and_then(|p| p.get("value")).and_then(|v| match v {
        Value::Number(n) => n.as_f64().filter(|x| x.is_finite()),
        Value::String(s) => s.trim().parse::<f64>().ok().filter(|x| x.is_finite()),
        _ => None,
    });

    let unit = props
        .and_then(|p| p.get("units").or_else(|| p.get("unit")))
        .and_then(|u| u.as_str())
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(Arc::<str>::from);

    Ok(FeatureSample { value, unit })
}
