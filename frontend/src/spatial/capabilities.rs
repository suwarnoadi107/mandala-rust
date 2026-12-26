use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use chrono::{DateTime, Duration, Utc};
use quick_xml::events::Event;
use quick_xml::Reader;
use reqwest::Client;
use tokio::sync::RwLock;
use tracing::info;

#[derive(Debug, Clone)]
pub struct LayerCapabilities {
    pub name: String,
    pub title: Option<String>,
    pub times: Vec<String>,
    #[allow(dead_code)]
    pub reference_times: Vec<String>,
    pub default_reference_time: Option<String>,
    #[allow(dead_code)]
    pub default_time: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct CapabilitiesSnapshot {
    pub layers: HashMap<String, LayerCapabilities>,
    pub last_synced_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct CapabilitiesStore {
    inner: Arc<RwLock<CapabilitiesSnapshot>>,
}

impl Default for CapabilitiesStore {
    fn default() -> Self {
        Self::new()
    }
}

impl CapabilitiesStore {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(CapabilitiesSnapshot::default())),
        }
    }

    pub async fn snapshot(&self) -> CapabilitiesSnapshot {
        self.inner.read().await.clone()
    }

    pub async fn get_layer(&self, layer: &str) -> Option<LayerCapabilities> {
        self.inner.read().await.layers.get(layer).cloned()
    }

    pub async fn layer_count(&self) -> usize {
        self.inner.read().await.layers.len()
    }

    /// Refreshes GetCapabilities from WMS and returns list of `(layer_name, new_ref_time)`
    /// for layers whose latest `reference_time` changed since the previous sync.
    pub async fn refresh(
        &self,
        client: &Client,
        wms_base_url: &str,
        api_key: Option<&str>,
        bearer_token: Option<&str>,
    ) -> Result<Vec<(String, String)>> {
        let sep = if wms_base_url.contains('?') { "&" } else { "?" };
        let url = format!("{wms_base_url}{sep}SERVICE=WMS&VERSION=1.3.0&REQUEST=GetCapabilities");

        let mut req = client.get(&url);
        if let Some(key) = api_key {
            req = req.header("X-API-Key", key);
        }
        if let Some(tok) = bearer_token {
            req = req.bearer_auth(tok);
        }

        let resp = req
            .send()
            .await
            .with_context(|| format!("Failed to fetch GetCapabilities from {url}"))?;
        let status = resp.status();
        let xml = resp.text().await.context("Failed to read GetCapabilities body")?;
        if !status.is_success() {
            anyhow::bail!("GetCapabilities returned HTTP {status}");
        }

        let parsed = parse_capabilities_xml(&xml)?;
        let mut changed_refs = Vec::new();

        {
            let mut guard = self.inner.write().await;
            for (name, new_layer) in &parsed {
                if let Some(new_ref) = &new_layer.default_reference_time {
                    let old_ref = guard
                        .layers
                        .get(name)
                        .and_then(|l| l.default_reference_time.as_deref());
                    if old_ref != Some(new_ref.as_str()) {
                        changed_refs.push((name.clone(), new_ref.clone()));
                    }
                }
            }
            guard.layers = parsed;
            guard.last_synced_at = Some(Utc::now());
        }

        let total_layers = self.layer_count().await;
        info!(
            layers = total_layers,
            changed_reference_times = changed_refs.len(),
            "WMS GetCapabilities synced"
        );
        Ok(changed_refs)
    }
}

#[derive(Default, Clone)]
struct LayerFrame {
    name: Option<String>,
    title: Option<String>,
    times: Vec<String>,
    reference_times: Vec<String>,
    default_reference_time: Option<String>,
    default_time: Option<String>,
}

pub fn parse_capabilities_xml(xml: &str) -> Result<HashMap<String, LayerCapabilities>> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);

    let mut stack: Vec<LayerFrame> = Vec::new();
    let mut layers: HashMap<String, LayerCapabilities> = HashMap::new();

    let mut current_tag: Option<String> = None;
    let mut current_dim_name: Option<String> = None;
    let mut current_dim_default: Option<String> = None;
    let mut text_buf = String::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let qname = e.name();
                let local = local_name(qname.as_ref());
                match local {
                    "Layer" => {
                        let inherited = stack.last().cloned().unwrap_or_default();
                        stack.push(LayerFrame {
                            name: None,
                            title: None,
                            times: inherited.times,
                            reference_times: inherited.reference_times,
                            default_reference_time: inherited.default_reference_time,
                            default_time: inherited.default_time,
                        });
                    }
                    "Name" | "Title" if !stack.is_empty() => {
                        if current_tag.is_none() {
                            current_tag = Some(local.to_string());
                            text_buf.clear();
                        }
                    }
                    "Style" => {
                        current_tag = Some("Style".to_string());
                    }
                    "Dimension" if !stack.is_empty() => {
                        current_tag = Some("Dimension".to_string());
                        current_dim_name = None;
                        current_dim_default = None;
                        text_buf.clear();
                        for attr in e.attributes().flatten() {
                            let k = local_name(attr.key.as_ref());
                            if let Ok(v) = attr.unescape_value() {
                                if k.eq_ignore_ascii_case("name") {
                                    current_dim_name = Some(v.to_string());
                                } else if k.eq_ignore_ascii_case("default") {
                                    current_dim_default = Some(v.to_string());
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
            Ok(Event::Text(e)) => {
                if matches!(current_tag.as_deref(), Some("Name" | "Title" | "Dimension")) {
                    if let Ok(t) = e.unescape() {
                        text_buf.push_str(&t);
                    }
                }
            }
            Ok(Event::End(e)) => {
                let qname = e.name();
                let local = local_name(qname.as_ref());
                match local {
                    "Style" => {
                        if current_tag.as_deref() == Some("Style") {
                            current_tag = None;
                        }
                    }
                    "Name" => {
                        if current_tag.as_deref() == Some("Name") {
                            if let Some(frame) = stack.last_mut() {
                                if frame.name.is_none() && !text_buf.is_empty() {
                                    frame.name = Some(text_buf.trim().to_string());
                                }
                            }
                            current_tag = None;
                            text_buf.clear();
                        }
                    }
                    "Title" => {
                        if current_tag.as_deref() == Some("Title") {
                            if let Some(frame) = stack.last_mut() {
                                if frame.title.is_none() && !text_buf.is_empty() {
                                    frame.title = Some(text_buf.trim().to_string());
                                }
                            }
                            current_tag = None;
                            text_buf.clear();
                        }
                    }
                    "Dimension" => {
                        if current_tag.as_deref() == Some("Dimension") {
                            if let (Some(frame), Some(dim_name)) =
                                (stack.last_mut(), current_dim_name.take())
                            {
                                let d_low = dim_name.to_ascii_lowercase();
                                let values = expand_dimension_values(text_buf.trim());
                                if d_low == "time" {
                                    if !values.is_empty() {
                                        frame.times = values;
                                    }
                                    if current_dim_default.is_some() {
                                        frame.default_time = current_dim_default.take();
                                    }
                                } else if d_low == "reference_time" || d_low == "dim_reference_time"
                                {
                                    if !values.is_empty() {
                                        frame.reference_times = values;
                                    }
                                    frame.default_reference_time = current_dim_default
                                        .take()
                                        .or_else(|| frame.reference_times.last().cloned());
                                }
                            }
                            current_tag = None;
                            text_buf.clear();
                        }
                    }
                    "Layer" => {
                        if let Some(frame) = stack.pop() {
                            if let Some(name) = frame.name {
                                let default_ref = frame
                                    .default_reference_time
                                    .or_else(|| frame.reference_times.last().cloned());
                                layers.insert(
                                    name.clone(),
                                    LayerCapabilities {
                                        name,
                                        title: frame.title,
                                        times: frame.times,
                                        reference_times: frame.reference_times,
                                        default_reference_time: default_ref,
                                        default_time: frame.default_time,
                                    },
                                );
                            }
                        }
                    }
                    _ => {}
                }
            }
            Ok(Event::Eof) => break,
            Err(err) => {
                anyhow::bail!(
                    "XML parse error at position {}: {}",
                    reader.buffer_position(),
                    err
                )
            }
            _ => {}
        }
    }

    Ok(layers)
}

fn local_name(raw: &[u8]) -> &str {
    let s = std::str::from_utf8(raw).unwrap_or("");
    match s.rsplit_once(':') {
        Some((_, local)) => local,
        None => s,
    }
}

fn expand_dimension_values(raw: &str) -> Vec<String> {
    if raw.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    for part in raw.split(',') {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        if p.contains('/') {
            let segs: Vec<&str> = p.split('/').collect();
            if segs.len() == 3 {
                if let (Ok(start), Ok(end), Some(step)) = (
                    DateTime::parse_from_rfc3339(segs[0]),
                    DateTime::parse_from_rfc3339(segs[1]),
                    parse_iso_duration(segs[2]),
                ) {
                    let mut cur = start.with_timezone(&Utc);
                    let end_utc = end.with_timezone(&Utc);
                    let mut guard = 0usize;
                    while cur <= end_utc && guard < 1000 {
                        out.push(cur.to_rfc3339());
                        cur += step;
                        guard += 1;
                    }
                    continue;
                }
            }
        }
        out.push(p.to_string());
    }
    out
}

fn parse_iso_duration(s: &str) -> Option<Duration> {
    let s = s.trim();
    if let Some(rest) = s.strip_prefix("PT") {
        if let Some(h) = rest.strip_suffix('H') {
            return h.parse::<i64>().ok().map(Duration::hours);
        }
        if let Some(m) = rest.strip_suffix('M') {
            return m.parse::<i64>().ok().map(Duration::minutes);
        }
    } else if let Some(rest) = s.strip_prefix('P') {
        if let Some(d) = rest.strip_suffix('D') {
            return d.parse::<i64>().ok().map(Duration::days);
        }
    }
    None
}
