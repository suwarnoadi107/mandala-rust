use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;

use redis::aio::ConnectionManager;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const MAX_HISTORY_ITEMS: usize = 500;
const HISTORY_REDIS_KEY: &str = "mandala_rust_request_history";
const HISTORY_SEQ_KEY: &str = "mandala_rust_request_history_seq";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryRecord {
    pub id: u64,
    pub timestamp: String,
    pub method: String,
    pub endpoint: String,
    pub query_string: String,
    pub query_params: BTreeMap<String, String>,
    pub datatype: String,
    pub dataname: String,
    pub location: String,
    pub format: String,
    pub status_code: u16,
    pub duration_ms: f64,
    pub client_ip: String,
}

pub struct RequestTracker {
    redis: Option<ConnectionManager>,
    memory: Mutex<(u64, VecDeque<HistoryRecord>)>,
}

impl RequestTracker {
    pub fn new(redis: Option<ConnectionManager>) -> Self {
        Self {
            redis,
            memory: Mutex::new((0, VecDeque::with_capacity(MAX_HISTORY_ITEMS))),
        }
    }

    pub async fn add_record(&self, mut record: HistoryRecord) {
        if let Some(mut conn) = self.redis.clone() {
            if let Ok(seq) = conn.incr::<_, _, u64>(HISTORY_SEQ_KEY, 1).await {
                record.id = seq;
                if let Ok(raw) = serde_json::to_string(&record) {
                    let mut pipe = redis::pipe();
                    pipe.lpush(HISTORY_REDIS_KEY, raw)
                        .ltrim(HISTORY_REDIS_KEY, 0, (MAX_HISTORY_ITEMS as isize) - 1);
                    if pipe.query_async::<()>(&mut conn).await.is_ok() {
                        return;
                    }
                }
            }
        }

        if let Ok(mut guard) = self.memory.lock() {
            guard.0 += 1;
            record.id = guard.0;
            if guard.1.len() >= MAX_HISTORY_ITEMS {
                guard.1.pop_back();
            }
            guard.1.push_front(record);
        }
    }

    async fn load_all(&self) -> Vec<HistoryRecord> {
        if let Some(mut conn) = self.redis.clone() {
            if let Ok(raw_items) = conn
                .lrange::<_, Vec<String>>(HISTORY_REDIS_KEY, 0, (MAX_HISTORY_ITEMS as isize) - 1)
                .await
            {
                return raw_items
                    .into_iter()
                    .filter_map(|s| serde_json::from_str(&s).ok())
                    .collect();
            }
        }
        if let Ok(guard) = self.memory.lock() {
            return guard.1.iter().cloned().collect();
        }
        Vec::new()
    }

    pub async fn get_history(
        &self,
        limit: Option<usize>,
        datatype: Option<&str>,
    ) -> Vec<HistoryRecord> {
        let mut items = self.load_all().await;
        if let Some(dt) = datatype.map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty()) {
            items.retain(|item| item.datatype.to_lowercase() == dt);
        }
        if let Some(l) = limit {
            if l > 0 {
                items.truncate(l);
            }
        }
        items
    }

    pub async fn clear(&self) {
        if let Some(mut conn) = self.redis.clone() {
            let _: redis::RedisResult<()> = conn.del(&[HISTORY_REDIS_KEY, HISTORY_SEQ_KEY]).await;
        }
        if let Ok(mut guard) = self.memory.lock() {
            guard.1.clear();
        }
    }

    pub async fn get_stats(&self) -> Value {
        let items = self.load_all().await;
        let total = items.len();
        if total == 0 {
            return json!({
                "total_requests": 0,
                "avg_duration_ms": 0,
                "status_counts": {},
                "datatype_counts": {},
                "format_counts": {},
                "top_datanames": [],
            });
        }

        let avg_dur = ((items.iter().map(|i| i.duration_ms).sum::<f64>() / total as f64) * 100.0)
            .round()
            / 100.0;

        let mut status_counts: BTreeMap<String, usize> = BTreeMap::new();
        let mut datatype_counts: BTreeMap<String, usize> = BTreeMap::new();
        let mut format_counts: BTreeMap<String, usize> = BTreeMap::new();
        let mut dataname_counts: BTreeMap<String, usize> = BTreeMap::new();

        for item in &items {
            *status_counts.entry(item.status_code.to_string()).or_default() += 1;
            let dt = if item.datatype.is_empty() {
                "other".to_string()
            } else {
                item.datatype.clone()
            };
            *datatype_counts.entry(dt).or_default() += 1;
            let fmt = if item.format.is_empty() {
                "json".to_string()
            } else {
                item.format.clone()
            };
            *format_counts.entry(fmt).or_default() += 1;
            if !item.dataname.is_empty() && item.dataname != "-" {
                *dataname_counts.entry(item.dataname.clone()).or_default() += 1;
            }
        }

        let mut top_dn: Vec<(String, usize)> = dataname_counts.into_iter().collect();
        top_dn.sort_by(|a, b| b.1.cmp(&a.1));
        top_dn.truncate(5);
        let top_datanames: Vec<Value> = top_dn
            .into_iter()
            .map(|(name, count)| json!({ "name": name, "count": count }))
            .collect();

        json!({
            "total_requests": total,
            "avg_duration_ms": avg_dur,
            "status_counts": status_counts,
            "datatype_counts": datatype_counts,
            "format_counts": format_counts,
            "top_datanames": top_datanames,
        })
    }
}
