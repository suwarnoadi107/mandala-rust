use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::Utc;
use redis::aio::ConnectionManager;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

const JOB_META_PREFIX: &str = "mandala_rust_job_meta:";
const JOB_RESULT_PREFIX: &str = "mandala_rust_job_res:";
const JOB_INDEX_KEY: &str = "mandala_rust_job_ids";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobMeta {
    pub job_id: String,
    pub status: String,
    pub progress: u8,
    pub created_at: String,
    pub updated_at: String,
    pub start_time: f64,
    pub elapsed_seconds: Option<f64>,
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
struct LocalJob {
    meta: JobMeta,
    result: Option<Value>,
}

pub struct JobManager {
    redis: Option<ConnectionManager>,
    ttl_sec: u64,
    jobs: Mutex<HashMap<String, LocalJob>>,
}

impl JobManager {
    pub fn new(redis: Option<ConnectionManager>, ttl_sec: u64) -> Self {
        Self {
            redis,
            ttl_sec,
            jobs: Mutex::new(HashMap::new()),
        }
    }

    fn now_secs() -> f64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0)
    }

    async fn save_meta_redis(&self, meta: &JobMeta) {
        let Some(mut conn) = self.redis.clone() else {
            return;
        };
        if let Ok(raw) = serde_json::to_string(meta) {
            let mut pipe = redis::pipe();
            pipe.set_ex(format!("{JOB_META_PREFIX}{}", meta.job_id), raw, self.ttl_sec)
                .sadd(JOB_INDEX_KEY, &meta.job_id)
                .expire(JOB_INDEX_KEY, (self.ttl_sec * 2) as i64);
            let _: redis::RedisResult<()> = pipe.query_async(&mut conn).await;
        }
    }

    async fn save_result_redis(&self, job_id: &str, result: &Value) {
        let Some(mut conn) = self.redis.clone() else {
            return;
        };
        if let Ok(raw) = serde_json::to_string(result) {
            let _: redis::RedisResult<()> = conn
                .set_ex(format!("{JOB_RESULT_PREFIX}{job_id}"), raw, self.ttl_sec)
                .await;
        }
    }

    pub async fn submit_job<F, Fut>(self: &Arc<Self>, task: F) -> String
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<Value, String>> + Send + 'static,
    {
        let job_id = Uuid::new_v4().to_string();
        let now = Self::now_secs();
        let created_at = Utc::now().format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string();

        let meta = JobMeta {
            job_id: job_id.clone(),
            status: "processing".to_string(),
            progress: 0,
            created_at: created_at.clone(),
            updated_at: created_at,
            start_time: now,
            elapsed_seconds: None,
            error: None,
        };

        if let Ok(mut guard) = self.jobs.lock() {
            guard.insert(
                job_id.clone(),
                LocalJob {
                    meta: meta.clone(),
                    result: None,
                },
            );
        }
        self.save_meta_redis(&meta).await;

        let mgr = self.clone();
        let jid = job_id.clone();
        tokio::spawn(async move {
            let outcome = task().await;
            let elapsed = ((Self::now_secs() - now) * 100.0).round() / 100.0;
            let updated_at = Utc::now().format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string();

            match outcome {
                Ok(res) => {
                    let done_meta = JobMeta {
                        status: "completed".to_string(),
                        progress: 100,
                        updated_at,
                        elapsed_seconds: Some(elapsed),
                        ..meta
                    };
                    if let Ok(mut guard) = mgr.jobs.lock() {
                        if let Some(entry) = guard.get_mut(&jid) {
                            entry.meta = done_meta.clone();
                            entry.result = Some(res.clone());
                        }
                    }
                    mgr.save_result_redis(&jid, &res).await;
                    mgr.save_meta_redis(&done_meta).await;
                }
                Err(err_msg) => {
                    let fail_meta = JobMeta {
                        status: "failed".to_string(),
                        updated_at,
                        elapsed_seconds: Some(elapsed),
                        error: Some(err_msg),
                        ..meta
                    };
                    if let Ok(mut guard) = mgr.jobs.lock() {
                        if let Some(entry) = guard.get_mut(&jid) {
                            entry.meta = fail_meta.clone();
                        }
                    }
                    mgr.save_meta_redis(&fail_meta).await;
                }
            }
        });

        job_id
    }

    pub async fn get_job(&self, job_id: &str) -> Option<Value> {
        if let Some(mut conn) = self.redis.clone() {
            if let Ok(Some(raw)) = conn
                .get::<_, Option<String>>(format!("{JOB_META_PREFIX}{job_id}"))
                .await
            {
                if let Ok(meta) = serde_json::from_str::<JobMeta>(&raw) {
                    return Some(meta_to_public_json(&meta));
                }
            }
        }
        if let Ok(guard) = self.jobs.lock() {
            return guard.get(job_id).map(|j| meta_to_public_json(&j.meta));
        }
        None
    }

    pub async fn get_result(&self, job_id: &str) -> Option<(JobMeta, Option<Value>)> {
        if let Some(mut conn) = self.redis.clone() {
            if let Ok(Some(raw)) = conn
                .get::<_, Option<String>>(format!("{JOB_META_PREFIX}{job_id}"))
                .await
            {
                if let Ok(meta) = serde_json::from_str::<JobMeta>(&raw) {
                    let res = if meta.status == "completed" {
                        conn.get::<_, Option<String>>(format!("{JOB_RESULT_PREFIX}{job_id}"))
                            .await
                            .ok()
                            .flatten()
                            .and_then(|s| serde_json::from_str(&s).ok())
                    } else {
                        None
                    };
                    return Some((meta, res));
                }
            }
        }
        if let Ok(guard) = self.jobs.lock() {
            return guard
                .get(job_id)
                .map(|j| (j.meta.clone(), j.result.clone()));
        }
        None
    }

    pub async fn clear_jobs(&self, include_running: bool) -> usize {
        let mut removed = 0usize;
        if let Some(mut conn) = self.redis.clone() {
            if let Ok(job_ids) = conn.smembers::<_, Vec<String>>(JOB_INDEX_KEY).await {
                for jid in job_ids {
                    let raw: Option<String> = conn
                        .get(format!("{JOB_META_PREFIX}{jid}"))
                        .await
                        .ok()
                        .flatten();
                    let Some(r) = raw else {
                        let _: redis::RedisResult<()> = conn.srem(JOB_INDEX_KEY, &jid).await;
                        continue;
                    };
                    let status = serde_json::from_str::<JobMeta>(&r)
                        .map(|m| m.status)
                        .unwrap_or_default();
                    if include_running || status != "processing" {
                        let _: redis::RedisResult<()> = conn
                            .del(&[
                                format!("{JOB_META_PREFIX}{jid}"),
                                format!("{JOB_RESULT_PREFIX}{jid}"),
                            ])
                            .await;
                        let _: redis::RedisResult<()> = conn.srem(JOB_INDEX_KEY, &jid).await;
                        removed += 1;
                    }
                }
            }
        }

        if let Ok(mut guard) = self.jobs.lock() {
            let before = guard.len();
            if include_running {
                guard.clear();
            } else {
                guard.retain(|_, j| j.meta.status == "processing");
            }
            let local_removed = before - guard.len();
            return removed.max(local_removed);
        }
        removed
    }

    pub async fn get_stats(&self) -> Value {
        if let Some(mut conn) = self.redis.clone() {
            if let Ok(job_ids) = conn.smembers::<_, Vec<String>>(JOB_INDEX_KEY).await {
                let (mut total, mut processing, mut completed, mut failed) = (0, 0, 0, 0);
                for jid in job_ids {
                    if let Ok(Some(raw)) = conn
                        .get::<_, Option<String>>(format!("{JOB_META_PREFIX}{jid}"))
                        .await
                    {
                        if let Ok(m) = serde_json::from_str::<JobMeta>(&raw) {
                            total += 1;
                            match m.status.as_str() {
                                "processing" => processing += 1,
                                "completed" => completed += 1,
                                "failed" => failed += 1,
                                _ => {}
                            }
                        }
                    }
                }
                return json!({
                    "backend": "redis",
                    "total": total,
                    "processing": processing,
                    "completed": completed,
                    "failed": failed,
                });
            }
        }

        if let Ok(guard) = self.jobs.lock() {
            let total = guard.len();
            let processing = guard.values().filter(|j| j.meta.status == "processing").count();
            let completed = guard.values().filter(|j| j.meta.status == "completed").count();
            let failed = guard.values().filter(|j| j.meta.status == "failed").count();
            return json!({
                "backend": "memory",
                "total": total,
                "processing": processing,
                "completed": completed,
                "failed": failed,
            });
        }

        json!({ "backend": "memory", "total": 0, "processing": 0, "completed": 0, "failed": 0 })
    }
}

fn meta_to_public_json(meta: &JobMeta) -> Value {
    let elapsed = meta.elapsed_seconds.unwrap_or_else(|| {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        ((now - meta.start_time) * 100.0).round() / 100.0
    });
    json!({
        "job_id": meta.job_id,
        "status": meta.status,
        "progress": meta.progress,
        "created_at": meta.created_at,
        "updated_at": meta.updated_at,
        "elapsed_seconds": elapsed,
        "error": meta.error,
    })
}
