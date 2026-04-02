use std::{collections::HashMap, time::UNIX_EPOCH};

use async_trait::async_trait;
use serde_json::Value;

use crate::types::MetricSample;

#[async_trait]
pub trait Backend: Send + Sync {
    async fn push(&mut self, metric: MetricSample) -> Result<(), anyhow::Error>;
    // Idempotent flush for Backends that don't support buffering (e.g. scraped metrics)
    async fn flush(&mut self) -> Result<(), anyhow::Error> {
        Ok(())
    }
}

pub fn build_metric_sample(
    name: String,
    value: Value,
    labels: HashMap<String, String>,
    timestamp: Option<i64>,
) -> MetricSample {
    let timestamp = timestamp.unwrap_or_else(|| UNIX_EPOCH.elapsed().unwrap().as_millis() as i64);
    MetricSample {
        name,
        value,
        labels,
        timestamp,
    }
}

pub mod vm;
