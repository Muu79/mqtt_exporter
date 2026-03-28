use std::time::UNIX_EPOCH;

use async_trait::async_trait;

use crate::types::MetricSample;


#[async_trait]
pub trait Backend {
    async fn push(&self, metric: MetricSample) -> Result<(), anyhow::Error>;
}

pub fn build_metric_sample(name: String, value: f64, labels: Vec<(String, String)>, timestamp: Option<u64>) -> MetricSample {
    let timestamp = timestamp.unwrap_or_else(|| UNIX_EPOCH.elapsed().unwrap().as_secs());
    MetricSample {
        name,
        value,
        labels,
        timestamp,
    }
}

pub mod vm;