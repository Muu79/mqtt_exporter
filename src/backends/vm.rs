use async_trait::async_trait;
use reqwest::Client;
use serde::Serialize;
use serde_json::Value;
use std::collections::HashMap;
use tracing::{debug, error, info, warn};

use crate::{backends::Backend, types::MetricSample};

pub struct VmBackend {
    endpoint: String,
    metrics: HashMap<String, VMSample>,
    buffer_max: usize,
    buffer_size: usize,
    http_client: Client,
}

impl VmBackend {
    pub fn new(endpoint: String, client: Client, buffer_max: Option<usize>) -> Self {
        VmBackend {
            endpoint,
            metrics: HashMap::new(),
            buffer_max: buffer_max.unwrap_or(1000),
            buffer_size: 0,
            http_client: client,
        }
    }
}

#[async_trait]
impl Backend for VmBackend {
    async fn push(&mut self, metric: MetricSample) -> Result<(), anyhow::Error> {
        if let Some(existing) = self.metrics.get_mut(&metric.name) {
            existing.values.push(metric.value);
            existing.timestamps.push(metric.timestamp);
            if self.buffer_size >= self.buffer_max {
                debug!(
                    "Buffer size {} exceeded max {}, flushing metrics",
                    self.buffer_size, self.buffer_max
                );
                self.flush().await?;
                return Ok(());
            }
        } else {
            debug!("Adding new metric: {}", metric.name);
            debug!("With labels: {:?}", metric.labels);
            self.metrics
                .insert(metric.name.clone(), VMSample::from(metric));
        }
        self.buffer_size += 1;
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), anyhow::Error> {
        if self.buffer_size == 0 {
            warn!("Flush called when buffer is empty, consider increasing push_interval");
            return Ok(());
        }
        info!(
            "Pushing {} time-series containing {} metrics to VM backend at {}",
            self.metrics.len(),
            self.buffer_size,
            self.endpoint
        );
        let mut requests = Vec::new();
        for (name, sample) in self.metrics.iter() {
            debug!("Pushing metric: {}", name);
            debug!("With labels: {:?}", sample.metric);
            debug!("Values: {:?}", sample.values);
            debug!("Timestamps: {:?}", sample.timestamps);
            requests.push(
                self.http_client
                    .post(&self.endpoint)
                    .body(serde_json::to_string(sample)?)
                    .send(),
            );
        }

        for request in requests {
            match request.await {
                Ok(response) => {
                    debug!(
                        "Successfully pushed metrics to VM backend, response status: {}",
                        response.status()
                    );
                }
                Err(e) => {
                    error!("Failed to push metric to VM backend: {:?}", e);
                }
            }
        }

        debug!("Clearing VM metrics buffer after flush");
        self.metrics.iter_mut().for_each(|(_, metric)| {
            metric.values.clear();
            metric.timestamps.clear()
        });
        self.buffer_size = 0;
        Ok(())
    }
}

#[derive(Serialize, Debug)]
pub struct VMSample {
    pub metric: HashMap<String, String>,
    pub values: Vec<Value>,
    pub timestamps: Vec<i64>,
}

impl From<MetricSample> for VMSample {
    fn from(sample: MetricSample) -> Self {
        let mut metric = HashMap::new();
        metric.insert("__name__".to_string(), sample.name);
        for (key, value) in sample.labels {
            metric.insert(key, value);
        }
        VMSample {
            metric,
            values: vec![sample.value],
            timestamps: vec![sample.timestamp],
        }
    }
}
