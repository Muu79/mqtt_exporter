use async_trait::async_trait;
use tracing::info;

use crate::{backends::Backend, types::MetricSample};


pub struct VmBackend {
    endpoint: String,
}

impl VmBackend {
    pub fn new(endpoint: String) -> Self {
        VmBackend { endpoint }
    }
}

#[async_trait]
impl Backend for VmBackend {
    async fn push(&self, metric: MetricSample) -> Result<(), anyhow::Error> {
        info!("Pushing metric to VM backend: {:?}", metric);
        Ok(())
    }
}