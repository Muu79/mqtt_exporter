use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize)]
pub struct MetricSample {
    pub name : String,
    pub value: f64,
    pub labels: Vec<(String, String)>,
    pub timestamp: u64,
}

pub mod mqtt;