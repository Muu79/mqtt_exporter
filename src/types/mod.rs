use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct MetricSample {
    pub name : String,
    pub value: Value,
    pub labels: HashMap<String, String>,
    pub timestamp: i64,
}
