use std::collections::HashMap;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct MqttPayload {
    #[serde(flatten)]
    pub data: HashMap<String, serde_json::Value>,
}
