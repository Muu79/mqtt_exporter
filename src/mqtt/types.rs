use serde::Deserialize;
use std::collections::HashMap;

#[derive(Debug, Deserialize)]
pub struct MqttPayload {
    #[serde(flatten)]
    pub data: HashMap<String, serde_json::Value>,
}
