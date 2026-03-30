use std::collections::HashMap;
use serde::Deserialize;


#[derive(Debug, Deserialize)]
pub struct AppConfig {
    pub mqtt: MqttConfig,
    pub topics: Vec<MqttTopic>,
    pub backends: Vec<BackendConfig>,
}

#[derive(Debug, Deserialize)]
pub struct MqttConfig {
    pub host: String,
    pub port: u16,
    pub client_id: String,
    pub username: Option<String>,
    pub password: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct MqttTopic {
    pub pattern: String,
    pub labels: HashMap<String, String>,
    pub fields: Vec<MqttTopicField>,
}

#[derive(Debug, Deserialize)]
pub struct MqttTopicField {
    pub path: String,
    pub metric: String,
}

#[derive(Debug, Deserialize)]
pub struct BackendConfig {
    pub endpoint: String,
    pub push_interval_ms: Option<u64>,
}

pub struct VmConfig {
    pub endpoint: String,
    pub push_interval_ms: u64,
}

impl From<&BackendConfig> for VmConfig {
    fn from(config: &BackendConfig) -> Self {
        VmConfig {
            endpoint: config.endpoint.clone(),
            push_interval_ms: config.push_interval_ms.unwrap_or(5000),
        }
    }
}
