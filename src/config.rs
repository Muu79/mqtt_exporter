use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
#[cfg(windows)]
use std::path::Path;
use std::path::PathBuf;

use crate::backends::vm::VmBackend;

lazy_static::lazy_static! {
    pub static ref CLIENT: Client = Client::new();
}

#[derive(Debug, Deserialize, Serialize)]
pub struct AppConfig {
    pub mqtt: MqttConfig,
    pub topics: Vec<MqttTopic>,
    pub backends: BackendContainer,
}

impl AppConfig {
    pub fn get_os_default_config_path() -> std::path::PathBuf {
        #[cfg(unix)]
        return PathBuf::from("/etc/mqtt_exporter/config.toml");

        #[cfg(windows)]
        return PathBuf::from(
            dirs::config_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join("mqtt_exporter")
                .join("config.toml"),
        );

        #[cfg(not(any(unix, windows)))]
        return PathBuf::from("config.toml");
    }
}

impl Default for AppConfig {
    fn default() -> Self {
        AppConfig {
            mqtt: MqttConfig {
                host: "localhost".to_string(),
                port: 1883,
                client_id: "mqtt_exporter".to_string(),
                username: None,
                password: None,
            },
            topics: vec![],
            backends: BackendContainer {
                push_interval_ms: default_push_interval(),
                buffer_size: default_buffer_size(),
                backend: vec![],
            },
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct MqttConfig {
    pub host: String,
    pub port: u16,
    pub client_id: String,
    pub username: Option<String>,
    pub password: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct MqttTopic {
    pub pattern: String,
    pub labels: HashMap<String, String>,
    pub fields: Vec<MqttTopicField>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct MqttTopicField {
    pub path: String,
    pub metric: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct BackendContainer {
    #[serde(default = "default_push_interval")]
    pub push_interval_ms: u64,
    #[serde(default = "default_buffer_size")]
    pub buffer_size: usize,
    pub backend: Vec<BackendConfig>,
}
fn default_push_interval() -> u64 {
    10000
}
fn default_buffer_size() -> usize {
    1000
}

#[derive(Debug, Deserialize, Serialize)]
pub struct BackendConfig {
    pub name: String,
    pub endpoint: String,
    pub buffer_size: Option<usize>,
    pub push_interval_ms: Option<u64>,
}

impl BackendConfig {
    pub fn to_named_backend(&self) -> Box<dyn crate::backends::Backend> {
        match self.name.as_str() {
            "victoria_metrics" => Box::new(VmBackend::from(self)),
            _ => panic!("Unsupported backend: {}", self.name),
        }
    }
}

impl From<&BackendConfig> for VmBackend {
    fn from(config: &BackendConfig) -> Self {
        VmBackend::new(
            config.endpoint.clone(),
            crate::config::CLIENT.clone(),
            config.buffer_size,
        )
    }
}

impl From<&BackendConfig> for Box<dyn crate::backends::Backend> {
    fn from(config: &BackendConfig) -> Self {
        match config.name.as_str() {
            "victoria_metrics" => Box::new(VmBackend::from(config)),
            _ => panic!("Unsupported backend: {}", config.name),
        }
    }
}
