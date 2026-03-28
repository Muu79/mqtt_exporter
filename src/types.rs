use serde::{Deserialize, Serialize};


#[derive(Debug, Deserialize, Serialize)]
pub struct MqttPayload {
    #[serde(rename = "power")]
    active_power: u32,
    #[serde(rename = "energy")]
    energy_usage: f32,
}


pub struct VCMetrics {
    pub active_power: prometheus::Gauge,
    pub energy_usage: prometheus::Gauge,
}