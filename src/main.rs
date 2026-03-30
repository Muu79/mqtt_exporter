pub mod backends;
pub mod cli;
pub mod config;
pub mod mqtt;
pub mod types;
use std::time::UNIX_EPOCH;

use anyhow::anyhow;
use clap::Parser;
use cli::Cli;
use rumqttc::{
    Event::Incoming, EventLoop, Packet::Publish,
};
use tokio::time::MissedTickBehavior;
use tracing::{Level, debug, error, info};
use tracing_subscriber::fmt;

use crate::{
    config::AppConfig,
    mqtt::{MqttClient, MqttPayload},
    types::MetricSample,
};

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    let (mqtt_client, event_loop, config) = startup().await?;
    info!("Subscribing to MQTT topics");
    debug!("Topics: {:?}", config.topics);
    mqtt_client
        .subscribe_all(config.topics.iter().map(|topic| topic.pattern.as_ref()))
        .await;

    debug!("Building HTTP Client");
    let client = reqwest::Client::new();

    info!("Initializing backends");
    let mut backends: Vec<Box<dyn backends::Backend>> = Vec::new();
    // just vm for now
    backends.push(Box::new(backends::vm::VmBackend::new(
        config.backends[0].endpoint.clone(),
        client.clone(),
        None,
    )));

    poll_loop(&mut backends, event_loop, config).await?;

    Ok(())
}

async fn startup() -> Result<(MqttClient, EventLoop, AppConfig), anyhow::Error> {
    let cli = Cli::parse();

    fmt()
        .with_max_level(match cli.verbose {
            0 => Level::ERROR,
            1 => Level::WARN,
            2 => Level::INFO,
            _ => Level::DEBUG,
        })
        .init();
    debug!("Tracing initialized with verbosity level: {}", cli.verbose);
    debug!("Parsed CLI arguments: {:?}", cli);

    debug!("Parsing configuration file");
    let config: AppConfig = toml::from_str(std::fs::read_to_string(&cli.config)?.as_str())?;

    info!("Starting MQTT Exporter");
    debug!("Starting MQTT client with configuration: {:?}", config.mqtt);
    let (mqtt_client, event_loop) = MqttClient::new(
        &config.mqtt.host,
        config.mqtt.port,
        config.mqtt.username.as_deref(),
        config.mqtt.password.as_deref(),
    )
    .await;

    Ok((mqtt_client, event_loop, config))
}

async fn poll_loop(
    backends: &mut Vec<Box<dyn backends::Backend>>,
    mut event_loop: EventLoop,
    config: AppConfig,
) -> Result<(), anyhow::Error> {
    let mut flush_timer = tokio::time::interval(std::time::Duration::from_secs(10));
    flush_timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    flush_timer.tick().await; // tick immediately to avoid waiting on first flush
    loop {
        tokio::select! {
            Ok(notification) = event_loop.poll() => {
                handle_mqtt_notification(notification, backends, &config).await?;
            },
            _ = flush_timer.tick() => {
                debug!("Flush timer ticked, flushing backends");
                for backend in backends.iter_mut() {
                    if let Err(e) = backend.flush().await {
                        error!("Failed to flush backend: {:?}", e);
                    }
                }
            },
        }
    }
}

async fn handle_mqtt_notification(
    notification: rumqttc::Event,
    backends: &mut Vec<Box<dyn backends::Backend>>,
    config: &AppConfig,
) -> Result<(), anyhow::Error> {
    debug!("Received MQTT notification: {:?}", notification);
    if let Incoming(Publish(publish)) = notification {
        debug!("Received MQTT publish: {:?}", publish);

        let topic_config = config
            .topics
            .iter()
            .find(|topic| topic.pattern == publish.topic)
            .ok_or(anyhow!(
                "No matching topic configuration for received MQTT topic: {}",
                publish.topic
            ))?;
        let payload = serde_json::from_slice::<MqttPayload>(&publish.payload[..]);
        if let Ok(payload) = payload {
            debug!("Parsed MQTT payload: {:?}", payload);
            let mut metrics = Vec::new();
            for field in &topic_config.fields {
                if let Some(value) = payload.data.get(&field.path) {
                    let metric = MetricSample {
                        name: field.metric.clone(),
                        value: value.clone(),
                        labels: topic_config.labels.clone(),
                        timestamp: UNIX_EPOCH.elapsed().unwrap().as_millis() as i64,
                    };
                    debug!("Generated metric sample: {:?}", metric);
                    metrics.push(metric);
                } else {
                    error!(
                        "Field '{}' not found in MQTT payload for topic '{}'",
                        field.path, publish.topic
                    );
                }
            }

            for backend in backends.iter_mut() {
                for metric in &metrics {
                    if let Err(e) = backend.push(metric.clone()).await {
                        error!("Failed to push metric to backend: {:?}", e);
                    }
                }
            }
        } else {
            error!("Failed to parse MQTT payload: {:?}", payload.err());
        }
    }

    Ok(())
}
