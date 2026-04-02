pub mod backends;
pub mod cli;
pub mod config;
pub mod mqtt;
pub mod types;
use std::{path::PathBuf, time::UNIX_EPOCH};

use anyhow::anyhow;
use clap::Parser;
use cli::Cli;
use rumqttc::{Event::Incoming, EventLoop, Packet::Publish};
use tokio::time::MissedTickBehavior;
use tracing::{Level, debug, error, info, warn};
use tracing_subscriber::fmt;

use crate::{
    config::{AppConfig, BackendConfig},
    mqtt::{MqttClient, MqttPayload},
    types::MetricSample,
};

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    let (mqtt_client, event_loop, config) = startup().await?;
    info!("Subscribing to MQTT topics");
    mqtt_client
        .subscribe_all(config.topics.iter().map(|topic| {
            debug!("Subscribing to topic: {}", topic.pattern);
            topic.pattern.as_ref()
        }))
        .await;

    info!("Initializing backends");
    let mut backends: Vec<Box<dyn backends::Backend>> = build_backends(&config);

    poll_loop(&mut backends, event_loop, config).await?;

    Ok(())
}

async fn parse_config(path: PathBuf) -> Result<AppConfig, anyhow::Error> {
    match std::fs::read_to_string(&path) {
        Ok(config_text) => match toml::from_str::<AppConfig>(&config_text) {
            Ok(config) => return Ok(config),
            Err(e) => warn!(
                "Failed to parse config file at {:?}: {:?}, use the provided \
                config.example.toml as a template to structure yours, \
                or remove the --config argument to use the default configuration path",
                path, e
            ),
        },
        Err(e) => {
            return Err(anyhow!(
                "Failed to read specified config file at {:?}: {:?}
                Please ensure the file exists and is readable, or remove \
                the --config argument to use the default configuration path",
                path,
                e
            ));
        }
    };
    let default_config = AppConfig::default();
    Ok(default_config)
}

async fn write_default_config(path: PathBuf) -> Result<(), anyhow::Error> {
    let default_config = AppConfig::default();
    let config_text = toml::to_string_pretty(&default_config)
        .map_err(|e| anyhow!("Failed to serialize default config: {:?}", e))?;
    std::fs::write(&path, config_text)
        .map_err(|e| anyhow!("Failed to write default config to {:?}: {:?}", path, e))?;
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
    let config = if let Some(config_path) = cli.config {
        debug!(
            "Using configuration file from CLI argument: {:?}",
            config_path
        );
        parse_config(config_path).await?
    } else {
        let default_path = AppConfig::get_os_default_config_path();
        debug!(
            "No configuration file specified, using OS default path: {:?}",
            default_path
        );
        if !default_path.exists() {
            info!(
                "Default configuration file not found at {:?}, writing default configuration",
                default_path
            );
            write_default_config(default_path.clone()).await?;
            info!(
                "Default configuration written to {:?}, please edit this file with your MQTT \
                 and backend settings before restarting the application",
                default_path
            );
            std::process::exit(0);
        }
        parse_config(default_path).await?
    };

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

fn build_backends(config: &AppConfig) -> Vec<Box<dyn backends::Backend>> {
    let mut backends: Vec<Box<dyn backends::Backend>> = Vec::new();
    for backend_config in &config.backends.backend {
        debug!("Initializing backend with config: {:?}", backend_config);
        backends.push(BackendConfig::to_named_backend(backend_config));
    }
    backends
}

async fn poll_loop(
    backends: &mut Vec<Box<dyn backends::Backend>>,
    mut event_loop: EventLoop,
    config: AppConfig,
) -> Result<(), anyhow::Error> {
    let mut flush_timer = tokio::time::interval(std::time::Duration::from_millis(
        config.backends.push_interval_ms,
    ));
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
            .find(|topic| topic.pattern == publish.topic);
        if topic_config.is_none() {
            warn!(
                "No topic configuration found for received topic: {}",
                publish.topic
            );
            return Ok(());
        }
        let topic_config = topic_config.unwrap();
        debug!("Matched MQTT topic to configuration: {:?}", topic_config);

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
