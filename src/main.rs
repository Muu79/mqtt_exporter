pub mod backends;
pub mod cli;
pub mod mqtt;
pub mod types;
use clap::Parser;
use cli::Cli;
use rumqttc::{Event::Incoming, Packet::Publish};
use tracing::{error, info, debug, Level};
use tracing_subscriber::fmt;
use types::mqtt::MqttPayload;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    debug!("Parsing command line arguments");
    let cli = Cli::parse();
    debug!("Parsed command line arguments: {:?}", cli);
    
    fmt().with_max_level(match cli.verbose {
        0 => Level::ERROR,
        1 => Level::WARN,
        2 => Level::INFO,
        _ => Level::DEBUG,
    }).init();

    info!("Starting MQTT Exporter");
    info!(
        "Starting MQTT client with configuration: {:?}",
        cli.environment
    );
    let (mqtt_client, mut event_loop) = mqtt::MqttClient::new(
        &cli.environment.mqtt_host,
        cli.environment.mqtt_port,
        cli.environment.mqtt_username.as_deref(),
        cli.environment.mqtt_password.as_deref(),
    ).await;

    mqtt_client.subscribe_all(&cli.environment.mqtt_topics).await;

    while let Ok(notification) = event_loop.poll().await {
        println!("Received MQTT notification: {:?}", notification);
        if let rumqttc::Event::Incoming(rumqttc::Packet::Publish(publish)) = notification {
            let payload = serde_json::from_slice::<MqttPayload>(&publish.payload[..]);
            if let Ok(payload) = payload {
                println!("Parsed MQTT payload: {:?}", payload);
            } else {
                eprintln!("Failed to parse MQTT payload: {:?}", payload.err());
            }
        }
    }

}
