use std::path::PathBuf;
use clap::{Args, Parser};

#[derive(Parser, Debug)]
#[command(
    author = "muu",
    name = "mqtt_exporter",
    version = "0.1.0",
    about = "A simple MQTT exporter for Prometheus",
    long_about = None
)]
pub struct Cli {
    #[command(flatten)]
    pub environment: EnvOptions,

    #[arg(long, short = 'v', help = "Enable verbose logging (repeat for more verbosity)", 
    long_help = "Enable verbose logging (repeat for more verbosity 1-3 (warn, info, debug))", action = clap::ArgAction::Count)]
    pub verbose: u8,
}

#[derive(Debug, Args)]
pub struct EnvOptions {
    #[arg(
        long="host",
        help = "MQTT broker host",
        default_value = "127.0.0.1"
    )]
    pub mqtt_host: String,

    #[arg(long, short = 'p', help = "MQTT broker port", default_value_t = 1883)]
    pub mqtt_port: u16,

    #[arg(long, short = 'u', help = "MQTT broker username")]
    pub mqtt_username: Option<String>,

    #[arg(long, short = 'P', help = "MQTT broker password")]
    pub mqtt_password: Option<String>,

    #[arg(
        long,
        short = 't',
        help = "MQTT topic to subscribe to",
        action = clap::ArgAction::Append
    )]
    pub mqtt_topics: Vec<String>,

    #[arg(
        long,
        short = 'e',
        help = "Prometheus endpoint to expose metrics on",
        default_value = "127.0.0.1"
    )]
    pub push_endpoint: Option<String>,
}
