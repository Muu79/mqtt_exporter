use std::path::PathBuf;
use clap::Parser;

#[derive(Parser, Debug)]
#[command(
    author = "muu",
    name = "mqtt_exporter",
    version = "0.1.0",
    about = "A simple MQTT exporter for Prometheus",
    long_about = None
)]
pub struct Cli {
    #[arg(long, short = 'c', help = "Path to configuration file (TOML format)", required = true)]
    pub config: PathBuf,

    #[arg(long, short = 'v', help = "Enable verbose logging (repeat for more verbosity)",
    long_help = "Enable verbose logging (repeat for more verbosity 1-3 (warn, info, debug))", action = clap::ArgAction::Count)]
    pub verbose: u8,
}
