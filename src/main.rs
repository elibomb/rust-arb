use std::sync::Arc;

use dotenv::dotenv;
use tracing::{info, level_filters::LevelFilter};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

mod core;
mod data;
mod execution;
mod strategies;
mod risk;
mod arb_engine;

use crate::core::Config;
use crate::arb_engine::ArbEngine;

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    // Load .env file
    dotenv().ok();

    // Load configuration
    let config = Config::load();

    // Initialize logger
    let filter = match config.log_level.to_uppercase().as_str() {
        "DEBUG" => LevelFilter::DEBUG,
        "INFO" => LevelFilter::INFO,
        "WARN" => LevelFilter::WARN,
        "ERROR" => LevelFilter::ERROR,
        _ => LevelFilter::INFO,
    };
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer()
            .with_target(true)
            .with_thread_ids(true)
            .with_ansi(true))
        .with(filter)
        .init();

    info!("Configuration loaded");
    info!("  Arb enabled: {}", config.arb_enabled);
    info!("  Dry run: {}", config.dry_run);

    if !config.arb_enabled {
        println!("Arbitrage mode is disabled. Set ARB_ENABLED=true to run.");
        return Ok(());
    }

    let engine = ArbEngine::new(config);
    let engine_arc = Arc::new(engine);
    engine_arc.run().await?;

    Ok(())
}
