use std::env;
use std::sync::Arc;
use tokio::sync::mpsc;

mod logger;
mod sensor;
mod matrix;
mod math_engine;
mod jito;
mod iron_spider;
mod nonce_manager;
mod cex_feed;
mod priority_engine;
mod shadow_executor;
mod flow_arb;
mod wallet_tracker;
mod slot_monitor;
mod phoenix_controller;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize slot monitor
    let slot_monitor = Arc::new(slot_monitor::SlotMonitor::new(
        mpsc::unbounded_channel().0,
        100,
        0.3,
    ));
    
    // Initialize iron spider (no arguments needed)
    let iron_spider = Arc::new(iron_spider::IronSpider::new());
    
    // Initialize logger with required dependencies
    let logger = Arc::new(logger::Logger::new(iron_spider.clone(), slot_monitor.clone())?);
    logger.info("Starting Spiderman-NYC-Bot...".to_string());
    
    // Get configuration from environment variables
    let rpc_url = env::var("RPC_URL").unwrap_or_else(|_| "https://api.mainnet-beta.solana.com".to_string());
    let private_key_b58 = env::var("PRIVATE_KEY").expect("PRIVATE_KEY environment variable must be set");
    let private_key = bs58::decode(private_key_b58).into_vec().expect("Invalid private key");
    let jito_auth_key = env::var("JITO_AUTH_KEY").expect("JITO_AUTH_KEY environment variable must be set");
    
    // Optional CEX credentials
    let cex_api_key = env::var("CEX_API_KEY").ok();
    let cex_api_secret = env::var("CEX_API_SECRET").ok();
    
    // Configuration parameters
    let min_profit_threshold_lamports = sol_to_lamports(
        env::var("MIN_PROFIT_THRESHOLD_SOL")
            .unwrap_or_else(|_| "0.01".to_string())
            .parse::<f64>()
            .unwrap_or(0.01)
    );
    let max_bundle_size = env::var("MAX_BUNDLE_SIZE")
        .unwrap_or_else(|_| "5".to_string())
        .parse::<usize>()
        .unwrap_or(5);
    let risk_tolerance = env::var("RISK_TOLERANCE")
        .unwrap_or_else(|_| "0.3".to_string())
        .parse::<f64>()
        .unwrap_or(0.3);
    
    // Create Phoenix Controller
    let phoenix_controller = Arc::new(phoenix_controller::PhoenixController::new(
        rpc_url,
        private_key,
        jito_auth_key,
        cex_api_key,
        cex_api_secret,
        min_profit_threshold_lamports,
        max_bundle_size,
        risk_tolerance,
    )?);
    
    // Start Phoenix Controller
    if let Err(e) = phoenix_controller.start().await {
        logger.error(format!("Phoenix Controller failed to start: {}", e));
        return Err(e);
    }
    
    logger.info("Spiderman-NYC-Bot shutdown complete".to_string());
    Ok(())
}

// Helper function to convert lamports to SOL
fn lamports_to_sol(lamports: u64) -> f64 {
    lamports as f64 / 1_000_000_000.0
}

// Helper function to convert SOL to lamports
fn sol_to_lamports(sol: f64) -> u64 {
    (sol * 1_000_000_000.0) as u64
}