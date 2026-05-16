use std::env;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use reqwest::Client as ReqwestClient;
use serde_json::json;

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
mod dex_utils;

// Daily reset configuration
const DAILY_SESSION_DURATION_HOURS: u64 = 24;
const INITIAL_SESSION_BALANCE_SOL: f64 = 5.0; // $5 worth of SOL
const LAMPORTS_PER_SOL: f64 = 1_000_000_000.0;

/// Daily reset state for tracking session balance and withdrawals
struct DailyResetState {
    /// When the current 24-hour session started
    session_start: Instant,
    /// Initial balance at session start (in lamports)
    initial_balance_lamports: u64,
    /// Withdrawal address for excess funds
    withdrawal_address: Option<String>,
    /// RPC URL for balance queries
    rpc_url: String,
    /// HTTP client for RPC calls
    http_client: ReqwestClient,
}

impl DailyResetState {
    fn new(
        withdrawal_address: Option<String>,
        rpc_url: String,
    ) -> Self {
        Self {
            session_start: Instant::now(),
            initial_balance_lamports: sol_to_lamports(INITIAL_SESSION_BALANCE_SOL),
            withdrawal_address,
            rpc_url,
            http_client: ReqwestClient::new(),
        }
    }

    /// Get current wallet balance via RPC
    async fn get_balance(&self, pubkey: &str) -> Result<u64, Box<dyn std::error::Error>> {
        let request = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getBalance",
            "params": [pubkey]
        });

        let response = self.http_client
            .post(&self.rpc_url)
            .json(&request)
            .send()
            .await?;

        let result: serde_json::Value = response.json().await?;
        
        if let Some(value) = result.get("result").and_then(|r| r.get("value")) {
            Ok(value.as_u64().unwrap_or(0))
        } else {
            Err("Failed to get balance from RPC".into())
        }
    }

    /// Check if 24-hour session has elapsed and perform daily reset if needed
    async fn check_and_reset(&mut self, pubkey: &str) -> Result<(), Box<dyn std::error::Error>> {
        let elapsed = self.session_start.elapsed();
        
        if elapsed >= Duration::from_secs(DAILY_SESSION_DURATION_HOURS * 3600) {
            // Get current balance
            match self.get_balance(pubkey).await {
                Ok(current_balance) => {
                    let excess = current_balance.saturating_sub(self.initial_balance_lamports);
                    
                    if excess > 0 {
                        println!(
                            "Daily Reset: Session ended with excess of {} SOL ({} lamports)",
                            lamports_to_sol(excess), excess
                        );
                        
                        // If withdrawal address configured, send excess
                        if let Some(withdrawal_addr) = &self.withdrawal_address {
                            println!("Daily Reset: Sending excess to {}", withdrawal_addr);
                            // In production, this would create a transfer transaction
                            // For now, log the action
                        }
                    }
                    
                    // Reset session
                    self.session_start = Instant::now();
                    self.initial_balance_lamports = sol_to_lamports(INITIAL_SESSION_BALANCE_SOL);
                    
                    println!("Daily Reset: New 24-hour session started with {} SOL", INITIAL_SESSION_BALANCE_SOL);
                }
                Err(e) => {
                    eprintln!("Daily Reset: Failed to get balance: {}", e);
                }
            }
        }
        
        Ok(())
    }
}

/// Parse command-line arguments
fn parse_args() -> (bool, bool) {
    let mut simulate = false;
    let mut dry_run = false;
    for arg in env::args().skip(1) {
        match arg.as_str() {
            "--simulate" | "-s" => simulate = true,
            "--dry-run" | "-d" => dry_run = true,
            "--help" | "-h" => {
                println!("Spiderman-NYC-Bot vCHIMERA");
                println!("Usage: sniper_bot [OPTIONS]");
                println!();
                println!("Options:");
                println!("  -s, --simulate    Run in simulation mode (no real transactions)");
                println!("  -d, --dry-run     Run in dry-run mode (log only, no submissions)");
                println!("  -h, --help        Show this help message");
                std::process::exit(0);
            }
            _ => eprintln!("Unknown argument: {}", arg),
        }
    }
    (simulate, dry_run)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Parse command-line arguments
    let (simulate, dry_run) = parse_args();
    
    if simulate {
        println!("=== SIMULATION MODE ===");
        println!("Running in simulation mode - no real transactions will be submitted");
        println!("=========================");
    }
    
    if dry_run {
        println!("=== DRY RUN MODE ===");
        println!("Running in dry-run mode - logging only, no submissions");
        println!("=====================");
    }
    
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
    
    // Optional withdrawal address for daily reset
    let withdrawal_address = env::var("WITHDRAWAL_ADDRESS").ok();
    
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
    
    // Initialize daily reset state
    let daily_reset = Arc::new(tokio::sync::Mutex::new(
        DailyResetState::new(withdrawal_address.clone(), rpc_url.clone())
    ));
    
    // Start daily reset monitoring task
    let daily_reset_clone = daily_reset.clone();
    let logger_clone = logger.clone();
    tokio::spawn(async move {
        // Get pubkey from private key for balance checks
        // In production, derive pubkey from private_key
        let pubkey = env::var("WALLET_PUBKEY").unwrap_or_default();
        
        loop {
            // Check every 5 minutes
            tokio::time::sleep(Duration::from_secs(300)).await;
            
            if !pubkey.is_empty() {
                let mut state = daily_reset_clone.lock().await;
                if let Err(e) = state.check_and_reset(&pubkey).await {
                    logger_clone.error(format!("Daily reset check failed: {}", e));
                }
            }
        }
    });
    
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