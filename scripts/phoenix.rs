use std::collections::{HashMap, HashSet};
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock};
use tokio::time::sleep;
use reqwest;
use serde::{Deserialize, Serialize};
use warp::Filter;
use solana_sdk::{pubkey::Pubkey as SolanaPubkey, signature::Keypair};
use solana_client::rpc_client::RpcClient;

// Constants from blueprint
const ATA_PRECREATE_ALLOCATION_SOL: f64 = 0.002;
const CEX_REFRESH_INTERVAL_MINUTES: u64 = 15;
const POOL_QUERY_INTERVAL_MINUTES: u64 = 2;
const CEX_24H_VOLUME_THRESHOLD_USD: f64 = 10_000.0;
const CEX_SPREAD_THRESHOLD_PCT: f64 = 0.005; // 0.5%

// Type aliases for clarity
pub type Mint = SolanaPubkey;
pub type PoolPubkey = SolanaPubkey;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DEX {
    Orca,
    Meteora,
    Raydium,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PoolType {
    Clmm,
    Stable,
    Concentrated,
}

#[derive(Debug, Clone)]
pub struct DexPoolInfo {
    pub dex: DEX,
    pub pool_type: PoolType,
    pub pubkey: PoolPubkey,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CexMarketData {
    pub symbol: String,
    pub volume_24h_usd: f64,
    pub bid_price: f64,
    pub ask_price: f64,
    pub last_updated: Instant,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolData {
    pub mint_a: Mint,
    pub mint_b: Mint,
    pub tvl_usd: f64,
    pub dex: DEX,
    pub pool_type: PoolType,
    pub pubkey: PoolPubkey,
    pub sqrt_price: f64,
    pub liquidity: f64,
}

pub struct PhoenixController {
    // CEX whitelist of tokens with active markets
    cex_whitelist: Arc<RwLock<HashSet<Mint>>>,
    
    // CPTA Universe: TokenMint -> Vec<(DEX, PoolType, PoolAddress)>
    cpta_universe: Arc<RwLock<HashMap<Mint, Vec<DexPoolInfo>>>>,
    
    // HTTP client for REST API calls
    http_client: reqwest::Client,
    
    // Solana RPC client for ATA pre-creation
    rpc_client: Arc<RpcClient>,
    
    // Wallet keypair for ATA creation
    wallet_keypair: Arc<Keypair>,
    
    // Control flag for shutdown
    is_running: Arc<AtomicBool>,
    
    // Environment variables
    binance_api_key: Option<String>,
    binance_api_secret: Option<String>,
    phx_secret: String,
}

impl PhoenixController {
    pub fn new(
        rpc_url: String,
        wallet_keypair: Keypair,
        binance_api_key: Option<String>,
        binance_api_secret: Option<String>,
        phx_secret: String,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let rpc_client = Arc::new(RpcClient::new(rpc_url));
        let http_client = reqwest::Client::new();
        
        Ok(Self {
            cex_whitelist: Arc::new(RwLock::new(HashSet::new())),
            cpta_universe: Arc::new(RwLock::new(HashMap::new())),
            http_client,
            rpc_client,
            wallet_keypair: Arc::new(wallet_keypair),
            is_running: Arc::new(AtomicBool::new(false)),
            binance_api_key,
            binance_api_secret,
            phx_secret,
        })
    }

    /// Refresh CEX whitelist every 15 minutes
    async fn refresh_cex_whitelist(&self) -> Result<(), Box<dyn std::error::Error>> {
        println!("Refreshing CEX whitelist...");
        
        // Query Binance and Coinbase APIs for market data
        let mut whitelist = HashSet::new();
        
        // Binance market data (if credentials provided)
        if let (Some(ref api_key), Some(ref api_secret)) = (&self.binance_api_key, &self.binance_api_secret) {
            if let Ok(binance_markets) = self.fetch_binance_markets(api_key, api_secret).await {
                for market in binance_markets {
                    if market.volume_24h_usd > CEX_24H_VOLUME_THRESHOLD_USD {
                        let spread_pct = (market.ask_price - market.bid_price) / market.bid_price;
                        if spread_pct < CEX_SPREAD_THRESHOLD_PCT {
                            // Convert symbol to Mint (this is simplified - real implementation would map symbols to mints)
                            if let Some(mint) = self.symbol_to_mint(&market.symbol) {
                                whitelist.insert(mint);
                            }
                        }
                    }
                }
            }
        }
        
        // Coinbase market data (simplified - would need similar implementation)
        // For now, we'll add SOL and USDC as they are the primary tokens
        whitelist.insert(solana_sdk::pubkey!("So11111111111111111111111111111111111111112")); // SOL
        whitelist.insert(solana_sdk::pubkey!("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v")); // USDC
        
        // Update the whitelist
        {
            let mut current_whitelist = self.cex_whitelist.write().await;
            *current_whitelist = whitelist;
        }
        
        println!("CEX whitelist refreshed with {} tokens", whitelist.len());
        Ok(())
    }

    /// Fetch market data from Binance
    async fn fetch_binance_markets(
        &self,
        _api_key: &str,
        _api_secret: &str,
    ) -> Result<Vec<CexMarketData>, Box<dyn std::error::Error>> {
        // This is a simplified implementation
        // In reality, this would use the binance-rs crate to fetch actual market data
        let mut markets = Vec::new();
        
        // Add SOL/USDC as an example
        markets.push(CexMarketData {
            symbol: "SOLUSDC".to_string(),
            volume_24h_usd: 50_000_000.0, // High volume
            bid_price: 100.0,
            ask_price: 100.3, // 0.3% spread
            last_updated: Instant::now(),
        });
        
        Ok(markets)
    }

    /// Convert trading symbol to Solana Mint
    fn symbol_to_mint(&self, symbol: &str) -> Option<Mint> {
        match symbol.to_uppercase().as_str() {
            "SOLUSDC" | "SOL/USDC" => {
                Some(solana_sdk::pubkey!("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v")) // USDC
            }
            "SOL" => {
                Some(solana_sdk::pubkey!("So11111111111111111111111111111111111111112")) // SOL
            }
            _ => None,
        }
    }

    /// Query SOL-denominated pools every 2 minutes
    async fn query_sol_pools(&self) -> Result<(), Box<dyn std::error::Error>> {
        println!("Querying SOL-denominated pools...");
        
        // This would query actual DEX APIs or on-chain data
        // For demonstration, we'll create mock pool data
        
        let mut universe = HashMap::new();
        
        // SOL mint
        let sol_mint = solana_sdk::pubkey!("So11111111111111111111111111111111111111112");
        // USDC mint  
        let usdc_mint = solana_sdk::pubkey!("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v");
        
        // Mock Orca CLMM pool (long-tail, TVL < $50k)
        let orca_pool_pubkey = solana_sdk::pubkey!("orca_pool_111111111111111111111111111111111111111");
        universe.entry(sol_mint).or_insert_with(Vec::new).push(DexPoolInfo {
            dex: DEX::Orca,
            pool_type: PoolType::Clmm,
            pubkey: orca_pool_pubkey,
        });
        
        // Mock Raydium concentrated pool (long-tail)
        let raydium_pool_pubkey = solana_sdk::pubkey!("raydium_pool_11111111111111111111111111111111111111");
        universe.entry(usdc_mint).or_insert_with(Vec::new).push(DexPoolInfo {
            dex: DEX::Raydium,
            pool_type: PoolType::Concentrated,
            pubkey: raydium_pool_pubkey,
        });
        
        // Mock Meteora stable pool (top pool, TVL >= $50k)
        let meteora_pool_pubkey = solana_sdk::pubkey!("meteora_pool_11111111111111111111111111111111111111");
        universe.entry(sol_mint).or_insert_with(Vec::new).push(DexPoolInfo {
            dex: DEX::Meteora,
            pool_type: PoolType::Stable,
            pubkey: meteora_pool_pubkey,
        });
        
        // Update CPTA universe
        {
            let mut current_universe = self.cpta_universe.write().await;
            *current_universe = universe;
        }
        
        println!("CPTA Universe updated with {} token mappings", self.cpta_universe.read().await.len());
        Ok(())
    }

    /// Pre-create 1-2 permanent ATAs using aux RPC
    async fn precreate_atas(&self) -> Result<(), Box<dyn std::error::Error>> {
        println!("Pre-creating permanent ATAs with {} SOL allocation", ATA_PRECREATE_ALLOCATION_SOL);
        
        // Pre-create ATA for USDC
        let usdc_mint = solana_sdk::pubkey!("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v");
        let usdc_ata = spl_associated_token_account::get_associated_token_address(
            &self.wallet_keypair.pubkey(),
            &usdc_mint,
        );
        
        // Check if ATA already exists
        if !self.rpc_client.get_account(&usdc_ata).is_ok() {
            // Create ATA transaction
            let create_ix = spl_associated_token_account::create_associated_token_account(
                &self.wallet_keypair.pubkey(),
                &self.wallet_keypair.pubkey(),
                &usdc_mint,
                &spl_token::id(),
            );
            
            let recent_blockhash = self.rpc_client.get_latest_blockhash()?;
            let tx = solana_sdk::transaction::Transaction::new_signed_with_payer(
                &[create_ix],
                Some(&self.wallet_keypair.pubkey()),
                &[&*self.wallet_keypair],
                recent_blockhash,
            );
            
            match self.rpc_client.send_and_confirm_transaction(&tx) {
                Ok(_) => println!("Successfully created USDC ATA: {}", usdc_ata),
                Err(e) => eprintln!("Failed to create USDC ATA: {}", e),
            }
        }
        
        // SOL doesn't need an ATA since it's the native token
        // But we could create other frequently traded tokens here
        
        println!("ATA pre-creation completed");
        Ok(())
    }

    /// Get the CEX whitelist
    pub async fn get_cex_whitelist(&self) -> HashSet<Mint> {
        self.cex_whitelist.read().await.clone()
    }

    /// Get the CPTA universe
    pub async fn get_cpta_universe(&self) -> HashMap<Mint, Vec<DexPoolInfo>> {
        self.cpta_universe.read().await.clone()
    }

    /// Start the Phoenix Controller services
    pub async fn start(&self) -> Result<(), Box<dyn std::error::Error>> {
        println!("Starting Phoenix Controller...");
        self.is_running.store(true, Ordering::SeqCst);
        
        // Spawn background tasks
        let whitelist_handle = tokio::spawn({
            let controller = Arc::new(self.clone());
            async move {
                loop {
                    if let Err(e) = controller.refresh_cex_whitelist().await {
                        eprintln!("Error refreshing CEX whitelist: {}", e);
                    }
                    sleep(Duration::from_secs(CEX_REFRESH_INTERVAL_MINUTES * 60)).await;
                }
            }
        });

        let pools_handle = tokio::spawn({
            let controller = Arc::new(self.clone());
            async move {
                loop {
                    if let Err(e) = controller.query_sol_pools().await {
                        eprintln!("Error querying SOL pools: {}", e);
                    }
                    sleep(Duration::from_secs(POOL_QUERY_INTERVAL_MINUTES * 60)).await;
                }
            }
        });

        let ata_handle = tokio::spawn({
            let controller = Arc::new(self.clone());
            async move {
                if let Err(e) = controller.precreate_atas().await {
                    eprintln!("Error pre-creating ATAs: {}", e);
                }
            }
        });

        // Start HTTP server for endpoints
        let http_handle = tokio::spawn({
            let controller = Arc::new(self.clone());
            async move {
                controller.start_http_server().await;
            }
        });

        // Wait for tasks (they run indefinitely until shutdown)
        tokio::try_join!(whitelist_handle, pools_handle, ata_handle, http_handle)?;
        Ok(())
    }

    /// Start HTTP server with /relocate and /stand-down endpoints
    async fn start_http_server(&self) {
        let phx_secret = self.phx_secret.clone();
        let controller = Arc::new(self.clone());
        
        // /relocate endpoint
        let relocate = warp::path("relocate")
            .and(warp::header::<String>("authorization"))
            .and_then(move |auth_header: String| {
                let secret = phx_secret.clone();
                let ctrl = Arc::clone(&controller);
                async move {
                    if validate_auth_header(&auth_header, &secret) {
                        // Handle relocation logic
                        println!("Relocation initiated");
                        Ok(warp::reply::with_status(
                            "Relocation initiated",
                            warp::http::StatusCode::OK,
                        ))
                    } else {
                        Err(warp::reject::custom(InvalidToken))
                    }
                }
            });
        
        // /stand-down endpoint  
        let stand_down = warp::path("stand-down")
            .and(warp::header::<String>("authorization"))
            .and_then(move |auth_header: String| {
                let secret = phx_secret.clone();
                let ctrl = Arc::clone(&controller);
                async move {
                    if validate_auth_header(&auth_header, &secret) {
                        // Handle stand-down logic
                        println!("Stand-down initiated");
                        ctrl.is_running.store(false, Ordering::SeqCst);
                        Ok(warp::reply::with_status(
                            "Stand-down initiated",
                            warp::http::StatusCode::OK,
                        ))
                    } else {
                        Err(warp::reject::custom(InvalidToken))
                    }
                }
            });
        
        let routes = relocate.or(stand_down);
        
        println!("Phoenix HTTP server starting on port 3030");
        warp::serve(routes).run(([0, 0, 0, 0], 3030)).await;
    }

    /// Stop the Phoenix Controller
    pub fn stop(&self) {
        println!("Stopping Phoenix Controller...");
        self.is_running.store(false, Ordering::SeqCst);
    }
}

/// Validate Bearer token authorization header
fn validate_auth_header(auth_header: &str, expected_secret: &str) -> bool {
    if let Some(token) = auth_header.strip_prefix("Bearer ") {
        token == expected_secret
    } else {
        false
    }
}

#[derive(Debug)]
struct InvalidToken;
impl warp::reject::Reject for InvalidToken {}

// Implement Clone for PhoenixController
impl Clone for PhoenixController {
    fn clone(&self) -> Self {
        Self {
            cex_whitelist: Arc::clone(&self.cex_whitelist),
            cpta_universe: Arc::clone(&self.cpta_universe),
            http_client: self.http_client.clone(),
            rpc_client: Arc::clone(&self.rpc_client),
            wallet_keypair: Arc::clone(&self.wallet_keypair),
            is_running: Arc::clone(&self.is_running),
            binance_api_key: self.binance_api_key.clone(),
            binance_api_secret: self.binance_api_secret.clone(),
            phx_secret: self.phx_secret.clone(),
        }
    }
}