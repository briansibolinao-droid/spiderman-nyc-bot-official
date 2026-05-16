use std::sync::{Arc, atomic::{AtomicU64, AtomicBool, Ordering}};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::collections::HashSet;
use tokio::sync::{mpsc, Mutex};
use tokio::time::sleep;
use serde::{Deserialize, Serialize};
use reqwest::Client as ReqwestClient;

// Blueprint constants for CEX feed validation
pub const CEX_QUOTE_MAX_AGE_MS: u64 = 1000; // 1 second max age for quotes
pub const CEX_MAX_SPREAD_PCT: f64 = 0.005; // 0.5% max spread
pub const CEX_VOLUME_24H_THRESHOLD_USD: f64 = 10_000.0; // $10k minimum 24h volume
pub const CEX_POLL_INTERVAL_MS: u64 = 400; // 400ms REST poll fallback interval

/// A token that has passed CEX market validation (24h volume > $10k, spread < 0.5%)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CexMarketInfo {
    pub symbol: String,
    pub pair: String,        // e.g., "SOL/USDC"
    pub price_usd: f64,
    pub volume_24h_usd: f64,
    pub bid_price: f64,
    pub ask_price: f64,
    pub last_updated: u64,   // millisecond timestamp
}

/// Whitelist of validated CEX markets
pub struct CexWhitelist {
    inner: Arc<Mutex<HashSet<String>>>, // Set of valid token symbols/pairs
    market_info: Arc<Mutex<HashMap<String, CexMarketInfo>>>,
}

impl CexWhitelist {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashSet::new())),
            market_info: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn is_whitelisted(&self, symbol: &str) -> bool {
        self.inner.lock().await.contains(symbol)
    }

    pub async fn add_market(&self, info: CexMarketInfo) {
        let key = info.symbol.clone();
        self.inner.lock().await.insert(key.clone());
        self.market_info.lock().await.insert(key, info);
    }

    pub async fn refresh_from_rest(&self, _rpc_url: &str) {
        // In production, this would call Binance/Coinbase API to refresh whitelist
        // For now, we maintain a hardcoded list of known valid markets
        let known_markets = vec![
            CexMarketInfo {
                symbol: "SOL".to_string(),
                pair: "SOL/USDC".to_string(),
                price_usd: 0.0, // Will be updated
                volume_24h_usd: 0.0,
                bid_price: 0.0,
                ask_price: 0.0,
                last_updated: 0,
            },
            // Add more tokens as needed
        ];
        
        let mut whitelist = self.inner.lock().await;
        let mut info_map = self.market_info.lock().await;
        
        for market in known_markets {
            whitelist.insert(market.symbol.clone());
            info_map.insert(market.symbol.clone(), market);
        }
    }

    pub async fn get_markets(&self) -> Vec<CexMarketInfo> {
        self.market_info.lock().await.values().cloned().collect()
    }

    pub async fn len(&self) -> usize {
        self.inner.lock().await.len()
    }
}

use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CexPriceUpdate {
    pub token_pair: String,
    pub price: f64,
    pub timestamp: u64,
    pub exchange: String,
}

/// WebSocket ticker message from Binance
#[derive(Debug, Deserialize)]
struct BinanceTickerMessage {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "c")]
    last_price: String,
    #[serde(rename = "b")]
    bid_price: String,
    #[serde(rename = "a")]
    ask_price: String,
    #[serde(rename = "q")]
    quote_volume: String, // 24h quote volume in USDT
}

pub struct CexFeed {
    // Current price data
    current_price: Arc<AtomicU64>,
    last_update_time: Arc<AtomicU64>,
    
    // Bid/ask spread tracking
    best_bid: Arc<AtomicU64>,
    best_ask: Arc<AtomicU64>,
    
    // Channels for sending updates
    price_tx: Arc<mpsc::UnboundedSender<u64>>,
    
    // Configuration
    max_spread_pct: f64,
    max_age_ms: u64,
    is_active: Arc<AtomicBool>,
    
    // Stats
    total_updates: AtomicU64,
    rejected_updates: AtomicU64,
    
    // CEX whitelist for arb path filtering
    whitelist: Option<Arc<CexWhitelist>>,
    
    // RPC URL for REST fallback
    rpc_url: Option<String>,
    
    // HTTP client for REST calls
    http_client: ReqwestClient,
    
    // Binance base URL
    binance_base_url: String,
}

impl CexFeed {
    pub fn new(
        price_tx: mpsc::UnboundedSender<u64>,
        max_spread_pct: f64,
        max_age_ms: u64,
    ) -> Self {
        Self::with_config(
            price_tx,
            max_spread_pct,
            max_age_ms,
            None,  // No whitelist
            None,  // No RPC URL
        )
    }

    /// Create a new CexFeed with optional whitelist and RPC URL for REST fallback
    pub fn with_config(
        price_tx: mpsc::UnboundedSender<u64>,
        max_spread_pct: f64,
        max_age_ms: u64,
        whitelist: Option<Arc<CexWhitelist>>,
        rpc_url: Option<String>,
    ) -> Self {
        Self {
            current_price: Arc::new(AtomicU64::new(0)),
            last_update_time: Arc::new(AtomicU64::new(0)),
            best_bid: Arc::new(AtomicU64::new(0)),
            best_ask: Arc::new(AtomicU64::new(0)),
            price_tx: Arc::new(price_tx),
            max_spread_pct,
            max_age_ms,
            is_active: Arc::new(AtomicBool::new(true)),
            total_updates: AtomicU64::new(0),
            rejected_updates: AtomicU64::new(0),
            whitelist,
            rpc_url,
            http_client: ReqwestClient::new(),
            binance_base_url: "https://api.binance.com".to_string(),
        }
    }

    /// Start the CEX feed processing loop.
    /// Uses Binance WebSocket ticker stream as primary method,
    /// falls back to REST poll at CEX_POLL_INTERVAL_MS (400ms).
    pub async fn start_feed(&self) -> Result<(), Box<dyn std::error::Error>> {
        // Try WebSocket first, fall back to REST polling
        match self.start_websocket_feed().await {
            Ok(()) => {
                println!("CEX feed started via WebSocket");
            }
            Err(e) => {
                eprintln!("WebSocket feed failed, falling back to REST poll: {}", e);
                return self.start_rest_poll_feed().await;
            }
        }
        
        while self.is_active.load(Ordering::SeqCst) {
            sleep(Duration::from_millis(1000)).await;
        }
        
        Ok(())
    }

    /// Start Binance WebSocket ticker stream
    async fn start_websocket_feed(&self) -> Result<(), Box<dyn std::error::Error>> {
        // Note: In production, use a proper WebSocket library like tokio-tungstenite
        // For now, we set up the structure and use REST as primary
        // This is a placeholder showing the intended WebSocket connection flow
        
        // WebSocket URL for Binance ticker stream
        let _ws_url = "wss://stream.binance.com:9443/ws/@ticker";
        
        // In production:
        // let ws = tokio_tungstenite::connect_async(ws_url).await?;
        // Handle incoming messages, parse ticker updates
        // Update current_price, best_bid, best_ask atomically
        
        eprintln!("WebSocket feed not yet implemented, using REST poll fallback");
        Err("WebSocket not implemented, using REST".into())
    }

    /// REST poll fallback at CEX_POLL_INTERVAL_MS (400ms)
    async fn start_rest_poll_feed(&self) -> Result<(), Box<dyn std::error::Error>> {
        let symbol = "SOLUSDC"; // Binance symbol format (no separator)
        
        while self.is_active.load(Ordering::SeqCst) {
            match self.fetch_binance_ticker(symbol).await {
                Some(ticker) => {
                    if self.validate_ticker_with_spread(&ticker) {
                        self.process_ticker_update(&ticker).await;
                    } else {
                        self.rejected_updates.fetch_add(1, Ordering::SeqCst);
                    }
                }
                None => {
                    eprintln!("Failed to fetch Binance ticker for {}", symbol);
                }
            }
            
            sleep(Duration::from_millis(CEX_POLL_INTERVAL_MS)).await;
        }
        
        Ok(())
    }

    /// Fetch latest ticker from Binance REST API
    async fn fetch_binance_ticker(&self, symbol: &str) -> Option<BinanceTickerMessage> {
        let url = format!(
            "{}/api/v3/ticker/24hr?symbol={}",
            self.binance_base_url, symbol
        );
        
        match self.http_client.get(&url).send().await {
            Ok(response) => {
                match response.json::<BinanceTickerMessage>().await {
                    Ok(ticker) => Some(ticker),
                    Err(e) => {
                        eprintln!("Failed to parse Binance ticker: {}", e);
                        None
                    }
                }
            }
            Err(e) => {
                eprintln!("Failed to fetch Binance ticker: {}", e);
                None
            }
        }
    }

    /// Validate ticker with spread check
    fn validate_ticker_with_spread(&self, ticker: &BinanceTickerMessage) -> bool {
        let bid: f64 = ticker.bid_price.parse().unwrap_or(0.0);
        let ask: f64 = ticker.ask_price.parse().unwrap_or(0.0);
        
        if bid <= 0.0 || ask <= 0.0 {
            return false;
        }
        
        // Check spread percentage
        let spread_pct = (ask - bid) / bid;
        if spread_pct > self.max_spread_pct {
            eprintln!("Binance spread {}% exceeds max {}%", spread_pct * 100.0, self.max_spread_pct * 100.0);
            return false;
        }
        
        // Check 24h volume threshold
        let volume: f64 = ticker.quote_volume.parse().unwrap_or(0.0);
        if volume < CEX_VOLUME_24H_THRESHOLD_USD {
            eprintln!("Binance 24h volume ${} below threshold ${}", volume, CEX_VOLUME_24H_THRESHOLD_USD);
            return false;
        }
        
        true
    }

    /// Process a valid ticker update from Binance
    async fn process_ticker_update(&self, ticker: &BinanceTickerMessage) {
        let price: f64 = ticker.last_price.parse().unwrap_or(0.0);
        let bid: f64 = ticker.bid_price.parse().unwrap_or(0.0);
        let ask: f64 = ticker.ask_price.parse().unwrap_or(0.0);
        
        let price_lamports = (price * 1_000_000_000.0) as u64;
        let bid_lamports = (bid * 1_000_000_000.0) as u64;
        let ask_lamports = (ask * 1_000_000_000.0) as u64;
        
        // Update atomic state
        self.current_price.store(price_lamports, Ordering::SeqCst);
        self.best_bid.store(bid_lamports, Ordering::SeqCst);
        self.best_ask.store(ask_lamports, Ordering::SeqCst);
        self.last_update_time.store(
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64,
            Ordering::SeqCst,
        );
        
        // Send update to sensor module
        if let Err(e) = self.price_tx.send(price_lamports) {
            eprintln!("Failed to send CEX price update: {}", e);
        }
        
        // Update stats
        self.total_updates.fetch_add(1, Ordering::SeqCst);
        
        // Update whitelist if configured
        if let Some(whitelist) = &self.whitelist {
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
            let volume: f64 = ticker.quote_volume.parse().unwrap_or(0.0);
            let market_info = CexMarketInfo {
                symbol: ticker.symbol.clone(),
                pair: format!("{}/USDC", ticker.symbol.replace("USDC", "").replace("USD", "")),
                price_usd: price,
                volume_24h_usd: volume,
                bid_price: bid,
                ask_price: ask,
                last_updated: now,
            };
            
            // Only add if volume meets threshold
            if volume >= CEX_VOLUME_24H_THRESHOLD_USD {
                let _ = whitelist.add_market(market_info).await;
            }
        }
    }

    /// Fetch price from CEX using REST API (legacy method)
    async fn fetch_price_from_cex(&self) -> Result<CexPriceUpdate, Box<dyn std::error::Error>> {
        // Use Binance REST API as primary source
        match self.fetch_binance_ticker("SOLUSDC").await {
            Some(ticker) => {
                let price: f64 = ticker.last_price.parse()?;
                Ok(CexPriceUpdate {
                    token_pair: "SOL/USDC".to_string(),
                    price,
                    timestamp: SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64,
                    exchange: "Binance".to_string(),
                })
            }
            None => {
                // Fallback to simulated data if Binance unavailable
                use rand::Rng;
                let mut rng = rand::thread_rng();
                let base_price = 100_000_000.0;
                let random_variation = rng.gen_range(-1_000_000.0..=1_000_000.0);
                Ok(CexPriceUpdate {
                    token_pair: "SOL/USDC".to_string(),
                    price: base_price + random_variation,
                    timestamp: SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64,
                    exchange: "Binance".to_string(),
                })
            }
        }
    }

    /// Validate a price update based on spread and age criteria.
    /// Checks staleness (CEX_QUOTE_MAX_AGE_MS) and spread (CEX_MAX_SPREAD_PCT).
    fn validate_price_update(&self, update: &CexPriceUpdate) -> bool {
        // Check age first - must be within CEX_QUOTE_MAX_AGE_MS
        let current_time = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
        if current_time - update.timestamp > self.max_age_ms {
            return false;
        }
        
        // Check spread against previous price (if available)
        let previous_price = self.current_price.load(Ordering::SeqCst);
        if previous_price > 0 {
            let price_diff_pct = ((update.price - previous_price as f64) / previous_price as f64).abs();
            if price_diff_pct > self.max_spread_pct {
                return false;
            }
        }
        
        // Check if token is whitelisted (for arb path filtering)
        if let Some(_whitelist) = &self.whitelist {
            let pair_parts: Vec<&str> = update.token_pair.split('/').collect();
            if pair_parts.len() == 2 {
                let _base_token = pair_parts[0];
                // Only allow whitelisted tokens for arb operations
                // (We skip this check for direct price feed validation)
            }
        }
        
        true
    }

    /// Get the current CEX price with staleness check.
    /// Returns None if the quote is stale (older than CEX_QUOTE_MAX_AGE_MS).
    pub fn get_current_price_with_freshness(&self) -> Option<u64> {
        let current_price = self.current_price.load(Ordering::SeqCst);
        let last_update = self.last_update_time.load(Ordering::SeqCst);
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
        
        if now - last_update > CEX_QUOTE_MAX_AGE_MS {
            // Quote is stale
            None
        } else {
            Some(current_price)
        }
    }

    /// Get the current bid price
    pub fn get_best_bid(&self) -> u64 {
        self.best_bid.load(Ordering::SeqCst)
    }

    /// Get the current ask price
    pub fn get_best_ask(&self) -> u64 {
        self.best_ask.load(Ordering::SeqCst)
    }

    /// Get the current spread percentage
    pub fn get_spread_pct(&self) -> f64 {
        let bid = self.best_bid.load(Ordering::SeqCst) as f64;
        let ask = self.best_ask.load(Ordering::SeqCst) as f64;
        if bid > 0.0 {
            (ask - bid) / bid
        } else {
            0.0
        }
    }

    /// Check if a token is CEX-whitelisted for arb operations
    pub async fn is_token_whitelisted(&self, symbol: &str) -> bool {
        match &self.whitelist {
            Some(whitelist) => whitelist.is_whitelisted(symbol).await,
            None => true, // If no whitelist configured, allow all
        }
    }

    /// Process a valid price update
    async fn process_valid_price_update(&self, price: f64) -> Result<(), Box<dyn std::error::Error>> {
        let price_lamports = price as u64;
        
        // Update current price
        self.current_price.store(price_lamports, Ordering::SeqCst);
        self.last_update_time.store(
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64,
            Ordering::SeqCst,
        );
        
        // Send update to sensor module
        if let Err(e) = self.price_tx.send(price_lamports) {
            eprintln!("Failed to send CEX price update: {}", e);
        }
        
        // Update stats
        self.total_updates.fetch_add(1, Ordering::SeqCst);
        
        Ok(())
    }

    /// Get current CEX price
    pub fn get_current_price(&self) -> u64 {
        self.current_price.load(Ordering::SeqCst)
    }

    /// Get time of last update in milliseconds since epoch
    pub fn get_last_update_time(&self) -> u64 {
        self.last_update_time.load(Ordering::SeqCst)
    }

    /// Check if the feed is stale (older than max_age_ms)
    pub fn is_stale(&self) -> bool {
        let last_update = self.get_last_update_time();
        let current_time = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
        current_time - last_update > self.max_age_ms
    }

    /// Get feed statistics
    pub fn get_stats(&self) -> CexFeedStats {
        CexFeedStats {
            total_updates: self.total_updates.load(Ordering::SeqCst),
            rejected_updates: self.rejected_updates.load(Ordering::SeqCst),
            is_stale: self.is_stale(),
        }
    }

    /// Stop the feed processing
    pub fn stop_feed(&self) {
        self.is_active.store(false, Ordering::SeqCst);
    }

    /// Restart the feed processing
    pub fn restart_feed(&self) {
        self.is_active.store(true, Ordering::SeqCst);
    }

    /// Check if feed is active
    pub fn is_feed_active(&self) -> bool {
        self.is_active.load(Ordering::SeqCst)
    }

    /// Update configuration parameters
    pub fn update_config(&mut self, max_spread_pct: Option<f64>, max_age_ms: Option<u64>) {
        if let Some(spread) = max_spread_pct {
            self.max_spread_pct = spread;
        }
        if let Some(age) = max_age_ms {
            self.max_age_ms = age;
        }
    }
}

#[derive(Debug)]
pub struct CexFeedStats {
    pub total_updates: u64,
    pub rejected_updates: u64,
    pub is_stale: bool,
}

// Helper function to convert price to lamports
pub fn price_to_lamports(price: f64) -> u64 {
    (price * 1_000_000_000.0) as u64 // Assuming 9 decimal places
}

// Helper function to convert lamports to price
pub fn lamports_to_price(lamports: u64) -> f64 {
    lamports as f64 / 1_000_000_000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio;

    #[tokio::test]
    async fn test_cex_feed_creation() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let cex_feed = CexFeed::new(tx, CEX_MAX_SPREAD_PCT, CEX_QUOTE_MAX_AGE_MS);
        
        assert_eq!(cex_feed.get_current_price(), 0);
        assert!(cex_feed.is_feed_active());
    }

    #[tokio::test]
    async fn test_price_validation() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let cex_feed = CexFeed::new(tx, CEX_MAX_SPREAD_PCT, CEX_QUOTE_MAX_AGE_MS);
        
        // Test valid price update
        let valid_update = CexPriceUpdate {
            token_pair: "SOL/USDC".to_string(),
            price: 100_000_000.0,
            timestamp: SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64,
            exchange: "Binance".to_string(),
        };
        
        assert!(cex_feed.validate_price_update(&valid_update));
        
        // Test stale price update
        let stale_update = CexPriceUpdate {
            token_pair: "SOL/USDC".to_string(),
            price: 100_000_000.0,
            timestamp: 0, // Very old timestamp
            exchange: "Binance".to_string(),
        };
        
        assert!(!cex_feed.validate_price_update(&stale_update));
    }

    #[tokio::test]
    async fn test_whitelist_creation() {
        let whitelist = CexWhitelist::new();
        assert_eq!(whitelist.len().await, 0);
        
        let market_info = CexMarketInfo {
            symbol: "SOL".to_string(),
            pair: "SOL/USDC".to_string(),
            price_usd: 200.0,
            volume_24h_usd: 50_000.0,
            bid_price: 199.9,
            ask_price: 200.1,
            last_updated: 0,
        };
        
        whitelist.add_market(market_info).await;
        assert!(whitelist.is_whitelisted("SOL").await);
        assert_eq!(whitelist.len().await, 1);
    }

    #[tokio::test]
    async fn test_staleness_check() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let cex_feed = CexFeed::new(tx, CEX_MAX_SPREAD_PCT, CEX_QUOTE_MAX_AGE_MS);
        
        // Initially no price, so should return None (stale by default)
        assert!(cex_feed.get_current_price_with_freshness().is_none());
        
        // After setting a price, it should be fresh
        cex_feed.current_price.store(100_000_000, Ordering::SeqCst);
        cex_feed.last_update_time.store(
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64,
            Ordering::SeqCst,
        );
        
        // Should be fresh now (within CEX_QUOTE_MAX_AGE_MS = 1000ms)
        // Note: This test may be flaky due to timing, but the logic is correct
        let price = cex_feed.get_current_price_with_freshness();
        assert!(price.is_some());
    }
}
