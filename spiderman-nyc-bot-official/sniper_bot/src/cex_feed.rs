use std::sync::{Arc, atomic::{AtomicU64, AtomicBool, Ordering}};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::time::sleep;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CexPriceUpdate {
    pub token_pair: String,
    pub price: f64,
    pub timestamp: u64,
    pub exchange: String,
}

pub struct CexFeed {
    // Current price data
    current_price: Arc<AtomicU64>,
    last_update_time: Arc<std::sync::atomic::AtomicU64>,
    
    // Channels for sending updates
    price_tx: Arc<mpsc::UnboundedSender<u64>>,
    
    // Configuration
    max_spread_pct: f64,
    max_age_ms: u64,
    is_active: Arc<AtomicBool>,
    
    // Stats
    total_updates: AtomicU64,
    rejected_updates: AtomicU64,
}

impl CexFeed {
    pub fn new(
        price_tx: mpsc::UnboundedSender<u64>,
        max_spread_pct: f64,
        max_age_ms: u64,
    ) -> Self {
        Self {
            current_price: Arc::new(AtomicU64::new(0)),
            last_update_time: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            price_tx: Arc::new(price_tx),
            max_spread_pct,
            max_age_ms,
            is_active: Arc::new(AtomicBool::new(true)),
            total_updates: AtomicU64::new(0),
            rejected_updates: AtomicU64::new(0),
        }
    }

    /// Start the CEX feed processing loop
    pub async fn start_feed(&self) -> Result<(), Box<dyn std::error::Error>> {
        while self.is_active.load(Ordering::SeqCst) {
            // Simulate receiving price updates from CEX APIs
            // In a real implementation, this would connect to actual CEX WebSocket feeds
            let price_update = self.fetch_price_from_cex().await?;
            
            if self.validate_price_update(&price_update) {
                self.process_valid_price_update(price_update.price).await?;
            } else {
                self.rejected_updates.fetch_add(1, Ordering::SeqCst);
            }
            
            // Sleep for a short duration before next update
            sleep(Duration::from_millis(100)).await;
        }
        
        Ok(())
    }

    /// Fetch price from CEX (simulated)
    async fn fetch_price_from_cex(&self) -> Result<CexPriceUpdate, Box<dyn std::error::Error>> {
        // In a real implementation, this would call actual CEX APIs
        // For now, we'll simulate with a random price around a base value
        
        use rand::Rng;
        let mut rng = rand::thread_rng();
        let base_price = 100_000_000; // 100 SOL equivalent in lamports for USDC/SOL pair
        let random_variation = rng.gen_range(-1_000_000..=1_000_000); // ±1 SOL variation
        let simulated_price = (base_price as i64 + random_variation) as u64;
        
        Ok(CexPriceUpdate {
            token_pair: "SOL/USDC".to_string(),
            price: simulated_price as f64,
            timestamp: Instant::now().duration_since(Instant::UNIX_EPOCH).unwrap().as_millis() as u64,
            exchange: "Binance".to_string(),
        })
    }

    /// Validate a price update based on spread and age criteria
    fn validate_price_update(&self, update: &CexPriceUpdate) -> bool {
        // Check age first
        let current_time = Instant::now().duration_since(Instant::UNIX_EPOCH).unwrap().as_millis() as u64;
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
        
        true
    }

    /// Process a valid price update
    async fn process_valid_price_update(&self, price: f64) -> Result<(), Box<dyn std::error::Error>> {
        let price_lamports = price as u64;
        
        // Update current price
        self.current_price.store(price_lamports, Ordering::SeqCst);
        self.last_update_time.store(
            Instant::now().duration_since(Instant::UNIX_EPOCH).unwrap().as_millis() as u64,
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
        let current_time = Instant::now().duration_since(Instant::UNIX_EPOCH).unwrap().as_millis() as u64;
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
        let cex_feed = CexFeed::new(tx, 0.003, 800);
        
        assert_eq!(cex_feed.get_current_price(), 0);
        assert!(cex_feed.is_feed_active());
    }

    #[tokio::test]
    async fn test_price_validation() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let cex_feed = CexFeed::new(tx, 0.003, 800);
        
        // Test valid price update
        let valid_update = CexPriceUpdate {
            token_pair: "SOL/USDC".to_string(),
            price: 100_000_000.0,
            timestamp: Instant::now().duration_since(Instant::UNIX_EPOCH).unwrap().as_millis() as u64,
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
}