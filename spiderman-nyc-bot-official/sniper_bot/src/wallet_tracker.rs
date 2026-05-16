use std::sync::{Arc, atomic::{AtomicU64, AtomicBool, Ordering}};
use std::collections::{HashMap, HashSet, VecDeque};
use tokio::sync::mpsc;
use serde::{Deserialize, Serialize};

use crate::math_engine::Opportunity;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalletPattern {
    pub wallet_address: String,
    pub pattern_type: WalletPatternType,
    pub confidence: f64,
    pub last_activity_slot: u64,
    pub total_volume_lamports: u64,
    pub timestamp: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum WalletPatternType {
    Whale,
    Arbitrageur,
    MarketMaker,
    RetailTrader,
    Unknown,
}

#[derive(Debug, Clone)]
pub struct WalletActivity {
    pub wallet_address: String,
    pub token_mint: String,
    pub amount_lamports: u64,
    pub direction: TradeDirection,
    pub slot: u64,
    pub timestamp: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum TradeDirection {
    Buy,
    Sell,
}

pub struct WalletTracker {
    // Wallet pattern database
    wallet_patterns: Arc<std::sync::Mutex<HashMap<String, WalletPattern>>>,
    
    // Recent activity tracking
    recent_activities: Arc<std::sync::Mutex<VecDeque<WalletActivity>>>,
    
    // Known whale addresses
    known_whales: Arc<std::sync::Mutex<HashSet<String>>>,
    
    // Channels for sending pattern updates
    pattern_tx: Arc<mpsc::UnboundedSender<WalletPattern>>,
    
    // Configuration
    activity_buffer_size: usize,
    whale_threshold_lamports: u64,
    min_confidence_threshold: f64,
    is_active: Arc<AtomicBool>,
    
    // Stats
    total_wallets_tracked: AtomicU64,
    whale_wallets_identified: AtomicU64,
    pattern_updates: AtomicU64,
}

impl WalletTracker {
    pub fn new(
        pattern_tx: mpsc::UnboundedSender<WalletPattern>,
        activity_buffer_size: usize,
        whale_threshold_lamports: u64,
        min_confidence_threshold: f64,
    ) -> Self {
        Self {
            wallet_patterns: Arc::new(std::sync::Mutex::new(HashMap::new())),
            recent_activities: Arc::new(std::sync::Mutex::new(VecDeque::with_capacity(activity_buffer_size))),
            known_whales: Arc::new(std::sync::Mutex::new(HashSet::new())),
            pattern_tx: Arc::new(pattern_tx),
            activity_buffer_size,
            whale_threshold_lamports,
            min_confidence_threshold,
            is_active: Arc::new(AtomicBool::new(true)),
            total_wallets_tracked: AtomicU64::new(0),
            whale_wallets_identified: AtomicU64::new(0),
            pattern_updates: AtomicU64::new(0),
        }
    }

    /// Process a new wallet activity
    pub async fn process_wallet_activity(
        &self,
        activity: WalletActivity,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if !self.is_active.load(Ordering::SeqCst) {
            return Err("Wallet tracker is not active".into());
        }
        
        // Add to recent activities buffer
        {
            let mut activities = self.recent_activities.lock().unwrap();
            activities.push_back(activity.clone());
            
            // Maintain buffer size
            while activities.len() > self.activity_buffer_size {
                activities.pop_front();
            }
        }
        
        // Update wallet pattern
        self.update_wallet_pattern(&activity).await?;
        
        Ok(())
    }

    /// Update wallet pattern based on activity
    async fn update_wallet_pattern(
        &self,
        activity: &WalletActivity,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut patterns = self.wallet_patterns.lock().unwrap();
        let mut whales = self.known_whales.lock().unwrap();
        
        let wallet_address = &activity.wallet_address;
        let current_time = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        
        // Get or create pattern
        let pattern = patterns.entry(wallet_address.clone()).or_insert_with(|| {
            self.total_wallets_tracked.fetch_add(1, Ordering::SeqCst);
            WalletPattern {
                wallet_address: wallet_address.clone(),
                pattern_type: WalletPatternType::Unknown,
                confidence: 0.0,
                last_activity_slot: activity.slot,
                total_volume_lamports: 0,
                timestamp: current_time,
            }
        });
        
        // Update pattern based on activity
        pattern.last_activity_slot = activity.slot;
        pattern.total_volume_lamports += activity.amount_lamports;
        pattern.timestamp = current_time;
        
        // Determine pattern type and confidence
        let (pattern_type, confidence) = self.classify_wallet_pattern(pattern, &activity);
        pattern.pattern_type = pattern_type;
        pattern.confidence = confidence;
        
        // Check if this is a whale
        if pattern.pattern_type == WalletPatternType::Whale && 
           pattern.confidence >= self.min_confidence_threshold {
            whales.insert(wallet_address.clone());
            self.whale_wallets_identified.fetch_add(1, Ordering::SeqCst);
        }
        
        // Send pattern update if confidence is high enough
        if pattern.confidence >= self.min_confidence_threshold {
            if let Err(e) = self.pattern_tx.send(pattern.clone()) {
                eprintln!("Failed to send wallet pattern update: {}", e);
            }
            self.pattern_updates.fetch_add(1, Ordering::SeqCst);
        }
        
        Ok(())
    }

    /// Classify wallet pattern based on activity and history
    fn classify_wallet_pattern(
        &self,
        pattern: &WalletPattern,
        _activity: &WalletActivity,
    ) -> (WalletPatternType, f64) {
        // Simple classification logic based on volume and frequency
        
        // Check for whale (high volume)
        if pattern.total_volume_lamports >= self.whale_threshold_lamports {
            let confidence = (pattern.total_volume_lamports as f64 / 
                             self.whale_threshold_lamports as f64).min(1.0);
            return (WalletPatternType::Whale, confidence);
        }
        
        // Check for arbitrageur (frequent small trades across multiple tokens)
        // This would require more sophisticated analysis in a real implementation
        if pattern.total_volume_lamports > sol_to_lamports(100.0) {
            // Assume frequent trader with moderate volume
            return (WalletPatternType::Arbitrageur, 0.6);
        }
        
        // Check for market maker (consistent bidirectional flow)
        // This would require analyzing buy/sell ratios over time
        if pattern.total_volume_lamports > sol_to_lamports(1000.0) {
            return (WalletPatternType::MarketMaker, 0.5);
        }
        
        // Default to retail trader for smaller volumes
        if pattern.total_volume_lamports > sol_to_lamports(10.0) {
            return (WalletPatternType::RetailTrader, 0.4);
        }
        
        // Unknown for very small or insufficient data
        (WalletPatternType::Unknown, 0.1)
    }

    /// Get wallet pattern for a specific address
    pub fn get_wallet_pattern(&self, wallet_address: &str) -> Option<WalletPattern> {
        let patterns = self.wallet_patterns.lock().unwrap();
        patterns.get(wallet_address).cloned()
    }

    /// Check if a wallet is classified as a whale
    pub fn is_whale_wallet(&self, wallet_address: &str) -> bool {
        let whales = self.known_whales.lock().unwrap();
        whales.contains(wallet_address)
    }

    /// Get all tracked whale wallets
    pub fn get_whale_wallets(&self) -> Vec<String> {
        let whales = self.known_whales.lock().unwrap();
        whales.iter().cloned().collect()
    }

    /// Generate opportunity based on whale activity
    pub async fn generate_whale_opportunity(
        &self,
        whale_address: &str,
        token_mint: &str,
    ) -> Result<Option<Opportunity>, Box<dyn std::error::Error>> {
        let pattern = self.get_wallet_pattern(whale_address);
        if pattern.is_none() || !self.is_whale_wallet(whale_address) {
            return Ok(None);
        }
        
        let pattern = pattern.unwrap();
        if pattern.confidence < self.min_confidence_threshold {
            return Ok(None);
        }
        
        // In a real implementation, this would analyze the whale's recent trades
        // and predict their next move based on historical patterns
        
        // For now, we'll create a simple opportunity based on whale presence
        let opportunity_id = format!("whale_{}_{}", whale_address, std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis());
        
        // Create a mock opportunity (in reality, this would be based on actual pool data)
        let opportunity = Opportunity {
            id: opportunity_id,
            pool_key: "mock_pool_key".to_string(),
            dex: crate::math_engine::DexType::Orca,
            token_a_mint: token_mint.to_string(),
            token_b_mint: "So11111111111111111111111111111111111111112".to_string(), // SOL
            token_a_is_input: true,
            input_amount_lamports: sol_to_lamports(1.0),
            expected_output_lamports: sol_to_lamports(1.01),
            expected_profit_lamports: sol_to_lamports(0.01),
            timestamp_ms: pattern.timestamp,
        };
        
        Ok(Some(opportunity))
    }

    /// Get wallet tracker statistics
    pub fn get_stats(&self) -> WalletTrackerStats {
        WalletTrackerStats {
            total_wallets_tracked: self.total_wallets_tracked.load(Ordering::SeqCst),
            whale_wallets_identified: self.whale_wallets_identified.load(Ordering::SeqCst),
            pattern_updates: self.pattern_updates.load(Ordering::SeqCst),
            current_activity_buffer_size: self.recent_activities.lock().unwrap().len(),
        }
    }

    /// Stop the wallet tracker
    pub fn stop_tracker(&self) {
        self.is_active.store(false, Ordering::SeqCst);
    }

    /// Restart the wallet tracker
    pub fn restart_tracker(&self) {
        self.is_active.store(true, Ordering::SeqCst);
    }

    /// Check if wallet tracker is active
    pub fn is_tracker_active(&self) -> bool {
        self.is_active.load(Ordering::SeqCst)
    }

    /// Update configuration parameters
    pub fn update_config(
        &mut self,
        activity_buffer_size: Option<usize>,
        whale_threshold_lamports: Option<u64>,
        min_confidence_threshold: Option<f64>,
    ) {
        if let Some(size) = activity_buffer_size {
            self.activity_buffer_size = size;
        }
        if let Some(threshold) = whale_threshold_lamports {
            self.whale_threshold_lamports = threshold;
        }
        if let Some(confidence) = min_confidence_threshold {
            self.min_confidence_threshold = confidence;
        }
    }

    /// Add a known whale address manually
    pub fn add_known_whale(&self, wallet_address: String) {
        let mut whales = self.known_whales.lock().unwrap();
        whales.insert(wallet_address);
        self.whale_wallets_identified.fetch_add(1, Ordering::SeqCst);
    }

    /// Remove a whale address
    pub fn remove_known_whale(&self, wallet_address: &str) {
        let mut whales = self.known_whales.lock().unwrap();
        whales.remove(wallet_address);
    }

    /// Get recent activities for debugging
    pub fn get_recent_activities(&self) -> Vec<WalletActivity> {
        let activities = self.recent_activities.lock().unwrap();
        activities.iter().cloned().collect()
    }
}

#[derive(Debug)]
pub struct WalletTrackerStats {
    pub total_wallets_tracked: u64,
    pub whale_wallets_identified: u64,
    pub pattern_updates: u64,
    pub current_activity_buffer_size: usize,
}

// Helper function to convert lamports to SOL
pub fn lamports_to_sol(lamports: u64) -> f64 {
    lamports as f64 / 1_000_000_000.0
}

// Helper function to convert SOL to lamports
pub fn sol_to_lamports(sol: f64) -> u64 {
    (sol * 1_000_000_000.0) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio;

    #[tokio::test]
    async fn test_wallet_tracker_creation() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let wallet_tracker = WalletTracker::new(tx, 100, sol_to_lamports(10000.0), 0.5);
        
        assert!(wallet_tracker.is_tracker_active());
    }

    #[tokio::test]
    async fn test_whale_classification() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let wallet_tracker = WalletTracker::new(tx, 10, sol_to_lamports(1000.0), 0.5);
        
        // Process whale activity
        let whale_activity = WalletActivity {
            wallet_address: "whale_wallet_123".to_string(),
            token_mint: "So11111111111111111111111111111111111111112".to_string(),
            amount_lamports: sol_to_lamports(2000.0), // Above whale threshold
            direction: TradeDirection::Buy,
            slot: 100,
            timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64,
        };
        
        wallet_tracker.process_wallet_activity(whale_activity).await.unwrap();
        
        // Check if classified as whale
        let pattern = wallet_tracker.get_wallet_pattern("whale_wallet_123");
        assert!(pattern.is_some());
        assert_eq!(pattern.unwrap().pattern_type, WalletPatternType::Whale);
        assert!(wallet_tracker.is_whale_wallet("whale_wallet_123"));
    }
}