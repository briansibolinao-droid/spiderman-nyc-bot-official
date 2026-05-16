use std::sync::{Arc, atomic::{AtomicU64, AtomicBool, Ordering}};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use serde::{Deserialize, Serialize};

use crate::slot_monitor::SlotMonitor;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriorityFeeUpdate {
    pub base_fee: u64,
    pub priority_fee: u64,
    pub congestion_level: f64,
    pub timestamp: u64,
}

pub struct PriorityEngine {
    // Current fee data
    current_base_fee: Arc<AtomicU64>,
    current_priority_fee: Arc<AtomicU64>,
    current_congestion_level: Arc<std::sync::atomic::AtomicU64>, // Stored as percentage * 1000
    
    // Slot monitor for congestion detection
    slot_monitor: Arc<SlotMonitor>,
    
    // Channels for sending updates
    fee_tx: Arc<mpsc::UnboundedSender<PriorityFeeUpdate>>,
    
    // Configuration
    min_priority_fee: u64,
    max_priority_fee: u64,
    congestion_threshold: f64,
    is_active: Arc<AtomicBool>,
    
    // Stats
    total_updates: AtomicU64,
    high_congestion_events: AtomicU64,
}

impl PriorityEngine {
    pub fn new(
        slot_monitor: Arc<SlotMonitor>,
        fee_tx: mpsc::UnboundedSender<PriorityFeeUpdate>,
        min_priority_fee: u64,
        max_priority_fee: u64,
        congestion_threshold: f64,
    ) -> Self {
        Self {
            current_base_fee: Arc::new(AtomicU64::new(5000)), // Default base fee
            current_priority_fee: Arc::new(AtomicU64::new(min_priority_fee)),
            current_congestion_level: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            slot_monitor,
            fee_tx: Arc::new(fee_tx),
            min_priority_fee,
            max_priority_fee,
            congestion_threshold,
            is_active: Arc::new(AtomicBool::new(true)),
            total_updates: AtomicU64::new(0),
            high_congestion_events: AtomicU64::new(0),
        }
    }

    /// Start the priority engine processing loop
    pub async fn start_engine(&self) -> Result<(), Box<dyn std::error::Error>> {
        while self.is_active.load(Ordering::SeqCst) {
            // Calculate current fees based on congestion
            let (base_fee, priority_fee, congestion_level) = self.calculate_fees().await?;
            
            // Update current values
            self.current_base_fee.store(base_fee, Ordering::SeqCst);
            self.current_priority_fee.store(priority_fee, Ordering::SeqCst);
            self.current_congestion_level.store((congestion_level * 1000.0) as u64, Ordering::SeqCst);
            
            // Send update to other modules
            let fee_update = PriorityFeeUpdate {
                base_fee,
                priority_fee,
                congestion_level,
                timestamp: std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64,
            };
            
            if let Err(e) = self.fee_tx.send(fee_update) {
                eprintln!("Failed to send priority fee update: {}", e);
            }
            
            // Update stats
            self.total_updates.fetch_add(1, Ordering::SeqCst);
            if congestion_level > self.congestion_threshold {
                self.high_congestion_events.fetch_add(1, Ordering::SeqCst);
            }
            
            // Sleep for a short duration before next update
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        
        Ok(())
    }

    /// Calculate fees based on current network conditions
    async fn calculate_fees(&self) -> Result<(u64, u64, f64), Box<dyn std::error::Error>> {
        // Get current congestion level from slot monitor
        let congestion_level = self.slot_monitor.get_congestion_level().await;
        
        // Base fee calculation (simplified)
        let base_fee = 5000; // Fixed base fee for now
        
        // Priority fee calculation based on congestion
        let priority_fee = if congestion_level > self.congestion_threshold {
            // High congestion - use higher priority fee
            let mut fee = self.max_priority_fee;
            
            // Apply exponential backoff based on congestion level
            let congestion_factor = (congestion_level / self.congestion_threshold).min(2.0);
            fee = (fee as f64 * congestion_factor) as u64;
            fee.min(self.max_priority_fee)
        } else {
            // Normal conditions - use minimum priority fee
            self.min_priority_fee
        };
        
        Ok((base_fee, priority_fee, congestion_level))
    }

    /// Get current base fee
    pub fn get_current_base_fee(&self) -> u64 {
        self.current_base_fee.load(Ordering::SeqCst)
    }

    /// Get current priority fee
    pub fn get_current_priority_fee(&self) -> u64 {
        self.current_priority_fee.load(Ordering::SeqCst)
    }

    /// Get current congestion level
    pub fn get_current_congestion_level(&self) -> f64 {
        self.current_congestion_level.load(Ordering::SeqCst) as f64 / 1000.0
    }

    /// Calculate optimal tip amount for a bundle
    pub fn calculate_optimal_tip(&self, bundle_size: usize, profit_lamports: u64) -> u64 {
        let priority_fee = self.get_current_priority_fee();
        let congestion_level = self.get_current_congestion_level();
        
        // Base tip calculation
        let mut tip_amount = priority_fee * bundle_size as u64;
        
        // Adjust based on expected profit (higher profit = higher tip tolerance)
        let profit_factor = (profit_lamports as f64 / 1_000_000_000.0).min(10.0); // Cap at 10x
        tip_amount = (tip_amount as f64 * (1.0 + profit_factor * 0.1)) as u64;
        
        // Apply congestion multiplier
        if congestion_level > self.congestion_threshold {
            let congestion_multiplier = (congestion_level / self.congestion_threshold).min(3.0);
            tip_amount = (tip_amount as f64 * congestion_multiplier) as u64;
        }
        
        // Ensure tip is within bounds
        tip_amount.max(self.min_priority_fee).min(self.max_priority_fee * 10)
    }

    /// Get engine statistics
    pub fn get_stats(&self) -> PriorityEngineStats {
        PriorityEngineStats {
            total_updates: self.total_updates.load(Ordering::SeqCst),
            high_congestion_events: self.high_congestion_events.load(Ordering::SeqCst),
            current_congestion_level: self.get_current_congestion_level(),
            current_priority_fee: self.get_current_priority_fee(),
        }
    }

    /// Stop the engine processing
    pub fn stop_engine(&self) {
        self.is_active.store(false, Ordering::SeqCst);
    }

    /// Restart the engine processing
    pub fn restart_engine(&self) {
        self.is_active.store(true, Ordering::SeqCst);
    }

    /// Check if engine is active
    pub fn is_engine_active(&self) -> bool {
        self.is_active.load(Ordering::SeqCst)
    }

    /// Update configuration parameters
    pub fn update_config(
        &mut self,
        min_priority_fee: Option<u64>,
        max_priority_fee: Option<u64>,
        congestion_threshold: Option<f64>,
    ) {
        if let Some(min_fee) = min_priority_fee {
            self.min_priority_fee = min_fee;
        }
        if let Some(max_fee) = max_priority_fee {
            self.max_priority_fee = max_fee;
        }
        if let Some(threshold) = congestion_threshold {
            self.congestion_threshold = threshold;
        }
    }

    /// Get recommended compute units for a transaction
    pub fn get_recommended_compute_units(&self, complexity: TransactionComplexity) -> u32 {
        match complexity {
            TransactionComplexity::Simple => 100_000,
            TransactionComplexity::Medium => 200_000,
            TransactionComplexity::Complex => 400_000,
            TransactionComplexity::VeryComplex => 800_000,
        }
    }
}

#[derive(Debug)]
pub struct PriorityEngineStats {
    pub total_updates: u64,
    pub high_congestion_events: u64,
    pub current_congestion_level: f64,
    pub current_priority_fee: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum TransactionComplexity {
    Simple,
    Medium,
    Complex,
    VeryComplex,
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
    async fn test_priority_engine_creation() {
        let slot_monitor = Arc::new(crate::slot_monitor::SlotMonitor::new());
        let (tx, _rx) = mpsc::unbounded_channel();
        let priority_engine = PriorityEngine::new(slot_monitor, tx, 1000, 10000, 0.7);
        
        assert_eq!(priority_engine.get_current_base_fee(), 5000);
        assert_eq!(priority_engine.get_current_priority_fee(), 1000);
        assert!(priority_engine.is_engine_active());
    }

    #[tokio::test]
    async fn test_tip_calculation() {
        let slot_monitor = Arc::new(crate::slot_monitor::SlotMonitor::new());
        let (tx, _rx) = mpsc::unbounded_channel();
        let priority_engine = PriorityEngine::new(slot_monitor, tx, 1000, 10000, 0.7);
        
        // Test tip calculation with normal profit
        let tip1 = priority_engine.calculate_optimal_tip(1, sol_to_lamports(1.0));
        assert!(tip1 >= 1000);
        
        // Test tip calculation with high profit
        let tip2 = priority_engine.calculate_optimal_tip(1, sol_to_lamports(10.0));
        assert!(tip2 >= tip1); // Higher profit should result in higher tip
    }
}