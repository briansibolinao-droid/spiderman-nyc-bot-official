use std::sync::{Arc, atomic::{AtomicU64, AtomicBool, Ordering}};
use std::collections::VecDeque;
use tokio::sync::mpsc;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlotUpdate {
    pub current_slot: u64,
    pub slot_duration_ms: u64,
    pub congestion_level: f64,
    pub timestamp: u64,
}

pub struct SlotMonitor {
    // Current slot information
    current_slot: Arc<AtomicU64>,
    last_slot_update: Arc<AtomicU64>,
    slot_duration_ms: Arc<AtomicU64>,
    
    // Congestion tracking
    slot_history: Arc<std::sync::Mutex<VecDeque<u64>>>, // Recent slot durations
    congestion_level: Arc<std::sync::atomic::AtomicU64>, // Stored as percentage * 1000
    
    // Channels for sending updates
    slot_tx: Arc<mpsc::UnboundedSender<SlotUpdate>>,
    
    // Configuration
    history_buffer_size: usize,
    congestion_threshold: f64,
    is_active: Arc<AtomicBool>,
    
    // Stats
    total_slot_updates: AtomicU64,
    high_congestion_events: AtomicU64,
}

impl SlotMonitor {
    pub fn new(
        slot_tx: mpsc::UnboundedSender<SlotUpdate>,
        history_buffer_size: usize,
        congestion_threshold: f64,
    ) -> Self {
        Self {
            current_slot: Arc::new(AtomicU64::new(0)),
            last_slot_update: Arc::new(AtomicU64::new(0)),
            slot_duration_ms: Arc::new(AtomicU64::new(400)), // Default Solana slot duration
            slot_history: Arc::new(std::sync::Mutex::new(VecDeque::with_capacity(history_buffer_size))),
            congestion_level: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            slot_tx: Arc::new(slot_tx),
            history_buffer_size,
            congestion_threshold,
            is_active: Arc::new(AtomicBool::new(true)),
            total_slot_updates: AtomicU64::new(0),
            high_congestion_events: AtomicU64::new(0),
        }
    }

    /// Process a new slot update
    pub async fn process_slot_update(&self, slot: u64) -> Result<(), Box<dyn std::error::Error>> {
        if !self.is_active.load(Ordering::SeqCst) {
            return Err("Slot monitor is not active".into());
        }
        
        let current_time = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        
        let previous_slot = self.current_slot.load(Ordering::SeqCst);
        let previous_update_time = self.last_slot_update.load(Ordering::SeqCst);
        
        // Calculate slot duration
        let slot_duration = if previous_slot > 0 && previous_update_time > 0 {
            current_time - previous_update_time
        } else {
            400 // Default slot duration in ms
        };
        
        // Update current slot info
        self.current_slot.store(slot, Ordering::SeqCst);
        self.last_slot_update.store(current_time, Ordering::SeqCst);
        self.slot_duration_ms.store(slot_duration, Ordering::SeqCst);
        
        // Update slot history
        {
            let mut history = self.slot_history.lock().unwrap();
            history.push_back(slot_duration);
            
            // Maintain buffer size
            while history.len() > self.history_buffer_size {
                history.pop_front();
            }
        }
        
        // Calculate and update congestion level
        let congestion_level = self.calculate_congestion_level().await;
        self.congestion_level.store((congestion_level * 1000.0) as u64, Ordering::SeqCst);
        
        // Create and send slot update
        let slot_update = SlotUpdate {
            current_slot: slot,
            slot_duration_ms: slot_duration,
            congestion_level,
            timestamp: current_time,
        };
        
        if let Err(e) = self.slot_tx.send(slot_update) {
            eprintln!("Failed to send slot update: {}", e);
        }
        
        // Update stats
        self.total_slot_updates.fetch_add(1, Ordering::SeqCst);
        if congestion_level > self.congestion_threshold {
            self.high_congestion_events.fetch_add(1, Ordering::SeqCst);
        }
        
        Ok(())
    }

    /// Calculate congestion level based on slot duration history
    async fn calculate_congestion_level(&self) -> f64 {
        let history = self.slot_history.lock().unwrap();
        
        if history.is_empty() {
            return 0.0;
        }
        
        // Calculate average slot duration
        let avg_duration: f64 = history.iter().sum::<u64>() as f64 / history.len() as f64;
        let base_duration = 400.0; // Expected slot duration
        
        // Congestion level is how much slower than expected
        let congestion_ratio = (avg_duration / base_duration).max(1.0) - 1.0;
        
        // Cap congestion level at reasonable bounds
        congestion_ratio.min(1.0)
    }

    /// Get current slot number
    pub fn get_current_slot(&self) -> u64 {
        self.current_slot.load(Ordering::SeqCst)
    }

    /// Get current slot duration in milliseconds
    pub fn get_slot_duration_ms(&self) -> u64 {
        self.slot_duration_ms.load(Ordering::SeqCst)
    }

    /// Get current congestion level (0.0 to 1.0)
    pub fn get_congestion_level(&self) -> f64 {
        self.congestion_level.load(Ordering::SeqCst) as f64 / 1000.0
    }

    /// Check if network is congested
    pub fn is_congested(&self) -> bool {
        self.get_congestion_level() > self.congestion_threshold
    }

    /// Get slot monitor statistics
    pub fn get_stats(&self) -> SlotMonitorStats {
        SlotMonitorStats {
            total_slot_updates: self.total_slot_updates.load(Ordering::SeqCst),
            high_congestion_events: self.high_congestion_events.load(Ordering::SeqCst),
            current_congestion_level: self.get_congestion_level(),
            current_slot: self.get_current_slot(),
        }
    }

    /// Stop the slot monitor
    pub fn stop_monitor(&self) {
        self.is_active.store(false, Ordering::SeqCst);
    }

    /// Restart the slot monitor
    pub fn restart_monitor(&self) {
        self.is_active.store(true, Ordering::SeqCst);
    }

    /// Check if slot monitor is active
    pub fn is_monitor_active(&self) -> bool {
        self.is_active.load(Ordering::SeqCst)
    }

    /// Update configuration parameters
    pub fn update_config(
        &mut self,
        history_buffer_size: Option<usize>,
        congestion_threshold: Option<f64>,
    ) {
        if let Some(size) = history_buffer_size {
            self.history_buffer_size = size;
        }
        if let Some(threshold) = congestion_threshold {
            self.congestion_threshold = threshold;
        }
    }

    /// Get slot history for debugging
    pub fn get_slot_history(&self) -> Vec<u64> {
        let history = self.slot_history.lock().unwrap();
        history.iter().cloned().collect()
    }

    /// Calculate optimal bundle submission timing
    pub fn calculate_optimal_bundle_timing(&self) -> BundleTimingRecommendation {
        let congestion_level = self.get_congestion_level();
        let _slot_duration = self.get_slot_duration_ms();
        let current_slot = self.get_current_slot();
        
        if congestion_level > self.congestion_threshold {
            // High congestion - wait for less congested slots
            BundleTimingRecommendation {
                recommended_slot: current_slot + 2, // Wait 2 slots
                max_wait_slots: 5,
                priority_fee_multiplier: 2.0,
            }
        } else {
            // Normal conditions - submit immediately
            BundleTimingRecommendation {
                recommended_slot: current_slot + 1, // Next slot
                max_wait_slots: 2,
                priority_fee_multiplier: 1.0,
            }
        }
    }

    /// Convert slot number to estimated timestamp
    pub fn slot_to_timestamp(&self, slot: u64) -> u64 {
        let current_slot = self.get_current_slot();
        let current_time = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let slot_duration = self.get_slot_duration_ms();
        
        if slot >= current_slot {
            current_time + ((slot - current_slot) * slot_duration)
        } else {
            current_time.saturating_sub((current_slot - slot) * slot_duration)
        }
    }

    /// Convert timestamp to estimated slot number
    pub fn timestamp_to_slot(&self, timestamp: u64) -> u64 {
        let current_time = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let current_slot = self.get_current_slot();
        let slot_duration = self.get_slot_duration_ms();
        
        if timestamp >= current_time {
            current_slot + ((timestamp - current_time) / slot_duration)
        } else {
            current_slot.saturating_sub((current_time - timestamp) / slot_duration)
        }
    }
}

#[derive(Debug)]
pub struct SlotMonitorStats {
    pub total_slot_updates: u64,
    pub high_congestion_events: u64,
    pub current_congestion_level: f64,
    pub current_slot: u64,
}

#[derive(Debug, Clone)]
pub struct BundleTimingRecommendation {
    pub recommended_slot: u64,
    pub max_wait_slots: u64,
    pub priority_fee_multiplier: f64,
}

// Helper function to estimate time until next slot
pub fn time_until_next_slot(slot_duration_ms: u64) -> u64 {
    let current_time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let slot_start_time = (current_time / slot_duration_ms) * slot_duration_ms;
    let time_elapsed = current_time - slot_start_time;
    slot_duration_ms - time_elapsed
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio;

    #[tokio::test]
    async fn test_slot_monitor_creation() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let slot_monitor = SlotMonitor::new(tx, 100, 0.3);
        
        assert!(slot_monitor.is_monitor_active());
        assert_eq!(slot_monitor.get_current_slot(), 0);
    }

    #[tokio::test]
    async fn test_slot_update_processing() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let slot_monitor = SlotMonitor::new(tx, 10, 0.3);
        
        // Process slot updates
        slot_monitor.process_slot_update(100).await.unwrap();
        slot_monitor.process_slot_update(101).await.unwrap();
        slot_monitor.process_slot_update(102).await.unwrap();
        
        // Check current slot
        assert_eq!(slot_monitor.get_current_slot(), 102);
        
        // Check slot history
        let history = slot_monitor.get_slot_history();
        assert_eq!(history.len(), 3);
        
        // Check congestion level (should be low with normal slots)
        assert!(slot_monitor.get_congestion_level() < 0.1);
    }

    #[tokio::test]
    async fn test_congestion_detection() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let slot_monitor = SlotMonitor::new(tx, 5, 0.3);
        
        // Simulate slow slots (congested network)
        std::thread::sleep(std::time::Duration::from_millis(800)); // Double normal duration
        slot_monitor.process_slot_update(200).await.unwrap();
        
        std::thread::sleep(std::time::Duration::from_millis(800));
        slot_monitor.process_slot_update(201).await.unwrap();
        
        std::thread::sleep(std::time::Duration::from_millis(800));
        slot_monitor.process_slot_update(202).await.unwrap();
        
        // Should detect congestion
        assert!(slot_monitor.get_congestion_level() > 0.3);
        assert!(slot_monitor.is_congested());
    }
}