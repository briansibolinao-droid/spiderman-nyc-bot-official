use std::sync::{Arc, atomic::{AtomicU64, AtomicBool, Ordering}};
use std::collections::{HashMap, HashSet};
use tokio::sync::{Mutex, mpsc};
use std::time::{Duration, Instant};

use crate::iron_spider::IronSpider;
use crate::slot_monitor::SlotMonitor;

#[derive(Debug, Clone)]
pub struct SignatureEntry {
    pub signature: String,
    pub bundle_group_id: String,
    pub submitted_at_slot: u64,
    pub submitted_at_time: Instant,
    pub status: SignatureStatus,
    pub input_sum: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SignatureStatus {
    Pending,
    Confirmed,
    Finalized,
    Failed,
    Timeout,
}

pub struct Logger {
    // Signature tracking
    signatures: Arc<Mutex<HashMap<String, SignatureEntry>>>,
    
    // Bundle group tracking
    bundle_groups: Arc<Mutex<HashMap<String, Vec<String>>>>, // bundle_group_id -> Vec<signature>
    
    // Iron Spider for capital management
    iron_spider: Arc<IronSpider>,
    
    // Slot monitor for timing
    slot_monitor: Arc<SlotMonitor>,
    
    // Channels for receiving signature updates
    signature_rx: Mutex<mpsc::UnboundedReceiver<SignatureUpdate>>,
    signature_tx: Arc<mpsc::UnboundedSender<SignatureUpdate>>,
    
    // Stats tracking
    stats: LoggerStats,
    
    // Configuration
    confirmation_timeout_slots: u64,
    finalized_timeout_slots: u64,
    cleanup_interval_ms: u64,
}

#[derive(Debug)]
struct LoggerStats {
    total_signatures_submitted: AtomicU64,
    total_signatures_confirmed: AtomicU64,
    total_signatures_finalized: AtomicU64,
    total_signatures_failed: AtomicU64,
    total_signatures_timed_out: AtomicU64,
}

#[derive(Debug, Clone)]
pub enum SignatureUpdate {
    Submitted {
        signature: String,
        bundle_group_id: String,
        slot: u64,
        input_sum: u64,
    },
    Confirmed {
        signature: String,
    },
    Finalized {
        signature: String,
    },
    Failed {
        signature: String,
        error: String,
    },
}

impl Logger {
    pub fn new(
        iron_spider: Arc<IronSpider>,
        slot_monitor: Arc<SlotMonitor>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let (signature_tx, signature_rx) = mpsc::unbounded_channel();
        
        Ok(Self {
            signatures: Arc::new(Mutex::new(HashMap::new())),
            bundle_groups: Arc::new(Mutex::new(HashMap::new())),
            iron_spider,
            slot_monitor,
            signature_rx: Mutex::new(signature_rx),
            signature_tx: Arc::new(signature_tx),
            stats: LoggerStats {
                total_signatures_submitted: AtomicU64::new(0),
                total_signatures_confirmed: AtomicU64::new(0),
                total_signatures_finalized: AtomicU64::new(0),
                total_signatures_failed: AtomicU64::new(0),
                total_signatures_timed_out: AtomicU64::new(0),
            },
            confirmation_timeout_slots: 5,   // Confirm within 5 slots (~2 seconds)
            finalized_timeout_slots: 32,     // Finalize within 32 slots (~12.8 seconds)
            cleanup_interval_ms: 60_000,     // Cleanup every minute
        })
    }

    /// Get the signature sender channel
    pub fn get_signature_sender(&self) -> Arc<mpsc::UnboundedSender<SignatureUpdate>> {
        Arc::clone(&self.signature_tx)
    }

    /// Log an informational message
    pub fn info(&self, message: String) {
        // Implementation for logging info
        println!("INFO: {}", message);
    }
    
    /// Log an error message
    pub fn error(&self, message: String) {
        // Implementation for logging errors
        eprintln!("ERROR: {}", message);
    }

    /// Start the logger processing loop
    pub async fn start_logger(&self) -> Result<(), Box<dyn std::error::Error>> {
        let mut signature_rx = self.signature_rx.lock().await;
        
        loop {
            tokio::select! {
                // Process signature updates
                Some(update) = signature_rx.recv() => {
                    self.process_signature_update(update).await?;
                }
                
                // Check for timeouts periodically
                _ = tokio::time::sleep(Duration::from_millis(100)) => {
                    self.check_for_timeouts().await?;
                }
                
                // Cleanup old entries periodically
                _ = tokio::time::sleep(Duration::from_millis(self.cleanup_interval_ms)) => {
                    self.cleanup_old_entries().await?;
                }
            }
        }
    }

    /// Process a signature update
    async fn process_signature_update(&self, update: SignatureUpdate) -> Result<(), Box<dyn std::error::Error>> {
        match update {
            SignatureUpdate::Submitted { signature, bundle_group_id, slot, input_sum } => {
                self.handle_signature_submitted(signature, bundle_group_id, slot, input_sum).await?;
            },
            SignatureUpdate::Confirmed { signature } => {
                self.handle_signature_confirmed(signature).await?;
            },
            SignatureUpdate::Finalized { signature } => {
                self.handle_signature_finalized(signature).await?;
            },
            SignatureUpdate::Failed { signature, error } => {
                self.handle_signature_failed(signature, error).await?;
            },
        }
        
        Ok(())
    }

    /// Handle a submitted signature
    async fn handle_signature_submitted(
        &self,
        signature: String,
        bundle_group_id: String,
        slot: u64,
        input_sum: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        // Add to signatures map
        {
            let mut signatures = self.signatures.lock().await;
            signatures.insert(signature.clone(), SignatureEntry {
                signature: signature.clone(),
                bundle_group_id: bundle_group_id.clone(),
                submitted_at_slot: slot,
                submitted_at_time: Instant::now(),
                status: SignatureStatus::Pending,
                input_sum,
            });
        }
        
        // Add to bundle group tracking
        {
            let mut bundle_groups = self.bundle_groups.lock().await;
            bundle_groups.entry(bundle_group_id.clone())
                .or_insert_with(Vec::new)
                .push(signature.clone());
        }
        
        // Update stats
        self.stats.total_signatures_submitted.fetch_add(1, Ordering::SeqCst);
        
        println!("Signature submitted: {}", signature);
        
        Ok(())
    }

    /// Handle a confirmed signature
    async fn handle_signature_confirmed(&self, signature: String) -> Result<(), Box<dyn std::error::Error>> {
        let mut signatures = self.signatures.lock().await;
        
        if let Some(entry) = signatures.get_mut(&signature) {
            entry.status = SignatureStatus::Confirmed;
            
            // Update stats
            self.stats.total_signatures_confirmed.fetch_add(1, Ordering::SeqCst);
            
            println!("Signature confirmed: {}", signature);
        }
        
        Ok(())
    }

    /// Handle a finalized signature
    async fn handle_signature_finalized(&self, signature: String) -> Result<(), Box<dyn std::error::Error>> {
        let mut signatures = self.signatures.lock().await;
        
        if let Some(entry) = signatures.get_mut(&signature) {
            entry.status = SignatureStatus::Finalized;
            
            // Release capital from Iron Spider
            self.iron_spider.release_capital(&signature).await
                .map_err(|e| format!("Failed to release capital for signature {}: {}", signature, e))?;
            
            // Update stats
            self.stats.total_signatures_finalized.fetch_add(1, Ordering::SeqCst);
            
            println!("Signature finalized: {}, capital released", signature);
        }
        
        Ok(())
    }

    /// Handle a failed signature
    async fn handle_signature_failed(&self, signature: String, error: String) -> Result<(), Box<dyn std::error::Error>> {
        let mut signatures = self.signatures.lock().await;
        
        if let Some(entry) = signatures.get_mut(&signature) {
            entry.status = SignatureStatus::Failed;
            
            // Release capital from Iron Spider
            self.iron_spider.release_capital(&signature).await
                .map_err(|e| format!("Failed to release capital for signature {}: {}", signature, e))?;
            
            // Update stats
            self.stats.total_signatures_failed.fetch_add(1, Ordering::SeqCst);
            
            println!("Signature failed: {}, error: {}, capital released", signature, error);
        }
        
        Ok(())
    }

    /// Check for timeout signatures
    async fn check_for_timeouts(&self) -> Result<(), Box<dyn std::error::Error>> {
        let current_slot = self.slot_monitor.get_current_slot();
        let mut signatures_to_timeout = Vec::new();
        
        {
            let signatures = self.signatures.lock().await;
            
            for (signature, entry) in signatures.iter() {
                match entry.status {
                    SignatureStatus::Pending => {
                        // Check if confirmation timeout has passed
                        if current_slot > entry.submitted_at_slot + self.confirmation_timeout_slots {
                            signatures_to_timeout.push((signature.clone(), "confirmation".to_string()));
                        }
                    },
                    SignatureStatus::Confirmed => {
                        // Check if finalization timeout has passed
                        if current_slot > entry.submitted_at_slot + self.finalized_timeout_slots {
                            signatures_to_timeout.push((signature.clone(), "finalization".to_string()));
                        }
                    },
                    _ => {} // Already processed
                }
            }
        }
        
        // Process timeouts
        for (signature, timeout_type) in signatures_to_timeout {
            self.handle_signature_timeout(signature, timeout_type).await?;
        }
        
        Ok(())
    }

    /// Handle a signature timeout
    async fn handle_signature_timeout(&self, signature: String, timeout_type: String) -> Result<(), Box<dyn std::error::Error>> {
        let mut signatures = self.signatures.lock().await;
        
        if let Some(entry) = signatures.get_mut(&signature) {
            entry.status = SignatureStatus::Timeout;
            
            // Release capital from Iron Spider
            self.iron_spider.release_capital(&signature).await
                .map_err(|e| format!("Failed to release capital for timed out signature {}: {}", signature, e))?;
            
            // Update stats
            self.stats.total_signatures_timed_out.fetch_add(1, Ordering::SeqCst);
            
            println!("Signature timed out ({}): {}, capital released", timeout_type, signature);
        }
        
        Ok(())
    }

    /// Release capital for an entire bundle group
    pub async fn release_bundle_group_capital(&self, bundle_group_id: &str) -> Result<(), Box<dyn std::error::Error>> {
        // Get all signatures for this bundle group
        let signatures = {
            let bundle_groups = self.bundle_groups.lock().await;
            bundle_groups.get(bundle_group_id).cloned().unwrap_or_default()
        };
        
        // Release capital for each signature
        for signature in signatures {
            self.iron_spider.release_capital(&signature).await
                .map_err(|e| format!("Failed to release capital for signature {}: {}", signature, e))?;
        }
        
        Ok(())
    }

    /// Get the status of a specific signature
    pub async fn get_signature_status(&self, signature: &str) -> Option<SignatureStatus> {
        let signatures = self.signatures.lock().await;
        signatures.get(signature).map(|entry| entry.status.clone())
    }

    /// Get all signatures for a bundle group
    pub async fn get_bundle_group_signatures(&self, bundle_group_id: &str) -> Vec<String> {
        let bundle_groups = self.bundle_groups.lock().await;
        bundle_groups.get(bundle_group_id).cloned().unwrap_or_default()
    }

    /// Get stats about signature processing
    pub fn get_stats(&self) -> LoggerStatsSnapshot {
        LoggerStatsSnapshot {
            total_signatures_submitted: self.stats.total_signatures_submitted.load(Ordering::SeqCst),
            total_signatures_confirmed: self.stats.total_signatures_confirmed.load(Ordering::SeqCst),
            total_signatures_finalized: self.stats.total_signatures_finalized.load(Ordering::SeqCst),
            total_signatures_failed: self.stats.total_signatures_failed.load(Ordering::SeqCst),
            total_signatures_timed_out: self.stats.total_signatures_timed_out.load(Ordering::SeqCst),
        }
    }

    /// Cleanup old entries that are no longer needed
    async fn cleanup_old_entries(&self) -> Result<(), Box<dyn std::error::Error>> {
        let mut signatures = self.signatures.lock().await;
        let mut bundle_groups = self.bundle_groups.lock().await;
        
        // Remove entries older than 1 hour
        let cutoff_time = Instant::now() - Duration::from_secs(3600);
        let mut signatures_to_remove = Vec::new();
        
        for (signature, entry) in signatures.iter() {
            if entry.submitted_at_time < cutoff_time {
                signatures_to_remove.push(signature.clone());
            }
        }
        
        // Remove old signatures
        for signature in &signatures_to_remove {
            signatures.remove(signature);
        }
        
        // Clean up empty bundle groups
        bundle_groups.retain(|_, signatures_list| !signatures_list.is_empty());
        
        println!("Cleaned up {} old signature entries", signatures_to_remove.len());
        
        Ok(())
    }

    /// Cancel a pending transaction by advancing the nonce and releasing capital
    pub async fn cancel_pending_transaction(&self, signature: &str) -> Result<(), Box<dyn std::error::Error>> {
        // Mark as failed
        let mut signatures = self.signatures.lock().await;
        
        if let Some(entry) = signatures.get_mut(signature) {
            entry.status = SignatureStatus::Failed;
            
            // Release capital
            self.iron_spider.release_capital(signature).await
                .map_err(|e| format!("Failed to release capital for cancelled signature {}: {}", signature, e))?;
            
            // Update stats
            self.stats.total_signatures_failed.fetch_add(1, Ordering::SeqCst);
            
            println!("Transaction cancelled: {}, capital released", signature);
        }
        
        Ok(())
    }

    /// Get all pending signatures
    pub async fn get_pending_signatures(&self) -> Vec<String> {
        let signatures = self.signatures.lock().await;
        signatures.iter()
            .filter(|(_, entry)| entry.status == SignatureStatus::Pending)
            .map(|(sig, _)| sig.clone())
            .collect()
    }

    /// Get all confirmed but not finalized signatures
    pub async fn get_confirmed_signatures(&self) -> Vec<String> {
        let signatures = self.signatures.lock().await;
        signatures.iter()
            .filter(|(_, entry)| entry.status == SignatureStatus::Confirmed)
            .map(|(sig, _)| sig.clone())
            .collect()
    }
}

#[derive(Debug)]
pub struct LoggerStatsSnapshot {
    pub total_signatures_submitted: u64,
    pub total_signatures_confirmed: u64,
    pub total_signatures_finalized: u64,
    pub total_signatures_failed: u64,
    pub total_signatures_timed_out: u64,
}

// Helper function to convert slot duration to milliseconds
fn slot_duration_to_ms(slot_duration_ms: u64, slots: u64) -> Duration {
    Duration::from_millis(slot_duration_ms * slots)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio;

    #[tokio::test]
    async fn test_signature_lifecycle() {
        let iron_spider = Arc::new(crate::iron_spider::IronSpider::new());
        let slot_monitor = Arc::new(crate::slot_monitor::SlotMonitor::new());
        let logger = Arc::new(Logger::new(iron_spider, slot_monitor).unwrap());
        
        // Submit a signature
        let signature = "sig_test_123".to_string();
        let bundle_group_id = "group_test_123".to_string();
        let input_sum = 1_000_000_000; // 1 SOL
        
        logger.handle_signature_submitted(
            signature.clone(),
            bundle_group_id.clone(),
            100,
            input_sum
        ).await.unwrap();
        
        // Check that it's pending
        let status = logger.get_signature_status(&signature).await.unwrap();
        assert_eq!(status, SignatureStatus::Pending);
        
        // Confirm the signature
        logger.handle_signature_confirmed(signature.clone()).await.unwrap();
        
        // Check that it's confirmed
        let status = logger.get_signature_status(&signature).await.unwrap();
        assert_eq!(status, SignatureStatus::Confirmed);
        
        // Finalize the signature
        logger.handle_signature_finalized(signature.clone()).await.unwrap();
        
        // Check that it's finalized
        let status = logger.get_signature_status(&signature).await.unwrap();
        assert_eq!(status, SignatureStatus::Finalized);
        
        // Check stats
        let stats = logger.get_stats();
        assert_eq!(stats.total_signatures_submitted, 1);
        assert_eq!(stats.total_signatures_confirmed, 1);
        assert_eq!(stats.total_signatures_finalized, 1);
    }

    #[tokio::test]
    async fn test_signature_failure() {
        let iron_spider = Arc::new(crate::iron_spider::IronSpider::new());
        let slot_monitor = Arc::new(crate::slot_monitor::SlotMonitor::new());
        let logger = Arc::new(Logger::new(iron_spider, slot_monitor).unwrap());
        
        // Submit a signature
        let signature = "sig_fail_123".to_string();
        let bundle_group_id = "group_fail_123".to_string();
        let input_sum = 1_000_000_000; // 1 SOL
        
        logger.handle_signature_submitted(
            signature.clone(),
            bundle_group_id.clone(),
            100,
            input_sum
        ).await.unwrap();
        
        // Fail the signature
        logger.handle_signature_failed(signature.clone(), "Test failure".to_string()).await.unwrap();
        
        // Check that it's failed
        let status = logger.get_signature_status(&signature).await.unwrap();
        assert_eq!(status, SignatureStatus::Failed);
        
        // Check stats
        let stats = logger.get_stats();
        assert_eq!(stats.total_signatures_submitted, 1);
        assert_eq!(stats.total_signatures_failed, 1);
    }
}