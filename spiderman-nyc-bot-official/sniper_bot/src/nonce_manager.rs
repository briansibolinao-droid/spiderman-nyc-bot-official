use std::sync::{Arc, atomic::{AtomicU64, AtomicBool, Ordering}};
use std::collections::{HashMap, VecDeque};
use tokio::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct NonceAccount {
    pub address: String,
    pub authority: String,
    pub recent_blockhash: String,
    pub fee_calculator: FeeCalculator,
    pub created_at: Instant,
    pub last_used: Instant,
    pub usage_count: u64,
    pub is_active: bool,
}

#[derive(Debug, Clone)]
pub struct FeeCalculator {
    pub lamports_per_signature: u64,
}

pub struct NonceManager {
    // Available nonces queue
    available_nonces: Arc<Mutex<VecDeque<String>>>,
    
    // Active nonces with their details
    active_nonces: Arc<Mutex<HashMap<String, NonceAccount>>>,
    
    // Used nonces (recently consumed)
    used_nonces: Arc<Mutex<HashMap<String, Instant>>>,
    
    // Nonce lifecycle tracking
    nonce_lifecycle: Arc<Mutex<HashMap<String, NonceLifecycle>>>,
    
    // Stats
    total_nonces_created: AtomicU64,
    total_nonces_consumed: AtomicU64,
    
    // Configuration
    max_nonce_age_slots: u64, // Max age before refresh
    max_usage_count: u64,     // Max usage before refresh
    refresh_enabled: AtomicBool, // Whether to auto-refresh nonces
}

#[derive(Debug, Clone)]
struct NonceLifecycle {
    created_at: Instant,
    last_refreshed: Instant,
    usage_count: u64,
    refresh_count: u64,
}

impl NonceManager {
    pub fn new() -> Self {
        Self {
            available_nonces: Arc::new(Mutex::new(VecDeque::new())),
            active_nonces: Arc::new(Mutex::new(HashMap::new())),
            used_nonces: Arc::new(Mutex::new(HashMap::new())),
            nonce_lifecycle: Arc::new(Mutex::new(HashMap::new())),
            total_nonces_created: AtomicU64::new(0),
            total_nonces_consumed: AtomicU64::new(0),
            max_nonce_age_slots: 400, // Approximately 1.6 seconds at 400ms per slot
            max_usage_count: 50,      // Refresh after 50 uses
            refresh_enabled: AtomicBool::new(true),
        }
    }

    /// Get a fresh nonce account for a bundle
    pub async fn get_nonce(&self) -> String {
        // Try to get an available nonce from the queue
        {
            let mut available = self.available_nonces.lock().await;
            if let Some(nonce) = available.pop_front() {
                // Move to active
                let mut active = self.active_nonces.lock().await;
                
                // Create a new nonce account entry
                let nonce_account = NonceAccount {
                    address: nonce.clone(),
                    authority: "default_authority".to_string(),
                    recent_blockhash: self.generate_blockhash(),
                    fee_calculator: FeeCalculator {
                        lamports_per_signature: 5000, // Default fee
                    },
                    created_at: Instant::now(),
                    last_used: Instant::now(),
                    usage_count: 0,
                    is_active: true,
                };
                
                active.insert(nonce.clone(), nonce_account);
                
                // Update lifecycle
                self.nonce_lifecycle.lock().await.insert(nonce.clone(), NonceLifecycle {
                    created_at: Instant::now(),
                    last_refreshed: Instant::now(),
                    usage_count: 0,
                    refresh_count: 0,
                });
                
                return nonce;
            }
        }
        
        // If no available nonce, create a new one
        self.create_new_nonce().await
    }

    /// Create a new nonce account
    async fn create_new_nonce(&self) -> String {
        let nonce_addr = self.generate_nonce_address();
        
        // Add to active nonces
        let mut active = self.active_nonces.lock().await;
        
        let nonce_account = NonceAccount {
            address: nonce_addr.clone(),
            authority: "default_authority".to_string(),
            recent_blockhash: self.generate_blockhash(),
            fee_calculator: FeeCalculator {
                lamports_per_signature: 5000,
            },
            created_at: Instant::now(),
            last_used: Instant::now(),
            usage_count: 0,
            is_active: true,
        };
        
        active.insert(nonce_addr.clone(), nonce_account);
        
        // Update lifecycle
        self.nonce_lifecycle.lock().await.insert(nonce_addr.clone(), NonceLifecycle {
            created_at: Instant::now(),
            last_refreshed: Instant::now(),
            usage_count: 0,
            refresh_count: 0,
        });
        
        // Update stats
        self.total_nonces_created.fetch_add(1, Ordering::SeqCst);
        
        nonce_addr
    }

    /// Return a nonce to the available pool after use
    pub async fn return_nonce(&self, nonce: &str) {
        let mut active = self.active_nonces.lock().await;
        
        if let Some(mut nonce_account) = active.get_mut(nonce) {
            // Increment usage count
            nonce_account.usage_count += 1;
            nonce_account.last_used = Instant::now();
            
            // Check if this nonce needs refreshing
            if self.should_refresh_nonce(nonce_account).await {
                // Instead of returning to available, we'll create a new one to replace it
                // and mark this one as needing replacement
                println!("Nonce {} needs refresh, creating replacement", nonce);
                self.create_new_nonce().await;
                return;
            }
        }
        
        // Move from active to available
        if active.contains_key(nonce) {
            let mut available = self.available_nonces.lock().await;
            available.push_back(nonce.to_string());
        }
    }

    /// Consume a nonce (mark as used, will be refreshed)
    pub async fn consume_nonce(&self, nonce: &str) {
        // Move from active to used
        let mut active = self.active_nonces.lock().await;
        if let Some(_nonce_account) = active.remove(nonce) {
            let mut used = self.used_nonces.lock().await;
            used.insert(nonce.to_string(), Instant::now());
            
            // Update stats
            self.total_nonces_consumed.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Refresh a nonce account (advance it)
    pub async fn refresh_nonce(&self, nonce: &str) -> Result<(), Box<dyn std::error::Error>> {
        let mut active = self.active_nonces.lock().await;
        
        if let Some(nonce_account) = active.get_mut(nonce) {
            // Update the nonce account properties to simulate advancement
            nonce_account.recent_blockhash = self.generate_blockhash();
            nonce_account.last_used = Instant::now();
            
            // Update lifecycle
            if let Some(mut lifecycle) = self.nonce_lifecycle.lock().await.get_mut(nonce) {
                lifecycle.last_refreshed = Instant::now();
                lifecycle.refresh_count += 1;
            }
            
            Ok(())
        } else {
            Err("Nonce not found in active nonces".into())
        }
    }

    /// Batch refresh multiple nonces
    pub async fn batch_refresh_nonces(&self, nonces: &[String]) -> Result<(), Box<dyn std::error::Error>> {
        for nonce in nonces {
            if let Err(e) = self.refresh_nonce(nonce).await {
                eprintln!("Failed to refresh nonce {}: {}", nonce, e);
            }
        }
        Ok(())
    }

    /// Check if a nonce needs refresh based on age or usage
    async fn should_refresh_nonce(&self, nonce_account: &NonceAccount) -> bool {
        if !self.refresh_enabled.load(Ordering::SeqCst) {
            return false;
        }
        
        // Check if usage count exceeds threshold
        if nonce_account.usage_count >= self.max_usage_count {
            return true;
        }
        
        // Check if nonce is too old (in terms of time since creation)
        // Note: We can't directly check slot age without a slot monitor,
        // so we'll use time-based approximation
        if nonce_account.created_at.elapsed().as_secs() > 10 {
            // Approximately 10 seconds - adjust based on your needs
            return true;
        }
        
        false
    }

    /// Generate a simulated nonce address
    fn generate_nonce_address(&self) -> String {
        use std::time::{SystemTime, UNIX_EPOCH};
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("Time went backwards")
            .as_nanos();
        format!("nonce_{}", now)
    }

    /// Generate a simulated blockhash
    fn generate_blockhash(&self) -> String {
        use std::time::{SystemTime, UNIX_EPOCH};
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("Time went backwards")
            .as_nanos();
        format!("blockhash_{:x}", now)
    }

    /// Get stats about nonce usage
    pub async fn get_stats(&self) -> NonceStats {
        NonceStats {
            available_count: self.available_nonces.lock().await.len(),
            active_count: self.active_nonces.lock().await.len(),
            used_count: self.used_nonces.lock().await.len(),
            total_created: self.total_nonces_created.load(Ordering::SeqCst),
            total_consumed: self.total_nonces_consumed.load(Ordering::SeqCst),
        }
    }

    /// Cleanup used nonces that are older than the retention period
    pub async fn cleanup_old_used_nonces(&self, retention_period: Duration) {
        let mut used = self.used_nonces.lock().await;
        let now = Instant::now();
        
        used.retain(|_, timestamp| {
            now.duration_since(*timestamp) < retention_period
        });
    }

    /// Get an active nonce account by address
    pub async fn get_nonce_account(&self, nonce_addr: &str) -> Option<NonceAccount> {
        let active = self.active_nonces.lock().await;
        active.get(nonce_addr).cloned()
    }

    /// Get all active nonces
    pub async fn get_all_active_nonces(&self) -> Vec<String> {
        let active = self.active_nonces.lock().await;
        active.keys().cloned().collect()
    }

    /// Get all available nonces
    pub async fn get_all_available_nonces(&self) -> Vec<String> {
        let available = self.available_nonces.lock().await;
        available.iter().cloned().collect()
    }

    /// Initialize with a set of existing nonces (for recovery scenarios)
    pub async fn initialize_with_nonces(&self, nonces: Vec<String>) {
        let mut available = self.available_nonces.lock().await;
        for nonce in nonces {
            available.push_back(nonce);
        }
    }

    /// Force refresh all nonces that meet criteria
    pub async fn force_refresh_needed_nonces(&self) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let mut nonces_to_refresh = Vec::new();
        
        {
            let active = self.active_nonces.lock().await;
            for (addr, account) in active.iter() {
                if self.should_refresh_nonce(account).await {
                    nonces_to_refresh.push(addr.clone());
                }
            }
        }
        
        // Refresh the identified nonces
        for nonce in &nonces_to_refresh {
            if let Err(e) = self.refresh_nonce(nonce).await {
                eprintln!("Failed to force refresh nonce {}: {}", nonce, e);
            }
        }
        
        Ok(nonces_to_refresh)
    }

    /// Disable refresh (useful during maintenance)
    pub fn disable_refresh(&self) {
        self.refresh_enabled.store(false, Ordering::SeqCst);
    }

    /// Enable refresh
    pub fn enable_refresh(&self) {
        self.refresh_enabled.store(true, Ordering::SeqCst);
    }

    /// Check if refresh is enabled
    pub fn is_refresh_enabled(&self) -> bool {
        self.refresh_enabled.load(Ordering::SeqCst)
    }
}

#[derive(Debug)]
pub struct NonceStats {
    pub available_count: usize,
    pub active_count: usize,
    pub used_count: usize,
    pub total_created: u64,
    pub total_consumed: u64,
}

// Helper functions for working with nonces
impl NonceManager {
    /// Validate that a nonce is still valid (not consumed)
    pub async fn is_nonce_valid(&self, nonce: &str) -> bool {
        let active = self.active_nonces.lock().await;
        let used = self.used_nonces.lock().await;
        
        // Valid if it's in active but not in used
        active.contains_key(nonce) && !used.contains_key(nonce)
    }

    /// Get the age of a nonce in seconds
    pub async fn get_nonce_age_seconds(&self, nonce: &str) -> Option<u64> {
        let active = self.active_nonces.lock().await;
        
        if let Some(account) = active.get(nonce) {
            Some(account.created_at.elapsed().as_secs())
        } else {
            None
        }
    }

    /// Get the usage count of a nonce
    pub async fn get_nonce_usage_count(&self, nonce: &str) -> Option<u64> {
        let active = self.active_nonces.lock().await;
        
        if let Some(account) = active.get(nonce) {
            Some(account.usage_count)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio;

    #[tokio::test]
    async fn test_nonce_creation_and_return() {
        let nonce_manager = Arc::new(NonceManager::new());
        
        // Get a nonce
        let nonce1 = nonce_manager.get_nonce().await;
        assert!(!nonce1.is_empty());
        
        // Check stats
        let stats = nonce_manager.get_stats().await;
        assert_eq!(stats.active_count, 1);
        assert_eq!(stats.available_count, 0);
        
        // Return the nonce
        nonce_manager.return_nonce(&nonce1).await;
        
        // Check stats again
        let stats = nonce_manager.get_stats().await;
        assert_eq!(stats.active_count, 1); // Still active but available
        assert_eq!(stats.available_count, 1);
    }

    #[tokio::test]
    async fn test_nonce_consumption() {
        let nonce_manager = Arc::new(NonceManager::new());
        
        // Get a nonce
        let nonce = nonce_manager.get_nonce().await;
        
        // Consume the nonce
        nonce_manager.consume_nonce(&nonce).await;
        
        // Check stats
        let stats = nonce_manager.get_stats().await;
        assert_eq!(stats.active_count, 0);
        assert_eq!(stats.used_count, 1);
        assert_eq!(stats.total_consumed, 1);
    }

    #[tokio::test]
    async fn test_nonce_validation() {
        let nonce_manager = Arc::new(NonceManager::new());
        
        // Get and consume a nonce
        let nonce = nonce_manager.get_nonce().await;
        nonce_manager.consume_nonce(&nonce).await;
        
        // Validate that consumed nonce is not valid
        assert!(!nonce_manager.is_nonce_valid(&nonce).await);
        
        // Get a new nonce and validate it's valid
        let nonce2 = nonce_manager.get_nonce().await;
        assert!(nonce_manager.is_nonce_valid(&nonce2).await);
    }

    #[tokio::test]
    async fn test_batch_refresh() {
        let nonce_manager = Arc::new(NonceManager::new());
        
        // Create multiple nonces
        let nonces: Vec<String> = (0..3).map(|_| nonce_manager.get_nonce().await).collect();
        
        // Batch refresh
        assert!(nonce_manager.batch_refresh_nonces(&nonces).await.is_ok());
        
        // All nonces should still be valid
        for nonce in &nonces {
            assert!(nonce_manager.is_nonce_valid(nonce).await);
        }
    }
}