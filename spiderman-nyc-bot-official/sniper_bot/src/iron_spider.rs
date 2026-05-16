use std::collections::HashMap;
use std::sync::{Arc, atomic::{AtomicU64, AtomicBool, Ordering}};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::time::sleep;

#[derive(Debug, Clone)]
pub struct Reservation {
    pub input_sum: u64,
    pub pool_key: String,
    pub reserved_at: Instant,
    pub bundle_group_id: String,
    pub signature: Option<String>,
}

pub struct IronSpider {
    // Track pending input sum
    pending_input_sum: AtomicU64,
    
    // Map of reservations by signature
    reservations: Arc<Mutex<HashMap<String, Reservation>>>,
    
    // Deploy ratio tracking
    deploy_ratio: AtomicU64, // Stored as percentage * 1000 to avoid floating point
    
    // Wallet balance tracking
    wallet_balance: Arc<AtomicU64>,
    
    // Pending capital timeout in slots
    pending_capital_timeout_slots: u64,
    
    // Slot duration tracker (for timing calculations)
    avg_slot_duration_ms: AtomicU64,
}

impl IronSpider {
    pub fn new() -> Self {
        Self {
            pending_input_sum: AtomicU64::new(0),
            reservations: Arc::new(Mutex::new(HashMap::new())),
            deploy_ratio: AtomicU64::new(500), // 0.5 as percentage * 1000
            wallet_balance: Arc::new(AtomicU64::new(0)),
            pending_capital_timeout_slots: crate::math_engine::PENDING_CAPITAL_TIMEOUT_SLOTS,
            avg_slot_duration_ms: AtomicU64::new(400), // Default average slot time
        }
    }

    /// Reserve capital for a bundle submission
    pub async fn reserve_capital(&self, input_lamports: u64, pool_key: &str) -> String {
        let signature = self.generate_signature();
        let bundle_group_id = format!("group_{}", signature);
        
        // Update pending input sum atomically
        self.pending_input_sum.fetch_add(input_lamports, Ordering::SeqCst);
        
        // Create reservation
        let reservation = Reservation {
            input_sum: input_lamports,
            pool_key: pool_key.to_string(),
            reserved_at: Instant::now(),
            bundle_group_id: bundle_group_id.clone(),
            signature: Some(signature.clone()),
        };
        
        // Add to reservations map
        {
            let mut reservations = self.reservations.lock().await;
            reservations.insert(signature.clone(), reservation);
        }
        
        signature
    }

    /// Release capital for a specific signature
    pub async fn release_capital(&self, signature: &str) -> Result<(), String> {
        let mut reservations = self.reservations.lock().await;
        
        if let Some(reservation) = reservations.get(signature) {
            // Remove the reservation
            let reservation = reservations.remove(signature)
                .ok_or("Reservation not found")?;
            
            // Reduce pending input sum
            self.pending_input_sum.fetch_sub(reservation.input_sum, Ordering::SeqCst);
            
            Ok(())
        } else {
            Err("Signature not found in reservations".to_string())
        }
    }

    /// Release capital for an entire bundle group
    pub async fn release_capital_for_group(&self, bundle_group_id: &str) -> Result<(), String> {
        let mut reservations = self.reservations.lock().await;
        let mut total_released = 0u64;
        let mut signatures_to_remove = Vec::new();
        
        // Find all reservations belonging to this group
        for (signature, reservation) in reservations.iter() {
            if reservation.bundle_group_id == bundle_group_id {
                total_released += reservation.input_sum;
                signatures_to_remove.push(signature.clone());
            }
        }
        
        // Remove the matched reservations
        for signature in &signatures_to_remove {
            reservations.remove(signature);
        }
        
        // Reduce pending input sum by total amount
        self.pending_input_sum.fetch_sub(total_released, Ordering::SeqCst);
        
        if signatures_to_remove.is_empty() {
            Err("No reservations found for bundle group".to_string())
        } else {
            Ok(())
        }
    }

    /// Check for and handle timed-out reservations
    pub async fn check_for_timeouts(&self) -> Vec<String> {
        let mut timed_out_signatures = Vec::new();
        let mut reservations = self.reservations.lock().await;
        
        // Calculate the timeout duration based on slot time
        let slot_duration_ms = self.avg_slot_duration_ms.load(Ordering::SeqCst);
        let timeout_duration = Duration::from_millis(
            slot_duration_ms * self.pending_capital_timeout_slots
        );
        
        // Find timed-out reservations
        for (signature, reservation) in reservations.iter() {
            if reservation.reserved_at.elapsed() > timeout_duration {
                timed_out_signatures.push(signature.clone());
            }
        }
        
        // Remove timed-out reservations and update pending sum
        let mut total_timed_out = 0u64;
        for signature in &timed_out_signatures {
            if let Some(reservation) = reservations.remove(signature) {
                total_timed_out += reservation.input_sum;
            }
        }
        
        // Reduce pending input sum by timed-out amount
        self.pending_input_sum.fetch_sub(total_timed_out, Ordering::SeqCst);
        
        timed_out_signatures
    }

    /// Get current pending input sum
    pub fn get_pending_input_sum(&self) -> u64 {
        self.pending_input_sum.load(Ordering::SeqCst)
    }

    /// Get number of active reservations
    pub async fn get_reservation_count(&self) -> usize {
        let reservations = self.reservations.lock().await;
        reservations.len()
    }

    /// Get total available lamports (wallet balance minus pending)
    pub fn get_available_lamports(&self) -> u64 {
        let wallet_balance = self.wallet_balance.load(Ordering::SeqCst);
        let pending_sum = self.pending_input_sum.load(Ordering::SeqCst);
        
        if wallet_balance > pending_sum {
            wallet_balance - pending_sum
        } else {
            0
        }
    }

    /// Update wallet balance
    pub fn update_wallet_balance(&self, balance: u64) {
        self.wallet_balance.store(balance, Ordering::SeqCst);
    }

    /// Get wallet balance
    pub fn get_wallet_balance(&self) -> u64 {
        self.wallet_balance.load(Ordering::SeqCst)
    }

    /// Compute deploy ratio based on wallet balance and adaptive logic
    pub fn compute_deploy_ratio(&self) -> f64 {
        let wallet_balance_lamports = self.wallet_balance.load(Ordering::SeqCst);
        let wallet_balance_sol = wallet_balance_lamports as f64 / 1_000_000_000.0;
        
        // From the blueprint: inverse-capital boost below $50
        let deploy_ratio = if wallet_balance_sol < crate::math_engine::INVERSE_CAPITAL_CEILING_SOL {
            // Higher deployment ratio when balance is lower (inverse capital boost)
            let base_ratio = 0.5 + (1.0 - wallet_balance_sol / 50.0) * 0.4;
            base_ratio.min(0.9) // Cap at 90%
        } else {
            // Standard adaptive logic for higher balances
            // This is a simplified version - in practice this would have more complex logic
            0.5 // Default to 50% for balances above the ceiling
        };
        
        deploy_ratio
    }

    /// Update deploy ratio atomically
    pub fn update_deploy_ratio(&self) {
        let new_ratio = self.compute_deploy_ratio();
        self.deploy_ratio
            .store((new_ratio * 1000.0) as u64, Ordering::SeqCst);
    }

    /// Get current deploy ratio
    pub fn get_deploy_ratio(&self) -> f64 {
        self.deploy_ratio.load(Ordering::SeqCst) as f64 / 1000.0
    }

    /// Generate a unique signature for a reservation
    fn generate_signature(&self) -> String {
        use std::time::{SystemTime, UNIX_EPOCH};
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("Time went backwards")
            .as_nanos();
        format!("sig_{:x}", now)
    }

    /// Check if a specific signature exists in reservations
    pub async fn has_reservation(&self, signature: &str) -> bool {
        let reservations = self.reservations.lock().await;
        reservations.contains_key(signature)
    }

    /// Get a specific reservation by signature
    pub async fn get_reservation(&self, signature: &str) -> Option<Reservation> {
        let reservations = self.reservations.lock().await;
        reservations.get(signature).cloned()
    }

    /// Cancel a pending transaction by advancing the nonce (simulated)
    pub async fn cancel_pending_transaction(&self, signature: &str) -> Result<(), String> {
        // In the actual implementation, this would submit a nonce advancement transaction
        // to invalidate pending transactions. For now, we'll just release the capital.
        
        self.release_capital(signature).await
    }

    /// Update the average slot duration (used for timeout calculations)
    pub fn update_avg_slot_duration(&self, avg_duration_ms: u64) {
        self.avg_slot_duration_ms.store(avg_duration_ms, Ordering::SeqCst);
    }

    /// Get the average slot duration
    pub fn get_avg_slot_duration(&self) -> u64 {
        self.avg_slot_duration_ms.load(Ordering::SeqCst)
    }

    /// Process all pending reservations and handle timeouts
    pub async fn process_reservations(&self) {
        // Check for timeouts
        let timed_out = self.check_for_timeouts().await;
        
        // Log timed-out reservations
        if !timed_out.is_empty() {
            println!("Timed out {} reservations: {:?}", timed_out.len(), timed_out);
        }
        
        // Update deploy ratio based on current wallet balance
        self.update_deploy_ratio();
    }

    /// Get summary of current state
    pub async fn get_status_summary(&self) -> IronSpiderStatus {
        IronSpiderStatus {
            pending_input_sum: self.get_pending_input_sum(),
            wallet_balance: self.get_wallet_balance(),
            available_lamports: self.get_available_lamports(),
            reservation_count: self.get_reservation_count().await,
            deploy_ratio: self.get_deploy_ratio(),
        }
    }

    /// Get statistics about iron spider operations
    pub fn get_stats(&self) -> IronSpiderStats {
        IronSpiderStats {
            total_bundles_submitted: 0, // Placeholder - would track actual submissions
            total_profit_lamports: 0,   // Placeholder - would track actual profits
            pending_input_sum: self.get_pending_input_sum(),
            wallet_balance: self.get_wallet_balance(),
            available_lamports: self.get_available_lamports(),
        }
    }

    /// Update configuration parameters
    pub fn update_config(
        &self,
        max_bundle_size: Option<usize>,
        min_profit_threshold: Option<u64>,
        risk_tolerance: Option<f64>,
    ) {
        // Configuration updates would be applied here
        // For now, this is a placeholder for future implementation
        let _ = max_bundle_size;
        let _ = min_profit_threshold;
        let _ = risk_tolerance;
    }
}

#[derive(Debug, Clone)]
pub struct IronSpiderStats {
    pub total_bundles_submitted: u64,
    pub total_profit_lamports: u64,
    pub pending_input_sum: u64,
    pub wallet_balance: u64,
    pub available_lamports: u64,
}

#[derive(Debug)]
pub struct IronSpiderStatus {
    pub pending_input_sum: u64,
    pub wallet_balance: u64,
    pub available_lamports: u64,
    pub reservation_count: usize,
    pub deploy_ratio: f64,
}

impl Drop for IronSpider {
    fn drop(&mut self) {
        // Any cleanup code if needed
    }
}

// Helper function to convert SOL to lamports
pub fn sol_to_lamports(sol: f64) -> u64 {
    (sol * 1_000_000_000.0) as u64
}

// Helper function to convert lamports to SOL
pub fn lamports_to_sol(lamports: u64) -> f64 {
    lamports as f64 / 1_000_000_000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio;

    #[tokio::test]
    async fn test_reserve_and_release_capital() {
        let iron_spider = Arc::new(IronSpider::new());
        
        // Set wallet balance to 10 SOL
        let wallet_balance = sol_to_lamports(10.0);
        iron_spider.update_wallet_balance(wallet_balance);
        
        // Reserve 1 SOL
        let input_lamports = sol_to_lamports(1.0);
        let signature = iron_spider.reserve_capital(input_lamports, "test_pool").await;
        
        // Check that pending sum is updated
        assert_eq!(iron_spider.get_pending_input_sum(), input_lamports);
        
        // Check that available lamports is reduced
        assert_eq!(iron_spider.get_available_lamports(), wallet_balance - input_lamports);
        
        // Release the capital
        assert!(iron_spider.release_capital(&signature).await.is_ok());
        
        // Check that pending sum is reset
        assert_eq!(iron_spider.get_pending_input_sum(), 0);
        
        // Check that available lamports is restored
        assert_eq!(iron_spider.get_available_lamports(), wallet_balance);
    }

    #[tokio::test]
    async fn test_multiple_reservations() {
        let iron_spider = Arc::new(IronSpider::new());
        
        // Set wallet balance to 10 SOL
        let wallet_balance = sol_to_lamports(10.0);
        iron_spider.update_wallet_balance(wallet_balance);
        
        // Reserve multiple amounts
        let input1 = sol_to_lamports(1.0);
        let input2 = sol_to_lamports(2.0);
        let sig1 = iron_spider.reserve_capital(input1, "pool1").await;
        let sig2 = iron_spider.reserve_capital(input2, "pool2").await;
        
        // Check total pending sum
        assert_eq!(iron_spider.get_pending_input_sum(), input1 + input2);
        
        // Release one reservation
        assert!(iron_spider.release_capital(&sig1).await.is_ok());
        
        // Check updated pending sum
        assert_eq!(iron_spider.get_pending_input_sum(), input2);
        
        // Release second reservation
        assert!(iron_spider.release_capital(&sig2).await.is_ok());
        
        // Check final pending sum
        assert_eq!(iron_spider.get_pending_input_sum(), 0);
    }

    #[tokio::test]
    async fn test_deploy_ratio_calculation() {
        let iron_spider = Arc::new(IronSpider::new());
        
        // Test with low balance (should have higher deploy ratio due to inverse capital boost)
        let low_balance = sol_to_lamports(10.0); // 10 SOL
        iron_spider.update_wallet_balance(low_balance);
        let low_balance_ratio = iron_spider.compute_deploy_ratio();
        
        // Test with high balance (should have lower deploy ratio)
        let high_balance = sol_to_lamports(100.0); // 100 SOL
        iron_spider.update_wallet_balance(high_balance);
        let high_balance_ratio = iron_spider.compute_deploy_ratio();
        
        // Lower balance should have higher deploy ratio (inverse relationship)
        assert!(low_balance_ratio >= high_balance_ratio);
        
        // Ratios should be within reasonable bounds
        assert!(low_balance_ratio >= 0.5 && low_balance_ratio <= 0.9);
        assert!(high_balance_ratio >= 0.2 && high_balance_ratio <= 0.9);
    }
}