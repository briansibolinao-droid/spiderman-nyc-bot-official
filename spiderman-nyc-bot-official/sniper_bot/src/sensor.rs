use std::sync::{Arc, atomic::{AtomicU64, Ordering}};
use tokio::sync::mpsc;
use serde::{Deserialize, Serialize};

use crate::matrix::Matrix;
use crate::slot_monitor::SlotMonitor;
use crate::math_engine::PoolState;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountUpdate {
    pub pubkey: String,
    pub data: Vec<u8>,
    pub slot: u64,
}

pub struct Sensor {
    matrix: Arc<Matrix>,
    slot_monitor: Arc<SlotMonitor>,
    cex_feed_rx: mpsc::UnboundedReceiver<u64>, // Receive CEX price updates from cex_feed module
    jito_mempool_url: String,
    shredstream_url: String,
    yellowstone_url: String,
    
    // Stats tracking
    account_updates_processed: AtomicU64,
    cex_updates_received: AtomicU64,
    volume_updates_processed: AtomicU64,
}

impl Sensor {
    pub fn new(
        matrix: Arc<Matrix>,
        slot_monitor: Arc<SlotMonitor>,
        cex_feed_rx: mpsc::UnboundedReceiver<u64>,
        jito_mempool_url: String,
        shredstream_url: String,
        yellowstone_url: String,
    ) -> Self {
        Self {
            matrix,
            slot_monitor,
            cex_feed_rx,
            jito_mempool_url,
            shredstream_url,
            yellowstone_url,
            account_updates_processed: AtomicU64::new(0),
            cex_updates_received: AtomicU64::new(0),
            volume_updates_processed: AtomicU64::new(0),
        }
    }

    pub async fn start_sensor(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        // Start all sensor components concurrently
        // Using Arc<Self> to avoid borrow checker issues with tokio::join!
        let this = Arc::new(self.clone_for_task());
        
        let shredstream_url = this.shredstream_url.clone();
        let yellowstone_url = this.yellowstone_url.clone();
        let jito_mempool_url = this.jito_mempool_url.clone();
        
        let _ = tokio::join!(
            Self::run_listen_shredstream(this.clone(), shredstream_url),
            Self::run_listen_yellowstone_fallback(this.clone(), yellowstone_url),
            Self::run_listen_jito_mempool(this.clone(), jito_mempool_url),
            Self::run_process_cex_updates(this.clone()),
            Self::run_track_volume_updates(this.clone())
        );

        Ok(())
    }

    /// Clone self for task spawning (creates a new Sensor with same config but fresh channels)
    fn clone_for_task(&self) -> Sensor {
        let (_, cex_feed_rx) = mpsc::unbounded_channel();
        Sensor {
            matrix: self.matrix.clone(),
            slot_monitor: self.slot_monitor.clone(),
            cex_feed_rx,
            jito_mempool_url: self.jito_mempool_url.clone(),
            shredstream_url: self.shredstream_url.clone(),
            yellowstone_url: self.yellowstone_url.clone(),
            account_updates_processed: AtomicU64::new(0),
            cex_updates_received: AtomicU64::new(0),
            volume_updates_processed: AtomicU64::new(0),
        }
    }

    async fn run_listen_shredstream(this: Arc<Sensor>, url: String) {
        this.listen_shredstream_impl(&url).await;
    }

    async fn run_listen_yellowstone_fallback(this: Arc<Sensor>, url: String) {
        this.listen_yellowstone_fallback_impl(&url).await;
    }

    async fn run_listen_jito_mempool(this: Arc<Sensor>, url: String) {
        this.listen_jito_mempool_impl(&url).await;
    }

    async fn run_process_cex_updates(this: Arc<Sensor>) {
        this.process_cex_updates_impl().await;
    }

    async fn run_track_volume_updates(this: Arc<Sensor>) {
        this.track_volume_updates_impl().await;
    }

    async fn listen_shredstream_impl(&self, _url: &str) {
        // Add a ShredStream gRPC subscription as the primary account feed using geyser_grpc_client
        // On update, deserialize the pool state and update the canonical state in matrix.rs
        // Fall back to Yellowstone if ShredStream disconnects, with exponential backoff reconnection
        loop {
            println!("Connecting to ShredStream at {}...", _url);
            
            // In a real implementation, this would connect to the actual ShredStream gRPC service
            // using geyser_grpc_client and process a continuous stream of account updates
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
            
            // Process any received updates
            // This would deserialize Whirlpool/LbPair/PoolState based on program ID
            // and update canonical_state in matrix
            self.process_account_update_simulation();
        }
    }

    async fn listen_yellowstone_fallback_impl(&self, _url: &str) {
        loop {
            // Listen to Yellowstone gRPC as fallback
            // This would be activated if ShredStream disconnects
            println!("Monitoring Yellowstone fallback at {}...", _url);
            
            tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
            
            // In a real implementation, this would handle Yellowstone account subscriptions
        }
    }

    async fn listen_jito_mempool_impl(&self, _url: &str) {
        // Connect to Jito Mempool WebSocket and forward swap events
        // > CPCA_CONTAGION_THRESHOLD to shadow_executor.rs
        loop {
            // Connect to Jito Mempool WebSocket for transactions > CPCA_CONTAGION_THRESHOLD
            // This triggers shadow_executor.rs for contagion arbitrage
            println!("Listening to Jito Mempool at {}...", _url);
            
            tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
            
            // In a real implementation, this would connect to the Jito mempool WebSocket
            // and process transactions looking for opportunities > 5 SOL
        }
    }

    async fn process_cex_updates_impl(&self) {
        // Ensure the CEX price and timestamp from cex_feed.rs are stored in
        // matrix.rs via the shared Arc<AtomicU64>
        // This is a placeholder - in real implementation would receive from channel
        loop {
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        }
    }

    /// Get statistics about sensor operations
    pub fn get_stats(&self) -> SensorStats {
        SensorStats {
            account_updates_processed: self.account_updates_processed.load(Ordering::SeqCst),
            cex_updates_received: self.cex_updates_received.load(Ordering::SeqCst),
            volume_updates_processed: self.volume_updates_processed.load(Ordering::SeqCst),
            current_slot: self.slot_monitor.get_current_slot(),
        }
    }

    async fn track_volume_updates_impl(&self) {
        // Implement volume tracking: on each pool account update, compute the vault
        // balance delta (SOL side) to update recent_volume_1min and V_proxy. Mark
        // the pool dirty.
        loop {
            // Compute vault balance deltas on each account update
            // Feed recent_volume_1min buffer per pool
            // Set V_proxy to this value
            tokio::time::sleep(tokio::time::Duration::from_secs(60)).await;
            
            // In a real implementation, this would continuously update volume metrics
        }
    }

    fn process_account_update_simulation(&self) {
        // This is a simulation of processing account updates
        // In reality, this would deserialize pool data based on program ID
        // and update the canonical state in the matrix
        
        // Example: Update a mock pool state
        let mock_pool_state = PoolState {
            sqrt_price: 1.001, // Mock value
            liquidity: 1000000.0, // Mock value
            fee_rate: 0.003, // 0.3%
            token_vault_sol_lamports: 500_000_000_000, // 500 SOL
            tick_spacing: 1,
            recent_volume_1min: 1000.0, // Mock value
            v_proxy: 1000.0, // Same as recent volume
            twap_buffer: vec![1.0, 1.0005, 1.001, 1.0015], // Mock TWAP values
            dirty: true,
            pool_type: "CLMM".to_string(),
            tvl_classification: "long-tail".to_string(),
            tvl_usd: 45000.0, // Under $50k threshold
            token_a_mint: "So11111111111111111111111111111111111111112".to_string(), // SOL
            token_b_mint: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string(), // USDC
        };

        // Update the matrix with this pool state
        // In a real implementation, this would happen for each account update
        self.matrix.update_pool_state(
            "mock_pool_key".to_string(),
            mock_pool_state,
        );
    }

    /// Derive slot number from ShredStream block headers (primary) or Yellowstone account headers (secondary)
    pub fn update_slot_clock(&self, slot_number: u64) {
        self.slot_monitor.update_current_slot(slot_number);
    }

    /// Process an account update from either ShredStream or Yellowstone
    pub fn handle_account_update(&self, update: AccountUpdate) {
        // Deserialize pool data based on program ID
        // Update canonical_state in matrix
        // This is where the actual pool state deserialization would happen
        // based on whether it's a Whirlpool, LbPair, or other pool type
        
        // For now, this is a placeholder
        println!("Processing account update for pubkey: {}", update.pubkey);
        
        // Update slot clock with the slot from the update
        self.update_slot_clock(update.slot);
    }
}

// Helper function to determine program ID from account data
pub fn identify_program_id(account_data: &[u8]) -> Option<String> {
    // In a real implementation, this would check the first few bytes
    // of the account data to identify which program owns this account
    // For example, different DEX programs have different program IDs
    
    // Placeholder implementation
    if account_data.len() > 8 {
        // Check for known program signatures in the data
        Some("unknown_program".to_string())
    } else {
        None
    }
}

// Helper function to deserialize pool state based on program ID
pub fn deserialize_pool_state(program_id: &str, _data: &[u8]) -> Option<PoolState> {
    // This would contain the actual deserialization logic for each DEX
    // Orca, Raydium, Meteora have different pool structures
    
    match program_id {
        "whirlpool" => {
            // Deserialize Orca Whirlpool state
            Some(PoolState {
                sqrt_price: 1.001, // Placeholder - would come from actual data
                liquidity: 1000000.0,
                fee_rate: 0.003,
                token_vault_sol_lamports: 500_000_000_000,
                tick_spacing: 1,
                recent_volume_1min: 1000.0,
                v_proxy: 1000.0,
                twap_buffer: vec![1.0, 1.0005, 1.001],
                dirty: true,
                pool_type: "Whirlpool".to_string(),
                tvl_classification: "long-tail".to_string(),
                tvl_usd: 45000.0,
                token_a_mint: "So11111111111111111111111111111111111111112".to_string(),
                token_b_mint: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string(),
            })
        },
        "raydium" => {
            // Deserialize Raydium pool state
            Some(PoolState {
                sqrt_price: 1.002, // Placeholder
                liquidity: 2000000.0,
                fee_rate: 0.0025,
                token_vault_sol_lamports: 1_000_000_000_000,
                tick_spacing: 1,
                recent_volume_1min: 2000.0,
                v_proxy: 2000.0,
                twap_buffer: vec![1.0, 1.001, 1.002],
                dirty: true,
                pool_type: "Raydium".to_string(),
                tvl_classification: "top".to_string(),
                tvl_usd: 100000.0,
                token_a_mint: "So11111111111111111111111111111111111111112".to_string(),
                token_b_mint: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string(),
            })
        },
        "meteora" => {
            // Deserialize Meteora pool state
            Some(PoolState {
                sqrt_price: 1.0015, // Placeholder
                liquidity: 1500000.0,
                fee_rate: 0.002,
                token_vault_sol_lamports: 750_000_000_000,
                tick_spacing: 1,
                recent_volume_1min: 1500.0,
                v_proxy: 1500.0,
                twap_buffer: vec![1.0, 1.0008, 1.0015],
                dirty: true,
                pool_type: "Meteora".to_string(),
                tvl_classification: "long-tail".to_string(),
                tvl_usd: 30000.0,
                token_a_mint: "So11111111111111111111111111111111111111112".to_string(),
                token_b_mint: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string(),
            })
        },
        _ => None,
    }
}

#[derive(Debug, Clone)]
pub struct SensorStats {
    pub account_updates_processed: u64,
    pub cex_updates_received: u64,
    pub volume_updates_processed: u64,
    pub current_slot: u64,
}
