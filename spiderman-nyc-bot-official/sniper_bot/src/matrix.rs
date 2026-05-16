use std::sync::{Arc, RwLock, atomic::{AtomicU64, Ordering}};
use std::collections::HashMap;
use std::time::SystemTime;

use crate::math_engine::{PoolState, TokenGraph};
use crate::slot_monitor::SlotMonitor;

#[derive(Debug, Clone)]
pub struct DexPoolInfo {
    pub dex: String,
    pub pool_type: String,
    pub pubkey: String,
}

pub struct Matrix {
    // Canonical State: All pool data
    canonical_state: Arc<RwLock<HashMap<String, PoolState>>>,
    
    // CPTA Universe: TokenMint → Vec<(DEX, PoolType, PoolAddress)>
    cpta_universe: Arc<RwLock<HashMap<String, Vec<DexPoolInfo>>>>,
    
    // CEX Data
    cex_price: Arc<AtomicU64>,
    cex_timestamp: Arc<RwLock<SystemTime>>,
    
    // Wallet Balance
    wallet_balance: Arc<AtomicU64>,
    
    // Slot Monitor
    slot_monitor: Arc<SlotMonitor>,
}

impl Matrix {
    pub fn new(slot_monitor: Arc<SlotMonitor>) -> Result<Self, Box<dyn std::error::Error>> {
        Ok(Self {
            canonical_state: Arc::new(RwLock::new(HashMap::new())),
            cpta_universe: Arc::new(RwLock::new(HashMap::new())),
            cex_price: Arc::new(AtomicU64::new(0)),
            cex_timestamp: Arc::new(RwLock::new(SystemTime::now())),
            wallet_balance: Arc::new(AtomicU64::new(0)),
            slot_monitor,
        })
    }

    /// Update pool state in canonical state
    pub fn update_pool_state(&self, pool_key: String, new_state: PoolState) {
        if let Ok(mut state_map) = self.canonical_state.write() {
            state_map.insert(pool_key.clone(), new_state.clone());
            // CEX feeds and other components subscribe directly
        }
    }

    /// Get pool state by key
    pub fn get_pool_state(&self, pool_key: &str) -> Option<PoolState> {
        if let Ok(state_map) = self.canonical_state.read() {
            state_map.get(pool_key).cloned()
        } else {
            None
        }
    }

    /// Get all pool states
    pub fn get_all_pool_states(&self) -> Vec<(String, PoolState)> {
        if let Ok(state_map) = self.canonical_state.read() {
            state_map.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
        } else {
            Vec::new()
        }
    }

    /// Update CEX data
    pub fn update_cex_data(&self, price: u64, timestamp: SystemTime) {
        self.cex_price.store(price, std::sync::atomic::Ordering::Relaxed);
        if let Ok(mut ts) = self.cex_timestamp.write() {
            *ts = timestamp;
        }
    }

    /// Get CEX price
    pub fn get_cex_price(&self) -> u64 {
        self.cex_price.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Get CEX timestamp
    pub fn get_cex_timestamp(&self) -> SystemTime {
        if let Ok(ts) = self.cex_timestamp.read() {
            *ts
        } else {
            SystemTime::now()
        }
    }

    /// Update wallet balance
    pub fn update_wallet_balance(&self, balance: u64) {
        self.wallet_balance.store(balance, std::sync::atomic::Ordering::Relaxed);
    }

    /// Get wallet balance
    pub fn get_wallet_balance(&self) -> u64 {
        self.wallet_balance.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Build CPTA Universe: TokenMint → Vec<(DEX, PoolType, PoolAddress)>
    pub fn build_cpta_universe(&self, pools: Vec<(String, String, String, String)>) -> Result<(), Box<dyn std::error::Error>> {
        // pools: Vec<(token_mint, dex, pool_type, pool_address)>
        let mut universe: HashMap<String, Vec<DexPoolInfo>> = HashMap::new();
        
        for (token_mint, dex, pool_type, pool_address) in pools {
            let info = DexPoolInfo {
                dex,
                pool_type,
                pubkey: pool_address,
            };
            
            universe.entry(token_mint).or_insert_with(Vec::new).push(info);
        }
        
        // Update the CPTA universe
        if let Ok(mut cpta_map) = self.cpta_universe.write() {
            *cpta_map = universe;
        }
        
        Ok(())
    }

    /// Get pools for a specific token mint (for CPTA lookups)
    pub fn get_pools_for_token(&self, token_mint: &str) -> Option<Vec<DexPoolInfo>> {
        if let Ok(cpta_map) = self.cpta_universe.read() {
            cpta_map.get(token_mint).cloned()
        } else {
            None
        }
    }

    /// Get all token mints in the CPTA universe
    pub fn get_all_token_mints(&self) -> Vec<String> {
        if let Ok(cpta_map) = self.cpta_universe.read() {
            cpta_map.keys().cloned().collect()
        } else {
            Vec::new()
        }
    }

    /// Get the complete CPTA universe
    pub fn get_cpta_universe(&self) -> HashMap<String, Vec<DexPoolInfo>> {
        if let Ok(cpta_map) = self.cpta_universe.read() {
            cpta_map.clone()
        } else {
            HashMap::new()
        }
    }

    /// Mark a pool as dirty (needs refresh)
    pub fn mark_pool_dirty(&self, pool_key: &str) {
        if let Ok(mut state_map) = self.canonical_state.write() {
            if let Some(pool_state) = state_map.get_mut(pool_key) {
                pool_state.dirty = true;
            }
        }
    }

    /// Clean all dirty flags
    pub fn clean_all_dirty_flags(&self) {
        if let Ok(mut state_map) = self.canonical_state.write() {
            for pool_state in state_map.values_mut() {
                pool_state.dirty = false;
            }
        }
    }

    /// Get all dirty pools
    pub fn get_dirty_pools(&self) -> Vec<String> {
        if let Ok(state_map) = self.canonical_state.read() {
            state_map
                .iter()
                .filter(|(_, pool_state)| pool_state.dirty)
                .map(|(key, _)| key.clone())
                .collect()
        } else {
            Vec::new()
        }
    }

    /// Update TVL classification for a pool
    pub fn update_pool_tvl_classification(&self, pool_key: &str, tvl_usd: f64) {
        if let Ok(mut state_map) = self.canonical_state.write() {
            if let Some(pool_state) = state_map.get_mut(pool_key) {
                pool_state.tvl_usd = tvl_usd;
                pool_state.tvl_classification = if tvl_usd < crate::math_engine::LTPE_TVL_THRESHOLD_USD {
                    "long-tail".to_string()
                } else {
                    "top".to_string()
                };
            }
        }
    }

    /// Check if a pool is long-tail
    pub fn is_long_tail_pool(&self, pool_key: &str) -> bool {
        if let Ok(state_map) = self.canonical_state.read() {
            if let Some(pool_state) = state_map.get(pool_key) {
                pool_state.tvl_usd < crate::math_engine::LTPE_TVL_THRESHOLD_USD
            } else {
                false
            }
        } else {
            false
        }
    }

    /// Update pool volume
    pub fn update_pool_volume(&self, pool_key: &str, volume: f64) {
        if let Ok(mut state_map) = self.canonical_state.write() {
            if let Some(pool_state) = state_map.get_mut(pool_key) {
                pool_state.recent_volume_1min = volume;
                pool_state.v_proxy = volume; // Set V_proxy to recent volume
            }
        }
    }

    /// Update pool TWAP buffer
    pub fn update_pool_twap(&self, pool_key: &str, twap_value: f64) {
        if let Ok(mut state_map) = self.canonical_state.write() {
            if let Some(pool_state) = state_map.get_mut(pool_key) {
                // Add to TWAP buffer, keeping only the last 10 entries (blueprint requirement)
                pool_state.twap_buffer.push(twap_value);
                if pool_state.twap_buffer.len() > 10 { // Keep last 10 values
                    pool_state.twap_buffer.remove(0);
                }
            }
        }
    }

    /// Get a reference to the canonical state for direct access (use cautiously)
    pub fn get_canonical_state_ref(&self) -> Arc<RwLock<HashMap<String, PoolState>>> {
        Arc::clone(&self.canonical_state)
    }

    /// Get a reference to the CPTA universe for direct access (use cautiously)
    pub fn get_cpta_universe_ref(&self) -> Arc<RwLock<HashMap<String, Vec<DexPoolInfo>>>> {
        Arc::clone(&self.cpta_universe)
    }

    /// Get statistics about matrix operations
    pub fn get_stats(&self) -> MatrixStats {
        let total_pools = if let Ok(state_map) = self.canonical_state.read() {
            state_map.len() as u64
        } else {
            0
        };
        
        let dirty_count = if let Ok(state_map) = self.canonical_state.read() {
            state_map.values().filter(|p| p.dirty).count() as u64
        } else {
            0
        };
        
        let cpta_size = if let Ok(cpta_map) = self.cpta_universe.read() {
            cpta_map.len() as u64
        } else {
            0
        };
        
        MatrixStats {
            total_pools_tracked: total_pools,
            dirty_pools_count: dirty_count,
            cex_price: self.cex_price.load(Ordering::Relaxed),
            wallet_balance: self.wallet_balance.load(Ordering::Relaxed),
            cpta_universe_size: cpta_size,
        }
    }

    /// Clear all data (useful for resets)
    pub fn clear_all_data(&self) -> Result<(), Box<dyn std::error::Error>> {
        // Clear canonical state
        if let Ok(mut state_map) = self.canonical_state.write() {
            state_map.clear();
        }
        
        // Clear CPTA universe
        if let Ok(mut cpta_map) = self.cpta_universe.write() {
            cpta_map.clear();
        }
        
        // Reset CEX data
        self.cex_price.store(0, std::sync::atomic::Ordering::Relaxed);
        if let Ok(mut ts) = self.cex_timestamp.write() {
            *ts = SystemTime::now();
        }
        
        // Reset wallet balance
        self.wallet_balance.store(0, std::sync::atomic::Ordering::Relaxed);
        
        Ok(())
    }
}

// Helper function to create a token graph from the CPTA universe
pub fn create_token_graph_from_cpta_universe(matrix: &Matrix) -> TokenGraph {
    let mut edges: HashMap<String, Vec<(String, String)>> = HashMap::new();
    
    let cpta_universe = matrix.get_cpta_universe();
    
    for (token_mint, pools) in cpta_universe {
        for pool_info in pools {
            // Get the pool state to find the other token
            if let Some(pool_state) = matrix.get_pool_state(&pool_info.pubkey) {
                // Add edge between token_a and token_b
                let other_token = if &pool_state.token_a_mint == &token_mint {
                    pool_state.token_b_mint.clone()
                } else {
                    pool_state.token_a_mint.clone()
                };
                edges.entry(token_mint.clone()).or_insert_with(Vec::new)
                    .push((other_token, pool_info.pubkey.clone()));
            }
        }
    }
    
    TokenGraph { edges }
}

#[derive(Debug, Clone)]
pub struct MatrixStats {
    pub total_pools_tracked: u64,
    pub dirty_pools_count: u64,
    pub cex_price: u64,
    pub wallet_balance: u64,
    pub cpta_universe_size: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_matrix_creation() {
        let slot_monitor = Arc::new(SlotMonitor::new());
        let matrix = Matrix::new(slot_monitor).unwrap();
        
        assert_eq!(matrix.get_wallet_balance(), 0);
        assert_eq!(matrix.get_cex_price(), 0);
    }

    #[tokio::test]
    async fn test_pool_state_operations() {
        let slot_monitor = Arc::new(SlotMonitor::new());
        let matrix = Matrix::new(slot_monitor).unwrap();
        
        let pool_key = "test_pool".to_string();
        let pool_state = PoolState {
            sqrt_price: 1.001,
            liquidity: 1000000.0,
            fee_rate: 0.003,
            token_vault_sol_lamports: 500_000_000_000,
            tick_spacing: 1,
            recent_volume_1min: 1000.0,
            v_proxy: 1000.0,
            twap_buffer: vec![1.0, 1.0005, 1.001],
            dirty: false,
            pool_type: "CLMM".to_string(),
            tvl_classification: "long-tail".to_string(),
            tvl_usd: 45000.0,
            token_a_mint: "So11111111111111111111111111111111111111112".to_string(),
            token_b_mint: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string(),
        };
        
        matrix.update_pool_state(pool_key.clone(), pool_state.clone());
        
        let retrieved_state = matrix.get_pool_state(&pool_key).unwrap();
        assert_eq!(retrieved_state.sqrt_price, 1.001);
    }
}