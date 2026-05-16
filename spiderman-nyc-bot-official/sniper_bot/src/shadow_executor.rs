use std::sync::{Arc, atomic::{AtomicU64, AtomicBool, Ordering}};
use std::collections::HashMap;
use tokio::sync::mpsc;
use serde::{Deserialize, Serialize};

use crate::math_engine::{PoolState, DexType, Opportunity};
use crate::matrix::Matrix;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShadowExecutionResult {
    pub opportunity_id: String,
    pub simulated_profit_lamports: u64,
    pub execution_path: Vec<String>, // DEX names in execution order
    pub risk_score: f64,
    pub timestamp: u64,
}

pub struct ShadowExecutor {
    // Matrix for accessing pool states
    matrix: Arc<Matrix>,
    
    // Channels for sending execution results
    result_tx: Arc<mpsc::UnboundedSender<ShadowExecutionResult>>,
    
    // Configuration
    max_simulation_depth: usize,
    min_profit_threshold_lamports: u64,
    risk_tolerance: f64,
    is_active: Arc<AtomicBool>,
    
    // Stats
    total_simulations: AtomicU64,
    profitable_simulations: AtomicU64,
    high_risk_simulations: AtomicU64,
}

impl ShadowExecutor {
    pub fn new(
        matrix: Arc<Matrix>,
        result_tx: mpsc::UnboundedSender<ShadowExecutionResult>,
        max_simulation_depth: usize,
        min_profit_threshold_lamports: u64,
        risk_tolerance: f64,
    ) -> Self {
        Self {
            matrix,
            result_tx: Arc::new(result_tx),
            max_simulation_depth,
            min_profit_threshold_lamports,
            risk_tolerance,
            is_active: Arc::new(AtomicBool::new(true)),
            total_simulations: AtomicU64::new(0),
            profitable_simulations: AtomicU64::new(0),
            high_risk_simulations: AtomicU64::new(0),
        }
    }

    /// Execute shadow simulation for a given opportunity
    pub async fn execute_shadow_simulation(
        &self,
        opportunity: &Opportunity,
    ) -> Result<ShadowExecutionResult, Box<dyn std::error::Error>> {
        if !self.is_active.load(Ordering::SeqCst) {
            return Err("Shadow executor is not active".into());
        }
        
        // Increment total simulations counter
        self.total_simulations.fetch_add(1, Ordering::SeqCst);
        
        // Get current pool state
        let pool_state = self.matrix.get_pool_state(&opportunity.pool_key)
            .ok_or("Pool state not found in matrix")?;
        
        // Simulate the trade execution
        let (simulated_profit, execution_path, risk_score) = self.simulate_execution(
            opportunity,
            &pool_state,
        ).await?;
        
        // Create result
        let result = ShadowExecutionResult {
            opportunity_id: opportunity.id.clone(),
            simulated_profit_lamports: simulated_profit,
            execution_path,
            risk_score,
            timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64,
        };
        
        // Update stats
        if simulated_profit >= self.min_profit_threshold_lamports {
            self.profitable_simulations.fetch_add(1, Ordering::SeqCst);
        }
        if risk_score > self.risk_tolerance {
            self.high_risk_simulations.fetch_add(1, Ordering::SeqCst);
        }
        
        // Send result to other modules
        if let Err(e) = self.result_tx.send(result.clone()) {
            eprintln!("Failed to send shadow execution result: {}", e);
        }
        
        Ok(result)
    }

    /// Simulate execution of an opportunity across multiple DEXes
    async fn simulate_execution(
        &self,
        opportunity: &Opportunity,
        pool_state: &PoolState,
    ) -> Result<(u64, Vec<String>, f64), Box<dyn std::error::Error>> {
        // For contagion arbitrage, we need to simulate the impact across connected pools
        let mut simulated_profit = opportunity.expected_profit_lamports;
        let mut execution_path = vec![format!("{:?}", opportunity.dex)];
        let mut risk_score = 0.0;
        
        // Get CPTA universe for this token
        let token_mint = if opportunity.token_a_is_input {
            &opportunity.token_a_mint
        } else {
            &opportunity.token_b_mint
        };
        
        if let Some(pools) = self.matrix.get_pools_for_token(token_mint) {
            // Simulate impact on connected pools (contagion effect)
            for pool_info in pools.iter().take(self.max_simulation_depth) {
                if pool_info.pubkey == opportunity.pool_key {
                    continue; // Skip the original pool
                }
                
                // Get state of connected pool
                if let Some(connected_pool_state) = self.matrix.get_pool_state(&pool_info.pubkey) {
                    // Calculate contagion impact
                    let impact = self.calculate_contagion_impact(
                        pool_state,
                        &connected_pool_state,
                        opportunity.input_amount_lamports,
                    );
                    
                    // Adjust profit based on contagion
                    simulated_profit = ((simulated_profit as f64) * (1.0 - impact.abs())) as u64;
                    
                    // Add to execution path
                    execution_path.push(pool_info.dex.clone());
                    
                    // Update risk score based on impact magnitude
                    risk_score += impact.abs();
                }
            }
        }
        
        // Apply risk adjustment to profit
        let risk_adjusted_profit = ((simulated_profit as f64) * (1.0 - risk_score.min(1.0))) as u64;
        
        Ok((risk_adjusted_profit, execution_path, risk_score))
    }

    /// Calculate contagion impact between pools
    fn calculate_contagion_impact(
        &self,
        source_pool: &PoolState,
        target_pool: &PoolState,
        input_amount: u64,
    ) -> f64 {
        // Simple impact calculation based on TVL ratio and liquidity
        let source_tvl = source_pool.tvl_usd;
        let target_tvl = target_pool.tvl_usd;
        
        if source_tvl <= 0.0 || target_tvl <= 0.0 {
            return 0.0;
        }
        
        // Impact is proportional to input amount relative to source TVL,
        // and inversely proportional to target TVL
        let input_ratio = (input_amount as f64 / 1_000_000_000.0) / source_tvl;
        let tvl_ratio = source_tvl / target_tvl;
        
        // Cap the impact to reasonable bounds
        (input_ratio * tvl_ratio * 0.1).min(0.5)
    }

    /// Batch execute shadow simulations for multiple opportunities
    pub async fn batch_execute_shadow_simulations(
        &self,
        opportunities: &[Opportunity],
    ) -> Result<Vec<ShadowExecutionResult>, Box<dyn std::error::Error>> {
        let mut results = Vec::new();
        
        for opportunity in opportunities {
            match self.execute_shadow_simulation(opportunity).await {
                Ok(result) => results.push(result),
                Err(e) => {
                    eprintln!("Shadow simulation failed for opportunity {}: {}", opportunity.id, e);
                    // Continue with other opportunities
                }
            }
        }
        
        Ok(results)
    }

    /// Get executor statistics
    pub fn get_stats(&self) -> ShadowExecutorStats {
        ShadowExecutorStats {
            total_simulations: self.total_simulations.load(Ordering::SeqCst),
            profitable_simulations: self.profitable_simulations.load(Ordering::SeqCst),
            high_risk_simulations: self.high_risk_simulations.load(Ordering::SeqCst),
            success_rate: if self.total_simulations.load(Ordering::SeqCst) > 0 {
                self.profitable_simulations.load(Ordering::SeqCst) as f64 / 
                self.total_simulations.load(Ordering::SeqCst) as f64
            } else {
                0.0
            },
        }
    }

    /// Stop the executor
    pub fn stop_executor(&self) {
        self.is_active.store(false, Ordering::SeqCst);
    }

    /// Restart the executor
    pub fn restart_executor(&self) {
        self.is_active.store(true, Ordering::SeqCst);
    }

    /// Check if executor is active
    pub fn is_executor_active(&self) -> bool {
        self.is_active.load(Ordering::SeqCst)
    }

    /// Update configuration parameters
    pub fn update_config(
        &mut self,
        max_simulation_depth: Option<usize>,
        min_profit_threshold_lamports: Option<u64>,
        risk_tolerance: Option<f64>,
    ) {
        if let Some(depth) = max_simulation_depth {
            self.max_simulation_depth = depth;
        }
        if let Some(threshold) = min_profit_threshold_lamports {
            self.min_profit_threshold_lamports = threshold;
        }
        if let Some(tolerance) = risk_tolerance {
            self.risk_tolerance = tolerance;
        }
    }

    /// Validate opportunity before simulation
    pub fn validate_opportunity(&self, opportunity: &Opportunity) -> bool {
        // Check minimum profit threshold
        if opportunity.expected_profit_lamports < self.min_profit_threshold_lamports {
            return false;
        }
        
        // Check if pool exists in matrix
        if self.matrix.get_pool_state(&opportunity.pool_key).is_none() {
            return false;
        }
        
        // Check if opportunity is not stale
        let current_time = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        if current_time - opportunity.timestamp_ms > 1000 { // 1 second stale threshold
            return false;
        }
        
        true
    }

    /// Get recommended execution path for an opportunity
    pub async fn get_recommended_execution_path(
        &self,
        opportunity: &Opportunity,
    ) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let result = self.execute_shadow_simulation(opportunity).await?;
        Ok(result.execution_path)
    }
}

#[derive(Debug)]
pub struct ShadowExecutorStats {
    pub total_simulations: u64,
    pub profitable_simulations: u64,
    pub high_risk_simulations: u64,
    pub success_rate: f64,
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
    async fn test_shadow_executor_creation() {
        let slot_monitor = Arc::new(crate::slot_monitor::SlotMonitor::new());
        let matrix = Arc::new(Matrix::new(slot_monitor).unwrap());
        let (tx, _rx) = mpsc::unbounded_channel();
        let shadow_executor = ShadowExecutor::new(matrix, tx, 3, sol_to_lamports(0.01), 0.3);
        
        assert!(shadow_executor.is_executor_active());
    }

    #[tokio::test]
    async fn test_opportunity_validation() {
        let slot_monitor = Arc::new(crate::slot_monitor::SlotMonitor::new());
        let matrix = Arc::new(Matrix::new(slot_monitor).unwrap());
        let (tx, _rx) = mpsc::unbounded_channel();
        let shadow_executor = ShadowExecutor::new(matrix.clone(), tx, 3, sol_to_lamports(0.01), 0.3);
        
        // Create a valid opportunity
        let valid_opportunity = Opportunity {
            id: "test_opportunity".to_string(),
            pool_key: "test_pool".to_string(),
            dex: DexType::Orca,
            token_a_mint: "So11111111111111111111111111111111111111112".to_string(),
            token_b_mint: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string(),
            token_a_is_input: true,
            input_amount_lamports: sol_to_lamports(1.0),
            expected_output_lamports: sol_to_lamports(1.01),
            expected_profit_lamports: sol_to_lamports(0.01),
            timestamp_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64,
        };
        
        // Add pool state to matrix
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
        matrix.update_pool_state("test_pool".to_string(), pool_state);
        
        // Test validation
        assert!(shadow_executor.validate_opportunity(&valid_opportunity));
        
        // Test invalid opportunity (too low profit)
        let invalid_opportunity = Opportunity {
            expected_profit_lamports: sol_to_lamports(0.001), // Below threshold
            ..valid_opportunity.clone()
        };
        assert!(!shadow_executor.validate_opportunity(&invalid_opportunity));
    }
}