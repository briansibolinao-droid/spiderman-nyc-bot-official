use std::collections::{HashMap, HashSet};
use std::sync::{atomic::{AtomicU64, AtomicUsize, Ordering}, Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};
use solana_sdk::{
    pubkey::Pubkey,
    signature::Keypair,
    system_instruction,
    transaction::Transaction,
};
use anchor_lang::prelude::*;
use spl_token::instruction::{transfer, TokenInstruction};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

// Import types from other modules (assuming these exist)
use crate::sensor::{PoolState, PoolType, DEX};
use crate::matrix::{TokenGraph, FlowState};
use crate::wallet_tracker::WalletTracker;
use crate::slot_monitor::CongestionMonitor;

// Configuration constants from blueprint
const TARGET_NET_PROFIT_PCT: f64 = 0.003;
const ABSOLUTE_MAX_SWAP_LAMPORTS: u64 = 500_000_000;
const BASE_FEE_LAMPORTS: u64 = 5_000;
const MIN_TIP_LAMPORTS: u64 = 10_000;
const K_SMOOTHING: f64 = 1.0;
const DUST_THRESHOLD_LAMPORTS: u64 = 5_000;
const CEX_DEX_PRE_FILTER_PCT: f64 = 0.005;
const CPTA_PRE_FILTER_PCT: f64 = 0.005;
const TRI_PRE_FILTER_PCT: f64 = 0.004;
const NARY_PRE_FILTER_PCT: f64 = 0.006;
const LTPE_TVL_THRESHOLD: u64 = 50_000_000_000; // $50k in lamports assuming 1:1 exchange rate
const SHADOW_TIP_MULTIPLIER: f64 = 1.15;
const GREEN_WINDOW_FRACTION: f64 = 0.8;
const GREEN_WINDOW_OVERHEAD_MS: f64 = 20.0;
const FLOW_IMBALANCE_RATIO: f64 = 3.0;
const INVERSE_CAPITAL_CEILING: u64 = 50_000_000_000; // $50 SOL in lamports
const PENDING_CAPITAL_TIMEOUT_SLOTS: u64 = 10;
const LTPE_SLIPPAGE_LONG_TAIL_PCT: f64 = 0.003; // 0.3%
const NARY_RERANK_INTERVAL_TICKS: usize = 10;
const ATA_PRECREATE_ALLOCATION_SOL: u64 = 2_000_000; // 0.002 SOL in lamports
const TIP_MAX_PROFIT_SHARE: f64 = 0.9;
const MAX_SHADOW_RETRIES: u8 = 1;
const LANDING_RATE_LOW_THRESHOLD: f64 = 0.30;
const LANDING_RATE_HIGH_THRESHOLD: f64 = 0.70;
const SMALL_TRADE_THRESHOLD_LAMPORTS: u64 = 100_000_000; // 0.1 SOL in lamports
const SIMULATION_FRESHNESS_MS: u64 = 50;
const CONGESTION_THRESHOLD_MS: f64 = 500.0;
const CONGESTION_EXIT_MS: f64 = 450.0;

const ALPHA_LONG_TAIL: f64 = 0.05;
const ALPHA_COMPETITIVE: f64 = 0.25;

#[derive(Debug, Clone)]
pub struct ScoredOpportunity {
    pub opportunity_type: OpportunityType,
    pub pool_a: Pubkey,
    pub pool_b: Option<Pubkey>,
    pub token_in: Pubkey,
    pub token_out: Pubkey,
    pub input_amount: u64,
    pub gross_profit: u64,
    pub tip_amount: u64,
    pub net_profit: u64,
    pub confidence: f64,
    pub urgency: f64,
    pub cpt_Boost: f64,
    pub score: f64,
}

#[derive(Debug, Clone)]
pub enum OpportunityType {
    CPTA,
    CrossDEX,
    CEXDEX,
    Triangular,
    NaryCycle,
    SinglePool,
    CPCA,
    FlowArb,
}

#[derive(Debug, Clone)]
pub struct TokenMint(pub [u8; 32]);

impl From<[u8; 32]> for TokenMint {
    fn from(bytes: [u8; 32]) -> Self {
        TokenMint(bytes)
    }
}

impl Into<Pubkey> for TokenMint {
    fn into(self) -> Pubkey {
        Pubkey::new_from_array(self.0)
    }
}

pub struct MathEngine {
    // Shared state
    pub cpta_universe: Arc<RwLock<HashMap<TokenMint, Vec<(DEX, PoolType, Pubkey)>>>>,
    pub congestion_monitor: Arc<CongestionMonitor>,

    // Landing rate tracking
    total_submissions: AtomicU64,
    total_confirmations: AtomicU64,
    alpha_value: std::sync::Mutex<f64>,

    // Tip tracking per pool group
    local_tip_floors: Arc<RwLock<HashMap<String, Vec<u64>>>>, // Key: "DEX-PoolType"

    // Crucible telemetry
    crucible_attempts: AtomicUsize,
    crucible_enabled: AtomicBool,

    // N-ary cycle tracking
    cycle_rankings: Arc<Mutex<Vec<NaryCycle>>>,
    last_rerank_tick: AtomicUsize,
}

use std::sync::atomic::AtomicBool;

impl MathEngine {
    pub fn new(cpta_universe: Arc<RwLock<HashMap<TokenMint, Vec<(DEX, PoolType, Pubkey)>>>>, 
               congestion_monitor: Arc<CongestionMonitor>) -> Self {
        MathEngine {
            cpta_universe,
            congestion_monitor,
            total_submissions: AtomicU64::new(0),
            total_confirmations: AtomicU64::new(0),
            alpha_value: std::sync::Mutex::new(ALPHA_LONG_TAIL),
            local_tip_floors: Arc::new(RwLock::new(HashMap::new())),
            crucible_attempts: AtomicUsize::new(0),
            crucible_enabled: AtomicBool::new(true),
            cycle_rankings: Arc::new(Mutex::new(Vec::new())),
            last_rerank_tick: AtomicUsize::new(0),
        }
    }

    pub fn evaluate_all_modes(
        &self,
        pool: &PoolState,
        token: &TokenMint,
        cex_price: u64,
        token_graph: &TokenGraph,
        flow_state: &FlowState,
        wallet_patterns: &WalletTracker,
        available_lamports: u64,
    ) -> Vec<ScoredOpportunity> {
        let mut opportunities = Vec::new();

        // Check congestion mode
        let is_congestion_mode = self.congestion_monitor.is_congested();
        let is_long_tail = pool.tvl < LTPE_TVL_THRESHOLD;

        // Skip evaluation if in congestion mode and pool is not long-tail
        if is_congestion_mode && !is_long_tail {
            return opportunities;
        }

        // CPTA-First Logic
        if is_long_tail {
            if let Some(cpta_ops) = self.evaluate_cpta(pool, token, available_lamports) {
                for op in cpta_ops {
                    if op.net_profit as f64 >= (op.input_amount as f64 * TARGET_NET_PROFIT_PCT) as u64 {
                        opportunities.push(op);
                    }
                }

                // If we found profitable CPTA opportunities, return them with boost
                if !opportunities.is_empty() {
                    for op in opportunities.iter_mut() {
                        op.cpt_Boost = 1.5;
                        op.score = calculate_score(op);
                    }
                    return opportunities;
                }
            }
        }

        // Evaluate all other modes for both long-tail and top pools (if not in congestion mode)
        if !is_congestion_mode || is_long_tail {
            // Cross-DEX
            if let Some(cross_dex_ops) = self.evaluate_cross_dex(pool, token, cex_price, available_lamports) {
                opportunities.extend(cross_dex_ops);
            }

            // Triangular
            if let Some(tri_ops) = self.evaluate_triangular(token_graph, available_lamports) {
                opportunities.extend(tri_ops);
            }

            // N-ary Cycle
            if let Some(nary_ops) = self.evaluate_nary_cycle(token_graph, available_lamports) {
                opportunities.extend(nary_ops);
            }

            // Single Pool
            if let Some(single_pool_ops) = self.evaluate_single_pool(pool, available_lamports) {
                opportunities.extend(single_pool_ops);
            }

            // Flow Arb
            if let Some(flow_ops) = self.evaluate_flow_arb(flow_state, available_lamports) {
                opportunities.extend(flow_ops);
            }
        }

        // Apply scoring to all opportunities
        for op in opportunities.iter_mut() {
            op.score = calculate_score(op);
        }

        opportunities
    }

    fn evaluate_cpta(&self, pool: &PoolState, token: &TokenMint, available_lamports: u64) -> Option<Vec<ScoredOpportunity>> {
        let cpta_list = {
            let universe = self.cpta_universe.read().unwrap();
            universe.get(token)?.clone()
        };

        let mut opportunities = Vec::new();

        for (dex, pool_type, pool_addr) in cpta_list {
            // Skip same pool
            if pool_addr == pool.pubkey {
                continue;
            }

            // Get the other pool state (this would come from matrix)
            // For now, we'll assume we have access to it
            // let other_pool = get_pool_state(&pool_addr)?;

            // Calculate optimal input amount using binary search
            let input_opt = self.find_optimal_input(pool, true, available_lamports)?;

            // Calculate potential profit
            let gross_profit = self.calculate_gross_profit_cpta(pool, &pool_addr, input_opt)?;

            // Calculate tip
            let tip = self.calculate_tip(input_opt, gross_profit, true, &dex, &pool_type)?;

            let net_profit = gross_profit.saturating_sub(tip).saturating_sub(BASE_FEE_LAMPORTS);

            if net_profit as f64 >= input_opt as f64 * TARGET_NET_PROFIT_PCT {
                let opportunity = ScoredOpportunity {
                    opportunity_type: OpportunityType::CPTA,
                    pool_a: pool.pubkey,
                    pool_b: Some(pool_addr),
                    token_in: pool.token_a_mint,
                    token_out: pool.token_b_mint,
                    input_amount: input_opt,
                    gross_profit,
                    tip_amount: tip,
                    net_profit,
                    confidence: 0.95, // Base confidence for long-tail CPTA
                    urgency: 0.8,
                    cpt_Boost: 1.0, // Will be boosted later if profitable
                    score: 0.0,
                };

                opportunities.push(opportunity);
            }
        }

        if opportunities.is_empty() {
            None
        } else {
            Some(opportunities)
        }
    }

    fn evaluate_cross_dex(&self, pool: &PoolState, token: &TokenMint, cex_price: u64, available_lamports: u64) -> Option<Vec<ScoredOpportunity>> {
        // Check if price difference meets pre-filter threshold
        let pool_price = self.get_pool_price(pool); // Implementation needed
        let price_diff_pct = ((pool_price as f64 - cex_price as f64).abs() / cex_price as f64).abs();

        if price_diff_pct < CEX_DEX_PRE_FILTER_PCT {
            return None;
        }

        let input_opt = self.find_optimal_input(pool, pool.tvl < LTPE_TVL_THRESHOLD, available_lamports)?;

        let gross_profit = self.calculate_gross_profit_cross_dex(pool, cex_price, input_opt)?;
        let tip = self.calculate_tip(input_opt, gross_profit, pool.tvl < LTPE_TVL_THRESHOLD, &pool.dex, &pool.pool_type)?;

        let net_profit = gross_profit.saturating_sub(tip).saturating_sub(BASE_FEE_LAMPORTS);

        if net_profit as f64 >= input_opt as f64 * TARGET_NET_PROFIT_PCT {
            let opportunity = ScoredOpportunity {
                opportunity_type: OpportunityType::CrossDEX,
                pool_a: pool.pubkey,
                pool_b: None,
                token_in: pool.token_a_mint,
                token_out: pool.token_b_mint,
                input_amount: input_opt,
                gross_profit,
                tip_amount: tip,
                net_profit,
                confidence: 0.80,
                urgency: 0.7,
                cpt_Boost: 1.0,
                score: 0.0,
            };

            Some(vec![opportunity])
        } else {
            None
        }
    }

    fn evaluate_triangular(&self, token_graph: &TokenGraph, available_lamports: u64) -> Option<Vec<ScoredOpportunity>> {
        // Implementation for triangular arbitrage
        // Would iterate through possible 3-hop cycles
        None
    }

    fn evaluate_nary_cycle(&self, token_graph: &TokenGraph, available_lamports: u64) -> Option<Vec<ScoredOpportunity>> {
        // Implementation for N-ary cycles (4-5 hops)
        // Would use pre-computed cycles and re-rank periodically
        None
    }

    fn evaluate_single_pool(&self, pool: &PoolState, available_lamports: u64) -> Option<Vec<ScoredOpportunity>> {
        // Implementation for single-pool circular trades
        None
    }

    fn evaluate_flow_arb(&self, flow_state: &FlowState, available_lamports: u64) -> Option<Vec<ScoredOpportunity>> {
        // Implementation for flow imbalance pre-positioning
        None
    }

    fn find_optimal_input(&self, pool: &PoolState, is_long_tail: bool, available_lamports: u64) -> Option<u64> {
        let dynamic_cap = self.max_safe_swap(pool, is_long_tail)?;

        let max_input = dynamic_cap.min(available_lamports).min(ABSOLUTE_MAX_SWAP_LAMPORTS);

        // Dust pre-check
        let estimated_min_tip = MIN_TIP_LAMPORTS;
        let dust_check = (dynamic_cap as f64 * TARGET_NET_PROFIT_PCT) as u64;
        if dust_check < BASE_FEE_LAMPORTS + estimated_min_tip + DUST_THRESHOLD_LAMPORTS {
            return None;
        }

        // Binary search for optimal input
        let mut low = 1_000_000; // 0.001 SOL minimum
        let mut high = max_input;
        let mut best_input = 0;
        let mut best_profit = 0;

        for _ in 0..8 { // Max 8 iterations
            let mid = (low + high) / 2;

            if let Some(profit) = self.estimate_profit_at_input(pool, mid) {
                if profit > best_profit {
                    best_input = mid;
                    best_profit = profit;
                }

                // Adjust search based on whether we're in profitable region
                if self.is_profitable_at_input(pool, mid) {
                    low = mid;
                } else {
                    high = mid - 1;
                }
            } else {
                high = mid - 1;
            }
        }

        if best_input > 0 {
            Some(best_input)
        } else {
            None
        }
    }

    fn max_safe_swap(&self, pool: &PoolState, is_long_tail: bool) -> Option<u64> {
        let sol_depth = pool.sol_reserves?;
        let tvl_based = (sol_depth as f64 * 0.01) as u64;
        let vol_based = (pool.recent_volume_1min as f64 * 0.1) as u64;

        let max_amount = tvl_based.min(vol_based);

        // Apply slippage constraint
        let slippage_pct = if is_long_tail {
            LTPE_SLIPPAGE_LONG_TAIL_PCT
        } else {
            0.001 // 0.1% for top pools
        };

        let slippage_constrained = self.apply_analytical_slippage_constraint(pool, max_amount, slippage_pct);

        Some(slippage_constrained.min(ABSOLUTE_MAX_SWAP_LAMPORTS))
    }

    fn apply_analytical_slippage_constraint(&self, pool: &PoolState, amount: u64, slippage_pct: f64) -> u64 {
        // Analytical CLMM slippage formula implementation
        // This is a simplified version - real implementation would require pool-specific math
        // Based on liquidity and price impact

        // For Orca Whirlpools and similar CLMMs:
        // The exact formula depends on tick math and liquidity distribution
        // This is a placeholder that reduces amount based on slippage constraint

        let slippage_factor = 1.0 - slippage_pct;
        let constrained_amount = (amount as f64 * slippage_factor) as u64;

        constrained_amount
    }

    fn estimate_profit_at_input(&self, pool: &PoolState, input: u64) -> Option<u64> {
        // Placeholder for actual profit calculation based on pool type and swap mechanics
        // This would implement the actual swap simulation for the specific pool

        // Example: simple linear approximation (not accurate for real pools)
        let price_impact = input as f64 / pool.sol_reserves? as f64;
        let output_amount = input as f64 * (1.0 - price_impact * 0.1); // Simplified
        let profit_approx = (output_amount - input as f64) as u64;

        if profit_approx > 0 {
            Some(profit_approx as u64)
        } else {
            Some(0)
        }
    }

    fn is_profitable_at_input(&self, pool: &PoolState, input: u64) -> bool {
        if let Some(profit) = self.estimate_profit_at_input(pool, input) {
            profit as f64 >= input as f64 * TARGET_NET_PROFIT_PCT
        } else {
            false
        }
    }

    fn calculate_tip(&self, input_opt: u64, gross_profit: u64, is_long_tail: bool, dex: &DEX, pool_type: &PoolType) -> Result<u64, Box<dyn std::error::Error>> {
        let alpha = if is_long_tail && matches!(self.get_current_alpha(), alpha_val if alpha_val == ALPHA_LONG_TAIL) {
            ALPHA_LONG_TAIL
        } else {
            ALPHA_COMPETITIVE
        };

        // Determine floor based on trade size
        let t_floor = if input_opt < SMALL_TRADE_THRESHOLD_LAMPORTS {
            self.get_local_tip_floor(dex, pool_type)?
        } else {
            // Network-wide p95 tip adjusted for CU (placeholder)
            MIN_TIP_LAMPORTS
        };

        // Raw tip calculation
        let v_proxy = 1_000_000_000u64; // Placeholder for volume proxy
        let t_tip_raw = (gross_profit as f64 * alpha * v_proxy as f64 / (v_proxy as f64 + K_SMOOTHING)).round() as u64;

        let t_tip = t_tip_raw.max(MIN_TIP_LAMPORTS).max(t_floor);

        // Apply slippage booster (placeholder)
        let t_tip_with_booster = t_tip;

        // Apply EWMA override (placeholder)
        let t_tip_with_ewma = t_tip_with_booster;

        // Apply hard cap
        let max_allowable_tip = ((gross_profit as f64 * TIP_MAX_PROFIT_SHARE) as u64).max(MIN_TIP_LAMPORTS);
        let final_tip = t_tip_with_ewma.min(max_allowable_tip);

        Ok(final_tip)
    }

    fn get_local_tip_floor(&self, dex: &DEX, pool_type: &PoolType) -> Result<u64, Box<dyn std::error::Error>> {
        let key = format!("{:?}-{:?}", dex, pool_type);

        let floors = self.local_tip_floors.read().unwrap();
        if let Some(entries) = floors.get(&key) {
            if entries.len() >= 4 {
                let mut sorted_entries = entries.clone();
                sorted_entries.sort();

                // Return median
                let len = sorted_entries.len();
                if len % 2 == 0 {
                    Ok((sorted_entries[len/2 - 1] + sorted_entries[len/2]) / 2)
                } else {
                    Ok(sorted_entries[len/2])
                }
            } else {
                Ok(MIN_TIP_LAMPORTS)
            }
        } else {
            Ok(MIN_TIP_LAMPORTS)
        }
    }

    fn get_current_alpha(&self) -> f64 {
        *self.alpha_value.lock().unwrap()
    }

    fn update_alpha_by_landing_rate(&self) {
        let total_subs = self.total_submissions.load(Ordering::Relaxed);
        let total_conf = self.total_confirmations.load(Ordering::Relaxed);

        if total_subs == 0 {
            return;
        }

        let landing_rate = total_conf as f64 / total_subs as f64;

        let mut alpha_guard = self.alpha_value.lock().unwrap();
        if landing_rate < LANDING_RATE_LOW_THRESHOLD {
            *alpha_guard = (*alpha_guard + 0.01).min(0.95);
        } else if landing_rate > LANDING_RATE_HIGH_THRESHOLD {
            *alpha_guard = (*alpha_guard - 0.005).max(0.60);
        }
    }

    fn calculate_gross_profit_cpta(&self, pool_a: &PoolState, pool_b: &Pubkey, input_amount: u64) -> Option<u64> {
        // Implementation for CPTA gross profit calculation
        // This would perform the actual swap calculations for both legs
        None
    }

    fn calculate_gross_profit_cross_dex(&self, pool: &PoolState, cex_price: u64, input_amount: u64) -> Option<u64> {
        // Implementation for cross-DEX gross profit calculation
        // Compare pool price vs CEX price
        None
    }

    fn get_pool_price(&self, pool: &PoolState) -> u64 {
        // Placeholder for getting current pool price
        // Would extract from pool state depending on pool type
        1_000_000_000 // Placeholder
    }

    pub fn record_submission(&self) {
        self.total_submissions.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_confirmation(&self) {
        self.total_confirmations.fetch_add(1, Ordering::Relaxed);

        // Update alpha every 100 confirmations
        let total_conf = self.total_confirmations.load(Ordering::Relaxed);
        if total_conf % 100 == 0 {
            self.update_alpha_by_landing_rate();
        }
    }

    pub fn record_tip_floor(&self, dex: DEX, pool_type: PoolType, tip_amount: u64) {
        let key = format!("{:?}-{:?}", dex, pool_type);
        let mut floors = self.local_tip_floors.write().unwrap();

        if !floors.contains_key(&key) {
            floors.insert(key.clone(), Vec::new());
        }

        let entries = floors.get_mut(&key).unwrap();
        entries.push(tip_amount);

        // Keep only last 16 entries
        if entries.len() > 16 {
            entries.drain(0..entries.len()-16);
        }
    }

    pub fn increment_crucible_attempt(&self) -> usize {
        let attempt_num = self.crucible_attempts.fetch_add(1, Ordering::Relaxed) + 1;

        if attempt_num >= 1000 {
            self.crucible_enabled.store(false, Ordering::Relaxed);
        }

        attempt_num
    }

    pub fn is_crucible_enabled(&self) -> bool {
        self.crucible_enabled.load(Ordering::Relaxed)
    }

    pub fn rerank_nary_cycles_if_needed(&self, current_tick: usize) {
        if current_tick - self.last_rerank_tick.load(Ordering::Relaxed) >= NARY_RERANK_INTERVAL_TICKS {
            self.last_rerank_tick.store(current_tick, Ordering::Relaxed);

            // Implementation for re-ranking N-ary cycles
            // This would update the cycle_rankings based on current prices
        }
    }
}

fn calculate_score(op: &ScoredOpportunity) -> f64 {
    (op.net_profit as f64 / op.input_amount as f64) * 
    op.confidence * 
    op.urgency * 
    op.cpt_Boost
}

#[derive(Debug, Clone)]
pub struct NaryCycle {
    pub hops: Vec<Pubkey>,  // Pool addresses in sequence
    pub tokens: Vec<Pubkey>, // Token addresses in sequence
    pub score: f64,
}

// SwapTickSequence implementations for different DEXes
pub mod clmm_utils {
    use super::*;

    pub fn orca_swap_tick_sequence(
        liquidity: u128,
        sqrt_price_x64: u128,
        tick_spacing: u16,
        amount_specified: u64,
        a_to_b: bool,
    ) -> (u128, u128, u64, u64) {
        // Simplified Orca CLMM swap calculation
        // Real implementation would follow Orca's precise tick math

        // Placeholder implementation
        let new_sqrt_price_x64 = if a_to_b {
            sqrt_price_x64.saturating_sub(100_000_000_000_000) // Simplified
        } else {
            sqrt_price_x64.saturating_add(100_000_000_000_000)
        };

        let amount_in = amount_specified;
        let amount_out = amount_specified.saturating_sub(1_000_000); // Simplified
        let fee_amount = amount_specified / 1000; // 0.1% fee

        (new_sqrt_price_x64, liquidity, amount_out, fee_amount)
    }

    pub fn raydium_swap_tick_sequence(
        liquidity: u128,
        sqrt_price_x64: u128,
        tick_spacing: u16,
        amount_specified: u64,
        a_to_b: bool,
    ) -> (u128, u128, u64, u64) {
        // Simplified Raydium CLMM swap calculation
        // Real implementation would follow Raydium's precise tick math

        // Placeholder implementation
        let new_sqrt_price_x64 = if a_to_b {
            sqrt_price_x64.saturating_sub(150_000_000_000_000) // Different adjustment for Raydium
        } else {
            sqrt_price_x64.saturating_add(150_000_000_000_000)
        };

        let amount_in = amount_specified;
        let amount_out = amount_specified.saturating_sub(1_500_000); // Different fee structure
        let fee_amount = amount_specified / 1500; // Different fee

        (new_sqrt_price_x64, liquidity, amount_out, fee_amount)
    }

    pub fn meteora_dlm_swap_calculation(
        liquidity: u128,
        price: u64,
        amount_specified: u64,
        a_to_b: bool,
    ) -> (u64, u64, u64) {
        // Simplified Meteora DLMM swap calculation
        // Real implementation would follow Meteora's specific curve math

        // Placeholder implementation
        let new_price = if a_to_b {
            price.saturating_sub(1_000_000) // Simplified price change
        } else {
            price.saturating_add(1_000_000)
        };

        let amount_out = amount_specified.saturating_sub(2_000_000); // Higher fees for Meteora?
        let fee_amount = amount_specified / 500; // Different fee structure

        (new_price, amount_out, fee_amount)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_math_engine_creation() {
        let cpta_universe = Arc::new(RwLock::new(HashMap::new()));
        let congestion_monitor = Arc::new(CongestionMonitor::new());

        let engine = MathEngine::new(cpta_universe, congestion_monitor);

        assert_eq!(engine.get_current_alpha(), ALPHA_LONG_TAIL);
    }

    #[test]
    fn test_tip_calculation_small_trade() {
        let cpta_universe = Arc::new(RwLock::new(HashMap::new()));
        let congestion_monitor = Arc::new(CongestionMonitor::new());
        let engine = MathEngine::new(cpta_universe, congestion_monitor);

        // Test that small trades use local tip floor
        let result = engine.calculate_tip(
            SMALL_TRADE_THRESHOLD_LAMPORTS - 1, // Just under threshold
            10_000_000, // 0.01 SOL gross profit
            true, // is_long_tail
            &DEX::Orca,
            &PoolType::Whirlpool
        );

        assert!(result.is_ok());
    }

    #[test]
    fn test_tip_calculation_large_trade() {
        let cpta_universe = Arc::new(RwLock::new(HashMap::new()));
        let congestion_monitor = Arc::new(CongestionMonitor::new());
        let engine = MathEngine::new(cpta_universe, congestion_monitor);

        // Test that large trades use network p95
        let result = engine.calculate_tip(
            SMALL_TRADE_THRESHOLD_LAMPORTS + 1, // Just over threshold
            100_000_000, // 0.1 SOL gross profit
            false, // not long_tail
            &DEX::Raydium,
            &PoolType::CLMM
        );

        assert!(result.is_ok());
    }

    #[test]
    fn test_alpha_update_by_landing_rate() {
        let cpta_universe = Arc::new(RwLock::new(HashMap::new()));
        let congestion_monitor = Arc::new(CongestionMonitor::new());
        let engine = MathEngine::new(cpta_universe, congestion_monitor);

        // Simulate low landing rate
        for _ in 0..100 {
            engine.record_submission();
        }

        // Record only a few confirmations to get low landing rate
        for _ in 0..25 {
            engine.record_confirmation();
        }

        // Alpha should have increased due to low landing rate
        assert!(engine.get_current_alpha() > ALPHA_LONG_TAIL);
    }
}
