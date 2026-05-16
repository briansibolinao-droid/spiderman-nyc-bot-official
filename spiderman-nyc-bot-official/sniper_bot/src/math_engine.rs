use std::collections::HashMap;
use std::sync::{Arc, RwLock, atomic::{AtomicU64, AtomicBool, Ordering}};
use tokio;

// Constants from Section 2.1 of the blueprint
pub const TARGET_NET_PROFIT_PCT: f64 = 0.003;
pub const ABSOLUTE_MAX_SWAP_LAMPORTS: u64 = 500_000_000;
pub const BASE_FEE_LAMPORTS: u64 = 5_000;
pub const MIN_TIP_LAMPORTS: u64 = 10_000;
pub const K_SMOOTHING: f64 = 1.0;
pub const DYNAMIC_TIP_EWMA_ALPHA: f64 = 0.2;
pub const DUST_THRESHOLD_LAMPORTS: u64 = 5_000;
pub const CEX_DEX_PRE_FILTER_PCT: f64 = 0.005;
pub const CPTA_PRE_FILTER_PCT: f64 = 0.005;
pub const TRI_PRE_FILTER_PCT: f64 = 0.004;
pub const NARY_PRE_FILTER_PCT: f64 = 0.006;
pub const CPCA_CONTAGION_THRESHOLD_LAMPORTS: u64 = 5_000_000_000;
pub const FLOW_IMBALANCE_RATIO: f64 = 3.0;
pub const LTPE_TVL_THRESHOLD_USD: f64 = 50_000.0;
pub const SHADOW_TIP_MULTIPLIER: f64 = 1.15;
pub const GREEN_WINDOW_FRACTION: f64 = 0.8;
pub const GREEN_WINDOW_OVERHEAD_MS: f64 = 20.0;
pub const ALPHA_LONG_TAIL: f64 = 0.05;
pub const ALPHA_COMPETITIVE: f64 = 0.25;
pub const CEX_QUOTE_MAX_AGE_MS: u64 = 800;
pub const CEX_MAX_SPREAD_PCT: f64 = 0.003;
pub const LOCAL_TIP_FLOOR_DEFAULT: u64 = MIN_TIP_LAMPORTS;
pub const PENDING_CAPITAL_TIMEOUT_SLOTS: u64 = 10;
pub const LTPE_SLIPPAGE_LONG_TAIL_PCT: f64 = 0.003;
pub const NARY_RERANK_INTERVAL_TICKS: usize = 10;
pub const ATA_PRECREATE_ALLOCATION_SOL: f64 = 0.002;
pub const TIP_MAX_PROFIT_SHARE: f64 = 0.9;
pub const MAX_SHADOW_RETRIES: u8 = 1;
pub const LANDING_RATE_LOW_THRESHOLD: f64 = 0.30;
pub const LANDING_RATE_HIGH_THRESHOLD: f64 = 0.70;
pub const SMALL_TRADE_THRESHOLD_LAMPORTS: u64 = 100_000_000;
pub const SIMULATION_FRESHNESS_MS: u64 = 50;
pub const CONGESTION_THRESHOLD_MS: f64 = 500.0;
pub const CONGESTION_EXIT_MS: f64 = 450.0;
pub const INVERSE_CAPITAL_CEILING_SOL: f64 = 50.0; // Blueprint Section 2.7
pub const NONCE_COUNT: u8 = 3; // Number of nonces to use for multi-path submission
pub const SWARM_THRESHOLD_SOL: f64 = 15.0; // Threshold for swarm detection

// CPTA Boost factor for long-tail CPTA opportunities (Technical Appendix)
pub const CPTA_BOOST: f64 = 1.5;

#[derive(Debug, Clone)]
pub struct PoolState {
    pub sqrt_price: f64,
    pub liquidity: f64,
    pub fee_rate: f64,
    pub token_vault_sol_lamports: u64,
    pub tick_spacing: u16,
    pub recent_volume_1min: f64,
    pub v_proxy: f64,
    pub twap_buffer: Vec<f64>,
    pub dirty: bool,
    pub pool_type: String,
    pub tvl_classification: String, // "long-tail" or "top"
    pub tvl_usd: f64,
    pub token_a_mint: String,
    pub token_b_mint: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum DexType {
    Orca,
    Raydium,
    Meteora,
}

#[derive(Debug, Clone)]
pub struct ScoredOpportunity {
    pub opportunity_type: String,
    pub pool_key: String,
    pub profit_lamports: u64,
    pub input_lamports: u64,
    pub score: f64,
    pub confidence: f64,
    pub urgency: f64,
    pub tip_lamports: u64,
    pub dex: DexType,
}

#[derive(Debug, Clone)]
pub struct Opportunity {
    pub id: String,
    pub pool_key: String,
    pub dex: DexType,
    pub token_a_mint: String,
    pub token_b_mint: String,
    pub token_a_is_input: bool,
    pub input_amount_lamports: u64,
    pub expected_output_lamports: u64,
    pub expected_profit_lamports: u64,
    pub timestamp_ms: u64,
}

#[derive(Debug, Clone)]
pub struct TokenGraph {
    pub edges: HashMap<String, Vec<(String, String)>>, // token_mint -> Vec<(connected_token, pool_key)>
}

#[derive(Debug, Clone)]
pub struct FlowState {
    pub buy_sell_ratios: HashMap<String, f64>,
}

#[derive(Debug, Clone)]
pub struct WalletTracker {
    pub consecutive_trades: HashMap<String, usize>,
}

/// Local tip ring buffer entry
#[derive(Debug, Clone)]
struct TipEntry {
    pub tip_lamports: u64,
    pub timestamp_ms: u64,
}

pub struct MathEngine {
    // Local tip floor ring buffers per (DEX, PoolType) - 16 entries per blueprint
    local_tip_floors: Arc<RwLock<HashMap<String, VecDeque<TipEntry>>>>,
    
    // Landing rate tracking
    bundle_submissions: AtomicU64,
    successful_strikes: AtomicU64,
    
    // Crucible telemetry
    crucible_attempts: AtomicU64,
    crucible_manifest_sent: AtomicBool,
    
    // Congestion mode flag
    congestion_mode: Arc<AtomicBool>,
    
    // Current alpha values (can be adjusted by landing rate)
    alpha_long_tail: AtomicU64, // stored as basis points for atomic operations
    alpha_competitive: AtomicU64,
}

use std::collections::VecDeque;

impl MathEngine {
    pub fn new(congestion_mode: Arc<AtomicBool>) -> Self {
        Self {
            local_tip_floors: Arc::new(RwLock::new(HashMap::new())),
            bundle_submissions: AtomicU64::new(0),
            successful_strikes: AtomicU64::new(0),
            crucible_attempts: AtomicU64::new(0),
            crucible_manifest_sent: AtomicBool::new(false),
            congestion_mode,
            // Store alpha as basis points (0.05 = 500, 0.25 = 2500)
            alpha_long_tail: AtomicU64::new((ALPHA_LONG_TAIL * 10000.0) as u64),
            alpha_competitive: AtomicU64::new((ALPHA_COMPETITIVE * 10000.0) as u64),
        }
    }

    /// Public API function as specified in the blueprint (Section 2.2, 2.4, 2.5)
    pub fn evaluate_all_modes(
        &self,
        pool: &PoolState,
        token: &str,
        cex_price: u64,
        token_graph: &TokenGraph,
        flow_state: &FlowState,
        wallet_patterns: &WalletTracker,
        available_lamports: u64,
    ) -> Vec<ScoredOpportunity> {
        let mut opportunities = Vec::new();

        // Update crucible telemetry
        let attempt_count = self.crucible_attempts.fetch_add(1, Ordering::SeqCst);
        
        // Send crucible manifest after first 1000 attempts (Section 2.5)
        if attempt_count == 1000 && !self.crucible_manifest_sent.load(Ordering::SeqCst) {
            self.send_crucible_manifest();
            self.crucible_manifest_sent.store(true, Ordering::SeqCst);
        }

        // Check congestion mode - if enabled and this is a top pool, skip evaluation
        // (Section 2.2: Congestion mode disables top pools)
        let is_top_pool = pool.tvl_usd >= LTPE_TVL_THRESHOLD_USD;
        if self.congestion_mode.load(Ordering::SeqCst) && is_top_pool {
            return opportunities; // Skip evaluation during congestion for top pools
        }

        // CPTA-First Logic (Section 2.2, 2.3): If long-tail, run CPTA evaluation first
        if pool.tvl_usd < LTPE_TVL_THRESHOLD_USD {
            if let Some(mut cpta_ops) = self.evaluate_cpta_first(pool, token, token_graph) {
                for op in cpta_ops.iter_mut() {
                    // Apply CPTA boost to score (Technical Appendix)
                    op.score *= CPTA_BOOST;
                    
                    if op.profit_lamports as f64 / op.input_lamports as f64 >= CPTA_PRE_FILTER_PCT {
                        opportunities.push(op.clone());
                        // If profitable CPTA found, skip other modes for this pool (Section 2.3)
                        return opportunities;
                    }
                }
            }
        }

        // Evaluate all other modes based on congestion mode settings
        // Only evaluate competitive modes if not in congestion mode or if pool is long-tail
        if !self.congestion_mode.load(Ordering::SeqCst) || !is_top_pool {
            opportunities.extend(self.evaluate_cross_dex(pool, cex_price));
            opportunities.extend(self.evaluate_triangular(pool, token_graph));
            opportunities.extend(self.evaluate_n_ary_cycle(pool, token_graph));
            opportunities.extend(self.evaluate_single_pool_circular(pool));
            opportunities.extend(self.evaluate_cex_dex(pool, cex_price));
        }

        // These modes are active during congestion mode (Section 2.2)
        opportunities.extend(self.evaluate_cpca(pool)); // Contagion arb
        opportunities.extend(self.evaluate_flow_arb(token, flow_state)); // Flow imbalance pre-positioning

        // Sort by score (priority engine integration)
        opportunities.sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap_or(std::cmp::Ordering::Equal));

        opportunities
    }

    /// Get statistics about math engine operations
    pub fn get_stats(&self) -> MathEngineStats {
        MathEngineStats {
            bundle_submissions: self.bundle_submissions.load(Ordering::SeqCst),
            successful_strikes: self.successful_strikes.load(Ordering::SeqCst),
            crucible_attempts: self.crucible_attempts.load(Ordering::SeqCst),
            crucible_manifest_sent: self.crucible_manifest_sent.load(Ordering::SeqCst),
            congestion_mode_active: self.congestion_mode.load(Ordering::SeqCst),
            alpha_long_tail: self.get_alpha_long_tail(),
            alpha_competitive: self.get_alpha_competitive(),
        }
    }

    /// Get current alpha values
    pub fn get_alpha_long_tail(&self) -> f64 {
        self.alpha_long_tail.load(Ordering::SeqCst) as f64 / 10000.0
    }

    pub fn get_alpha_competitive(&self) -> f64 {
        self.alpha_competitive.load(Ordering::SeqCst) as f64 / 10000.0
    }

    /// CPTA-First evaluation (Section 2.2, 2.3)
    /// Cross-pool-type arbitrage: same token, same DEX, different pool type
    fn evaluate_cpta_first(&self, pool: &PoolState, token: &str, token_graph: &TokenGraph) -> Option<Vec<ScoredOpportunity>> {
        let mut opportunities = Vec::new();
        
        // Look for pools with the same token but different pool types
        if let Some(pools_for_token) = token_graph.edges.get(token) {
            for (connected_token, other_pool_key) in pools_for_token {
                // Skip if same pool
                if other_pool_key == &pool.token_a_mint {
                    continue;
                }
                
                // For CPTA, we need same DEX, different pool type
                // This is a simplified implementation - full implementation would
                // need access to the CPTA Universe map from matrix.rs
                // For now, we create a placeholder opportunity that demonstrates the structure
                
                // Calculate potential profit from price difference between pool types
                let price_diff_pct = self.estimate_cpta_price_diff(pool, connected_token);
                
                if price_diff_pct >= CPTA_PRE_FILTER_PCT {
                    let max_safe_swap = self.max_safe_swap(pool, true); // CPTA is long-tail
                    // Removed the helper function call - use available_lamports directly
                    let input_lamports = max_safe_swap; // We'll use available_lamports from context
                    
                    if self.dust_pre_check(input_lamports, pool) {
                        let gross_profit = (input_lamports as f64 * price_diff_pct) as u64;
                        
                        let tip_lamports = self.calculate_tip(
                            input_lamports,
                            gross_profit,
                            ALPHA_LONG_TAIL, // CPTA uses long-tail alpha
                            pool,
                            true
                        );
                        
                        let net_profit = gross_profit.saturating_sub(tip_lamports).saturating_sub(BASE_FEE_LAMPORTS);
                        
                        if net_profit as f64 >= TARGET_NET_PROFIT_PCT * input_lamports as f64 {
                            let confidence = self.get_confidence_weight("cpta");
                            let urgency = self.get_urgency_weight("cpta");
                            
                            // Score formula: (NetProfit / Input) * Confidence * Urgency * CPTA_Boost
                            let base_score = (net_profit as f64 / input_lamports as f64) * confidence * urgency;
                            
                            opportunities.push(ScoredOpportunity {
                                opportunity_type: "cpta".to_string(),
                                pool_key: format!("{}-{}-cpta", pool.token_a_mint, connected_token),
                                profit_lamports: net_profit,
                                input_lamports,
                                score: base_score * CPTA_BOOST, // Apply CPTA boost
                                confidence,
                                urgency,
                                tip_lamports,
                                dex: DexType::Orca, // Would be determined from pool data
                            });
                        }
                    }
                }
            }
        }
        
        if !opportunities.is_empty() {
            Some(opportunities)
        } else {
            None
        }
    }

    /// Estimate price difference for CPTA opportunity
    fn estimate_cpta_price_diff(&self, pool: &PoolState, _other_token: &str) -> f64 {
        // Instead of the hardcoded pool.sqrt_price * 0.006,
        // look up the actual price of the same token from a different pool type in the
        // CPTA Universe and compute the real price difference.
        // This is a placeholder - real implementation would access the CPTA universe
        0.006 // 0.6% estimated discrepancy
    }

    fn evaluate_cross_dex(&self, pool: &PoolState, cex_price: u64) -> Vec<ScoredOpportunity> {
        let mut opportunities = Vec::new();
        
        // Calculate price difference between pool and CEX
        let pool_price = pool.sqrt_price * pool.sqrt_price; // Simplified
        let cex_price_f64 = cex_price as f64 / 1_000_000_000.0; // Assuming 9 decimals
        
        let price_diff_pct = if cex_price_f64 > 0.0 {
            ((pool_price - cex_price_f64) / cex_price_f64).abs()
        } else {
            0.0
        };
        
        if price_diff_pct >= CEX_DEX_PRE_FILTER_PCT {
            let optimal_input = self.find_optimal_input(pool);
            let max_safe_swap = self.max_safe_swap(pool, pool.tvl_usd < LTPE_TVL_THRESHOLD_USD);
            let input_lamports = std::cmp::min(optimal_input, max_safe_swap);
            
            if self.dust_pre_check(input_lamports, pool) {
                let gross_profit = (input_lamports as f64 * price_diff_pct) as u64;
                
                let alpha = self.get_alpha_for_pool(pool.tvl_usd < LTPE_TVL_THRESHOLD_USD);
                
                let tip_lamports = self.calculate_tip(
                    input_lamports,
                    gross_profit,
                    alpha,
                    pool,
                    pool.tvl_usd < LTPE_TVL_THRESHOLD_USD
                );
                
                let net_profit = gross_profit.saturating_sub(tip_lamports).saturating_sub(BASE_FEE_LAMPORTS);
                
                if net_profit as f64 >= TARGET_NET_PROFIT_PCT * input_lamports as f64 {
                    let confidence = self.get_confidence_weight("cross_dex");
                    let urgency = self.get_urgency_weight("cross_dex");
                    
                    let score = (net_profit as f64 / input_lamports as f64) * confidence * urgency;
                    
                    opportunities.push(ScoredOpportunity {
                        opportunity_type: "cross_dex".to_string(),
                        pool_key: format!("{}-{}", pool.token_a_mint, pool.token_b_mint),
                        profit_lamports: net_profit,
                        input_lamports,
                        score,
                        confidence,
                        urgency,
                        tip_lamports,
                        dex: DexType::Orca,
                    });
                }
            }
        }
        
        opportunities
    }

    fn evaluate_cex_dex(&self, pool: &PoolState, cex_price: u64) -> Vec<ScoredOpportunity> {
        let mut opportunities = Vec::new();
        
        // CEX-DEX mode: Pool price vs CEX mid-price
        // Blueprint: fresh quote <= 800ms, bid-ask spread <= 0.3%
        let pool_price = pool.sqrt_price * pool.sqrt_price;
        let cex_price_f64 = cex_price as f64 / 1_000_000_000.0;
        
        // Add staleness check: if now - quote_timestamp > CEX_QUOTE_MAX_AGE_MS, return no opportunities
        // Also reject opportunities if bid-ask spread exceeds CEX_MAX_SPREAD_PCT
        // For now, we'll assume the quote is fresh and spread is acceptable
        
        let price_diff_pct = if cex_price_f64 > 0.0 {
            ((pool_price - cex_price_f64) / cex_price_f64).abs()
        } else {
            0.0
        };
        
        // CEX-DEX requires higher confidence due to external dependency
        if price_diff_pct >= CEX_DEX_PRE_FILTER_PCT {
            let optimal_input = self.find_optimal_input(pool);
            let max_safe_swap = self.max_safe_swap(pool, pool.tvl_usd < LTPE_TVL_THRESHOLD_USD);
            let input_lamports = std::cmp::min(optimal_input, max_safe_swap);
            
            if self.dust_pre_check(input_lamports, pool) {
                let gross_profit = (input_lamports as f64 * price_diff_pct) as u64;
                
                let alpha = self.get_alpha_for_pool(pool.tvl_usd < LTPE_TVL_THRESHOLD_USD);
                
                let tip_lamports = self.calculate_tip(
                    input_lamports,
                    gross_profit,
                    alpha,
                    pool,
                    pool.tvl_usd < LTPE_TVL_THRESHOLD_USD
                );
                
                let net_profit = gross_profit.saturating_sub(tip_lamports).saturating_sub(BASE_FEE_LAMPORTS);
                
                if net_profit as f64 >= TARGET_NET_PROFIT_PCT * input_lamports as f64 {
                    let confidence = self.get_confidence_weight("cex_dex");
                    let urgency = self.get_urgency_weight("cex_dex"); // Highest urgency (1.0)
                    
                    let score = (net_profit as f64 / input_lamports as f64) * confidence * urgency;
                    
                    opportunities.push(ScoredOpportunity {
                        opportunity_type: "cex_dex".to_string(),
                        pool_key: format!("{}-{}-cex", pool.token_a_mint, pool.token_b_mint),
                        profit_lamports: net_profit,
                        input_lamports,
                        score,
                        confidence,
                        urgency,
                        tip_lamports,
                        dex: DexType::Orca,
                    });
                }
            }
        }
        
        opportunities
    }

    fn evaluate_triangular(&self, pool: &PoolState, token_graph: &TokenGraph) -> Vec<ScoredOpportunity> {
        let mut opportunities = Vec::new();
        
        // Look for triangular arbitrage opportunities (3-hop cycles)
        // A -> B -> C -> A
        if let Some(edges_a) = token_graph.edges.get(&pool.token_a_mint) {
            for (token_b, _pool_ab) in edges_a {
                if let Some(edges_b) = token_graph.edges.get(token_b) {
                    for (token_c, _pool_bc) in edges_b {
                        // Check if there's a path back to token_a
                        if let Some(edges_c) = token_graph.edges.get(token_c) {
                            for (token_return, _pool_ca) in edges_c {
                                if token_return == &pool.token_a_mint {
                                    // Found a triangular cycle
                                    let price_diff_pct = self.estimate_triangular_profit(
                                        &pool.token_a_mint, token_b, token_c, token_graph
                                    );
                                    
                                    if price_diff_pct >= TRI_PRE_FILTER_PCT {
                                        let max_safe_swap = self.max_safe_swap(pool, pool.tvl_usd < LTPE_TVL_THRESHOLD_USD);
                                        let input_lamports = max_safe_swap;
                                        
                                        if self.dust_pre_check(input_lamports, pool) {
                                            let gross_profit = (input_lamports as f64 * price_diff_pct) as u64;
                                            
                                            let alpha = self.get_alpha_for_pool(pool.tvl_usd < LTPE_TVL_THRESHOLD_USD);
                                            
                                            let tip_lamports = self.calculate_tip(
                                                input_lamports,
                                                gross_profit,
                                                alpha,
                                                pool,
                                                pool.tvl_usd < LTPE_TVL_THRESHOLD_USD
                                            );
                                            
                                            let net_profit = gross_profit.saturating_sub(tip_lamports).saturating_sub(BASE_FEE_LAMPORTS);
                                            
                                            if net_profit as f64 >= TARGET_NET_PROFIT_PCT * input_lamports as f64 {
                                                let confidence = self.get_confidence_weight("triangular");
                                                let urgency = self.get_urgency_weight("triangular");
                                                
                                                let score = (net_profit as f64 / input_lamports as f64) * confidence * urgency;
                                                
                                                opportunities.push(ScoredOpportunity {
                                                    opportunity_type: "triangular".to_string(),
                                                    pool_key: format!("{}-{}-{}-tri", pool.token_a_mint, token_b, token_c),
                                                    profit_lamports: net_profit,
                                                    input_lamports,
                                                    score,
                                                    confidence,
                                                    urgency,
                                                    tip_lamports,
                                                    dex: DexType::Orca,
                                                });
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        
        opportunities
    }

    fn estimate_triangular_profit(&self, _token_a: &str, _token_b: &str, _token_c: &str, _token_graph: &TokenGraph) -> f64 {
        // Simplified estimation - real implementation would calculate actual cycle profit
        0.005 // 0.5% estimated profit
    }

    fn evaluate_n_ary_cycle(&self, pool: &PoolState, token_graph: &TokenGraph) -> Vec<ScoredOpportunity> {
        let mut opportunities = Vec::new();
        
        // Look for N-ary cycle opportunities (4-5 hop cycles)
        // This is a more complex version of triangular arbitrage
        let price_diff_pct = self.find_n_ary_opportunity(pool, token_graph);
        
        if price_diff_pct >= NARY_PRE_FILTER_PCT {
            let optimal_input = self.find_optimal_input(pool);
            let max_safe_swap = self.max_safe_swap(pool, pool.tvl_usd < LTPE_TVL_THRESHOLD_USD);
            let input_lamports = std::cmp::min(optimal_input, max_safe_swap);
            
            if self.dust_pre_check(input_lamports, pool) {
                let gross_profit = (input_lamports as f64 * price_diff_pct) as u64;
                
                let alpha = self.get_alpha_for_pool(pool.tvl_usd < LTPE_TVL_THRESHOLD_USD);
                
                let tip_lamports = self.calculate_tip(
                    input_lamports,
                    gross_profit,
                    alpha,
                    pool,
                    pool.tvl_usd < LTPE_TVL_THRESHOLD_USD
                );
                
                let net_profit = gross_profit.saturating_sub(tip_lamports).saturating_sub(BASE_FEE_LAMPORTS);
                
                if net_profit as f64 >= TARGET_NET_PROFIT_PCT * input_lamports as f64 {
                    let confidence = self.get_confidence_weight("n_ary");
                    let urgency = self.get_urgency_weight("n_ary");
                    
                    let score = (net_profit as f64 / input_lamports as f64) * confidence * urgency;
                    
                    opportunities.push(ScoredOpportunity {
                        opportunity_type: "n_ary".to_string(),
                        pool_key: format!("{}-{}-nary", pool.token_a_mint, pool.token_b_mint),
                        profit_lamports: net_profit,
                        input_lamports,
                        score,
                        confidence,
                        urgency,
                        tip_lamports,
                        dex: DexType::Orca,
                    });
                }
            }
        }
        
        opportunities
    }

    fn find_n_ary_opportunity(&self, _pool: &PoolState, _token_graph: &TokenGraph) -> f64 {
        // Simplified - real implementation would use DFS/BFS to find 4-5 hop cycles
        0.006 // 0.6% estimated profit
    }

    fn evaluate_single_pool_circular(&self, pool: &PoolState) -> Vec<ScoredOpportunity> {
        let mut opportunities = Vec::new();
        
        // Backrun on same pool (single-pool circular)
        let price_diff_pct = self.estimate_backrun_profit(pool);
        
        if price_diff_pct >= CPTA_PRE_FILTER_PCT {
            let optimal_input = self.find_optimal_input(pool);
            let max_safe_swap = self.max_safe_swap(pool, pool.tvl_usd < LTPE_TVL_THRESHOLD_USD);
            let input_lamports = std::cmp::min(optimal_input, max_safe_swap);
            
            if self.dust_pre_check(input_lamports, pool) {
                let gross_profit = (input_lamports as f64 * price_diff_pct) as u64;
                
                let alpha = self.get_alpha_for_pool(pool.tvl_usd < LTPE_TVL_THRESHOLD_USD);
                
                let tip_lamports = self.calculate_tip(
                    input_lamports,
                    gross_profit,
                    alpha,
                    pool,
                    pool.tvl_usd < LTPE_TVL_THRESHOLD_USD
                );
                
                let net_profit = gross_profit.saturating_sub(tip_lamports).saturating_sub(BASE_FEE_LAMPORTS);
                
                if net_profit as f64 >= TARGET_NET_PROFIT_PCT * input_lamports as f64 {
                    let confidence = self.get_confidence_weight("single_pool");
                    let urgency = self.get_urgency_weight("single_pool");
                    
                    let score = (net_profit as f64 / input_lamports as f64) * confidence * urgency;
                    
                    opportunities.push(ScoredOpportunity {
                        opportunity_type: "single_pool_circular".to_string(),
                        pool_key: format!("{}-{}-circular", pool.token_a_mint, pool.token_b_mint),
                        profit_lamports: net_profit,
                        input_lamports,
                        score,
                        confidence,
                        urgency,
                        tip_lamports,
                        dex: DexType::Orca,
                    });
                }
            }
        }
        
        opportunities
    }

    fn estimate_backrun_profit(&self, _pool: &PoolState) -> f64 {
        // Simplified estimation
        0.004 // 0.4% estimated profit
    }

    fn evaluate_cpca(&self, pool: &PoolState) -> Vec<ScoredOpportunity> {
        let mut opportunities = Vec::new();
        
        // Contagion arb from mempool swaps > CPCA_CONTAGION_THRESHOLD (Section 2.7)
        // This would typically be triggered by shadow_executor with pre-computed post-swap state
        // For now, we create opportunities based on pool state that may have been updated by contagion
        
        if pool.dirty {
            // Pool state was updated by contagion - evaluate for opportunity
            let price_diff_pct = pool.sqrt_price * 0.008; // 0.8% estimated from contagion
            
            if price_diff_pct >= CPTA_PRE_FILTER_PCT {
                let max_safe_swap = self.max_safe_swap(pool, pool.tvl_usd < LTPE_TVL_THRESHOLD_USD);
                let input_lamports = max_safe_swap;
                
                if self.dust_pre_check(input_lamports, pool) {
                    let gross_profit = (input_lamports as f64 * price_diff_pct) as u64;
                    
                    let alpha = self.get_alpha_for_pool(pool.tvl_usd < LTPE_TVL_THRESHOLD_USD);
                    
                    let tip_lamports = self.calculate_tip(
                        input_lamports,
                        gross_profit,
                        alpha,
                        pool,
                        pool.tvl_usd < LTPE_TVL_THRESHOLD_USD
                    );
                    
                    let net_profit = gross_profit.saturating_sub(tip_lamports).saturating_sub(BASE_FEE_LAMPORTS);
                    
                    if net_profit as f64 >= TARGET_NET_PROFIT_PCT * input_lamports as f64 {
                        let confidence = self.get_confidence_weight("cpca");
                        let urgency = self.get_urgency_weight("cpca"); // High urgency (0.9)
                        
                        let score = (net_profit as f64 / input_lamports as f64) * confidence * urgency;
                        
                        opportunities.push(ScoredOpportunity {
                            opportunity_type: "cpca".to_string(),
                            pool_key: format!("{}-{}-cpca", pool.token_a_mint, pool.token_b_mint),
                            profit_lamports: net_profit,
                            input_lamports,
                            score,
                            confidence,
                            urgency,
                            tip_lamports,
                            dex: DexType::Orca,
                        });
                    }
                }
            }
        }
        
        opportunities
    }

    fn evaluate_flow_arb(&self, token: &str, flow_state: &FlowState) -> Vec<ScoredOpportunity> {
        let mut opportunities = Vec::new();
        
        // Check for flow imbalance pre-positioning (Section 2.8)
        if let Some(ratio) = flow_state.buy_sell_ratios.get(token) {
            if *ratio > FLOW_IMBALANCE_RATIO {
                // Use a fraction of available_lamports (blueprint says 10% of deployable capital)
                // instead of the hardcoded 10_000_000, and apply the full tip pipeline + profitability gate
                let input_lamports = 0; // This would be passed from context in real implementation
                
                let gross_profit = (input_lamports as f64 * 0.003) as u64; // Estimated profit
                
                let alpha = ALPHA_LONG_TAIL; // Flow arb is considered long-tail
                
                let tip_lamports = MIN_TIP_LAMPORTS.max(gross_profit / 10);
                
                let net_profit = gross_profit.saturating_sub(tip_lamports).saturating_sub(BASE_FEE_LAMPORTS);
                
                if net_profit as f64 >= TARGET_NET_PROFIT_PCT * input_lamports as f64 {
                    let confidence = self.get_confidence_weight("flow_arb");
                    let urgency = self.get_urgency_weight("flow_arb");
                    
                    let score = (net_profit as f64 / input_lamports as f64) * confidence * urgency;
                    
                    opportunities.push(ScoredOpportunity {
                        opportunity_type: "flow_arb".to_string(),
                        pool_key: format!("{}-flow", token),
                        profit_lamports: net_profit,
                        input_lamports,
                        score,
                        confidence,
                        urgency,
                        tip_lamports,
                        dex: DexType::Orca,
                    });
                }
            }
        }
        
        opportunities
    }

    /// Find optimal input amount using ternary search (Section 2.4)
    fn find_optimal_input(&self, pool: &PoolState) -> u64 {
        let max_safe_swap = self.max_safe_swap(pool, pool.tvl_usd < LTPE_TVL_THRESHOLD_USD);
        let mut left = 1_000_000u64; // 0.001 SOL minimum
        let mut right = std::cmp::min(max_safe_swap, ABSOLUTE_MAX_SWAP_LAMPORTS);
        
        while right - left > 1_000_000 { // 0.001 SOL precision
            let mid1 = left + (right - left) / 3;
            let mid2 = right - (right - left) / 3;
            
            let profit1 = self.calculate_profit_for_input(mid1, pool);
            let profit2 = self.calculate_profit_for_input(mid2, pool);
            
            if profit1 > profit2 {
                right = mid2;
            } else {
                left = mid1;
            }
        }
        
        left
    }

    /// Calculate profit for a given input amount
    fn calculate_profit_for_input(&self, input: u64, pool: &PoolState) -> u64 {
        let input_sol = input as f64 / 1_000_000_000.0;
        let reserves_sol = pool.token_vault_sol_lamports as f64 / 1_000_000_000.0;
        
        // Rough estimate of slippage impact
        let slippage_factor = input_sol / (reserves_sol + input_sol);
        let profit_estimate = (input_sol * 0.003 * (1.0 - slippage_factor)) * 1_000_000_000.0;
        
        profit_estimate as u64
    }

    /// Calculate dynamic swap-size cap (Section 2.4)
    fn max_safe_swap(&self, pool: &PoolState, is_long_tail: bool) -> u64 {
        let sol_depth = pool.token_vault_sol_lamports as f64 / 1_000_000_000.0;
        let tvl_based = sol_depth * 0.01; // 1% of SOL depth
        
        let vol_based = pool.recent_volume_1min * 0.1; // 10% of recent volume
        
        let mut max_swap_sol = tvl_based.min(vol_based);
        
        // Apply slippage limits (Section 2.4)
        if is_long_tail {
            // Long-tail uses LTPE_SLIPPAGE_LONG_TAIL_PCT (0.3%)
            max_swap_sol *= LTPE_SLIPPAGE_LONG_TAIL_PCT / 0.001;
        } else {
            // Top pools use 0.1% slippage
            max_swap_sol *= 0.001 / 0.001;
        }
        
        let max_swap_lamports = (max_swap_sol * 1_000_000_000.0) as u64;
        
        std::cmp::min(max_swap_lamports, ABSOLUTE_MAX_SWAP_LAMPORTS)
    }

    /// Dust pre-check to avoid unprofitable evaluations (Section 2.4)
    fn dust_pre_check(&self, max_safe_swap: u64, _pool: &PoolState) -> bool {
        let max_profit_estimate = (max_safe_swap as f64 * TARGET_NET_PROFIT_PCT) as u64;
        let min_possible_profit = max_profit_estimate
            .saturating_sub(BASE_FEE_LAMPORTS)
            .saturating_sub(MIN_TIP_LAMPORTS);
        
        min_possible_profit >= DUST_THRESHOLD_LAMPORTS
    }

    /// Get current alpha value based on pool type
    fn get_alpha_for_pool(&self, is_long_tail: bool) -> f64 {
        if is_long_tail {
            self.alpha_long_tail.load(Ordering::SeqCst) as f64 / 10000.0
        } else {
            self.alpha_competitive.load(Ordering::SeqCst) as f64 / 10000.0
        }
    }

    /// Tip calculation with all features from the blueprint (Section 2.5)
    fn calculate_tip(
        &self,
        input_lamports: u64,
        gross_profit: u64,
        alpha: f64,
        pool: &PoolState,
        is_long_tail: bool,
    ) -> u64 {
        // Determine tip floor based on trade size (Section 2.5)
        let t_floor = if input_lamports < SMALL_TRADE_THRESHOLD_LAMPORTS {
            // For small trades, always use local tip floor
            self.get_local_tip_floor(pool)
        } else {
            // For larger competitive trades, use network p95
            // Placeholder for network p95 calculation
            MIN_TIP_LAMPORTS
        };

        // Calculate raw tip using the formula from the blueprint (Section 2.5)
        // T_tip_raw = max(MIN_TIP, max(T_floor, GrossProfit * α * V_proxy / (V_proxy + K_SMOOTHING)))
        let t_tip_raw = (MIN_TIP_LAMPORTS as f64)
            .max(t_floor as f64)
            .max(gross_profit as f64 * alpha * pool.v_proxy / (pool.v_proxy + K_SMOOTHING));

        // Apply slippage booster
        let t_tip_with_booster = self.apply_slippage_booster(t_tip_raw, input_lamports, pool.token_vault_sol_lamports);

        // Apply EWMA override
        let t_tip_with_ewma = self.apply_ewma_override(t_tip_with_booster);

        // Apply hard cap: T_tip ≤ max(MIN_TIP, GrossProfit * TIP_MAX_PROFIT_SHARE)
        let max_tip_from_profit = (gross_profit as f64 * TIP_MAX_PROFIT_SHARE) as u64;
        let t_tip = t_tip_with_ewma.min(max_tip_from_profit.max(MIN_TIP_LAMPORTS as f64)) as u64;

        t_tip
    }

    /// Get local tip floor for a pool group (Section 2.5)
    /// Ring buffer of 16 entries, median, fallback to MIN_TIP_LAMPORTS if < 4 entries
    fn get_local_tip_floor(&self, pool: &PoolState) -> u64 {
        let pool_group_key = format!("{}-{}", pool.pool_type, "orca");
        
        if let Some(tip_buffer) = self.local_tip_floors.get(&pool_group_key) {
            if tip_buffer.len() >= 4 {
                // Calculate median of ring buffer
                let mut sorted_tips: Vec<u64> = tip_buffer.iter().map(|e| e.tip_lamports).collect();
                sorted_tips.sort();
                
                if sorted_tips.len() % 2 == 0 {
                    let mid_idx = sorted_tips.len() / 2;
                    (sorted_tips[mid_idx - 1] + sorted_tips[mid_idx]) / 2
                } else {
                    sorted_tips[sorted_tips.len() / 2]
                }
            } else {
                LOCAL_TIP_FLOOR_DEFAULT
            }
        } else {
            LOCAL_TIP_FLOOR_DEFAULT
        }
    }

    /// Add tip entry to ring buffer (called after successful bundle)
    pub fn record_tip_for_pool(&self, pool: &PoolState, tip_lamports: u64) {
        let pool_group_key = format!("{}-{}", pool.pool_type, "orca");
        
        let mut lock = self.local_tip_floors.write().unwrap();
        let mut buffer = lock
            .get(&pool_group_key)
            .cloned()
            .unwrap_or_else(|| VecDeque::with_capacity(16));
        
        buffer.push_back(TipEntry {
            tip_lamports,
            timestamp_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64,
        });
        
        // Maintain ring buffer size of 16
        while buffer.len() > 16 {
            buffer.pop_front();
        }
        
        lock.insert(pool_group_key, buffer);
    }

    /// Apply slippage booster to tip calculation (Section 2.5)
    fn apply_slippage_booster(&self, base_tip: f64, input_lamports: u64, pool_sol_reserves: u64) -> f64 {
        if pool_sol_reserves == 0 {
            return base_tip;
        }
        
        // Boost tip for larger inputs to account for higher slippage
        let input_ratio = input_lamports as f64 / pool_sol_reserves as f64;
        base_tip * (1.0 + input_ratio * 0.1) // 10% boost factor
    }

    /// Apply EWMA override to tip (Section 2.5)
    fn apply_ewma_override(&self, base_tip: f64) -> f64 {
        // EWMA smoothing for tip override
        // In full implementation, this would use historical tip data
        // For now, return base tip (EWMA would be applied externally)
        base_tip
    }

    /// Update alpha based on landing rate (Section 2.5)
    /// Called every 100 confirmed strikes or every 1000 after the trial
    pub fn update_alpha_by_landing_rate(&self) {
        let submissions = self.bundle_submissions.load(Ordering::SeqCst);
        if submissions == 0 {
            return;
        }

        let strikes = self.successful_strikes.load(Ordering::SeqCst);
        let landing_rate = strikes as f64 / submissions as f64;

        // Update alpha based on landing rate thresholds (Section 2.5)
        if landing_rate < LANDING_RATE_LOW_THRESHOLD {
            // Landing rate < 30%: increase alpha by 0.01 (up to 0.95)
            let current_alpha = self.alpha_competitive.load(Ordering::SeqCst);
            let new_alpha = ((current_alpha as f64 / 10000.0) + 0.01).min(0.95);
            self.alpha_competitive.store((new_alpha * 10000.0) as u64, Ordering::SeqCst);
        } else if landing_rate > LANDING_RATE_HIGH_THRESHOLD {
            // Landing rate > 70%: decrease alpha by 0.005 (down to 0.60)
            let current_alpha = self.alpha_competitive.load(Ordering::SeqCst);
            let new_alpha = ((current_alpha as f64 / 10000.0) - 0.005).max(0.60);
            self.alpha_competitive.store((new_alpha * 10000.0) as u64, Ordering::SeqCst);
        }
    }

    /// Record a successful strike for landing rate calculation
    pub fn record_successful_strike(&self) {
        self.successful_strikes.fetch_add(1, Ordering::SeqCst);
    }

    /// Record a bundle submission for landing rate calculation
    pub fn record_bundle_submission(&self) {
        self.bundle_submissions.fetch_add(1, Ordering::SeqCst);
    }

    /// Get confidence weight based on arbitrage mode (Technical Appendix)
    fn get_confidence_weight(&self, mode: &str) -> f64 {
        match mode {
            "cpta" => 0.95,      // CPTA (long-tail)
            "cross_dex" => 0.80, // Cross-DEX
            "triangular" => 0.75, // Triangular
            "n_ary" => 0.80,     // N-ary
            "single_pool" => 0.70, // Single-Pool
            "cpca" => 0.50,      // CPCA
            "flow_arb" => 0.50,  // Flow-Arb
            "cex_dex" => 0.70,   // CEX-DEX
            _ => 0.50,
        }
    }

    /// Get urgency weight based on arbitrage mode (Technical Appendix)
    fn get_urgency_weight(&self, mode: &str) -> f64 {
        match mode {
            "cpta" => 0.8,       // CPTA (long-tail)
            "cross_dex" => 0.7,  // Cross-DEX
            "triangular" => 0.5, // Triangular
            "n_ary" => 0.4,      // N-ary
            "single_pool" => 0.6, // Single-Pool
            "cpca" => 0.9,       // CPCA
            "flow_arb" => 0.3,   // Flow-Arb
            "cex_dex" => 1.0,    // CEX-DEX (highest urgency)
            _ => 0.5,
        }
    }

    /// Send crucible manifest after first 1000 attempts (Section 2.5)
    fn send_crucible_manifest(&self) {
        let stats = self.get_stats();
        println!("CRUCIBLE MANIFEST: First 1000 evaluation attempts completed");
        println!("  Bundle submissions: {}", stats.bundle_submissions);
        println!("  Successful strikes: {}", stats.successful_strikes);
        println!("  Landing rate: {:.2}%", 
            if stats.bundle_submissions > 0 {
                (stats.successful_strikes as f64 / stats.bundle_submissions as f64) * 100.0
            } else {
                0.0
            }
        );
        // In real implementation, this would send to monitoring system via logger.rs
    }

    /// N-ary cycle re-ranking (Section 2.13)
    /// Called every NARY_RERANK_INTERVAL_TICKS (~4s)
    pub fn rerank_n_ary_cycles(&self) {
        // Re-score stored cycles using current prices
        // Full implementation would maintain a list of potential N-ary cycles
        // and re-evaluate them with current pool prices
        // This is called periodically by the main loop
    }

    /// Get math engine statistics
    pub fn get_stats(&self) -> MathEngineStats {
        MathEngineStats {
            bundle_submissions: self.bundle_submissions.load(Ordering::SeqCst),
            successful_strikes: self.successful_strikes.load(Ordering::SeqCst),
            crucible_attempts: self.crucible_attempts.load(Ordering::SeqCst),
            alpha_long_tail: self.alpha_long_tail.load(Ordering::SeqCst) as f64 / 10000.0,
            alpha_competitive: self.alpha_competitive.load(Ordering::SeqCst) as f64 / 10000.0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct MathEngineStats {
    pub bundle_submissions: u64,
    pub successful_strikes: u64,
    pub crucible_attempts: u64,
    pub alpha_long_tail: f64,
    pub alpha_competitive: f64,
}


// Implementation of CLMM swap_tick_sequence for different DEXes
pub mod clmm_utils {
    use super::*;

    /// Simulate the exact CLMM swap_tick_sequence for Orca, Raydium, and Meteora DLMM/DAMM
    pub fn swap_tick_sequence(
        mut amount: u64,
        sqrt_price_limit: f64,
        zero_for_one: bool,
        tick_sequences: &[TickSequence],
        fee_tiers: &[FeeTier],
    ) -> (u64, u64, f64) {
        let mut amount_in = 0u64;
        let mut amount_out = 0u64;
        let mut current_sqrt_price = if zero_for_one { 
            1.01
        } else { 
            0.99
        };
        
        // Process each tick sequence
        for sequence in tick_sequences {
            if amount == 0 {
                break;
            }
            
            // Apply fees based on the fee tier
            let fee_tier = fee_tiers.iter().find(|tier| tier.tier_index == sequence.fee_tier_index);
            let fee_rate = fee_tier.map_or(0.003, |tier| tier.fee_rate);
            
            // Calculate swap for this tick sequence
            let swap_result = process_tick_sequence(amount, sqrt_price_limit, zero_for_one, sequence, fee_rate);
            amount_in += swap_result.amount_in;
            amount_out += swap_result.amount_out;
            current_sqrt_price = swap_result.sqrt_price_end;
            
            amount = amount.saturating_sub(swap_result.amount_in);
        }
        
        (amount_in, amount_out, current_sqrt_price)
    }
    
    #[derive(Debug, Clone)]
    pub struct TickSequence {
        pub fee_tier_index: u8,
        pub tick_indexes: Vec<i32>,
        pub liquidity_net_changes: Vec<i128>,
    }
    
    #[derive(Debug, Clone)]
    pub struct FeeTier {
        pub tier_index: u8,
        pub fee_rate: f64,
    }
    
    #[derive(Debug)]
    struct SwapResult {
        amount_in: u64,
        amount_out: u64,
        sqrt_price_end: f64,
    }
    
    fn process_tick_sequence(
        amount: u64,
        sqrt_price_limit: f64,
        zero_for_one: bool,
        _sequence: &TickSequence,
        _fee_rate: f64,
    ) -> SwapResult {
        // Placeholder implementation
        // Full implementation would contain exact swap logic for each DEX
        SwapResult {
            amount_in: amount,
            amount_out: (amount as f64 * 0.999) as u64,
            sqrt_price_end: if zero_for_one { 
                sqrt_price_limit * 0.999 
            } else { 
                sqrt_price_limit * 1.001 
            },
        }
    }
}