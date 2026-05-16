use std::sync::{Arc, atomic::{AtomicU64, AtomicBool, Ordering}};
use std::collections::{HashMap, VecDeque};
use tokio::sync::mpsc;
use serde::{Deserialize, Serialize};

use crate::math_engine::{Opportunity, DexType};
use crate::matrix::Matrix;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlowImbalanceSignal {
    pub token_pair: String,
    pub imbalance_ratio: f64,
    pub direction: FlowDirection,
    pub confidence: f64,
    pub timestamp: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum FlowDirection {
    BuyPressure,
    SellPressure,
}

pub struct FlowArb {
    // Matrix for accessing market data
    matrix: Arc<Matrix>,
    
    // Flow tracking buffers
    flow_buffer: Arc<std::sync::Mutex<VecDeque<FlowEvent>>>,
    imbalance_signals: Arc<std::sync::Mutex<HashMap<String, FlowImbalanceSignal>>>,
    
    // Channels for sending signals
    signal_tx: Arc<mpsc::UnboundedSender<FlowImbalanceSignal>>,
    
    // Configuration
    buffer_size: usize,
    imbalance_threshold: f64,
    min_confidence: f64,
    is_active: Arc<AtomicBool>,
    
    // Stats
    total_signals: AtomicU64,
    profitable_signals: AtomicU64,
    false_signals: AtomicU64,
}

#[derive(Debug, Clone)]
struct FlowEvent {
    pub token_pair: String,
    pub amount_lamports: u64,
    pub direction: FlowDirection,
    pub timestamp: u64,
}

impl FlowArb {
    pub fn new(
        matrix: Arc<Matrix>,
        signal_tx: mpsc::UnboundedSender<FlowImbalanceSignal>,
        buffer_size: usize,
        imbalance_threshold: f64,
        min_confidence: f64,
    ) -> Self {
        Self {
            matrix,
            flow_buffer: Arc::new(std::sync::Mutex::new(VecDeque::with_capacity(buffer_size))),
            imbalance_signals: Arc::new(std::sync::Mutex::new(HashMap::new())),
            signal_tx: Arc::new(signal_tx),
            buffer_size,
            imbalance_threshold,
            min_confidence,
            is_active: Arc::new(AtomicBool::new(true)),
            total_signals: AtomicU64::new(0),
            profitable_signals: AtomicU64::new(0),
            false_signals: AtomicU64::new(0),
        }
    }

    /// Process a new flow event (buy/sell order)
    pub async fn process_flow_event(
        &self,
        token_pair: String,
        amount_lamports: u64,
        direction: FlowDirection,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if !self.is_active.load(Ordering::SeqCst) {
            return Err("Flow arb is not active".into());
        }
        
        let event = FlowEvent {
            token_pair,
            amount_lamports,
            direction,
            timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64,
        };
        
        // Add to flow buffer
        {
            let mut buffer = self.flow_buffer.lock().unwrap();
            buffer.push_back(event);
            
            // Maintain buffer size
            while buffer.len() > self.buffer_size {
                buffer.pop_front();
            }
        }
        
        // Analyze for imbalances
        self.analyze_imbalances().await?;
        
        Ok(())
    }

    /// Analyze flow buffer for imbalances
    async fn analyze_imbalances(&self) -> Result<(), Box<dyn std::error::Error>> {
        let buffer = self.flow_buffer.lock().unwrap();
        
        // Group events by token pair
        let mut token_flows: HashMap<String, (u64, u64)> = HashMap::new(); // (buy_volume, sell_volume)
        
        for event in buffer.iter() {
            let (buy_vol, sell_vol) = token_flows.entry(event.token_pair.clone()).or_default();
            match event.direction {
                FlowDirection::BuyPressure => *buy_vol += event.amount_lamports,
                FlowDirection::SellPressure => *sell_vol += event.amount_lamports,
            }
        }
        
        // Check for imbalances
        for (token_pair, (buy_vol, sell_vol)) in token_flows {
            let total_vol = buy_vol + sell_vol;
            if total_vol == 0 {
                continue;
            }
            
            let imbalance_ratio = if buy_vol > sell_vol {
                (buy_vol - sell_vol) as f64 / total_vol as f64
            } else {
                (sell_vol - buy_vol) as f64 / total_vol as f64
            };
            
            let direction = if buy_vol > sell_vol {
                FlowDirection::BuyPressure
            } else {
                FlowDirection::SellPressure
            };
            
            // Calculate confidence based on volume and consistency
            let confidence = self.calculate_confidence(total_vol, imbalance_ratio);
            
            // Generate signal if threshold is met
            if imbalance_ratio >= self.imbalance_threshold && confidence >= self.min_confidence {
                let signal = FlowImbalanceSignal {
                    token_pair: token_pair.clone(),
                    imbalance_ratio,
                    direction: direction.clone(),
                    confidence,
                    timestamp: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_millis() as u64,
                };
                
                // Update signal cache
                {
                    let mut signals = self.imbalance_signals.lock().unwrap();
                    signals.insert(token_pair.clone(), signal.clone());
                }
                
                // Send signal to other modules
                if let Err(e) = self.signal_tx.send(signal.clone()) {
                    eprintln!("Failed to send flow imbalance signal: {}", e);
                }
                
                // Update stats
                self.total_signals.fetch_add(1, Ordering::SeqCst);
            }
        }
        
        Ok(())
    }

    /// Calculate confidence score for an imbalance signal
    fn calculate_confidence(&self, total_volume: u64, imbalance_ratio: f64) -> f64 {
        // Confidence increases with volume and imbalance ratio
        let volume_factor = (total_volume as f64 / 1_000_000_000.0).min(10.0) / 10.0; // Normalize to 0-1
        let imbalance_factor = imbalance_ratio.min(1.0);
        
        // Combine factors with more weight on imbalance
        (imbalance_factor * 0.7 + volume_factor * 0.3).min(1.0)
    }

    /// Get current imbalance signal for a token pair
    pub fn get_current_signal(&self, token_pair: &str) -> Option<FlowImbalanceSignal> {
        let signals = self.imbalance_signals.lock().unwrap();
        signals.get(token_pair).cloned()
    }

    /// Get all current imbalance signals
    pub fn get_all_signals(&self) -> HashMap<String, FlowImbalanceSignal> {
        let signals = self.imbalance_signals.lock().unwrap();
        signals.clone()
    }

    /// Generate pre-positioning opportunity based on flow signal
    pub async fn generate_preposition_opportunity(
        &self,
        token_pair: &str,
    ) -> Result<Option<Opportunity>, Box<dyn std::error::Error>> {
        let signal = self.get_current_signal(token_pair);
        if signal.is_none() {
            return Ok(None);
        }
        
        let signal = signal.unwrap();
        if signal.confidence < self.min_confidence {
            return Ok(None);
        }
        
        // Find pools for this token pair
        let tokens: Vec<&str> = token_pair.split('/').collect();
        if tokens.len() != 2 {
            return Err("Invalid token pair format".into());
        }
        
        let token_a = tokens[0];
        let token_b = tokens[1];
        
        // Get best pool for this token pair from matrix
        if let Some(pools) = self.matrix.get_pools_for_token(token_a) {
            for pool_info in pools {
                // Look up PoolState to check token mints
                let pool_state = self.matrix.get_pool_state(&pool_info.pubkey);
                let pool_matches = pool_state.as_ref().map_or(false, |ps| {
                    ps.token_a_mint == token_b || ps.token_b_mint == token_b
                });
                if !pool_matches {
                    continue;
                }
                    // Create opportunity based on flow direction
                    let (input_token, output_token, input_amount) = if signal.direction == FlowDirection::BuyPressure {
                        // Expect price to go up, so buy now
                        (token_a.to_string(), token_b.to_string(), sol_to_lamports(1.0))
                    } else {
                        // Expect price to go down, so sell now
                        (token_b.to_string(), token_a.to_string(), sol_to_lamports(1.0))
                    };
                    
                    // Get current pool state to estimate profit
                    if let Some(pool_state) = self.matrix.get_pool_state(&pool_info.pubkey) {
                        let expected_profit = self.estimate_preposition_profit(
                            &pool_state,
                            input_amount,
                            &signal,
                        );
                        
                        if expected_profit > 0 {
                            let opportunity = Opportunity {
                                id: format!("flow_arb_{}", std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .unwrap()
                                    .as_millis()),
                                pool_key: pool_info.pubkey.clone(),
                                dex: match pool_info.dex.as_str() {
                                    "orca" | "Orca" => DexType::Orca,
                                    "raydium" | "Raydium" => DexType::Raydium,
                                    "meteora" | "Meteora" => DexType::Meteora,
                                    _ => DexType::Orca,
                                },
                                token_a_mint: input_token,
                                token_b_mint: output_token,
                                token_a_is_input: true,
                                input_amount_lamports: input_amount,
                                expected_output_lamports: input_amount + expected_profit,
                                expected_profit_lamports: expected_profit,
                                timestamp_ms: signal.timestamp,
                            };
                            
                            return Ok(Some(opportunity));
                        }
                    }
                }
            }
        }
        
        Ok(None)
    }

    /// Estimate profit for pre-positioning based on flow signal
    fn estimate_preposition_profit(
        &self,
        pool_state: &crate::math_engine::PoolState,
        input_amount: u64,
        signal: &FlowImbalanceSignal,
    ) -> u64 {
        // Simple profit estimation based on expected price movement
        let base_price = pool_state.sqrt_price;
        let expected_price_movement = signal.imbalance_ratio * 0.01; // 1% per 100% imbalance
        
        let expected_new_price = if signal.direction == FlowDirection::BuyPressure {
            base_price * (1.0 + expected_price_movement)
        } else {
            base_price * (1.0 - expected_price_movement)
        };
        
        // Calculate expected output based on new price
        let input_sol = lamports_to_sol(input_amount);
        let expected_output_sol = input_sol / expected_new_price;
        let expected_output_lamports = sol_to_lamports(expected_output_sol);
        
        // Profit is difference between expected output and input
        expected_output_lamports.saturating_sub(input_amount)
    }

    /// Get flow arb statistics
    pub fn get_stats(&self) -> FlowArbStats {
        FlowArbStats {
            total_signals: self.total_signals.load(Ordering::SeqCst),
            profitable_signals: self.profitable_signals.load(Ordering::SeqCst),
            false_signals: self.false_signals.load(Ordering::SeqCst),
            current_buffer_size: self.flow_buffer.lock().unwrap().len(),
        }
    }

    /// Stop the flow arb
    pub fn stop_flow_arb(&self) {
        self.is_active.store(false, Ordering::SeqCst);
    }

    /// Restart the flow arb
    pub fn restart_flow_arb(&self) {
        self.is_active.store(true, Ordering::SeqCst);
    }

    /// Check if flow arb is active
    pub fn is_flow_arb_active(&self) -> bool {
        self.is_active.load(Ordering::SeqCst)
    }

    /// Update configuration parameters
    pub fn update_config(
        &mut self,
        buffer_size: Option<usize>,
        imbalance_threshold: Option<f64>,
        min_confidence: Option<f64>,
    ) {
        if let Some(size) = buffer_size {
            self.buffer_size = size;
        }
        if let Some(threshold) = imbalance_threshold {
            self.imbalance_threshold = threshold;
        }
        if let Some(confidence) = min_confidence {
            self.min_confidence = confidence;
        }
    }

    /// Clear flow buffer (useful for resetting during market changes)
    pub fn clear_flow_buffer(&self) {
        let mut buffer = self.flow_buffer.lock().unwrap();
        buffer.clear();
    }

    /// Get flow buffer contents for debugging
    pub fn get_flow_buffer(&self) -> Vec<FlowEvent> {
        let buffer = self.flow_buffer.lock().unwrap();
        buffer.iter().cloned().collect()
    }
}

#[derive(Debug)]
pub struct FlowArbStats {
    pub total_signals: u64,
    pub profitable_signals: u64,
    pub false_signals: u64,
    pub current_buffer_size: usize,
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
    async fn test_flow_arb_creation() {
        let slot_monitor = Arc::new(crate::slot_monitor::SlotMonitor::new());
        let matrix = Arc::new(Matrix::new(slot_monitor).unwrap());
        let (tx, _rx) = mpsc::unbounded_channel();
        let flow_arb = FlowArb::new(matrix, tx, 100, 0.3, 0.5);
        
        assert!(flow_arb.is_flow_arb_active());
    }

    #[tokio::test]
    async fn test_flow_event_processing() {
        let slot_monitor = Arc::new(crate::slot_monitor::SlotMonitor::new());
        let matrix = Arc::new(Matrix::new(slot_monitor).unwrap());
        let (tx, _rx) = mpsc::unbounded_channel();
        let flow_arb = FlowArb::new(matrix.clone(), tx, 10, 0.3, 0.5);
        
        // Process flow events
        flow_arb.process_flow_event(
            "SOL/USDC".to_string(),
            sol_to_lamports(10.0),
            FlowDirection::BuyPressure,
        ).await.unwrap();
        
        flow_arb.process_flow_event(
            "SOL/USDC".to_string(),
            sol_to_lamports(5.0),
            FlowDirection::BuyPressure,
        ).await.unwrap();
        
        // Buffer should have 2 events
        assert_eq!(flow_arb.get_flow_buffer().len(), 2);
        
        // Analyze should generate a signal due to high imbalance
        flow_arb.analyze_imbalances().await.unwrap();
        
        // Check if signal was generated
        let signal = flow_arb.get_current_signal("SOL/USDC");
        assert!(signal.is_some());
        assert!(signal.unwrap().imbalance_ratio >= 0.3);
    }
}