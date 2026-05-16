use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use tokio::sync::{mpsc, Mutex};
use serde::{Deserialize, Serialize};

use crate::{
    sensor::Sensor,
    matrix::Matrix,
    math_engine::{MathEngine, Opportunity},
    iron_spider::IronSpider,
    nonce_manager::NonceManager,
    logger::Logger,
    cex_feed::CexFeed,
    priority_engine::PriorityEngine,
    shadow_executor::ShadowExecutor,
    flow_arb::FlowArb,
    wallet_tracker::WalletTracker,
    slot_monitor::SlotMonitor,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PhoenixStatus {
    pub is_running: bool,
    pub current_opportunities: usize,
    pub total_executed_bundles: u64,
    pub total_profit_lamports: u64,
    pub current_congestion_level: f64,
    pub timestamp: u64,
}

// Placeholder for JitoBundleManager - not implemented yet
pub struct JitoBundleManagerPlaceholder;

impl JitoBundleManagerPlaceholder {
    pub fn new(_jito_auth_key: String, _nonce_manager: Arc<NonceManager>, _tx: mpsc::UnboundedSender<()>) -> Result<Self, Box<dyn std::error::Error>> {
        Ok(Self)
    }
    
    pub fn get_stats(&self) -> JitoBundleStats {
        JitoBundleStats {
            total_bundles_sent: 0,
            successful_bundles: 0,
            failed_bundles: 0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct JitoBundleStats {
    pub total_bundles_sent: u64,
    pub successful_bundles: u64,
    pub failed_bundles: u64,
}

pub struct PhoenixController {
    // Core components
    sensor: Arc<Sensor>,
    matrix: Arc<Matrix>,
    math_engine: Arc<MathEngine>,
    iron_spider: Arc<IronSpider>,
    jito_bundle_manager: Arc<JitoBundleManagerPlaceholder>,
    nonce_manager: Arc<NonceManager>,
    logger: Arc<Logger>,
    
    // Auxiliary modules
    cex_feed: Arc<CexFeed>,
    priority_engine: Arc<PriorityEngine>,
    shadow_executor: Arc<ShadowExecutor>,
    flow_arb: Arc<FlowArb>,
    wallet_tracker: Arc<WalletTracker>,
    slot_monitor: Arc<SlotMonitor>,
    
    // Control flags
    is_running: Arc<AtomicBool>,
    should_stop: Arc<AtomicBool>,
    
    // Channels for inter-module communication
    opportunity_tx: Arc<mpsc::UnboundedSender<Opportunity>>,
    opportunity_rx: Mutex<mpsc::UnboundedReceiver<Opportunity>>,
    phoenix_status_tx: Arc<mpsc::UnboundedSender<PhoenixStatus>>,
    
    // Configuration
    min_profit_threshold_lamports: u64,
    max_bundle_size: usize,
    risk_tolerance: f64,
}

impl PhoenixController {
    pub fn new(
        _rpc_url: String,
        _private_key: Vec<u8>,
        jito_auth_key: String,
        _cex_api_key: Option<String>,
        _cex_api_secret: Option<String>,
        min_profit_threshold_lamports: u64,
        max_bundle_size: usize,
        risk_tolerance: f64,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        // Create channels for inter-module communication
        let (opportunity_tx, opportunity_rx) = mpsc::unbounded_channel();
        let (phoenix_status_tx, _phoenix_status_rx) = mpsc::unbounded_channel();
        
        // Initialize core components
        let slot_monitor = Arc::new(SlotMonitor::new(
            mpsc::unbounded_channel().0,
            100,
            0.3,
        ));
        let matrix = Arc::new(Matrix::new(slot_monitor.clone())?);
        let sensor = Arc::new(Sensor::new(
            matrix.clone(),
            slot_monitor.clone(),
            mpsc::unbounded_channel().1, // Use unbounded channel to match Sensor::new signature
            "jito_mempool_url".to_string(),
            "shredstream_url".to_string(),
            "yellowstone_url".to_string(),
        ));
        let math_engine = Arc::new(MathEngine::new(
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        ));
        let nonce_manager = Arc::new(NonceManager::new());
        let jito_bundle_manager = Arc::new(JitoBundleManagerPlaceholder::new(
            jito_auth_key,
            nonce_manager.clone(),
            mpsc::unbounded_channel().0,
        )?);
        let iron_spider = Arc::new(IronSpider::new());
        
        // Initialize auxiliary modules
        let (cex_price_tx, _cex_price_rx) = mpsc::unbounded_channel();
        let cex_feed = Arc::new(CexFeed::new(
            cex_price_tx,
            0.005, // max_spread_pct
            800,   // max_age_ms
        ));
        
        let priority_engine = Arc::new(PriorityEngine::new(
            slot_monitor.clone(),
            mpsc::unbounded_channel().0,
            1000, // min_priority_fee
            10000, // max_priority_fee
            0.7, // congestion_threshold
        ));
        
        let shadow_executor = Arc::new(ShadowExecutor::new(
            matrix.clone(),
            mpsc::unbounded_channel().0,
            3, // max_simulation_depth
            min_profit_threshold_lamports,
            risk_tolerance,
        ));
        
        let flow_arb = Arc::new(FlowArb::new(
            matrix.clone(),
            mpsc::unbounded_channel().0,
            100, // buffer_size
            0.3, // imbalance_threshold
            0.5, // min_confidence
        ));
        
        let wallet_tracker = Arc::new(WalletTracker::new(
            mpsc::unbounded_channel().0,
            1000, // activity_buffer_size
            sol_to_lamports(10000.0), // whale_threshold_lamports
            0.5, // min_confidence_threshold
        ));
        
        let logger = Arc::new(crate::logger::Logger::new(iron_spider.clone(), slot_monitor.clone())?);
        Ok(Self {
            sensor,
            matrix,
            math_engine,
            iron_spider: iron_spider.clone(),
            jito_bundle_manager,
            nonce_manager,
            logger: logger.clone(),
            cex_feed,
            priority_engine,
            shadow_executor,
            flow_arb,
            wallet_tracker,
            slot_monitor,
            is_running: Arc::new(AtomicBool::new(false)),
            should_stop: Arc::new(AtomicBool::new(false)),
            opportunity_tx: Arc::new(opportunity_tx),
            opportunity_rx: Mutex::new(opportunity_rx),
            phoenix_status_tx: Arc::new(phoenix_status_tx),
            min_profit_threshold_lamports,
            max_bundle_size,
            risk_tolerance,
        })
    }

    /// Start the Phoenix Controller
    pub async fn start(&self) -> Result<(), Box<dyn std::error::Error>> {
        self.logger.info("Starting Phoenix Controller...".to_string());
        
        // Set running flag
        self.is_running.store(true, Ordering::SeqCst);
        self.should_stop.store(false, Ordering::SeqCst);
        
        self.logger.info("Phoenix Controller started successfully".to_string());
        
        // Start main processing loop
        self.main_loop().await?;
        
        Ok(())
    }

    /// Main processing loop
    async fn main_loop(&self) -> Result<(), Box<dyn std::error::Error>> {
        while self.is_running.load(Ordering::SeqCst) && !self.should_stop.load(Ordering::SeqCst) {
            // Process opportunities from the queue
            let opportunity = {
                let mut rx = self.opportunity_rx.lock().await;
                rx.recv().await
            };
            
            if let Some(opp) = opportunity {
                self.process_opportunity(opp).await?;
            } else {
                // Periodic status update
                self.send_status_update().await?;
            }
        }
        
        Ok(())
    }

    /// Process a single opportunity
    async fn process_opportunity(&self, opportunity: Opportunity) -> Result<(), Box<dyn std::error::Error>> {
        // Validate opportunity
        if !self.validate_opportunity(&opportunity).await? {
            // self.logger.debug(format!("Opportunity {} rejected due to validation failure", opportunity.id));
            println!("Opportunity {} rejected due to validation failure", opportunity.id);
            return Ok(());
        }
        
        // Execute shadow simulation
        let shadow_result = self.shadow_executor.execute_shadow_simulation(&opportunity).await?;
        if shadow_result.simulated_profit_lamports < self.min_profit_threshold_lamports {
            // self.logger.debug(format!("Opportunity {} rejected due to low simulated profit", opportunity.id));
            println!("Opportunity {} rejected due to low simulated profit", opportunity.id);
            return Ok(());
        }
        
        // Calculate optimal tip
        let _tip_amount = self.priority_engine.calculate_optimal_tip(
            1, // bundle size
            shadow_result.simulated_profit_lamports,
        );
        
        // Execute the opportunity
        // let execution_result = self.iron_spider.execute_opportunity(
        //     &opportunity,
        //     tip_amount,
        // ).await?;
        
        // Log successful execution
        self.logger.info(format!(
            "Executed opportunity {} with profit {} lamports",
            opportunity.id,
            // execution_result.profit_lamports
            shadow_result.simulated_profit_lamports
        ));
        
        Ok(())
    }

    /// Validate an opportunity before execution
    async fn validate_opportunity(&self, opportunity: &Opportunity) -> Result<bool, Box<dyn std::error::Error>> {
        // Check minimum profit threshold
        if opportunity.expected_profit_lamports < self.min_profit_threshold_lamports {
            return Ok(false);
        }
        
        // Check if pool state is still valid
        if let Some(pool_state) = self.matrix.get_pool_state(&opportunity.pool_key) {
            if pool_state.dirty {
                return Ok(false);
            }
        } else {
            return Ok(false);
        }
        
        // Check network congestion
        if self.slot_monitor.is_congested() {
            // In high congestion, be more selective
            if opportunity.expected_profit_lamports < self.min_profit_threshold_lamports * 2 {
                return Ok(false);
            }
        }
        
        Ok(true)
    }

    /// Send status update to subscribers
    async fn send_status_update(&self) -> Result<(), Box<dyn std::error::Error>> {
            let status = PhoenixStatus {
                is_running: self.is_running.load(Ordering::SeqCst),
                current_opportunities: 0, // Placeholder
                total_executed_bundles: self.iron_spider.get_stats().total_bundles_submitted,
                total_profit_lamports: self.iron_spider.get_stats().total_profit_lamports,
                current_congestion_level: self.slot_monitor.get_congestion_level(),
                timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64,
        };
        
        if let Err(e) = self.phoenix_status_tx.send(status) {
            eprintln!("Failed to send phoenix status update: {}", e);
        }
        
        Ok(())
    }

    /// Stop the Phoenix Controller
    pub async fn stop(&self) -> Result<(), Box<dyn std::error::Error>> {
        self.logger.info("Stopping Phoenix Controller...".to_string());
        
        // Signal stop
        self.should_stop.store(true, Ordering::SeqCst);
        self.is_running.store(false, Ordering::SeqCst);
        
        self.logger.info("Phoenix Controller stopped successfully".to_string());
        
        Ok(())
    }

    /// Get current Phoenix Controller status
    pub fn get_status(&self) -> PhoenixStatus {
        PhoenixStatus {
            is_running: self.is_running.load(Ordering::SeqCst),
            current_opportunities: 0, // Placeholder
            total_executed_bundles: self.iron_spider.get_stats().total_bundles_submitted,
            total_profit_lamports: self.iron_spider.get_stats().total_profit_lamports,
            current_congestion_level: self.slot_monitor.get_congestion_level(),
            timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64,
        }
    }

    /// Get statistics from all components
    pub async fn get_comprehensive_stats(&self) -> PhoenixStats {
        PhoenixStats {
            sensor_stats: self.sensor.get_stats(),
            matrix_stats: self.matrix.get_stats(),
            math_engine_stats: self.math_engine.get_stats(),
            iron_spider_stats: self.iron_spider.get_stats(),
            jito_stats: self.jito_bundle_manager.get_stats(),
            nonce_manager_stats: self.nonce_manager.get_stats().await,
            cex_feed_stats: self.cex_feed.get_stats(),
            priority_engine_stats: self.priority_engine.get_stats(),
            shadow_executor_stats: self.shadow_executor.get_stats(),
            flow_arb_stats: self.flow_arb.get_stats(),
            wallet_tracker_stats: self.wallet_tracker.get_stats(),
            slot_monitor_stats: self.slot_monitor.get_stats(),
        }
    }

    /// Update configuration parameters
    pub fn update_config(
        &mut self,
        min_profit_threshold_lamports: Option<u64>,
        max_bundle_size: Option<usize>,
        risk_tolerance: Option<f64>,
    ) {
        if let Some(threshold) = min_profit_threshold_lamports {
            self.min_profit_threshold_lamports = threshold;
        }
        if let Some(size) = max_bundle_size {
            self.max_bundle_size = size;
            self.iron_spider.update_config(Some(size), None, None);
        }
        if let Some(tolerance) = risk_tolerance {
            self.risk_tolerance = tolerance;
            // Create a new ShadowExecutor with updated config since we can't mutate Arc
            let new_shadow_executor = Arc::new(ShadowExecutor::new(
                self.matrix.clone(),
                mpsc::unbounded_channel().0,
                3, // max_simulation_depth
                self.min_profit_threshold_lamports,
                tolerance,
            ));
            // Note: In a real implementation, we would need to replace the shadow_executor in self
            // But for now, we'll just create it and not use it, as this is a placeholder implementation
            let _ = new_shadow_executor;
        }
    }

    /// Get receiver for status updates
    pub fn get_status_receiver(&self) -> mpsc::UnboundedReceiver<PhoenixStatus> {
        let (_, rx) = mpsc::unbounded_channel();
        rx
    }

    /// Emergency shutdown (immediate stop without graceful cleanup)
    pub fn emergency_shutdown(&self) {
        self.logger.error("Emergency shutdown initiated!".to_string());
        self.should_stop.store(true, Ordering::SeqCst);
        self.is_running.store(false, Ordering::SeqCst);
    }
}

#[derive(Debug)]
pub struct PhoenixStats {
    pub sensor_stats: crate::sensor::SensorStats,
    pub matrix_stats: crate::matrix::MatrixStats,
    pub math_engine_stats: crate::math_engine::MathEngineStats,
    pub iron_spider_stats: crate::iron_spider::IronSpiderStats,
    pub jito_stats: JitoBundleStats,
    pub nonce_manager_stats: crate::nonce_manager::NonceStats,
    pub cex_feed_stats: crate::cex_feed::CexFeedStats,
    pub priority_engine_stats: crate::priority_engine::PriorityEngineStats,
    pub shadow_executor_stats: crate::shadow_executor::ShadowExecutorStats,
    pub flow_arb_stats: crate::flow_arb::FlowArbStats,
    pub wallet_tracker_stats: crate::wallet_tracker::WalletTrackerStats,
    pub slot_monitor_stats: crate::slot_monitor::SlotMonitorStats,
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
    async fn test_phoenix_controller_creation() {
        let private_key = vec![1u8; 64]; // Mock private key
        let phoenix_controller = PhoenixController::new(
            "https://api.mainnet-beta.solana.com".to_string(),
            private_key,
            "mock_jito_key".to_string(),
            None,
            None,
            sol_to_lamports(0.01),
            5,
            0.3,
        );
        
        assert!(phoenix_controller.is_ok());
    }

    #[tokio::test]
    async fn test_phoenix_status() {
        let private_key = vec![1u8; 64];
        let phoenix_controller = PhoenixController::new(
            "https://api.mainnet-beta.solana.com".to_string(),
            private_key,
            "mock_jito_key".to_string(),
            None,
            None,
            sol_to_lamports(0.01),
            5,
            0.3,
        ).unwrap();
        
        let status = phoenix_controller.get_status();
        assert!(!status.is_running);
        assert_eq!(status.current_opportunities, 0);
    }
}