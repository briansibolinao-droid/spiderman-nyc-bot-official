use std::sync::{Arc, atomic::{AtomicU64, AtomicBool, Ordering}};
use std::time::Duration;
use tokio::time::timeout;
use serde_json::json;

use crate::math_engine::{ScoredOpportunity, PoolState};
use crate::iron_spider::IronSpider;
use crate::nonce_manager::NonceManager;
use crate::slot_monitor::SlotMonitor;

#[derive(Debug, Clone)]
pub struct Bundle {
    pub transactions: Vec<Transaction>,
    pub tip_accounts: Vec<String>,
    pub tip_amount: u64,
    pub nonce: Option<String>, // Durable nonce for the bundle
}

#[derive(Debug, Clone)]
pub struct Transaction {
    pub instructions: Vec<Instruction>,
    pub compute_units: u32,
    pub priority_fee: u64,
}

#[derive(Debug, Clone)]
pub struct Instruction {
    pub program_id: String,
    pub accounts: Vec<String>,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct BundleGroup {
    pub id: String,
    pub opportunities: Vec<ScoredOpportunity>,
    pub bundles: Vec<Bundle>,
    pub submitted_at_slot: u64,
}

pub struct JitoClient {
    // URLs for different endpoints
    jito_primary_url: String,
    jito_relay_url: String,
    swqos_rpc_url: String,
    
    // Shared components
    iron_spider: Arc<IronSpider>,
    nonce_manager: Arc<NonceManager>,
    slot_monitor: Arc<SlotMonitor>,
    
    // Client for making HTTP requests
    http_client: reqwest::Client,
    
    // Stats tracking
    stats: JitoStats,
}

#[derive(Debug)]
struct JitoStats {
    total_bundles_sent: AtomicU64,
    successful_bundles: AtomicU64,
    simulation_failures: AtomicU64,
    timeout_failures: AtomicU64,
}

impl JitoStats {
    fn new() -> Self {
        Self {
            total_bundles_sent: AtomicU64::new(0),
            successful_bundles: AtomicU64::new(0),
            simulation_failures: AtomicU64::new(0),
            timeout_failures: AtomicU64::new(0),
        }
    }
}

impl JitoClient {
    pub fn new(
        jito_primary_url: String,
        jito_relay_url: String,
        swqos_rpc_url: String,
        iron_spider: Arc<IronSpider>,
        nonce_manager: Arc<NonceManager>,
        slot_monitor: Arc<SlotMonitor>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Ok(Self {
            jito_primary_url,
            jito_relay_url,
            swqos_rpc_url,
            iron_spider,
            nonce_manager,
            slot_monitor,
            http_client: reqwest::Client::new(),
            stats: JitoStats::new(),
        })
    }

    /// Construct a bundle for an opportunity with all required instructions
    pub fn construct_bundle(
        &self,
        opportunity: &ScoredOpportunity,
        input_lamports: u64,
        tip_lamports: u64,
    ) -> Bundle {
        let mut instructions = Vec::new();
        
        // 1. ComputeBudget instruction (limit + price=1)
        instructions.push(Instruction {
            program_id: "ComputeBudget111111111111111111111111111111".to_string(),
            accounts: vec![],
            data: vec![3, 0, 0, 0, 256, 15, 0, 0, 1, 0, 0, 0], // Set compute unit limit to 400k
        });
        
        instructions.push(Instruction {
            program_id: "ComputeBudget111111111111111111111111111111".to_string(),
            accounts: vec![],
            data: vec![2, 0, 0, 0, 1, 0, 0, 0], // Set compute unit price to 1
        });
        
        // 2. Create ATA (idempotent) - if needed
        // This would be conditional based on whether the ATA already exists
        // For simplicity, we'll add a placeholder instruction
        instructions.push(Instruction {
            program_id: "ATokenGPvbdGVxr1b2hvZbsiqWafCigsdsNR14mt".to_string(), // Associated Token Program
            accounts: vec![
                "payer".to_string(),
                "ata".to_string(),
                "owner".to_string(),
                "mint".to_string(),
                "system_program".to_string(),
                "token_program".to_string(),
                "rent".to_string(),
            ],
            data: vec![0], // Create instruction
        });
        
        // 3. Swap Leg 1
        instructions.push(self.create_swap_instruction(
            &opportunity.pool_key,
            input_lamports,
            "token_a".to_string(),
            "token_b".to_string(),
            opportunity.dex.clone(),
        ));
        
        // 4. Swap Leg 2 with explicit net profit threshold
        let net_profit_lamports = opportunity.profit_lamports;
        let output_threshold = input_lamports + net_profit_lamports;
        
        instructions.push(self.create_swap_instruction_with_threshold(
            &opportunity.pool_key,
            output_threshold,
            "token_b".to_string(),
            "token_a".to_string(),
            opportunity.dex.clone(),
        ));
        
        // 5. Close ATA (if ephemeral) - placeholder
        instructions.push(Instruction {
            program_id: "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA".to_string(), // SPL Token Program
            accounts: vec![
                "source".to_string(),
                "destination".to_string(),
                "authority".to_string(),
            ],
            data: vec![10], // Close account instruction
        });
        
        // 6. Transfer tip
        instructions.push(self.create_tip_transfer_instruction(tip_lamports));
        
        // Get a nonce for this bundle
        let nonce = self.nonce_manager.get_nonce();
        
        Bundle {
            transactions: vec![Transaction {
                instructions,
                compute_units: 400_000, // Conservative estimate
                priority_fee: 1, // Minimal priority fee since we're using tip
            }],
            tip_accounts: vec!["Jito commission account".to_string()], // Placeholder
            tip_amount: tip_lamports,
            nonce: Some(nonce),
        }
    }

    /// Create a swap instruction for a specific DEX
    fn create_swap_instruction(
        &self,
        _pool_key: &str,
        input_amount: u64,
        _input_token: String,
        _output_token: String,
        dex: crate::math_engine::DexType,
    ) -> Instruction {
        match dex {
            crate::math_engine::DexType::Orca => {
                // Orca swap instruction
                Instruction {
                    program_id: "9W959DqEETiGZocYWCQPaJ6sBmUzgfxXfqGeTEdp3aQP".to_string(), // Placeholder
                    accounts: vec![
                        "token_program".to_string(),
                        "authority".to_string(),
                        "user_source".to_string(),
                        "pool_source".to_string(),
                        "pool_destination".to_string(),
                        "user_destination".to_string(),
                        "pool".to_string(),
                    ],
                    data: self.encode_orca_swap_data(input_amount),
                }
            },
            crate::math_engine::DexType::Raydium => {
                // Raydium swap instruction
                Instruction {
                    program_id: "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8".to_string(), // Placeholder
                    accounts: vec![
                        "amm".to_string(),
                        "amm_authority".to_string(),
                        "amm_open_orders".to_string(),
                        "amm_target_orders".to_string(),
                        "pool_coin_token_account".to_string(),
                        "pool_pc_token_account".to_string(),
                        "serum_program".to_string(),
                        "serum_market".to_string(),
                        "serum_bids".to_string(),
                        "serum_asks".to_string(),
                        "serum_event_queue".to_string(),
                        "serum_coin_vault_account".to_string(),
                        "serum_pc_vault_account".to_string(),
                        "serum_vault_signer".to_string(),
                        "user_source_token_account".to_string(),
                        "user_destination_token_account".to_string(),
                        "user_owner".to_string(),
                    ],
                    data: self.encode_raydium_swap_data(input_amount),
                }
            },
            crate::math_engine::DexType::Meteora => {
                // Meteora swap instruction
                Instruction {
                    program_id: "2wT8Yq49kHgDzYBkN29iGb82HKjrPfqZRpoGMLPkXxJ6".to_string(), // Placeholder
                    accounts: vec![
                        "pool".to_string(),
                        "user".to_string(),
                        "token_x".to_string(),
                        "token_y".to_string(),
                        "user_x".to_string(),
                        "user_y".to_string(),
                        "program_authority".to_string(),
                    ],
                    data: self.encode_meteora_swap_data(input_amount),
                }
            },
        }
    }

    /// Create a swap instruction with explicit threshold for Leg 2
    fn create_swap_instruction_with_threshold(
        &self,
        _pool_key: &str,
        threshold_amount: u64,
        _input_token: String,
        _output_token: String,
        dex: crate::math_engine::DexType,
    ) -> Instruction {
        // This is similar to create_swap_instruction but with additional checks
        // to ensure the output is at least threshold_amount
        match dex {
            crate::math_engine::DexType::Orca => {
                Instruction {
                    program_id: "9W959DqEETiGZocYWCQPaJ6sBmUzgfxXfqGeTEdp3aQP".to_string(),
                    accounts: vec![
                        "token_program".to_string(),
                        "authority".to_string(),
                        "user_source".to_string(),
                        "pool_source".to_string(),
                        "pool_destination".to_string(),
                        "user_destination".to_string(),
                        "pool".to_string(),
                    ],
                    data: self.encode_orca_swap_with_threshold_data(threshold_amount),
                }
            },
            crate::math_engine::DexType::Raydium => {
                Instruction {
                    program_id: "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8".to_string(),
                    accounts: vec![
                        "amm".to_string(),
                        "amm_authority".to_string(),
                        "amm_open_orders".to_string(),
                        "amm_target_orders".to_string(),
                        "pool_coin_token_account".to_string(),
                        "pool_pc_token_account".to_string(),
                        "serum_program".to_string(),
                        "serum_market".to_string(),
                        "serum_bids".to_string(),
                        "serum_asks".to_string(),
                        "serum_event_queue".to_string(),
                        "serum_coin_vault_account".to_string(),
                        "serum_pc_vault_account".to_string(),
                        "serum_vault_signer".to_string(),
                        "user_source_token_account".to_string(),
                        "user_destination_token_account".to_string(),
                        "user_owner".to_string(),
                    ],
                    data: self.encode_raydium_swap_with_threshold_data(threshold_amount),
                }
            },
            crate::math_engine::DexType::Meteora => {
                Instruction {
                    program_id: "2wT8Yq49kHgDzYBkN29iGb82HKjrPfqZRpoGMLPkXxJ6".to_string(),
                    accounts: vec![
                        "pool".to_string(),
                        "user".to_string(),
                        "token_x".to_string(),
                        "token_y".to_string(),
                        "user_x".to_string(),
                        "user_y".to_string(),
                        "program_authority".to_string(),
                    ],
                    data: self.encode_meteora_swap_with_threshold_data(threshold_amount),
                }
            },
        }
    }

    /// Create a tip transfer instruction
    fn create_tip_transfer_instruction(&self, tip_amount: u64) -> Instruction {
        Instruction {
            program_id: "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA".to_string(), // SPL Token Program
            accounts: vec![
                "tipper".to_string(),
                "jito_commission".to_string(),
                "tipper_authority".to_string(),
            ],
            data: self.encode_transfer_data(tip_amount),
        }
    }

    /// Encode swap data for Orca
    fn encode_orca_swap_data(&self, amount: u64) -> Vec<u8> {
        // Placeholder encoding - in reality this would be the actual encoded instruction
        let mut data = vec![0x09]; // Swap instruction code
        data.extend_from_slice(&amount.to_le_bytes()); // Amount in little endian
        data
    }

    /// Encode swap data for Orca with threshold
    fn encode_orca_swap_with_threshold_data(&self, threshold_amount: u64) -> Vec<u8> {
        // Placeholder encoding - in reality this would be the actual encoded instruction
        let mut data = vec![0x09]; // Swap instruction code
        data.extend_from_slice(&threshold_amount.to_le_bytes()); // Threshold amount in little endian
        data
    }

    /// Encode swap data for Raydium
    fn encode_raydium_swap_data(&self, amount: u64) -> Vec<u8> {
        // Placeholder encoding - in reality this would be the actual encoded instruction
        let mut data = vec![0x01]; // Swap instruction code
        data.extend_from_slice(&amount.to_le_bytes()); // Amount in little endian
        data
    }

    /// Encode swap data for Raydium with threshold
    fn encode_raydium_swap_with_threshold_data(&self, threshold_amount: u64) -> Vec<u8> {
        // Placeholder encoding - in reality this would be the actual encoded instruction
        let mut data = vec![0x01]; // Swap instruction code
        data.extend_from_slice(&threshold_amount.to_le_bytes()); // Threshold amount in little endian
        data
    }

    /// Encode swap data for Meteora
    fn encode_meteora_swap_data(&self, amount: u64) -> Vec<u8> {
        // Placeholder encoding - in reality this would be the actual encoded instruction
        let mut data = vec![0x01]; // Swap instruction code
        data.extend_from_slice(&amount.to_le_bytes()); // Amount in little endian
        data
    }

    /// Encode swap data for Meteora with threshold
    fn encode_meteora_swap_with_threshold_data(&self, threshold_amount: u64) -> Vec<u8> {
        // Placeholder encoding - in reality this would be the actual encoded instruction
        let mut data = vec![0x01]; // Swap instruction code
        data.extend_from_slice(&threshold_amount.to_le_bytes()); // Threshold amount in little endian
        data
    }

    /// Encode transfer data
    fn encode_transfer_data(&self, amount: u64) -> Vec<u8> {
        // SPL Token Transfer instruction
        let mut data = vec![0x0c]; // Transfer instruction code
        data.extend_from_slice(&amount.to_le_bytes()); // Amount in little endian
        data
    }

    /// Pre-submission simulation to catch stale-state failures
    pub async fn simulate_bundle(&self, bundle: &Bundle) -> Result<bool, Box<dyn std::error::Error>> {
        // Get the latest blockhash for simulation
        let blockhash_response = self.http_client
            .get(format!("{}/getLatestBlockhash", self.swqos_rpc_url))
            .send()
            .await?;

        let blockhash_data: serde_json::Value = blockhash_response.json().await?;
        let blockhash = blockhash_data["result"]["value"]["blockhash"]
            .as_str()
            .ok_or("Failed to get blockhash")?;

        // Prepare simulation request
        let simulation_request = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "simulateTransaction",
            "params": [
                base64::encode(&self.serialize_bundle_transactions(&bundle.transactions)), // Serialized transaction
                {
                    "sigVerify": false,
                    "replaceRecentBlockhash": true,
                    "encoding": "base64"
                }
            ]
        });

        // Send simulation request
        let simulation_response = self.http_client
            .post(&self.swqos_rpc_url)
            .json(&simulation_request)
            .send()
            .await?;

        let simulation_result: serde_json::Value = simulation_response.json().await?;

        // Check if simulation was successful
        if let Some(err) = simulation_result["result"]["value"]["err"].as_object() {
            // Simulation failed, increment counter and return false
            self.stats.simulation_failures.fetch_add(1, Ordering::SeqCst);
            eprintln!("Bundle simulation failed: {:?}", err);
            Ok(false)
        } else {
            // Simulation passed
            Ok(true)
        }
    }

    /// Serialize bundle transactions to base64 (placeholder implementation)
    fn serialize_bundle_transactions(&self, _transactions: &[Transaction]) -> Vec<u8> {
        // This is a placeholder - in reality, this would serialize the actual transaction data
        // according to Solana's transaction format
        vec![0x01, 0x02, 0x03, 0x04] // Placeholder
    }

    /// Submit a bundle to a specific endpoint
    pub async fn submit_bundle_to_endpoint(
        &self,
        bundle: &Bundle,
        endpoint_url: &str,
        tip_multiplier: f64,
    ) -> Result<String, Box<dyn std::error::Error>> {
        // Multiply the tip amount by the multiplier
        let _adjusted_tip = (bundle.tip_amount as f64 * tip_multiplier) as u64;
        
        // Prepare bundle data
        let bundle_data = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "sendBundle",
            "params": [{
                "transactions": self.serialize_bundle_transactions(&bundle.transactions),
                "timeout": 5000, // 5 seconds timeout
            }]
        });

        // Submit bundle with timeout
        let response = timeout(Duration::from_millis(5000), 
            self.http_client
                .post(endpoint_url)
                .header("Content-Type", "application/json")
                .json(&bundle_data)
                .send()
        ).await;

        match response {
            Ok(Ok(http_response)) => {
                if http_response.status().is_success() {
                    let result: serde_json::Value = http_response.json().await?;
                    let signature = result["result"].as_str().unwrap_or_default();
                    
                    // Increment successful bundles counter
                    self.stats.successful_bundles.fetch_add(1, Ordering::SeqCst);
                    
                    Ok(signature.to_string())
                } else {
                    Err(format!("HTTP error: {}", http_response.status()).into())
                }
            },
            Ok(Err(e)) => Err(format!("Request error: {}", e).into()),
            Err(_) => {
                // Timeout occurred
                self.stats.timeout_failures.fetch_add(1, Ordering::SeqCst);
                Err("Request timed out".into())
            }
        }
    }

    /// Submit a bundle using multi-path durable nonce fanout (primary requirement)
    pub async fn submit_bundle_multi_path(
        &self,
        bundle: Bundle,
        opportunity: &ScoredOpportunity,
    ) -> Result<BundleGroup, Box<dyn std::error::Error>> {
        // Reserve capital for this opportunity
        self.iron_spider.reserve_capital(opportunity.input_lamports, &opportunity.pool_key).await;
        
        // Create bundle group ID
        let bundle_group_id = format!("group_{}_{}", opportunity.pool_key, std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_nanos());
        
        // Create three bundles with the same nonce but different tip amounts
        let primary_bundle = bundle.clone(); // Original tip
        let mut relay_bundle = bundle.clone();
        relay_bundle.tip_amount = (relay_bundle.tip_amount as f64 * crate::math_engine::SHADOW_TIP_MULTIPLIER) as u64;
        let mut swqos_bundle = bundle.clone();
        swqos_bundle.tip_amount = (swqos_bundle.tip_amount as f64 * crate::math_engine::SHADOW_TIP_MULTIPLIER) as u64;
        
        // Submit all three bundles concurrently to different endpoints
        let primary_future = self.submit_bundle_to_endpoint(
            &primary_bundle,
            &self.jito_primary_url,
            1.0, // No multiplier for primary
        );
        
        let relay_future = self.submit_bundle_to_endpoint(
            &relay_bundle,
            &self.jito_relay_url,
            crate::math_engine::SHADOW_TIP_MULTIPLIER, // Apply multiplier
        );
        
        let swqos_future = self.submit_bundle_to_endpoint(
            &swqos_bundle,
            &self.swqos_rpc_url,
            crate::math_engine::SHADOW_TIP_MULTIPLIER, // Apply multiplier
        );
        
        // Execute all submissions concurrently
        let (primary_result, relay_result, swqos_result) = tokio::join!(primary_future, relay_future, swqos_future);
        
        let mut signatures = Vec::new();
        if let Ok(sig) = primary_result {
            signatures.push(sig);
        }
        if let Ok(sig) = relay_result {
            signatures.push(sig);
        }
        if let Ok(sig) = swqos_result {
            signatures.push(sig);
        }
        
        // Create bundle group
        let bundle_group = BundleGroup {
            id: bundle_group_id,
            opportunities: vec![opportunity.clone()],
            bundles: vec![primary_bundle, relay_bundle, swqos_bundle],
            submitted_at_slot: self.slot_monitor.get_current_slot(),
        };
        
        // Increment total bundles sent counter
        self.stats.total_bundles_sent.fetch_add(1, Ordering::SeqCst);
        
        Ok(bundle_group)
    }

    /// Pack multiple opportunities into a single bundle (multi-trade bundles)
    pub fn pack_opportunities_into_bundle(
        &self,
        opportunities: &[ScoredOpportunity],
    ) -> Result<Vec<Bundle>, Box<dyn std::error::Error>> {
        let mut bundles = Vec::new();
        let mut current_bundle_transactions = Vec::new();
        let mut current_compute_units = 0u32;
        
        for opportunity in opportunities {
            // Create transaction for this opportunity
            let transaction = Transaction {
                instructions: vec![], // Would be filled with actual instructions
                compute_units: 100_000, // Estimated compute units per opportunity
                priority_fee: 1,
            };
            
            // Check if adding this transaction would exceed the compute unit limit
            if current_compute_units + transaction.compute_units > 400_000 {
                // Start a new bundle
                if !current_bundle_transactions.is_empty() {
                    bundles.push(Bundle {
                        transactions: current_bundle_transactions.clone(),
                        tip_accounts: vec![], // Placeholder
                        tip_amount: 0, // Would be calculated based on all opportunities
                        nonce: self.nonce_manager.get_nonce().into(),
                    });
                    current_bundle_transactions.clear();
                    current_compute_units = 0;
                }
            }
            
            current_bundle_transactions.push(transaction);
            current_compute_units += transaction.compute_units;
        }
        
        // Add the last bundle if there are remaining transactions
        if !current_bundle_transactions.is_empty() {
            bundles.push(Bundle {
                transactions: current_bundle_transactions,
                tip_accounts: vec![], // Placeholder
                tip_amount: 0, // Would be calculated based on all opportunities
                nonce: self.nonce_manager.get_nonce().into(),
            });
        }
        
        Ok(bundles)
    }

    /// Get statistics about bundle submissions
    pub fn get_stats(&self) -> (u64, u64, u64, u64) {
        (
            self.stats.total_bundles_sent.load(Ordering::SeqCst),
            self.stats.successful_bundles.load(Ordering::SeqCst),
            self.stats.simulation_failures.load(Ordering::SeqCst),
            self.stats.timeout_failures.load(Ordering::SeqCst),
        )
    }

    /// Check if the current slot leader is in the Jito validator set
    pub async fn is_current_leader_jito_validator(&self) -> Result<bool, Box<dyn std::error::Error>> {
        // This would query the current leader schedule and check if it's a Jito validator
        // For now, returning true as a placeholder
        Ok(true)
    }

    /// Perform leader check before submission
    pub async fn pre_submission_check(&self) -> Result<bool, Box<dyn std::error::Error>> {
        // Check if current leader is in Jito validator set
        let is_jito_leader = self.is_current_leader_jito_validator().await?;
        
        if !is_jito_leader {
            eprintln!("Current slot leader is not a Jito validator, skipping submission");
            return Ok(false);
        }
        
        Ok(true)
    }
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
    use std::sync::Arc;

    #[tokio::test]
    async fn test_jito_client_creation() {
        let slot_monitor = Arc::new(crate::slot_monitor::SlotMonitor::new());
        let nonce_manager = Arc::new(NonceManager::new());
        let iron_spider = Arc::new(IronSpider::new());

        let jito_client = JitoClient::new(
            "https://primary.jito.url".to_string(),
            "https://relay.jito.url".to_string(),
            "https://swqos.rpc.url".to_string(),
            iron_spider,
            nonce_manager,
            slot_monitor,
        );

        assert!(jito_client.is_ok());
    }
}