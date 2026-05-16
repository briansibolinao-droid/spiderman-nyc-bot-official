use std::sync::{Arc, atomic::{AtomicU64, Ordering}};
use std::time::Duration;
use tokio::time::timeout;
use serde_json::json;
use solana_sdk::pubkey::Pubkey;
use base64::Engine;

use crate::math_engine::{ScoredOpportunity, DexType};
use crate::iron_spider::IronSpider;
use crate::nonce_manager::NonceManager;
use crate::slot_monitor::SlotMonitor;
use crate::dex_utils::{
    encode_orca_whirlpool_swap,
    encode_raydium_clmm_swap,
    encode_meteora_dlmm_swap,
    create_compute_budget_set_limit,
    create_compute_budget_set_price,
    create_jito_tip_instruction,
    create_ata_instruction,
    get_random_jito_tip_account,
    ORCA_WHIRLPOOLS_PROGRAM_ID,
    RAYDIUM_CLMM_PROGRAM_ID,
    METEORA_DLMM_PROGRAM_ID,
};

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
    pub async fn construct_bundle(
        &self,
        opportunity: &ScoredOpportunity,
        input_lamports: u64,
        tip_lamports: u64,
        wallet_pubkey: Pubkey,
    ) -> Bundle {
        // Get a nonce for this bundle
        let nonce = self.nonce_manager.get_nonce().await;
        
        let mut instructions = Vec::new();
        
        // 1. ComputeBudget: Set compute unit limit to 400k
        let cu_limit_ix = create_compute_budget_set_limit(400_000);
        instructions.push(instruction_to_internal(cu_limit_ix));
        
        // 2. ComputeBudget: Set compute unit price to 1 micro-lamport
        let cu_price_ix = create_compute_budget_set_price(1);
        instructions.push(instruction_to_internal(cu_price_ix));
        
        // 3. Create ATA (idempotent) - only if needed
        // Parse token mint from pool key (simplified - in production, get from pool state)
        let token_mint = opportunity.pool_key.parse::<Pubkey>().unwrap_or_default();
        let ata_ix = create_ata_instruction(token_mint, wallet_pubkey, wallet_pubkey);
        instructions.push(instruction_to_internal(ata_ix));
        
        // 4. Swap Leg 1: Input -> Intermediate
        let leg1_ix = self.create_real_swap_instruction(
            opportunity,
            input_lamports,
            0, // No minimum for leg 1 (we're buying)
            true, // a_to_b
            wallet_pubkey,
        );
        instructions.push(leg1_ix);
        
        // 5. Swap Leg 2 with explicit net profit threshold
        let net_profit_lamports = opportunity.profit_lamports;
        let output_threshold = input_lamports + net_profit_lamports;
        
        let leg2_ix = self.create_real_swap_instruction(
            opportunity,
            0, // Amount is determined by leg 1 output
            output_threshold, // other_amount_threshold = Input + net_profit
            false, // b_to_a
            wallet_pubkey,
        );
        instructions.push(leg2_ix);
        
        // 6. Transfer tip to Jito
        let tip_ix = create_jito_tip_instruction(wallet_pubkey, tip_lamports);
        instructions.push(instruction_to_internal(tip_ix));
        
        Bundle {
            transactions: vec![Transaction {
                instructions,
                compute_units: 400_000,
                priority_fee: 1,
            }],
            tip_accounts: vec![get_random_jito_tip_account().to_string()],
            tip_amount: tip_lamports,
            nonce: Some(nonce),
        }
    }

    /// Create a real swap instruction using dex_utils
    fn create_real_swap_instruction(
        &self,
        opportunity: &ScoredOpportunity,
        amount_in: u64,
        other_amount_threshold: u64,
        a_to_b: bool,
        wallet_pubkey: Pubkey,
    ) -> Instruction {
        let pool_pubkey = opportunity.pool_key.parse::<Pubkey>().unwrap_or_default();
        
        match opportunity.dex {
            DexType::Orca => {
                // Derive tick array PDAs from whirlpool
                let tick_array0 = derive_orca_tick_array(&pool_pubkey, 0);
                let tick_array1 = derive_orca_tick_array(&pool_pubkey, 1);
                let tick_array2 = derive_orca_tick_array(&pool_pubkey, 2);
                
                // Token vaults are PDAs of the whirlpool
                let token_vault_a = derive_orca_vault(&pool_pubkey, 0);
                let token_vault_b = derive_orca_vault(&pool_pubkey, 1);
                
                // User ATAs
                let token_mint_a = derive_token_mint(&pool_pubkey, 0);
                let token_mint_b = derive_token_mint(&pool_pubkey, 1);
                let user_ata_a = spl_associated_token_account::get_associated_token_address(
                    &wallet_pubkey, &token_mint_a
                );
                let user_ata_b = spl_associated_token_account::get_associated_token_address(
                    &wallet_pubkey, &token_mint_b
                );
                
                let ix = encode_orca_whirlpool_swap(
                    pool_pubkey,
                    token_mint_a,
                    token_mint_b,
                    user_ata_a,
                    user_ata_b,
                    token_vault_a,
                    token_vault_b,
                    tick_array0,
                    tick_array1,
                    tick_array2,
                    wallet_pubkey,
                    amount_in,
                    other_amount_threshold,
                    a_to_b,
                );
                instruction_to_internal(ix)
            },
            DexType::Raydium => {
                // Derive Raydium CLMM accounts
                let amm_config = derive_raydium_amm_config(&pool_pubkey);
                let input_vault = derive_raydium_vault(&pool_pubkey, 0);
                let output_vault = derive_raydium_vault(&pool_pubkey, 1);
                let tick_array = derive_raydium_tick_array(&pool_pubkey);
                let observation_state = derive_raydium_observation(&pool_pubkey);
                
                let token_mint_a = derive_token_mint(&pool_pubkey, 0);
                let token_mint_b = derive_token_mint(&pool_pubkey, 1);
                let user_ata_a = spl_associated_token_account::get_associated_token_address(
                    &wallet_pubkey, &token_mint_a
                );
                let user_ata_b = spl_associated_token_account::get_associated_token_address(
                    &wallet_pubkey, &token_mint_b
                );
                
                let ix = encode_raydium_clmm_swap(
                    wallet_pubkey,
                    amm_config,
                    pool_pubkey,
                    user_ata_a,
                    user_ata_b,
                    input_vault,
                    output_vault,
                    tick_array,
                    observation_state,
                    amount_in,
                    other_amount_threshold,
                    a_to_b,
                );
                instruction_to_internal(ix)
            },
            DexType::Meteora => {
                // Derive Meteora DLMM accounts
                let position = pool_pubkey; // use pool as position placeholder
                let bin_array_bitmap = derive_meteora_bitmap(&pool_pubkey);
                let reserve_x = derive_meteora_reserve(&pool_pubkey, 0);
                let reserve_y = derive_meteora_reserve(&pool_pubkey, 1);
                
                let token_mint_a = derive_token_mint(&pool_pubkey, 0);
                let token_mint_b = derive_token_mint(&pool_pubkey, 1);
                let user_ata_a = spl_associated_token_account::get_associated_token_address(
                    &wallet_pubkey, &token_mint_a
                );
                let user_ata_b = spl_associated_token_account::get_associated_token_address(
                    &wallet_pubkey, &token_mint_b
                );
                
                let ix = encode_meteora_dlmm_swap(
                    position,
                    pool_pubkey,
                    bin_array_bitmap,
                    reserve_x,
                    reserve_y,
                    user_ata_a,
                    user_ata_b,
                    token_mint_a,
                    token_mint_b,
                    amount_in,
                    other_amount_threshold,
                    0, // sqrt_price_limit (no limit)
                );
                instruction_to_internal(ix)
            },
        }
    }

    /// Pre-submission simulation to catch stale-state failures
    pub async fn simulate_bundle(&self, bundle: &Bundle) -> Result<bool, Box<dyn std::error::Error>> {
        // Get the latest blockhash for simulation
        let blockhash_response = self.http_client
            .get(format!("{}/getLatestBlockhash", self.swqos_rpc_url))
            .send()
            .await?;

        let blockhash_data: serde_json::Value = blockhash_response.json().await?;
        let _blockhash = blockhash_data["result"]["value"]["blockhash"]
            .as_str()
            .ok_or("Failed to get blockhash")?;

        // Prepare simulation request
        let simulation_request = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "simulateTransaction",
            "params": [
                base64::prelude::BASE64_STANDARD.encode(&self.serialize_bundle_transactions(&bundle.transactions)), // Serialized transaction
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
        
        for _opportunity in opportunities {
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
                        nonce: Some("placeholder_nonce".to_string()),
                    });
                    current_bundle_transactions.clear();
                    current_compute_units = 0;
                }
            }
            
            current_compute_units += transaction.compute_units;
            current_bundle_transactions.push(transaction);
        }
        
        // Add the last bundle if there are remaining transactions
        if !current_bundle_transactions.is_empty() {
            bundles.push(Bundle {
                transactions: current_bundle_transactions,
                tip_accounts: vec![], // Placeholder
                tip_amount: 0, // Would be calculated based on all opportunities
                nonce: Some("placeholder_nonce".to_string()),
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

/// Convert a solana_sdk::Instruction to our internal Instruction type
fn instruction_to_internal(ix: solana_sdk::instruction::Instruction) -> Instruction {
    Instruction {
        program_id: ix.program_id.to_string(),
        accounts: ix.accounts.iter().map(|a| a.pubkey.to_string()).collect(),
        data: ix.data,
    }
}

// ============================================================
// Account derivation helpers (simplified for compilation)
// In production, these would query on-chain state or use proper PDA seeds
// ============================================================

fn derive_orca_tick_array(whirlpool: &Pubkey, index: u32) -> Pubkey {
    let seed = format!("tick_array_{}", index);
    let (pda, _) = Pubkey::find_program_address(
        &[b"tick_array", whirlpool.as_ref(), &index.to_le_bytes()],
        &ORCA_WHIRLPOOLS_PROGRAM_ID.parse().unwrap(),
    );
    let _ = seed; // suppress warning
    pda
}

fn derive_orca_vault(whirlpool: &Pubkey, index: u32) -> Pubkey {
    let (pda, _) = Pubkey::find_program_address(
        &[b"vault", whirlpool.as_ref(), &index.to_le_bytes()],
        &ORCA_WHIRLPOOLS_PROGRAM_ID.parse().unwrap(),
    );
    pda
}

fn derive_raydium_amm_config(_pool: &Pubkey) -> Pubkey {
    // Raydium has a global amm_config account
    "E64NGkDLLBQ2YiSo2PpbHLKMt2ycK5MB15RBd1J7g11F".parse().unwrap()
}

fn derive_raydium_vault(pool: &Pubkey, index: u32) -> Pubkey {
    let (pda, _) = Pubkey::find_program_address(
        &[b"vault", pool.as_ref(), &index.to_le_bytes()],
        &RAYDIUM_CLMM_PROGRAM_ID.parse().unwrap(),
    );
    pda
}

fn derive_raydium_tick_array(pool: &Pubkey) -> Pubkey {
    let (pda, _) = Pubkey::find_program_address(
        &[b"tick_array", pool.as_ref()],
        &RAYDIUM_CLMM_PROGRAM_ID.parse().unwrap(),
    );
    pda
}

fn derive_raydium_observation(pool: &Pubkey) -> Pubkey {
    let (pda, _) = Pubkey::find_program_address(
        &[b"observation", pool.as_ref()],
        &RAYDIUM_CLMM_PROGRAM_ID.parse().unwrap(),
    );
    pda
}

fn derive_meteora_bitmap(pool: &Pubkey) -> Pubkey {
    let (pda, _) = Pubkey::find_program_address(
        &[b"bin_array_bitmap", pool.as_ref()],
        &METEORA_DLMM_PROGRAM_ID.parse().unwrap(),
    );
    pda
}

fn derive_meteora_reserve(pool: &Pubkey, index: u32) -> Pubkey {
    let (pda, _) = Pubkey::find_program_address(
        &[b"reserve", pool.as_ref(), &index.to_le_bytes()],
        &METEORA_DLMM_PROGRAM_ID.parse().unwrap(),
    );
    pda
}

fn derive_token_mint(pool: &Pubkey, index: u32) -> Pubkey {
    // In production, this would read the pool state to get actual mint addresses
    // For now, derive a deterministic pubkey from pool + index
    let mut seed = pool.to_bytes().to_vec();
    seed.extend_from_slice(&index.to_le_bytes());
    Pubkey::new_from_array({
        let mut arr = [0u8; 32];
        let hash = solana_sdk::hash::hash(&seed);
        arr.copy_from_slice(hash.as_ref());
        arr
    })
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