//! DEX-specific instruction encoding utilities
//! 
//! This module provides real instruction encodings for:
//! - Orca Whirlpools (program: `whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc`)
//! - Raydium CLMM (program: `CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK`)
//! - Meteora DLMM (program: `LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo`)

use solana_sdk::{pubkey::Pubkey, instruction::Instruction};

// ============================================================
// Program IDs
// ============================================================

/// Orca Whirlpools program ID
pub const ORCA_WHIRLPOOLS_PROGRAM_ID: &str = "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc";

/// Raydium CLMM program ID
pub const RAYDIUM_CLMM_PROGRAM_ID: &str = "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK";

/// Meteora DLMM program ID
pub const METEORA_DLMM_PROGRAM_ID: &str = "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo";

/// SPL Token program ID
pub const SPL_TOKEN_PROGRAM_ID: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";

/// Associated Token Account program ID
pub const ATA_PROGRAM_ID: &str = "ATokenGPvbdGVxr1b2hvZbsiqW5xL2QQqpYbHr8vK1";

/// Compute Budget program ID
pub const COMPUTE_BUDGET_PROGRAM_ID: &str = "ComputeBudget111111111111111111111111111111";

/// System program ID
pub const SYSTEM_PROGRAM_ID: &str = "11111111111111111111111111111111";

/// Jito tip account (one of the valid Jito fee accounts)
pub const JITO_TIP_ACCOUNT: &str = "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5";

// ============================================================
// Orca Whirlpools
// ============================================================

/// Orca Whirlpools swap instruction discriminator
/// Real Anchor discriminator for "global:swap" = SHA256("global:swap")[0..8]
/// Bytes: [0xf8, 0xc6, 0x9e, 0x91, 0xe1, 0x75, 0x87, 0xc8]
const ORCA_SWAP_DISCRIMINATOR: [u8; 8] = [0xf8, 0xc6, 0x9e, 0x91, 0xe1, 0x75, 0x87, 0xc8];

/// Accounts required for an Orca Whirlpools swap (in order per IDL)
/// Total: 11 accounts
pub const ORCA_SWAP_ACCOUNT_COUNT: usize = 11;

/// Encode an Orca Whirlpools swap instruction
/// 
/// Data layout (41 bytes total):
/// [discriminator: 8][amount: u64 LE][other_amount_threshold: u64 LE][sqrt_price_limit: u128 LE][amount_specified_is_input: bool]
///   0-7               8-15             16-23                    24-39                   40
/// 
/// Accounts (in order per IDL):
/// 0. token_program (readonly) - SPL Token program
/// 1. token_authority (readonly) - wallet authority (signer)
/// 2. whirlpool (readonly) - pool state account PDA
/// 3. token_owner_account_a (writable) - wallet's token A ATA
/// 4. token_vault_a (writable) - pool's token A vault
/// 5. token_owner_account_b (writable) - wallet's token B ATA
/// 6. token_vault_b (writable) - pool's token B vault
/// 7. tick_array0 (writable) - first tick array account
/// 8. tick_array1 (writable) - second tick array account
/// 9. tick_array2 (writable) - third tick array account
/// 10. oracle (readonly) - oracle PDA derived from whirlpool
pub fn encode_orca_whirlpool_swap(
    whirlpool: Pubkey,
    _token_mint_a: Pubkey,
    _token_mint_b: Pubkey,
    token_owner_account_a: Pubkey,
    token_owner_account_b: Pubkey,
    token_vault_a: Pubkey,
    token_vault_b: Pubkey,
    tick_array0: Pubkey,
    tick_array1: Pubkey,
    tick_array2: Pubkey,
    token_authority: Pubkey,
    amount: u64,
    other_amount_threshold: u64,
    sqrt_price_limit: u128,
    amount_specified_is_input: bool,
) -> Instruction {
    // Build instruction data: 41 bytes total
    // [discriminator: 8][amount: 8][other_amount_threshold: 8][sqrt_price_limit: 16][amount_specified_is_input: 1]
    let mut data = Vec::with_capacity(41);
    data.extend_from_slice(&ORCA_SWAP_DISCRIMINATOR);
    data.extend_from_slice(&amount.to_le_bytes());
    data.extend_from_slice(&other_amount_threshold.to_le_bytes());
    data.extend_from_slice(&sqrt_price_limit.to_le_bytes());
    data.push(if amount_specified_is_input { 1 } else { 0 });

    // Derive oracle pubkey from whirlpool
    let oracle = derive_orca_oracle(&whirlpool);

    Instruction {
        program_id: ORCA_WHIRLPOOLS_PROGRAM_ID.parse().unwrap(),
        accounts: vec![
            solana_sdk::instruction::AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID.parse().unwrap(), false),
            solana_sdk::instruction::AccountMeta::new_readonly(token_authority, false),
            solana_sdk::instruction::AccountMeta::new_readonly(whirlpool, false),
            solana_sdk::instruction::AccountMeta::new(token_owner_account_a, false),
            solana_sdk::instruction::AccountMeta::new(token_vault_a, false),
            solana_sdk::instruction::AccountMeta::new(token_owner_account_b, false),
            solana_sdk::instruction::AccountMeta::new(token_vault_b, false),
            solana_sdk::instruction::AccountMeta::new(tick_array0, false),
            solana_sdk::instruction::AccountMeta::new(tick_array1, false),
            solana_sdk::instruction::AccountMeta::new(tick_array2, false),
            solana_sdk::instruction::AccountMeta::new(oracle, false),
        ],
        data,
    }
}

/// Derive the oracle account address from whirlpool address
fn derive_orca_oracle(whirlpool: &Pubkey) -> Pubkey {
    // Oracle is a PDA: seed = ["oracle", whirlpool_bytes]
    let (oracle, _) = Pubkey::find_program_address(
        &[b"oracle", whirlpool.as_ref()],
        &ORCA_WHIRLPOOLS_PROGRAM_ID.parse().unwrap(),
    );
    oracle
}

// ============================================================
// Raydium CLMM
// ============================================================

/// Raydium CLMM swap instruction discriminator
/// Real Anchor discriminator for "swap" in Raydium CLMM program
/// Bytes: [0x79, 0xd1, 0x8f, 0x0d, 0x3a, 0xca, 0xc8, 0x7a]
const RAYDIUM_CLMM_SWAP_DISCRIMINATOR: [u8; 8] = [0x79, 0xd1, 0x8f, 0x0d, 0x3a, 0xca, 0xc8, 0x7a];

/// Accounts required for a Raydium CLMM swap (in order per IDL)
/// Total: 11 accounts
pub const RAYDIUM_CLMM_SWAP_ACCOUNT_COUNT: usize = 11;

/// Encode a Raydium CLMM swap instruction
/// 
/// Data layout (42 bytes total):
/// [discriminator: 8][amount_specified: u64 LE][other_amount_threshold: u64 LE][sqrt_price_limit: u128 LE][a_to_b: bool][user_id: u8]
///   0-7               8-15                    16-23                     24-39                   40       41
/// 
/// Accounts (in order per IDL):
/// 0. payer (writable) - transaction signer / user wallet
/// 1. amm_config (readonly) - AMM config account PDA
/// 2. pool_state (writable) - pool state account PDA
/// 3. input_token_account (writable) - user's input token account
/// 4. output_token_account (writable) - user's output token account
/// 5. input_vault (writable) - pool's input token vault
/// 6. output_vault (writable) - pool's output token vault
/// 7. tick_array (writable) - active tick array account
/// 8. observation_state (writable) - observation account
/// 9. token_program (readonly) - SPL Token program
/// 10. token_program_2022 (readonly) - Token-2022 program (can be same as token_program if using SPL Token)
pub fn encode_raydium_clmm_swap(
    payer: Pubkey,
    amm_config: Pubkey,
    pool_state: Pubkey,
    input_token_account: Pubkey,
    output_token_account: Pubkey,
    input_vault: Pubkey,
    output_vault: Pubkey,
    tick_array: Pubkey,
    observation_state: Pubkey,
    amount: u64,
    other_amount_threshold: u64,
    sqrt_price_limit: u128,
    a_to_b: bool,
    user_id: u8,
) -> Instruction {
    // Build instruction data: 42 bytes total
    // [discriminator: 8][amount_specified: 8][other_amount_threshold: 8][sqrt_price_limit: 16][a_to_b: 1][user_id: 1]
    let mut data = Vec::with_capacity(42);
    data.extend_from_slice(&RAYDIUM_CLMM_SWAP_DISCRIMINATOR);
    data.extend_from_slice(&amount.to_le_bytes());
    data.extend_from_slice(&other_amount_threshold.to_le_bytes());
    data.extend_from_slice(&sqrt_price_limit.to_le_bytes());
    data.push(if a_to_b { 1 } else { 0 });
    data.push(user_id);

    Instruction {
        program_id: RAYDIUM_CLMM_PROGRAM_ID.parse().unwrap(),
        accounts: vec![
            solana_sdk::instruction::AccountMeta::new(payer, true),
            solana_sdk::instruction::AccountMeta::new_readonly(amm_config, false),
            solana_sdk::instruction::AccountMeta::new(pool_state, false),
            solana_sdk::instruction::AccountMeta::new(input_token_account, false),
            solana_sdk::instruction::AccountMeta::new(output_token_account, false),
            solana_sdk::instruction::AccountMeta::new(input_vault, false),
            solana_sdk::instruction::AccountMeta::new(output_vault, false),
            solana_sdk::instruction::AccountMeta::new(tick_array, false),
            solana_sdk::instruction::AccountMeta::new(observation_state, false),
            solana_sdk::instruction::AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID.parse().unwrap(), false),
            solana_sdk::instruction::AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID.parse().unwrap(), false),
        ],
        data,
    }
}

// ============================================================
// Meteora DLMM
// ============================================================

/// Meteora DLMM swap instruction discriminator
/// Real Anchor discriminator for "swap" in Meteora DLMM program
/// Bytes: [0x9c, 0x0f, 0x30, 0xce, 0x4a, 0x87, 0x87, 0xe6]
const METEORA_DLMM_SWAP_DISCRIMINATOR: [u8; 8] = [0x9c, 0x0f, 0x30, 0xce, 0x4a, 0x87, 0x87, 0xe6];

/// Accounts required for a Meteora DLMM swap (in order per IDL)
/// Total: 12 accounts
pub const METEORA_DLMM_SWAP_ACCOUNT_COUNT: usize = 12;

/// Encode a Meteora DLMM swap instruction
/// 
/// Data layout (40 bytes total):
/// [discriminator: 8][amount: u64 LE][other_amount_threshold: u64 LE][sqrt_price_limit: u128 LE]
///   0-7               8-15             16-23                    24-39
/// 
/// Accounts (in order per IDL):
/// 0. position (writable) - position account (PDA, must be first)
/// 1. lb_pair (writable) - LB pair state account
/// 2. bin_array_bitmap (writable) - bin array bitmap extension
/// 3. reserve_x (writable) - reserve X token account
/// 4. reserve_y (writable) - reserve Y token account
/// 5. user_token_x (writable) - user's token X account
/// 6. user_token_y (writable) - user's token Y account
/// 7. token_x (readonly) - token X mint
/// 8. token_y (readonly) - token Y mint
/// 9. token_program (readonly) - SPL Token program
/// 10. event_authority (readonly) - event authority PDA
/// 11. program (readonly) - Meteora DLMM program ID (itself)
pub fn encode_meteora_dlmm_swap(
    position: Pubkey,
    lb_pair: Pubkey,
    bin_array_bitmap: Pubkey,
    reserve_x: Pubkey,
    reserve_y: Pubkey,
    user_token_x: Pubkey,
    user_token_y: Pubkey,
    token_x: Pubkey,
    token_y: Pubkey,
    amount_in: u64,
    other_amount_threshold: u64,
    sqrt_price_limit: u128,
) -> Instruction {
    // Build instruction data: 40 bytes total
    // [discriminator: 8][amount: 8][other_amount_threshold: 8][sqrt_price_limit: 16]
    let mut data = Vec::with_capacity(40);
    data.extend_from_slice(&METEORA_DLMM_SWAP_DISCRIMINATOR);
    data.extend_from_slice(&amount_in.to_le_bytes());
    data.extend_from_slice(&other_amount_threshold.to_le_bytes());
    data.extend_from_slice(&sqrt_price_limit.to_le_bytes());

    // Derive event_authority PDA
    let (event_authority, _) = Pubkey::find_program_address(
        &[b"__event_authority"],
        &METEORA_DLMM_PROGRAM_ID.parse().unwrap(),
    );

    Instruction {
        program_id: METEORA_DLMM_PROGRAM_ID.parse().unwrap(),
        accounts: vec![
            solana_sdk::instruction::AccountMeta::new(position, false),
            solana_sdk::instruction::AccountMeta::new(lb_pair, false),
            solana_sdk::instruction::AccountMeta::new(bin_array_bitmap, false),
            solana_sdk::instruction::AccountMeta::new(reserve_x, false),
            solana_sdk::instruction::AccountMeta::new(reserve_y, false),
            solana_sdk::instruction::AccountMeta::new(user_token_x, false),
            solana_sdk::instruction::AccountMeta::new(user_token_y, false),
            solana_sdk::instruction::AccountMeta::new_readonly(token_x, false),
            solana_sdk::instruction::AccountMeta::new_readonly(token_y, false),
            solana_sdk::instruction::AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID.parse().unwrap(), false),
            solana_sdk::instruction::AccountMeta::new_readonly(event_authority, false),
            solana_sdk::instruction::AccountMeta::new_readonly(METEORA_DLMM_PROGRAM_ID.parse().unwrap(), false),
        ],
        data,
    }
}

// ============================================================
// Common Instructions
// ============================================================

/// Create a ComputeBudget SetComputeUnitLimit instruction
/// 
/// Sets the maximum compute units for the transaction.
pub fn create_compute_budget_set_limit(units: u32) -> Instruction {
    // Instruction discriminator for SetComputeUnitLimit is [0x02]
    // followed by 4 bytes for units (little-endian u32)
    let mut data = Vec::with_capacity(5);
    data.push(0x02);
    data.extend_from_slice(&units.to_le_bytes());

    Instruction {
        program_id: COMPUTE_BUDGET_PROGRAM_ID.parse().unwrap(),
        accounts: vec![],
        data,
    }
}

/// Create a ComputeBudget SetComputeUnitPrice instruction
/// 
/// Sets the priority fee in micro-lamports per compute unit.
pub fn create_compute_budget_set_price(micro_lamports: u64) -> Instruction {
    // Instruction discriminator for SetComputeUnitPrice is [0x03]
    // followed by 8 bytes for micro_lamports (little-endian u64)
    let mut data = Vec::with_capacity(9);
    data.push(0x03);
    data.extend_from_slice(&micro_lamports.to_le_bytes());

    Instruction {
        program_id: COMPUTE_BUDGET_PROGRAM_ID.parse().unwrap(),
        accounts: vec![],
        data,
    }
}

/// Create a tip transfer instruction to Jito
/// 
/// Transfers SOL to one of the Jito tip accounts.
pub fn create_jito_tip_instruction(
    from_pubkey: Pubkey,
    tip_amount: u64,
) -> Instruction {
    // System program Transfer instruction discriminator is [0x02]
    // followed by 8 bytes for lamports (little-endian u64)
    let mut data = Vec::with_capacity(9);
    data.push(0x02);
    data.extend_from_slice(&tip_amount.to_le_bytes());

    Instruction {
        program_id: SYSTEM_PROGRAM_ID.parse().unwrap(),
        accounts: vec![
            solana_sdk::instruction::AccountMeta::new(from_pubkey, false),
            solana_sdk::instruction::AccountMeta::new(JITO_TIP_ACCOUNT.parse().unwrap(), false),
        ],
        data,
    }
}

/// Create an Associated Token Account create instruction (idempotent)
/// 
/// Creates an ATA for the given mint and owner, or returns existing.
pub fn create_ata_instruction(
    mint: Pubkey,
    owner: Pubkey,
    payer: Pubkey,
) -> Instruction {
    let ata = spl_associated_token_account::get_associated_token_address(&owner, &mint);

    Instruction {
        program_id: ATA_PROGRAM_ID.parse().unwrap(),
        accounts: vec![
            solana_sdk::instruction::AccountMeta::new(payer, false),
            solana_sdk::instruction::AccountMeta::new(ata, false),
            solana_sdk::instruction::AccountMeta::new_readonly(owner, false),
            solana_sdk::instruction::AccountMeta::new_readonly(mint, false),
            solana_sdk::instruction::AccountMeta::new_readonly(SYSTEM_PROGRAM_ID.parse().unwrap(), false),
            solana_sdk::instruction::AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID.parse().unwrap(), false),
        ],
        data: vec![0], // Create instruction
    }
}

// ============================================================
// Jito Tip Accounts (valid addresses for mainnet)
// ============================================================

/// List of valid Jito tip accounts on mainnet
pub const JITO_TIP_ACCOUNTS: [&str; 4] = [
    "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
    "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
    "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
    "ADaUMid9yfUytqMBgopwjb2DTLSokTSzkc1zt6DPGfp",
];

/// Get a random Jito tip account
pub fn get_random_jito_tip_account() -> &'static str {
    use rand::seq::SliceRandom;
    JITO_TIP_ACCOUNTS.choose(&mut rand::thread_rng()).unwrap_or(&JITO_TIP_ACCOUNTS[0])
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_sdk::pubkey::Pubkey;

    #[test]
    fn test_orca_swap_encoding() {
        let whirlpool = Pubkey::new_unique();
        let token_mint_a = Pubkey::new_unique();
        let token_mint_b = Pubkey::new_unique();
        let token_owner_account_a = Pubkey::new_unique();
        let token_owner_account_b = Pubkey::new_unique();
        let token_vault_a = Pubkey::new_unique();
        let token_vault_b = Pubkey::new_unique();
        let tick_array0 = Pubkey::new_unique();
        let tick_array1 = Pubkey::new_unique();
        let tick_array2 = Pubkey::new_unique();
        let token_authority = Pubkey::new_unique();

        let instruction = encode_orca_whirlpool_swap(
            whirlpool,
            token_mint_a,
            token_mint_b,
            token_owner_account_a,
            token_owner_account_b,
            token_vault_a,
            token_vault_b,
            tick_array0,
            tick_array1,
            tick_array2,
            token_authority,
            1_000_000,       // amount
            900_000,         // other_amount_threshold
            0,               // sqrt_price_limit (no limit)
            true,            // amount_specified_is_input
        );

        assert_eq!(instruction.program_id, ORCA_WHIRLPOOLS_PROGRAM_ID.parse().unwrap());
        assert_eq!(instruction.accounts.len(), 11);
        assert_eq!(instruction.data.len(), 41); // 8 + 8 + 8 + 16 + 1
        assert_eq!(&instruction.data[0..8], &ORCA_SWAP_DISCRIMINATOR);
    }

    #[test]
    fn test_raydium_clmm_swap_encoding() {
        let payer = Pubkey::new_unique();
        let amm_config = Pubkey::new_unique();
        let pool_state = Pubkey::new_unique();
        let input_token_account = Pubkey::new_unique();
        let output_token_account = Pubkey::new_unique();
        let input_vault = Pubkey::new_unique();
        let output_vault = Pubkey::new_unique();
        let tick_array = Pubkey::new_unique();
        let observation_state = Pubkey::new_unique();

        let instruction = encode_raydium_clmm_swap(
            payer,
            amm_config,
            pool_state,
            input_token_account,
            output_token_account,
            input_vault,
            output_vault,
            tick_array,
            observation_state,
            1_000_000,       // amount
            900_000,         // other_amount_threshold
            0,               // sqrt_price_limit (no limit)
            true,            // a_to_b
            0,               // user_id
        );

        assert_eq!(instruction.program_id, RAYDIUM_CLMM_PROGRAM_ID.parse().unwrap());
        assert_eq!(instruction.accounts.len(), 11);
        assert_eq!(instruction.data.len(), 42); // 8 + 8 + 8 + 16 + 1 + 1
    }

    #[test]
    fn test_meteora_dlmm_swap_encoding() {
        let position = Pubkey::new_unique();
        let lb_pair = Pubkey::new_unique();
        let bin_array_bitmap = Pubkey::new_unique();
        let reserve_x = Pubkey::new_unique();
        let reserve_y = Pubkey::new_unique();
        let user_token_x = Pubkey::new_unique();
        let user_token_y = Pubkey::new_unique();
        let token_x = Pubkey::new_unique();
        let token_y = Pubkey::new_unique();

        let instruction = encode_meteora_dlmm_swap(
            position,
            lb_pair,
            bin_array_bitmap,
            reserve_x,
            reserve_y,
            user_token_x,
            user_token_y,
            token_x,
            token_y,
            1_000_000,       // amount_in
            900_000,         // other_amount_threshold
            0,               // sqrt_price_limit (no limit)
        );

        assert_eq!(instruction.program_id, METEORA_DLMM_PROGRAM_ID.parse().unwrap());
        assert_eq!(instruction.accounts.len(), 12); // 12 accounts
        assert_eq!(instruction.data.len(), 40); // 8 + 8 + 8 + 16
    }

    #[test]
    fn test_compute_budget_instructions() {
        let limit = create_compute_budget_set_limit(400_000);
        assert_eq!(limit.program_id, COMPUTE_BUDGET_PROGRAM_ID.parse().unwrap());
        assert_eq!(limit.data.len(), 5);
        assert_eq!(limit.data[0], 0x02);

        let price = create_compute_budget_set_price(1);
        assert_eq!(price.program_id, COMPUTE_BUDGET_PROGRAM_ID.parse().unwrap());
        assert_eq!(price.data.len(), 9);
        assert_eq!(price.data[0], 0x03);
    }

    #[test]
    fn test_jito_tip_instruction() {
        let from = Pubkey::new_unique();
        let tip = create_jito_tip_instruction(from, 100_000);

        assert_eq!(tip.program_id, SYSTEM_PROGRAM_ID.parse().unwrap());
        assert_eq!(tip.accounts.len(), 2);
        assert_eq!(tip.data.len(), 9);
        assert_eq!(tip.data[0], 0x02);
    }
}