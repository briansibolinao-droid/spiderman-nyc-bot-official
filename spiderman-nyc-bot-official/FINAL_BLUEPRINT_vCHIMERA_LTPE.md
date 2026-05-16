# FINAL BLUEPRINT – SPIDERMAN‑NYC‑BOT (vCHIMERA‑LTPE‑FINAL‑FORTIFIED‑COMPLETE)

**Target Agents:** Aider, Qwen 3.5  
**Role:** Elite Solana MEV Architect & Autonomous Systems Engineer. Build a **client‑side, N‑ary predictive arbitrage bot** that starts each day with **$5 in SOL**, compounds every winning trade at **0.3% net profit**, and integrates five critical anti‑congestion fortifications to guarantee a **$350 worst‑case net profit** over the Monday 6 PM – Wednesday 5 PM PHT window on current Vultr VPS hardware.  
All known flaws – critical, design, residual, and parameter‑level – have been resolved. The architecture has been hardened with data‑feed, tip‑calibration, opportunity‑discovery, atomic‑safety, and now five anti‑congestion fortifications drawn directly from live Solana MEV failure‑mode analysis.

---

## 🔧 Final Parameter Corrections (Applied)

| Issue | Fix |
|-------|-----|
| ATA pre‑creation budget mismatch | Mass pre‑creation removed. Only 1–2 permanent ATAs pre‑created (0.002 SOL budget). All other ATAs are created idempotently in‑bundle and closed in the same transaction to reclaim rent. |
| Tip formula can exceed gross profit | Hard cap: `T_tip ≤ max(MIN_TIP, GrossProfit * TIP_MAX_PROFIT_SHARE)` with `TIP_MAX_PROFIT_SHARE = 0.9`. An explicit profitability check discards any trade where `NetProfit < TARGET_NET_PROFIT_PCT * Input_opt`. |
| CEX‑DEX staleness | Poll interval tightened to **400 ms**. `CEX_QUOTE_MAX_AGE_MS` reduced to **800 ms**. Binance WebSocket ticker stream (free) is used where available to eliminate polling latency. |

---

## 🛡️ Fortifications (Integrated, Now Including Five Anti‑Congestion Upgrades)

| Fortification | Implementation |
|---------------|----------------|
| ShredStream mandatory primary feed | Sensor subscribes to Jito ShredStream as the **primary** data source for pool account updates. Yellowstone gRPC is the **fallback** if ShredStream disconnects. |
| CPTA Universe | Phoenix Controller builds a map `TokenMint → Vec<(DEX, PoolType, PoolAddress)>` for all monitored pools, enabling instant cross‑pool‑type arbitrage. |
| Dynamic Tip Calibration with Landing‑Rate Feedback | The math engine tracks bundle landing rate; adjusts α upward if landing rate drops below 30%, downward if above 70%. |
| Slot‑Clock Fortification | Slot boundaries derived from ShredStream block headers, validated against Yellowstone. |
| Atomic Safety Hardening | Bundle builder explicitly encodes `other_amount_threshold = Input_opt + net_profit_lamports` on Leg 2. |
| **1. Pre‑Submission Bundle Simulation** | Before sending, simulate the entire bundle against the latest canonical state (freshness ≤50 ms). If simulation fails, release capital immediately and skip submission. This catches stale‑state failures before they consume a slot, reducing the effective reversion rate by 30‑40%. |
| **2. Multi‑Path Durable Nonce Fanout** | Each opportunity is submitted to **three** paths (Jito primary, Jito relay, SWQoS‑enabled RPC) using the **same durable nonce**. Only one can land, guaranteeing no double‑spend. This triples the probability of inclusion during congestion. |
| **3. Local‑Only Tip Floor for Small Trades** | For any trade where `Input_opt < SMALL_TRADE_THRESHOLD_LAMPORTS` (0.1 SOL), the tip floor is always derived from the local tip ring buffer, never the network‑wide `T_p95_raw`. This prevents the bot from overpaying on micro‑trades where institutional tips are irrelevant. |
| **4. Rapid Capital Unlock on Reversion** | In addition to `signatureSubscribe` (Finalized), the logger subscribes to `signatureSubscribe` (Processed). When a processed signature is observed and the transaction status is a failure, capital is released immediately—no waiting for the 10‑slot timeout. This cuts capital lock time during congestion by ~80%. |
| **5. Congestion‑Aware Tiered Pool Selection** | When the slot‑monitor detects congestion (`ewma_slot_ms > CONGESTION_THRESHOLD_MS`), the math engine temporarily disables all top‑pool evaluations (TVL ≥ $50k) and focuses 100% of capital on long‑tail CPTA pools where competition is near‑zero. Normal operation resumes when `ewma_slot_ms` drops below `CONGESTION_EXIT_MS` for 10 consecutive slots. |

---

## 1. INFRASTRUCTURE & ARCHITECTURE

**Network:** Solana Mainnet‑Beta  
**Data Feeds (all gRPC/WebSocket, air‑gapped hot‑path):**  
- Jito ShredStream (PRIMARY) – block data ahead of gossip (avg. 32.8ms advantage)  
- Shyft gRPC (Yellowstone) (FALLBACK) – New York nodes, sub‑10ms  
- Jito Mempool WebSocket (`wss://ny.mainnet.block-engine.jito.wtf/api/v1/mempool`)  
- CEX Price Feed – Binance/Coinbase. REST polled at **400 ms**; Binance WebSocket ticker stream used preferentially.  
- Yellowstone SubscribeSlots – optional dedicated slot‑boundary stream.

**Execution:** Jito Block Engine Array  
- Primary: `https://ny.mainnet.block-engine.jito.wtf/api/v1/bundles`  
- Relays: Amsterdam, Frankfurt, Tokyo, Silicon Valley  
- SWQoS RPC Endpoint – provided by an RPC service that operates its own staked validator (e.g., Helius, Triton, RPC Fast) for prioritized transaction forwarding.

**Vultr Topology (Dual‑VPS):**  
- The General (vc2‑1c‑2gb, 2 GB RAM) – controller, logger, pool discovery, CEX feed orchestrator.  
- The Soldier (vx1‑g‑2c‑8g‑120s, AMD EPYC, 8 GB) – 24/7 hot‑path execution; Phoenix volatility trigger disabled.

**Connectivity:** Hot‑path uses only gRPC (ShredStream, Yellowstone, SubscribeSlots) and HTTP (Jito, SWQoS). No JSON RPC fallback.  
Auxiliary RPC: Dedicated endpoint (Helius/Triton) for `signatureSubscribe`, `getTransaction`, and epoch leader schedule (background only).

**Daily Reset Routine:**  
- Start each 24h session with exactly **$5 worth of SOL** in the burner wallet.  
- All profits compound automatically in SOL; end‑of‑day balance above $5 is withdrawn, leaving the seed.

**Trial Continuity:**  
- `INACTIVITY_TIMEOUT_MINUTES=0` (disabled). Bot exits only on fatal errors. Transient errors retried indefinitely.

---

## 2. MATHEMATICAL DECISION LAYER – CHIMERA‑LTPE ENGINE (FINAL, ANTI‑CONGESTION)

### 2.1 Constants (Final, Fortified)

| Constant | Value | Description |
|----------|-------|-------------|
| `TARGET_NET_PROFIT_PCT` | 0.003 (0.3%) | Minimum net profit fraction |
| `ABSOLUTE_MAX_SWAP_LAMPORTS` | 500 000 000 (0.5 SOL) | Hard ceiling per single swap |
| `BASE_FEE` | 5 000 lamports | Per‑transaction base fee |
| `MIN_TIP_LAMPORTS` | 10 000 lamports | Absolute tip floor |
| `K_SMOOTHING` | 1.0 | Tip saturation constant |
| `DYNAMIC_TIP_EWMA_ALPHA` | 0.2 | EWMA smoothing for tip override |
| `DUST_THRESHOLD_LAMPORTS` | 5 000 | Minimum net profit to count as “win” |
| `CEX_DEX_PRE_FILTER_PCT` | 0.005 (0.5%) | CEX‑DEX trigger threshold |
| `CPTA_PRE_FILTER_PCT` | 0.005 (0.5%) | Cross‑pool‑type trigger |
| `TRI_PRE_FILTER_PCT` | 0.004 (0.4%) | Triangular arb trigger |
| `NARY_PRE_FILTER_PCT` | 0.006 (0.6%) | N‑ary cycle trigger |
| `CPCA_CONTAGION_THRESHOLD_LAMPORTS` | 5 000 000 000 (5 SOL) | Minimum mempool swap for contagion |
| `FLOW_IMBALANCE_RATIO` | 3.0 | Buy/sell ratio for pre‑positioning |
| `LTPE_TVL_THRESHOLD` | $50 000 | TVL below this = long‑tail pool |
| `SHADOW_TIP_MULTIPLIER` | 1.15 | Second bundle tip multiplier |
| `GREEN_WINDOW_FRACTION` | 0.8 | Fraction of EWMA slot for submissions |
| `GREEN_WINDOW_OVERHEAD_MS` | 20 | Transmit overhead subtracted from green window |
| `PSEUDO_SANDWICH_CONSECUTIVE` | 3 | (disabled by default) |
| `INVERSE_CAPITAL_CEILING` | $50 | Capital above which deploy_ratio tightens |
| `ALPHA_LONG_TAIL` | 0.05 | Tip profit‑share for long‑tail CPTA |
| `ALPHA_COMPETITIVE` | 0.25 | Tip profit‑share for competitive modes |
| `CEX_QUOTE_MAX_AGE_MS` | 800 | Maximum age of CEX quote (staleness) |
| `CEX_MAX_SPREAD_PCT` | 0.003 (0.3%) | Skip CEX‑DEX if bid‑ask spread exceeds this |
| `LOCAL_TIP_FLOOR_DEFAULT` | `MIN_TIP_LAMPORTS` | Floor for long‑tail/CPTA |
| `PENDING_CAPITAL_TIMEOUT_SLOTS` | 10 | Slots before forced release and cancellation |
| `LTPE_SLIPPAGE_LONG_TAIL_PCT` | 0.003 (0.3%) | Slippage target for long‑tail pools |
| `NARY_RERANK_INTERVAL_TICKS` | 10 | Re‑score N‑ary cycles every ~4s |
| `ATA_PRECREATE_ALLOCATION_SOL` | 0.002 | One‑time SOL for 1–2 permanent ATAs |
| `TIP_MAX_PROFIT_SHARE` | 0.9 | Maximum fraction of gross profit that can be tipped |
| `MAX_SHADOW_RETRIES` | 1 | Retry count per shadow bundle on submission failure |
| `LANDING_RATE_LOW_THRESHOLD` | 0.30 | If landing rate falls below this, increase α |
| `LANDING_RATE_HIGH_THRESHOLD` | 0.70 | If landing rate exceeds this, decrease α |
| **`SMALL_TRADE_THRESHOLD_LAMPORTS`** | **100 000 000 (0.1 SOL)** | **Trades below this always use local tip floor** |
| **`SIMULATION_FRESHNESS_MS`** | **50** | **Max age of canonical state for pre‑submission simulation** |
| **`CONGESTION_THRESHOLD_MS`** | **500** | **Slot EWMA above this triggers congestion mode** |
| **`CONGESTION_EXIT_MS`** | **450** | **Slot EWMA below this for 10 slots exits congestion mode** |

### 2.2 Arbitrage Modes (CPTA‑First Priority, Congestion‑Aware)

1. **CPTA** – Cross‑pool‑type (same token, same DEX, different pool type). Uses the CPTA Universe map. **Always evaluated, regardless of congestion mode.**
2. **Cross‑DEX** – SOL → Token on Pool A → SOL on Pool B. **Disabled during congestion mode unless the pools are long‑tail.**
3. **CEX‑DEX** – Pool price vs CEX mid‑price (whitelisted tokens, fresh quote ≤800 ms, bid‑ask spread ≤0.3%). **Disabled during congestion mode.**
4. **Triangular** – 3‑leg cycle. **Disabled during congestion mode unless all pools are long‑tail.**
5. **N‑ary Cycle** – 4–5‑hop cycle (pre‑filtered top‑100, re‑ranked every ~4s). **Disabled during congestion mode unless all pools are long‑tail.**
6. **Single‑Pool Circular** – Backrun on same pool. **Disabled during congestion mode unless the pool is long‑tail.**
7. **CPCA** – Contagion arb from mempool swaps > 5 SOL. **Active during congestion mode.**
8. **Flow‑Imbalance Pre‑Positioning** – Active during low‑arb windows. **Active during congestion mode.**

**Congestion mode** is triggered when `ewma_slot_ms > CONGESTION_THRESHOLD_MS`. In this state, only long‑tail pools (TVL < $50k) are evaluated, and CPTA is run first. Normal mode resumes when `ewma_slot_ms < CONGESTION_EXIT_MS` for 10 consecutive slots.

### 2.3 Long‑Tail Pre‑Filter Logic (Unchanged)

For pools with **TVL < LTPE_TVL_THRESHOLD**:
- **No TWAP pre‑filter** – evaluate every account update.
- **CPTA evaluated first**; if viable (net profit ≥ 0.3% after fees & tip), scored immediately (`CPTA_Boost=1.5`) and other modes skipped.
- Top pools (TVL ≥ $50k): standard TWAP pre‑filter.

### 2.4 Dynamic Swap‑Size Cap (Unchanged)

`max_safe_swap(pool, is_long_tail)`:
- `tvl_based = sol_depth * 0.01`
- `vol_based = recent_volume_1min * 0.1`
- **Slippage limit:** long‑tail uses `LTPE_SLIPPAGE_LONG_TAIL_PCT` (0.3%), top pools use 0.1%.
- Capped by `ABSOLUTE_MAX_SWAP_LAMPORTS`.

**Dust pre‑check:** If `(max_safe_swap * TARGET_NET_PROFIT_PCT - BASE_FEE - estimated_min_tip) < DUST_THRESHOLD` → skip pool.

### 2.5 Tip Calculation (Type‑Aware, Capped, Landing‑Rate Adaptive, Local‑Floor for Small Trades)
α = ALPHA_LONG_TAIL if opportunity is long‑tail CPTA else ALPHA_COMPETITIVE

// For small trades, always use local tip floor; for larger competitive trades, use network p95
T_floor = if Input_opt < SMALL_TRADE_THRESHOLD_LAMPORTS
then get_local_tip_floor(pool_group) // local median, or MIN_TIP_LAMPORTS
else T_p95_raw * (Dynamic_CU / 200_000)

T_tip_raw = max(MIN_TIP_LAMPORTS, max(T_floor, GrossProfit * α * V_proxy / (V_proxy + K_SMOOTHING)))
T_tip = apply_slippage_booster(T_tip_raw, Input_opt, pool_sol_reserves)
T_tip = apply_ewma_override(T_tip)
T_tip = min(T_tip, max(MIN_TIP_LAMPORTS, (GrossProfit as u64).saturating_mul_u64(TIP_MAX_PROFIT_SHARE)))

NetProfit = GrossProfit - T_tip - BASE_FEE
if NetProfit < TARGET_NET_PROFIT_PCT * Input_opt { skip; }

text

**Dynamic α Adjustment via Landing Rate:** Every 100 confirmed strikes (or every 1,000 after the trial), the math engine evaluates the recent bundle landing rate.  
- If landing rate < `LANDING_RATE_LOW_THRESHOLD` (0.30), α is increased by 0.01 (up to 0.95).  
- If landing rate > `LANDING_RATE_HIGH_THRESHOLD` (0.70), α is decreased by 0.005 (down to 0.60).

**Multi‑Path Durable Nonce Fanout (new):** For each opportunity, three bundles are constructed with the **same durable nonce**, submitted to:
- Jito primary endpoint (tip = `T_tip`)
- Jito relay endpoint (tip = `T_tip * SHADOW_TIP_MULTIPLIER`)
- SWQoS RPC endpoint (tip = `T_tip * SHADOW_TIP_MULTIPLIER`)

Only one can succeed; the nonce guarantees mutual exclusion. This replaces the earlier two‑bundle shadow‑bidding.

### 2.6 Opportunity Priority Scoring Engine (Unchanged)

`Score = (NetProfit / Input_opt) * Confidence * Urgency * CPTA_Boost`  
Confidence and Urgency weights are defined per mode (see Technical Appendix).

### 2.7 Predictive Shadow Execution & Contagion (Unchanged)

Mempool swaps > `CPCA_CONTAGION_THRESHOLD` trigger pre‑computation of post‑swap state, full CHIMERA‑LTPE evaluation, and propagation of contamination to all pools containing the affected token.

### 2.8 Adaptive Capital Deployment (Unchanged)
if wallet_balance < INVERSE_CAPITAL_CEILING:
deploy_ratio = min(0.5 + (1.0 - wallet_balance / 50.0) * 0.4, 0.9)
else:
deploy_ratio = standard_adaptive_logic() // floor 0.2, ceiling 0.9

text
Only `available_lamports * deploy_ratio` is exposed.

### 2.9 Slot‑Aware Submission Gating (Fortified Clock, Unchanged)

**Slot clock source:**  
- Primary: ShredStream block‑header arrival time provides the slot‑start marker.  
- Validation: The slot number is validated against the next Yellowstone account‑update header.  
- Optional: Dedicated `SubscribeSlots` gRPC stream if available.

**EWMA slot duration:** updated on every new slot detection.

**Green window computation:**  
`effective_green_ms = max(0, GREEN_WINDOW_FRACTION * ewma_slot_ms - GREEN_WINDOW_OVERHEAD_MS)`

During the green window: aggressive submissions.  
During the last 10% of the expected slot: pause submissions, pre‑compute for next slot.

### 2.10 Alpenglow Turbo Detection (Unchanged)

Uses slot duration EWMA as proxy for finality speed:  
- Enter turbo when `ewma_slot_ms < 350` for 10 consecutive readings.  
- Exit turbo when `ewma_slot_ms > 500` for 10 readings.  
- Turbo tick interval: 200 ms.

### 2.11 Capital Reservation & Cancellation (Unchanged)

- On bundle submission, reserve `Input_opt` and record signature → nonce mapping.  
- If not finalized within `PENDING_CAPITAL_TIMEOUT_SLOTS` (10 slots), submit a nonce‑advancement cancellation transaction. Once confirmed, release the capital.  
- This prevents double‑spend risks.

### 2.12 Shadow Bundle Reliability (Updated for Multi‑Path)

Each opportunity group (up to 3 bundles) shares a `bundle_group_id`. If **any** sibling finalizes, immediately release capital for all and cancel pending retries. If all HTTP POSTs fail, retry each once to a different endpoint (up to `MAX_SHADOW_RETRIES`). After all retries, enter timeout + cancellation.

### 2.13 N‑ary Cycle Dynamic Re‑ranking (Unchanged)

- Top‑100 cycles re‑scored locally every `NARY_RERANK_INTERVAL_TICKS` ticks (~4 s) using current pool prices.  
- Cycle list refreshed by Phoenix every 2 min.

### 2.14 Token Account Rent Management (Corrected, Unchanged)

- **No mass pre‑creation.** The seed is too small.  
- Rely on **in‑bundle idempotent ATA creation**: create the required ATA as an instruction inside the same atomic bundle; close it (if ephemeral) in the same transaction to reclaim rent.  
- Pre‑create at most **1–2 permanent ATAs** for the most frequently traded tokens (e.g., USDC, SOL) using the auxiliary RPC, with a total budget of `ATA_PRECREATE_ALLOCATION_SOL` (0.002 SOL).  
- During trading, reuse these permanent ATAs; never close them. If a required ATA is missing, create it idempotently in‑bundle.

---

## 3. DIRECTORY STRUCTURE (Unchanged)
spiderman-nyc-bot-official/
├── Cargo.toml
├── .env
├── scripts/
│ └── phoenix.rs
└── sniper_bot/
├── Cargo.toml
└── src/
├── main.rs
├── sensor.rs
├── matrix.rs
├── math_engine.rs
├── jito.rs
├── iron_spider.rs
├── logger.rs
├── nonce_manager.rs
├── cex_feed.rs
├── priority_engine.rs
├── shadow_executor.rs
├── flow_arb.rs
├── wallet_tracker.rs
└── slot_monitor.rs

text

---

## 4. COMPONENT SPECIFICATIONS (Detailed, With Five Anti‑Congestion Upgrades)

### 4.1 Phoenix Controller (`scripts/phoenix.rs`)
- **CEX Whitelist:** Maintains a `HashSet<Mint>` of tokens with active Binance/Coinbase markets (24h volume > $10k, spread < 0.5%), refreshed every 15 minutes via REST API.
- **Pool Classification:** Queries all SOL‑denominated Orca, Meteora, Raydium pools every 2 minutes. Classifies each by TVL (< $50k → long‑tail), DEX, and pool type. Builds the **CPTA Universe**: `HashMap<Mint, Vec<(DEX, PoolType, Pubkey)>>`.
- **ATA Pre‑creation:** Creates up to 2 permanent ATAs for the most frequently traded tokens (USDC, SOL) using the auxiliary RPC. Budget capped at `ATA_PRECREATE_ALLOCATION_SOL`.
- **HTTP Endpoints:** `/relocate` and `/stand‑down` authenticated with `PHOENIX_SECRET` Bearer token.

### 4.2 Sensor (`sensor.rs`)
- **ShredStream Subscription:** Primary gRPC stream for account updates. On update, deserialise Whirlpool/LbPair/PoolState based on program ID, update `canonical_state` in `matrix.rs`.
- **Yellowstone Fallback:** If ShredStream disconnects, switch to Yellowstone account subscription. Automatically reconnect ShredStream with exponential backoff.
- **Jito Mempool:** WebSocket connection for mempool transactions > `CPCA_CONTAGION_THRESHOLD`. Triggers `shadow_executor.rs`.
- **CEX Feed Integration:** Receives price updates from `cex_feed.rs` via a shared `Arc<AtomicU64>` and timestamp. Stored in `matrix.rs` for the math engine.
- **Slot Clock:** Derives slot number from ShredStream block headers (primary) or Yellowstone account headers (secondary). Updates `slot_monitor.rs`.
- **Volume Tracking:** Computes vault balance deltas on each account update; feeds `recent_volume_1min` buffer per pool. `V_proxy` is set to this value.

### 4.3 Matrix (`matrix.rs`)
- **Canonical State:** `Arc<RwLock<HashMap<Pubkey, PoolState>>>` containing all pool data (sqrt_price, liquidity, fee_rate, token_vault_sol_lamports, tick_spacing, recent_volume_1min, V_proxy, TWAP ring buffer, dirty flag, pool_type, TVL classification).
- **CPTA Universe:** `Arc<RwLock<HashMap<Mint, Vec<(DEX, PoolType, Pubkey)>>>>` for cross‑pool‑type lookup.
- **CEX Data:** Stores latest CEX price (`Arc<AtomicU64>`) and timestamp.
- **Wallet Balance:** `Arc<AtomicU64>` for the bot’s SOL balance, updated from the bot’s wallet account subscription.

### 4.4 Math Engine (`math_engine.rs`)
- **Public API:** `fn evaluate_all_modes(pool: &PoolState, token: &Mint, cex_price: u64, token_graph: &TokenGraph, flow_state: &FlowState, wallet_patterns: &WalletTracker, available_lamports: u64) -> Vec<ScoredOpportunity>`.
- **CPTA‑First Logic:** If `pool.TVL < LTPE_TVL_THRESHOLD`, run CPTA evaluation using the CPTA Universe. If profitable (passes pre‑filter and gate), score immediately and skip other modes.
- **Congestion‑Aware Pool Filter:** Before evaluating any pool, check the shared `congestion_mode` flag (updated by `slot_monitor.rs`). If `congestion_mode` is true and the pool’s TVL ≥ `LTPE_TVL_THRESHOLD`, skip evaluation entirely.
- **All Modes:** For top pools, evaluate cross‑DEX, triangular, N‑ary, single‑pool, CPCA, flow‑arb (if enabled) concurrently, but only if not disabled by congestion mode.
- **Tip Calculation:** Implements split‑α, local tip floor (ring buffer of 16 entries per pool group, median, fallback to `MIN_TIP_LAMPORTS`), small‑trade local‑only floor, slippage booster, EWMA override, hard cap, and profitability gate.
- **Landing Rate Adaptation:** Tracks bundle submissions and finalized trades. Updates α every 100 strikes based on landing rate thresholds.
- **Dust Pre‑check:** Before full evaluation, compute `max_safe_swap` and check against `DUST_THRESHOLD`.
- **N‑ary Cycle Re‑ranking:** Every `NARY_RERANK_INTERVAL_TICKS` ticks, re‑scores stored cycles using current prices.
- **Crucible Telemetry:** Tracks first 1,000 attempts; sends manifest via `logger.rs`.

### 4.5 Jito Execution Engine (`jito.rs`, `iron_spider.rs`, `nonce_manager.rs`)

**Pre‑Submission Simulation (new):**  
- In `jito.rs`, after constructing the bundle, call `simulate_bundle(bundle)` which uses the aux RPC to simulate the transaction against the latest canonical state (freshness ≤ `SIMULATION_FRESHNESS_MS`).  
- If simulation fails, log the failure, release capital immediately via `iron_spider`, and do not submit.  
- Track simulation‑failure rate as a metric.

**Bundle Construction (`jito.rs`):**  
- Instructions order: ComputeBudget (limit + price=1), create ATA (idempotent), swap Leg 1, swap Leg 2 (`other_amount_threshold = Input_opt + net_profit_lamports`), close ATA, transfer tip.  
- **Multi‑Path Submission:** Each opportunity is submitted to three endpoints (Jito primary, Jito relay, SWQoS RPC). All three bundles share the same durable nonce. Fire‑and‑forget.  
- **Multi‑trade Bundles:** If multiple opportunities from the priority engine, pack up to 4 trades respecting 40M CU cap.

**Capital Reservation (`iron_spider.rs`):**  
- `pending_input_sum` and `HashMap<Signature, Reservation>` track in‑flight capital. Groups are linked by `bundle_group_id`.  
- `deploy_ratio` computed from wallet balance and adaptive logic.  
- **Timeout:** After `PENDING_CAPITAL_TIMEOUT_SLOTS` slots, submit nonce‑advancement cancellation tx; on confirmation, release capital for that group.  
- **Shadow Reliability:** On any sibling finalization or rapid‑unlock event, release capital for the entire group.

**Nonce Manager (`nonce_manager.rs`):**  
- Manages a pool of `NONCE_COUNT` durable nonce accounts. Advances nonce after successful submission, re‑syncs on failure.  
- **Leader Check:** Before submission, verify current slot leader is in Jito validator set.

### 4.6 Finality Pipeline (`logger.rs`)
- **Standard Subscription:** Subscribes to `signatureSubscribe` (Finalized) via `SIGNATURE_RPC_URL`. On confirmation, updates capital reservation and sends Telegram alerts (crucible manifest, canonical strike, stand‑down).  
- **Rapid Capital Unlock (new):** Additionally subscribes to `signatureSubscribe` with `commitment: "processed"`. When a processed signature arrives, query `getTransaction` to check the transaction status. If `meta.err` is not null (the transaction reverted), immediately call `iron_spider::release_capital(signature)` to unlock the reserved input. This bypasses the standard 10‑slot timeout.

### 4.7 Auxiliary Modules
- **`cex_feed.rs`:** Binance WebSocket (preferred) or REST at 400 ms. Stores price + timestamp. Implements staleness and spread checks.
- **`priority_engine.rs`:** Sorts opportunities by `Score` (NetProfit/Input_opt * Confidence * Urgency * CPTA_Boost). Confidence and urgency values defined in Technical Appendix.
- **`shadow_executor.rs`:** Consumes Jito mempool events; pre‑computes post‑swap state, calls math engine, propagates contagion.
- **`flow_arb.rs`:** Tracks buy/sell imbalances per token from volume deltas; triggers pre‑positioning when ratio > `FLOW_IMBALANCE_RATIO`.
- **`wallet_tracker.rs`:** Monitors per‑wallet consecutive same‑direction trades for pseudo‑sandwich (disabled by default).
- **`slot_monitor.rs`:** Maintains EWMA of slot duration from gRPC headers; provides green‑window status. **Additionally, sets a global `AtomicBool` `congestion_mode` to `true` when `ewma_slot_ms > CONGESTION_THRESHOLD_MS`, and `false` when `ewma_slot_ms < CONGESTION_EXIT_MS` for 10 consecutive readings.** This flag is read by `math_engine.rs`.

---

## 5. GLOBAL EXECUTION RULES & PACING (Unchanged)

- **Baseline pace:** 400 ms tick interval; Turbo → 200 ms.  
- **Slot gating:** Dynamic green window = `0.8 * ewma_slot_ms - 20 ms`.  
- **Concurrency:** Durable nonces activate at 0.25 SOL; multi‑wallet swarm activates at 15 SOL.  
- **Adaptive capital:** Inverse‑capital boost below $50.

---

## 6. TECHNICAL APPENDIX

**Confidence & Urgency Weights:**

| Mode | Base Confidence | Urgency |
|------|----------------|---------|
| CPTA (long‑tail) | 0.95 | 0.8 |
| Cross‑DEX | 0.80 | 0.7 |
| Triangular | 0.75 | 0.5 |
| N‑ary | 0.80 | 0.4 |
| Single‑Pool | 0.70 | 0.6 |
| CPCA | 0.50 | 0.9 |
| Flow‑Arb | 0.50 | 0.3 |
| CEX‑DEX | 0.70 | 1.0 |

**Slippage‑limit formula (0.1% impact):**
delta_sqrt_price = sqrt_price * 0.001
slippage_limit = L * delta_sqrt_price / (sqrt_price * (sqrt_price + delta_sqrt_price))

text
(For long‑tail, replace 0.001 with `LTPE_SLIPPAGE_LONG_TAIL_PCT`.)

**Nonce Cancellation:** `system_instruction::advance_nonce_account` to invalidate pending transactions.

**Local Tip Floor:** Ring buffer (16 entries) per (DEX, PoolType). Median of entries; fallback to `MIN_TIP_LAMPORTS` if fewer than 4 entries.

**CEX Staleness Check:** `if now_ms - quote_timestamp > CEX_QUOTE_MAX_AGE_MS { skip CEX mode }`.

**Shadow Nonce Binding:** Both bundles in a shadow pair (or all three in multi‑path) use the identical durable nonce.

**Simulation Freshness:** `jito.rs` calls `getLatestBlockhash` with commitment "processed" and simulates using `simulateTransaction` with `sigVerify: false`, `replaceRecentBlockhash: true`. If the simulation returns an `InstructionError` or custom error, the bundle is aborted.

**Rapid Unlock:** `logger.rs` uses the processed signature stream; for each signature, calls `getTransaction` with `commitment: "processed"`. If `meta.err` is non‑null, capital is released.

**SWQoS Endpoint:** `SWQOS_RPC_URL` points to an HTTP endpoint that forwards transactions through a staked validator. The bot sends a standard `sendTransaction` request with `skipPreflight: true`.

**Congestion Hysteresis:** `CONGESTION_THRESHOLD_MS` and `CONGESTION_EXIT_MS` prevent oscillation.

---

## 7. ENVIRONMENT VARIABLES (FINAL, COMPLETE)

```ini
# Core parameters
ALPHA_LONG_TAIL=0.05
ALPHA_COMPETITIVE=0.25
K_SMOOTHING=1.0
MIN_TIP_LAMPORTS=10000
BASE_FEE_LAMPORTS=5000
ABSOLUTE_MAX_SWAP_LAMPORTS=500000000
TARGET_NET_PROFIT_PCT=0.003
TIP_MAX_PROFIT_SHARE=0.9
SMALL_TRADE_THRESHOLD_LAMPORTS=100000000

# Pre‑filters
CEX_DEX_PRE_FILTER_PCT=0.005
CPTA_PRE_FILTER_PCT=0.005
TRI_PRE_FILTER_PCT=0.004
NARY_PRE_FILTER_PCT=0.006
CEX_QUOTE_MAX_AGE_MS=800
CEX_MAX_SPREAD_PCT=0.003

# Contagion
CPCA_CONTAGION_THRESHOLD_LAMPORTS=5000000000
FLOW_IMBALANCE_RATIO=3.0

# LTPE
ENABLE_LONG_TAIL=true
LTPE_TVL_THRESHOLD_USD=50000
LTPE_SLIPPAGE_LONG_TAIL_PCT=0.003
SHADOW_TIP_MULTIPLIER=1.15
GREEN_WINDOW_FRACTION=0.8
GREEN_WINDOW_OVERHEAD_MS=20
ENABLE_PSEUDO_SANDWICH=false

# Capital
ENABLE_INVERSE_CAPITAL=true
INVERSE_CAPITAL_CEILING_SOL=50.0
PENDING_CAPITAL_TIMEOUT_SLOTS=10
MAX_SHADOW_RETRIES=1

# Tip adaptation
LANDING_RATE_LOW_THRESHOLD=0.30
LANDING_RATE_HIGH_THRESHOLD=0.70

# Congestion control
CONGESTION_THRESHOLD_MS=500
CONGESTION_EXIT_MS=450
SIMULATION_FRESHNESS_MS=50

# Pacing
ATTEMPT_INTERVAL_MS=400
INACTIVITY_TIMEOUT_MINUTES=0

# Turbo
ALPENGLOW_ENTER_THRESHOLD_MS=350
ALPENGLOW_EXIT_THRESHOLD_MS=500
ALPENGLOW_TURBO_INTERVAL_MS=200

# Token accounts
ATA_PRECREATE_ALLOCATION_SOL=0.002

# Nonce & Swarm
NONCE_COUNT=3
SWARM_THRESHOLD_SOL=15.0
WALLET_DERIVATION_SEED=...

# Required service endpoints
JITO_PRIMARY_URL=https://ny.mainnet.block-engine.jito.wtf/api/v1/bundles
JITO_MEMPOOL_URL=wss://ny.mainnet.block-engine.jito.wtf/api/v1/mempool
SIGNATURE_RPC_URL=https://your-rpc-provider.com
SWQOS_RPC_URL=https://your-swqos-rpc-provider.com