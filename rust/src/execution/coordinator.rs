//! End-to-end async `ExecutionCoordinator` and live `VenueReconciler` wiring `PgPool`,
//! `IntentRegistry`, `MarketStateStore`, `PreSignPool`, `ClobGateway`, `ExecutionSignerMode`,
//! `FeeReservationEngine`, `TradingPermissionService`, `ReconciliationService`, and
//! `AmbiguousSubmissionRecoveryService`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use chrono::{DateTime, Duration, Utc};
use futures_util::StreamExt as _;
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::Row;
use sqlx::postgres::PgPool;
use uuid::Uuid;

use crate::adapters::polymarket::clob::{ClobOrderRecord, ClobTradeFill};
use crate::adapters::polymarket::data::PolymarketDataClient;
use crate::adapters::polymarket::gateway::ClobGateway;
use crate::domain::builder_fee::{BuilderFeeEvidence, BuilderFeePolicyBinding};
use crate::domain::contracts::{POLYGON_CHAIN_ID, is_protocol_v2, settlement_exchange};
use crate::domain::fees::{
    BuyFeeAmounts, FeeReservationEngine, QuoteBuyInput, VenueFeeCurveEvidence,
};
use crate::domain::orders::{
    CanonicalOrderPayload, IntentReason, IntentState, OrderIntentKey, OrderLifecycleStatus,
    VenueOrderType,
};
use crate::enrichment::GammaMarketMetadataReader;
use crate::error::{BotError, BotResult};
use crate::execution::{
    AmbiguousRecoveryStep, AmbiguousScanObservation, AmbiguousSubmissionRecoveryService,
    FourProbeOrderEvidence, IntentRegistry, PositionScope, ReconciliationService,
};
use crate::market_data::service::tradable_levels;
use crate::market_data::store::{MarketFreshnessPolicy, MarketStateStore};
use crate::math::precision::{RawOrderAmounts, polymarket_raw_amounts};
use crate::math::tick::{TickRounding, quantize_price_to_tick};
use crate::math::units::{Bytes32, EvmAddress, MICRO_SCALE, OrderSide, TokenId};
use crate::risk::{
    AccountAdmissionSnapshot, AccountCapPolicy, AccountLossPolicy, AccountRiskAdmission,
    AccountRiskCaps, BookSpreadGate, LiquidationMarkPolicy, NewBuyLossAuthority, SubmissionPurpose,
    TradingPermissionService,
};
use crate::signing::eip712::LocalEoaSigner;
use crate::signing::presign::{PreSignKey, PreSignPool};
use crate::storage::postgres::extended_repos::LeaderSellSafetyScopeRepo;
use crate::storage::postgres::locks_and_repos::{
    AccountOwnerLease, AccountOwnershipRepo, OrderReservationRow, OrdersAndFillsRepo,
    PendingExitRecord, PostgresAccountFinancialLock, ReservationsRepo,
};
use crate::storage::postgres::risk_repos::{
    AccountExposureRepo, AccountLossStateRepo, DayStartEquity, ReentryLocksRepo, RiskLotsRepo,
    SettledCash, TradingAccountControlRepo,
};

/// What was read about the held positions before the account is locked for a BUY.
#[derive(Debug, Default)]
struct BuyPreparation {
    /// Fee of selling each held outcome.
    held_fee_rates: HashMap<String, Decimal>,
    /// Last trade price of the held outcomes nobody bids for.
    last_prices: HashMap<String, Decimal>,
    target_event_metadata_verified: bool,
}

/// An accepted order the venue neither lists nor reports trades for counts as gone after this.
const UNLISTED_ORDER_SECONDS: i64 = 120;
/// The same when some of its trades are listed; more of them may still follow.
const UNLISTED_FILLED_ORDER_SECONDS: i64 = 10;
/// Decimal places to which the venue rounds a taker fee.
const VENUE_FEE_DECIMALS: u32 = 5;
/// Reconciliation code of a fill whose market fee schedule could not be read.
const VENUE_FEE_UNAVAILABLE: &str = "venue_fee_schedule_unavailable";
/// Books of held positions read at the same time before a BUY.
const HELD_BOOK_READS: usize = 8;
/// Longest wait for those books; it must stay below the age at which a REST book expires.
const HELD_BOOKS_DEADLINE: std::time::Duration = std::time::Duration::from_millis(1_000);
/// Longest wait for the venue to read a position's approval again before it is sold.
const POSITION_ALLOWANCE_DEADLINE: std::time::Duration = std::time::Duration::from_millis(1_000);

/// Pluggable order signing mode consumed by `ExecutionCoordinator`.
pub enum ExecutionSignerMode {
    Local(LocalEoaSigner),
    Paper,
}

impl fmt::Debug for ExecutionSignerMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local(s) => f
                .debug_struct("Local")
                .field("address", &s.address())
                .finish(),
            Self::Paper => f.write_str("Paper"),
        }
    }
}

/// Durable protective-exit lot linkage persisted BEFORE the order row becomes visible to
/// `VenueReconciler`, preventing any crash or race window between order submission and lot tracking.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProtectiveExitLink {
    pub lot_id: String,
    pub level_id: Option<String>,
    pub reason: String,
    pub terminal: bool,
    pub requested_shares: Decimal,
    /// What the exit wants to sell in total. A thin book makes the order smaller.
    pub target_shares: Decimal,
}

/// Complete input context for `ExecutionCoordinator::execute_copy_order`.
#[derive(Debug, Clone)]
pub struct CopyOrderExecutionRequest {
    pub user_id: String,
    pub canonical_account_id: Option<Uuid>,
    pub grant_id: Option<Uuid>,
    pub grant_revision: u64,
    pub stop_generation: u64,
    pub task_id: String,
    pub task_revision: u64,
    pub leader_wallet: EvmAddress,
    pub condition_id: String,
    pub token_id: String,
    pub side: OrderSide,
    pub reason: IntentReason,
    pub purpose: SubmissionPurpose,
    pub source_event_id: String,
    pub promotion_id: String,
    pub maker_address: EvmAddress,
    pub owner_address: EvmAddress,
    pub requested_notional_usdc: Option<Decimal>,
    pub requested_shares: Option<Decimal>,
    pub price_limit_override: Option<Decimal>,
    pub max_slippage_bps: u32,
    pub available_balance_usdc: Decimal,
    pub owned_shares: Decimal,
    pub order_type: VenueOrderType,
    pub post_only: bool,
    pub builder_bytes32: Bytes32,
    pub venue_fee_evidence: Option<VenueFeeCurveEvidence>,
    pub builder_fee_evidence: Option<BuilderFeeEvidence>,
    pub owner_lease: Option<AccountOwnerLease>,
    pub protective_exit_link: Option<ProtectiveExitLink>,
    pub live: bool,
    pub now: DateTime<Utc>,
}

/// Result returned by `ExecutionCoordinator::execute_copy_order`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum CopyOrderExecutionOutcome {
    SubmittedUnconfirmed {
        reservation_id: String,
        intent_key: String,
        idempotency_key: String,
        venue_order_id: String,
        admission_id: Option<Uuid>,
        presign_hit: bool,
    },
    AmbiguousPendingRecovery {
        reservation_id: String,
        intent_key: String,
        idempotency_key: String,
        admission_id: Option<Uuid>,
        error_detail: String,
    },
    Rejected {
        reservation_id: String,
        intent_key: String,
        idempotency_key: String,
        reason: String,
    },
}

/// End-to-end execution coordinator enforcing permission gates, scoped intent exclusion,
/// executable book/spread checks, exact tick/fee math, PostgreSQL advisory-locked reservations,
/// pre-POST `trade_owner_dispatches` admission, ERC-7739 Deposit Wallet signing, and single-attempt
/// venue submission without blind retries.
pub struct ExecutionCoordinator {
    pub pool: Arc<PgPool>,
    pub intent_registry: Arc<IntentRegistry>,
    pub market_store: Arc<MarketStateStore>,
    pub presign_pool: Arc<PreSignPool>,
    pub gateway: Arc<dyn ClobGateway>,
    pub signer_mode: ExecutionSignerMode,
    pub fee_engine: FeeReservationEngine,
    pub permissions: Arc<TradingPermissionService>,
    pub spread_gate: BookSpreadGate,
    pub freshness_policy: MarketFreshnessPolicy,
    pub account_cap_policy: AccountCapPolicy,
    pub account_risk_admission: Option<AccountRiskAdmission>,
    pub account_loss_policy: Option<AccountLossPolicy>,
    pub gamma_reader: Option<Arc<GammaMarketMetadataReader>>,
    pub enforce_account_control: bool,
    pub geoblocked: Arc<AtomicBool>,
    pub chain_id: u64,
    pub reservation_ttl_secs: i64,
    pub order_ttl_secs: i64,
}

impl ExecutionCoordinator {
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn new(
        pool: Arc<PgPool>,
        intent_registry: Arc<IntentRegistry>,
        market_store: Arc<MarketStateStore>,
        presign_pool: Arc<PreSignPool>,
        gateway: Arc<dyn ClobGateway>,
        signer_mode: ExecutionSignerMode,
        fee_engine: FeeReservationEngine,
        permissions: Arc<TradingPermissionService>,
    ) -> Self {
        Self {
            pool,
            intent_registry,
            market_store,
            presign_pool,
            gateway,
            signer_mode,
            fee_engine,
            permissions,
            spread_gate: BookSpreadGate::default(),
            freshness_policy: MarketFreshnessPolicy::default(),
            account_cap_policy: AccountCapPolicy::default(),
            account_risk_admission: None,
            account_loss_policy: None,
            gamma_reader: None,
            enforce_account_control: false,
            geoblocked: Arc::new(AtomicBool::new(false)),
            chain_id: POLYGON_CHAIN_ID,
            reservation_ttl_secs: 120,
            order_ttl_secs: 30,
        }
    }

    #[must_use]
    pub fn with_safety_gates(
        mut self,
        cap_policy: AccountCapPolicy,
        admission: AccountRiskAdmission,
        loss_policy: AccountLossPolicy,
        enforce_account_control: bool,
        geoblocked: Arc<AtomicBool>,
    ) -> Self {
        self.account_cap_policy = cap_policy;
        self.account_risk_admission = Some(admission);
        self.account_loss_policy = Some(loss_policy);
        self.enforce_account_control = enforce_account_control;
        self.geoblocked = geoblocked;
        self
    }

    #[must_use]
    pub fn with_gamma_reader(mut self, reader: Arc<GammaMarketMetadataReader>) -> Self {
        self.gamma_reader = Some(reader);
        self
    }

    /// Perform all off-lock network/metadata preparation required for BUY admission:
    /// 1. Hydrate missing `trade_account_outcome_metadata` rows from verified Gamma metadata so
    ///    multi-market portfolios have complete event & category exposure coverage.
    /// 2. Verify whether the target market itself has authoritative Gamma `event_id` metadata
    ///    (live BUYs always fail closed when missing or lacking an authoritative `event_id`).
    /// 3. Resolve each currently held open position's OWN fresh venue liquidation fee rate
    ///    (never reusing the proposed BUY token's `VenueFeeCurveEvidence` for other holdings).
    async fn prepare_buy_risk_evidence(
        &self,
        req: &CopyOrderExecutionRequest,
        resolved_venue_ev: Option<&VenueFeeCurveEvidence>,
    ) -> BotResult<BuyPreparation> {
        let mut held_tokens: Vec<(String, String)> = Vec::new();
        let mut market_tokens: HashMap<String, String> = HashMap::new();
        if !req.condition_id.trim().is_empty() && !req.token_id.trim().is_empty() {
            market_tokens.insert(req.condition_id.clone(), req.token_id.clone());
        }

        let pos_rows = sqlx::query(
            "SELECT DISTINCT token_id, condition_id
             FROM positions
             WHERE user_id = $1 AND ABS(size_tokens::numeric) > 0.000001
               AND lifecycle <> 'settled'
             LIMIT 1000",
        )
        .bind(&req.user_id)
        .fetch_all(&*self.pool)
        .await
        .map_err(|e| BotError::Storage(format!("list held positions for risk prep failed: {e}")))?;

        for row in pos_rows {
            let tok: String = row.get("token_id");
            let cond: String = row.get("condition_id");
            if !cond.trim().is_empty() && !tok.trim().is_empty() {
                market_tokens
                    .entry(cond.clone())
                    .or_insert_with(|| tok.clone());
            }
            if !tok.trim().is_empty() {
                held_tokens.push((tok, cond));
            }
        }

        // Also include active BUY reservations' markets so metadata coverage covers pending buys.
        if req.canonical_account_id.is_some() && self.gamma_reader.is_some() {
            let res_rows = sqlx::query(
                "SELECT DISTINCT token_id, condition_id
                 FROM order_reservations
                 WHERE user_id = $1 AND side = 'BUY' AND status = 'active'
                 LIMIT 1000",
            )
            .bind(&req.user_id)
            .fetch_all(&*self.pool)
            .await
            .map_err(|e| {
                BotError::Storage(format!(
                    "list active reservations for risk prep failed: {e}"
                ))
            })?;
            for row in res_rows {
                let tok: String = row.get("token_id");
                let cond: String = row.get("condition_id");
                if !cond.trim().is_empty() && !tok.trim().is_empty() {
                    market_tokens.entry(cond).or_insert(tok);
                }
            }
        }

        // 1. Hydrate missing `trade_account_outcome_metadata` rows from Gamma and track whether
        //    the target market itself has authoritative verified `event_id` metadata.
        let mut target_event_metadata_verified = !req.live;
        if let (Some(cid), Some(reader)) = (req.canonical_account_id, &self.gamma_reader)
            && !market_tokens.is_empty()
        {
            let all_markets: Vec<String> = market_tokens.keys().cloned().collect();
            let existing: Vec<String> = sqlx::query_scalar(
                "SELECT DISTINCT market_id
                 FROM trade_account_outcome_metadata
                 WHERE canonical_account_id = $1 AND market_id = ANY($2)",
            )
            .bind(cid)
            .bind(&all_markets)
            .fetch_all(&*self.pool)
            .await
            .map_err(|e| {
                BotError::Storage(format!("check existing outcome metadata failed: {e}"))
            })?;
            let existing_set: BTreeSet<String> = existing.into_iter().collect();
            if existing_set.contains(&req.condition_id) {
                target_event_metadata_verified = true;
            }

            for (cond, tok) in market_tokens.into_iter().take(64) {
                if existing_set.contains(&cond) {
                    continue;
                }
                let is_target = cond == req.condition_id;
                match reader.lookup(&tok, Some(&cond)).await {
                    Some(meta) => {
                        // Fail closed: never certify metadata without an authoritative Gamma event_id.
                        if meta.event_id.trim().is_empty() {
                            if is_target {
                                target_event_metadata_verified = false;
                            }
                            continue;
                        }
                        let (tick_size, min_shares, neg_risk) = self
                            .market_store
                            .get_tick(&tok)
                            .map(|t| (t.tick_size, t.min_order_size, t.neg_risk))
                            .unwrap_or((Decimal::new(1, 2), Decimal::ONE, false));
                        let persist_ok = AccountExposureRepo::record_outcome_metadata(
                            &self.pool,
                            cid,
                            &tok,
                            &cond,
                            &meta.event_id,
                            &meta.category,
                            tick_size,
                            min_shares,
                            neg_risk,
                            req.now,
                        )
                        .await
                        .is_ok();
                        if is_target && persist_ok {
                            target_event_metadata_verified = true;
                        }
                    }
                    None => {
                        if is_target && req.live {
                            target_event_metadata_verified = false;
                        }
                    }
                }
            }
        } else if self.gamma_reader.is_none() || req.canonical_account_id.is_none() {
            target_event_metadata_verified = true;
        }

        // 2. Resolve each held open position's own venue liquidation fee rate.
        let mut held_fee_rates: HashMap<String, Decimal> = HashMap::new();
        let held: Vec<String> = held_tokens.iter().map(|(token, _)| token.clone()).collect();
        for (held_tok, held_cond) in held_tokens {
            if held_fee_rates.contains_key(&held_tok) {
                continue;
            }
            if held_tok == req.token_id
                && let Some(ev) = resolved_venue_ev
            {
                held_fee_rates.insert(held_tok, ev.fee_rate);
                continue;
            }
            if req.live {
                if let (Some(cid), Ok(parsed_held)) =
                    (req.canonical_account_id, TokenId::parse(&held_tok))
                {
                    if let Ok(Some(ev)) = self
                        .resolve_venue_fee_evidence(cid, &parsed_held, &held_cond, req.now)
                        .await
                    {
                        held_fee_rates.insert(held_tok, ev.fee_rate);
                    }
                } else if let Ok(Some(rate)) =
                    self.gateway.get_taker_fee_rate(&held_tok, &held_cond).await
                {
                    held_fee_rates.insert(held_tok, rate);
                }
            } else {
                held_fee_rates.insert(held_tok, Decimal::new(2, 2));
            }
        }

        let last_prices = self.read_missing_books(held).await;
        Ok(BuyPreparation {
            held_fee_rates,
            last_prices,
            target_event_metadata_verified,
        })
    }

    /// Read the books of held positions the price stream has not delivered yet, and the last
    /// trade price of every position nobody bids for.
    ///
    /// A position bought seconds ago is not on the stream, and without its bids the account
    /// cannot be valued and every further BUY would be refused. The same holds for a market that
    /// ended and waits for its result, which can take hours. Reads that miss the deadline are
    /// dropped; the valuation then refuses the BUY as before.
    async fn read_missing_books(&self, tokens: Vec<String>) -> HashMap<String, Decimal> {
        let last_prices = parking_lot::Mutex::new(HashMap::new());
        let reads = futures_util::stream::iter(tokens).for_each_concurrent(
            HELD_BOOK_READS,
            async |token| {
                if self.market_store.lacks_streamed_book(&token)
                    && let Ok(book) = self.gateway.get_orderbook(&token).await
                {
                    self.market_store.fill_missing_book(
                        &token,
                        tradable_levels(&book.bids),
                        tradable_levels(&book.asks),
                        Instant::now(),
                    );
                }
                let bids = self.market_store.get_executable_bid_depth(
                    &token,
                    &self.freshness_policy,
                    Instant::now(),
                );
                if bids.is_err()
                    && let Ok(Some(price)) = self.gateway.get_last_trade_price(&token).await
                {
                    last_prices.lock().insert(token, price);
                }
            },
        );
        let _ = tokio::time::timeout(HELD_BOOKS_DEADLINE, reads).await;
        last_prices.into_inner()
    }

    /// Atomically serialize BUY exposure admission, persistent loss-authority evaluation, and
    /// `order_reservations` insertion inside ONE `PostgresAccountFinancialLock` transaction so
    /// concurrent BUYs on the same account cannot pass caps/headroom simultaneously.
    #[allow(clippy::too_many_arguments)]
    async fn admit_and_reserve_buy(
        &self,
        req: &CopyOrderExecutionRequest,
        reservation_id: &str,
        intent_key: &str,
        raw_amounts: &RawOrderAmounts,
        reserved_usdc: Decimal,
        reserved_shares: Decimal,
        now_epoch: i64,
        res_meta: Value,
        resolved_builder_ev: Option<&BuilderFeeEvidence>,
        prepared: &BuyPreparation,
    ) -> BotResult<OrderReservationRow> {
        let mut tx = self.pool.begin().await.map_err(|e| {
            BotError::Storage(format!("begin serialized buy admission tx failed: {e}"))
        })?;

        PostgresAccountFinancialLock::acquire(&mut tx, &req.user_id).await?;

        // Enforce durable `market_reentry_locks` (same task or account sibling) inside the
        // account financial lock serialized with protective-exit fill booking so a newly
        // committed stop-out lock immediately blocks subsequent BUYs without waiting for restart.
        if req.purpose == SubmissionPurpose::Standard
            && ReentryLocksRepo::is_scope_or_sibling_locked_in_tx(
                &mut tx,
                &req.user_id,
                &req.leader_wallet.to_lower_hex(),
                &req.condition_id,
            )
            .await?
        {
            return Err(BotError::Risk("market_reentry_locked".into()));
        }

        if req.purpose == SubmissionPurpose::Standard
            && (self.account_risk_admission.is_some() || self.account_loss_policy.is_some())
        {
            let exp_snap = AccountExposureRepo::snapshot_in_tx(
                &mut tx,
                &req.user_id,
                req.canonical_account_id,
                &req.condition_id,
                &req.leader_wallet.to_lower_hex(),
            )
            .await?;

            // Reconcile observed cash with confirmed fills after `covered_fill_id` and external
            // cash movements after `observed_at` inside the same locked transaction so cash and
            // `positions` always reflect the exact same checkpoint between periodic cash refreshes.
            let (base_cash, cash_delta, reconciled_cash) = match exp_snap.latest_observed_cash_usdc
            {
                Some(obs) => {
                    let base = obs.max(Decimal::ZERO);
                    let delta = exp_snap.cash_change_since_observation;
                    (base, delta, (base + delta).max(Decimal::ZERO))
                }
                None => {
                    let base = req.available_balance_usdc.max(Decimal::ZERO);
                    (base, Decimal::ZERO, base)
                }
            };
            let free_cash =
                (reconciled_cash - exp_snap.active_reserved_cash_usdc).max(Decimal::ZERO);

            // Value every open holding by walking full fresh executable bid depth minus EACH
            // held token's OWN resolved venue exit fee and the account's builder fee policy.
            let freshness_policy = MarketFreshnessPolicy::default();
            let mono_now = Instant::now();
            let liq_builder_bps = resolved_builder_ev.and_then(|e| e.fee_bps).unwrap_or(0);
            let mut liquidation_value_usdc = Decimal::ZERO;
            let mut valuation_complete = true;
            for (pos_token, pos_shares, _avg_entry) in &exp_snap.open_positions {
                if *pos_shares <= Decimal::ZERO {
                    continue;
                }
                let bids = self.market_store.get_executable_bid_depth(
                    pos_token,
                    &freshness_policy,
                    mono_now,
                );
                let fee_rate = prepared.held_fee_rates.get(pos_token);
                let value = match (bids, fee_rate) {
                    (Ok(bids), Some(fee_rate)) => LiquidationMarkPolicy::net_liquidation_value(
                        *pos_shares,
                        &bids,
                        *fee_rate,
                        liq_builder_bps,
                    )
                    .ok(),
                    (Ok(_), None) => None,
                    (Err(_), _) => prepared
                        .last_prices
                        .get(pos_token)
                        .map(|price| *pos_shares * *price),
                };
                let Some(value) = value else {
                    valuation_complete = false;
                    break;
                };
                liquidation_value_usdc += value;
            }
            if !valuation_complete {
                return Err(BotError::Risk(
                    "account_loss_liquidation_valuation_unavailable".into(),
                ));
            }
            let equity_est = reconciled_cash + liquidation_value_usdc + exp_snap.unredeemed_usdc;

            // Evaluate persistent `NewBuyLossAuthority` inside the SAME locked transaction.
            // Every persisted loss-state transition (both breaches AND new high-water peaks)
            // MUST be committed before returning any downstream BUY rejection so a later BUY
            // after a drawdown cannot compare against a stale peak.
            let mut loss_allows_buy = Some(true);
            let mut loss_stop_at_worst = false;
            let mut loss_state_persisted = false;
            if let (Some(loss_policy), Some(cid)) =
                (&self.account_loss_policy, req.canonical_account_id)
            {
                let obs_age = exp_snap
                    .latest_cash_observed_at
                    .map(|ts| (req.now - ts).num_seconds())
                    .unwrap_or(0);
                let owner_epoch = req.owner_lease.as_ref().map(|l| l.epoch).unwrap_or(1);
                let (allowed, loss_state) = AccountLossStateRepo::evaluate_and_persist_in_tx(
                    &mut tx,
                    cid,
                    loss_policy,
                    equity_est,
                    exp_snap.net_contributions_usdc,
                    exp_snap.daily_realized_loss_usdc,
                    reconciled_cash,
                    obs_age,
                    owner_epoch,
                    req.now,
                )
                .await?;
                loss_state_persisted = true;
                loss_allows_buy = Some(allowed);
                loss_stop_at_worst = !NewBuyLossAuthority::evaluate_and_transition(
                    loss_policy,
                    &loss_state,
                    equity_est - exp_snap.cash_uncertain_usdc,
                    exp_snap.net_contributions_usdc,
                    exp_snap.daily_realized_loss_usdc,
                    obs_age,
                )
                .0;
                if !allowed {
                    tx.commit().await.map_err(|e| {
                        BotError::Storage(format!("commit account loss latch failed: {e}"))
                    })?;
                    return Err(BotError::Risk("account_loss_limit_breached".into()));
                }
            }

            let mut downstream_rejection: Option<BotError> = None;
            if let Some(ref admission) = self.account_risk_admission {
                let day_start = DayStartEquity::of_today(
                    &mut tx,
                    &req.user_id,
                    req.now,
                    equity_est,
                    exp_snap.net_contributions_usdc,
                )
                .await?;
                // A refused buy keeps it as well, or a loss would become the start of the day.
                loss_state_persisted = true;
                let actual_notional =
                    Decimal::from(raw_amounts.maker_amount) / Decimal::from(MICRO_SCALE);
                let max_fee = (reserved_usdc - actual_notional).max(Decimal::ZERO);
                let refusal = |missing: Decimal| {
                    let equity = equity_est - missing;
                    let loss_of_today = day_start
                        .loss(equity, exp_snap.net_contributions_usdc)
                        .max(exp_snap.daily_realized_loss_usdc);
                    let headroom = AccountRiskCaps.evaluate(
                        equity,
                        (free_cash - missing).max(Decimal::ZERO),
                        exp_snap.open_positions_count,
                        &self.account_cap_policy,
                        &admission.limits,
                        exp_snap.market_exposure_usdc,
                        exp_snap.category_exposure_usdc,
                        exp_snap.leader_exposure_usdc,
                        loss_of_today,
                        Some(day_start.equity_usdc),
                    );
                    if !headroom.allow {
                        return Some(format!("account_cap:{}", headroom.reason));
                    }
                    if actual_notional > headroom.cap_notional_usdc {
                        return Some(format!(
                            "account_cap_notional_exceeded:requested={actual_notional}:headroom={}",
                            headroom.cap_notional_usdc
                        ));
                    }
                    let adm_snap = AccountAdmissionSnapshot {
                        observed_at: exp_snap.latest_cash_observed_at.unwrap_or(req.now),
                        coverage_complete: exp_snap.exposure_coverage_complete
                            && prepared.target_event_metadata_verified,
                        cash_before_reservations: Some(base_cash - missing),
                        cash_change_since_observation: cash_delta,
                        active_reserved_cash: exp_snap.active_reserved_cash_usdc,
                        market_exposure_usdc: Some(exp_snap.market_exposure_usdc),
                        event_exposure_usdc: Some(exp_snap.event_exposure_usdc),
                        category_exposure_usdc: Some(exp_snap.category_exposure_usdc),
                        owned_shares: Some(req.owned_shares),
                        active_sell_reserved_shares: Decimal::ZERO,
                        loss_authority_allows_buy: loss_allows_buy,
                    };
                    let decision =
                        admission.admit_buy(&adm_snap, req.now, actual_notional, Some(max_fee));
                    (!decision.allowed)
                        .then(|| format!("account_admission:{}", decision.reason_code))
                };
                // While orders are open, a withdrawal could hide behind them. If the money in
                // question decides, the copy waits until the wallet was read without them.
                let uncertain = exp_snap.cash_uncertain_usdc;
                downstream_rejection = refusal(Decimal::ZERO)
                    .or_else(|| {
                        (uncertain > Decimal::ZERO
                            && (loss_stop_at_worst || refusal(uncertain).is_some()))
                        .then(|| CASH_UNCERTAIN.to_owned())
                    })
                    .map(BotError::Risk);
            }
            if let Some(rej) = downstream_rejection {
                if loss_state_persisted {
                    tx.commit().await.map_err(|e| {
                        BotError::Storage(format!(
                            "commit account loss high-water before rejection failed: {e}"
                        ))
                    })?;
                }
                return Err(rej);
            }

            let row = match ReservationsRepo::create_buy_reservation_in_tx(
                &mut tx,
                reservation_id,
                &req.user_id,
                intent_key,
                &req.condition_id,
                &req.token_id,
                req.reason.as_str(),
                reserved_usdc,
                reserved_shares,
                reconciled_cash,
                now_epoch,
                self.reservation_ttl_secs,
                res_meta,
            )
            .await
            {
                Ok(r) => r,
                Err(
                    err @ (BotError::Risk(_) | BotError::Conflict(_) | BotError::Validation(_)),
                ) => {
                    if loss_state_persisted {
                        tx.commit().await.map_err(|e| {
                            BotError::Storage(format!(
                                "commit account loss high-water before reservation rejection failed: {e}"
                            ))
                        })?;
                    }
                    return Err(err);
                }
                Err(err) => return Err(err),
            };

            tx.commit().await.map_err(|e| {
                BotError::Storage(format!(
                    "commit serialized buy admission+reservation failed: {e}"
                ))
            })?;
            return Ok(row);
        }

        let row = ReservationsRepo::create_buy_reservation_in_tx(
            &mut tx,
            reservation_id,
            &req.user_id,
            intent_key,
            &req.condition_id,
            &req.token_id,
            req.reason.as_str(),
            reserved_usdc,
            reserved_shares,
            req.available_balance_usdc,
            now_epoch,
            self.reservation_ttl_secs,
            res_meta,
        )
        .await?;

        tx.commit().await.map_err(|e| {
            BotError::Storage(format!(
                "commit serialized buy admission+reservation failed: {e}"
            ))
        })?;
        Ok(row)
    }

    /// Builder-fee evidence for an order that carries no builder code.
    ///
    /// The venue charges a builder fee only to the builder named in `Order.builder`. A zero code
    /// names nobody, so the fee is exactly zero. An order with a builder code gets no evidence
    /// here and `FeeReservationEngine::quote_buy` rejects it unless the caller supplies some.
    fn zero_builder_fee_evidence(
        &self,
        canonical_account_id: Uuid,
        builder: Bytes32,
        now: DateTime<Utc>,
    ) -> BotResult<Option<BuilderFeeEvidence>> {
        if builder != Bytes32::ZERO {
            return Ok(None);
        }
        let binding = BuilderFeePolicyBinding::new(
            canonical_account_id,
            self.chain_id,
            "zero-builder-code.v1",
            1,
            "order:zero-builder-code",
            now,
            now + Duration::seconds(self.reservation_ttl_secs.max(1)),
        )?;
        Ok(Some(BuilderFeeEvidence::verified_fee_free(binding)))
    }

    /// Resolve fresh token-specific `VenueFeeCurveEvidence` from `trade_venue_fee_curves`,
    /// refreshing via `ClobGateway::get_taker_fee_rate` (the market's fee schedule) when stale/absent.
    async fn resolve_venue_fee_evidence(
        &self,
        canonical_account_id: Uuid,
        token_id: &TokenId,
        condition_id: &str,
        now: DateTime<Utc>,
    ) -> BotResult<Option<VenueFeeCurveEvidence>> {
        let tok_str = token_id.as_str();
        if let Some(row) = sqlx::query(
            "SELECT revision, market_id, fee_asset, fee_rate::text AS fee_rate_s,
                    observed_at, valid_until
             FROM trade_venue_fee_curves
             WHERE canonical_account_id = $1
               AND token_id = $2
               AND valid_until > $3
             ORDER BY revision DESC
             LIMIT 1",
        )
        .bind(canonical_account_id)
        .bind(tok_str)
        .bind(now)
        .fetch_optional(&*self.pool)
        .await
        .map_err(|e| BotError::Storage(format!("load trade_venue_fee_curves failed: {e}")))?
        {
            let rev_i64: i64 = row.get("revision");
            let market_id: String = row.get("market_id");
            let fee_asset: String = row.get("fee_asset");
            let rate_s: String = row.get("fee_rate_s");
            let fee_rate = Decimal::from_str(&rate_s)
                .map_err(|_| BotError::VenueFeeCurve("stored_venue_fee_rate_invalid".to_owned()))?;
            let observed_at: DateTime<Utc> = row.get("observed_at");
            let valid_until: DateTime<Utc> = row.get("valid_until");
            let ev = VenueFeeCurveEvidence::new(
                canonical_account_id,
                token_id.clone(),
                market_id,
                fee_asset,
                fee_rate,
                observed_at,
                valid_until,
                u64::try_from(rev_i64.max(1)).unwrap_or(1),
            )?;
            if ev.is_fresh_for(Some(canonical_account_id), Some(token_id), now) {
                return Ok(Some(ev));
            }
        }

        let Ok(Some(fee_rate)) = self.gateway.get_taker_fee_rate(tok_str, condition_id).await
        else {
            return Ok(None);
        };
        let valid_until = now + Duration::seconds(25);
        let next_rev: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(revision), 0) + 1
             FROM trade_venue_fee_curves
             WHERE canonical_account_id = $1 AND token_id = $2",
        )
        .bind(canonical_account_id)
        .bind(tok_str)
        .fetch_one(&*self.pool)
        .await
        .unwrap_or(1);
        let market_id_clean = if condition_id.trim().is_empty() {
            tok_str
        } else {
            condition_id.trim()
        };
        let _ = sqlx::query(
            "INSERT INTO trade_venue_fee_curves (
                 canonical_account_id, token_id, revision, market_id,
                 fee_asset, fee_rate, observed_at, valid_until
             ) VALUES ($1, $2, $3, $4, 'pUSD', $5::numeric, $6, $7)
             ON CONFLICT (canonical_account_id, token_id, revision) DO NOTHING",
        )
        .bind(canonical_account_id)
        .bind(tok_str)
        .bind(next_rev.max(1))
        .bind(market_id_clean)
        .bind(fee_rate.to_string())
        .bind(now)
        .bind(valid_until)
        .execute(&*self.pool)
        .await;

        let ev = VenueFeeCurveEvidence::new(
            canonical_account_id,
            token_id.clone(),
            market_id_clean,
            "pUSD",
            fee_rate,
            now,
            valid_until,
            u64::try_from(next_rev.max(1)).unwrap_or(1),
        )?;
        Ok(Some(ev))
    }

    pub async fn execute_copy_order(
        &self,
        req: &CopyOrderExecutionRequest,
    ) -> BotResult<CopyOrderExecutionOutcome> {
        // 1. Permission, geoblock, per-account trading control, dormant-token, and degraded-scope checks.
        if !self.permissions.allows_dispatch(req.purpose) {
            return Err(BotError::Risk("trading_permission_denied".into()));
        }
        if req.live
            && req.side == OrderSide::Buy
            && req.purpose == SubmissionPurpose::Standard
            && self.geoblocked.load(Ordering::Acquire)
        {
            return Err(BotError::Risk("geoblock_denied".into()));
        }
        if self.enforce_account_control
            && req.purpose == SubmissionPurpose::Standard
            && !TradingAccountControlRepo::is_enabled(&self.pool, &req.user_id).await?
        {
            return Err(BotError::Risk("trading_account_control_paused".into()));
        }
        let now_ms = u64::try_from(req.now.timestamp_millis().max(0)).unwrap_or(0);
        let now_epoch = req.now.timestamp();
        if self.permissions.is_token_dormant(&req.token_id, now_ms) {
            return Err(BotError::Risk("token_dormant".into()));
        }
        if req.side == OrderSide::Buy
            && LeaderSellSafetyScopeRepo::is_buy_paused(
                &self.pool,
                req.leader_wallet,
                &req.token_id,
            )
            .await?
        {
            return Err(BotError::Risk("leader_sell_fraction_scope_degraded".into()));
        }

        // 2. MarketStateStore executable quote + tick metadata + BookSpreadGate check.
        let mono_now = Instant::now();
        let tick = self
            .market_store
            .get_tick(&req.token_id)
            .ok_or_else(|| BotError::TickSizeUnavailable(req.token_id.clone()))?;
        let unavailable =
            |reason: &str| BotError::Risk(format!("market_quote_unavailable:{reason}"));
        // The best price on the other side. An exit needs a buyer and nothing else: a wide or
        // one-sided book is no reason to keep the position.
        let best_price = match req.side {
            OrderSide::Buy => {
                let quote = self
                    .market_store
                    .get_executable_quote(&req.token_id, &self.freshness_policy, mono_now)
                    .map_err(unavailable)?;
                self.spread_gate
                    .check_execution_book(
                        Some(quote.best_bid),
                        Some(quote.best_ask),
                        tick.tick_size,
                    )
                    .map_err(|code| BotError::Risk(code.to_owned()))?;
                quote.best_ask
            }
            OrderSide::Sell => {
                self.market_store
                    .get_executable_bid_depth(&req.token_id, &self.freshness_policy, mono_now)
                    .map_err(unavailable)?
                    .first()
                    .ok_or_else(|| unavailable("bid_depth_empty"))?
                    .price
            }
        };

        // 3. Conservative price quantization, raw micro-amounts, and `FeeReservationEngine` quote.
        let raw_limit_price = match req.price_limit_override {
            Some(override_px) => override_px,
            None => {
                let bps_denom = Decimal::from(10_000_u32);
                match req.side {
                    OrderSide::Buy => {
                        let factor = Decimal::from(10_000_u32.saturating_add(req.max_slippage_bps))
                            / bps_denom;
                        (best_price * factor).min(Decimal::ONE - tick.tick_size)
                    }
                    OrderSide::Sell => {
                        let factor = Decimal::from(10_000_u32.saturating_sub(req.max_slippage_bps))
                            / bps_denom;
                        (best_price * factor).max(tick.tick_size)
                    }
                }
            }
        };
        let quantized_px = quantize_price_to_tick(
            raw_limit_price,
            tick.tick_size,
            req.side,
            TickRounding::Conservative,
        )?;
        if quantized_px <= Decimal::ZERO || quantized_px >= Decimal::ONE {
            return Err(BotError::InvalidAmount(
                "quantized price_limit must lie strictly inside (0, 1)".into(),
            ));
        }

        let parsed_token_id = TokenId::parse(&req.token_id)?;
        let (exchange_address, domain_version) =
            settlement_exchange(&req.condition_id, &parsed_token_id, tick.neg_risk)?;
        // The venue rejects a SELL on the approval it last read, so it reads the position again
        // while the order is prepared and signed.
        let position_allowance = (req.live && req.side == OrderSide::Sell).then(|| {
            let gateway = Arc::clone(&self.gateway);
            let token = parsed_token_id.clone();
            let protocol_v2 = is_protocol_v2(&req.condition_id, &parsed_token_id);
            tokio::spawn(async move {
                gateway
                    .refresh_position_allowance(token.as_str(), protocol_v2, now_epoch)
                    .await
            })
        });

        // For live BUY execution, resolve builder-fee evidence and token-specific
        // `trade_venue_fee_curves` (refreshing from the market's fee schedule when stale)
        // when the caller did not supply pre-resolved fee evidence. Fails closed when unavailable.
        let resolved_builder_ev: Option<BuilderFeeEvidence> =
            if let Some(ref supplied) = req.builder_fee_evidence {
                Some(supplied.clone())
            } else if req.live
                && req.side == OrderSide::Buy
                && let Some(cid) = req.canonical_account_id
            {
                self.zero_builder_fee_evidence(cid, req.builder_bytes32, req.now)?
            } else {
                None
            };
        let resolved_venue_ev: Option<VenueFeeCurveEvidence> =
            if let Some(ref supplied) = req.venue_fee_evidence {
                Some(supplied.clone())
            } else if req.live
                && req.side == OrderSide::Buy
                && let Some(cid) = req.canonical_account_id
            {
                self.resolve_venue_fee_evidence(cid, &parsed_token_id, &req.condition_id, req.now)
                    .await?
            } else {
                None
            };

        let (raw_amounts, reserved_usdc, reserved_shares, fee_meta) = match req.side {
            OrderSide::Buy => {
                let notional = match (req.requested_notional_usdc, req.requested_shares) {
                    (Some(n), _) if n > Decimal::ZERO => n,
                    (None, Some(sh)) if sh > Decimal::ZERO => (sh * quantized_px).normalize(),
                    _ => {
                        return Err(BotError::Validation(
                            "BUY copy order requires positive requested_notional_usdc or requested_shares"
                                .into(),
                        ));
                    }
                };
                let ceiling_shares = BuyFeeAmounts::share_ceiling(notional, quantized_px)?;
                if ceiling_shares < tick.min_order_size {
                    return Err(BotError::Risk("order_shares_below_venue_minimum".into()));
                }
                let raw = polymarket_raw_amounts(
                    OrderSide::Buy,
                    ceiling_shares,
                    quantized_px,
                    tick.tick_size,
                    Some(notional),
                )?;
                let actual_shares = Decimal::from(raw.taker_amount) / Decimal::from(MICRO_SCALE);
                let actual_notional = Decimal::from(raw.maker_amount) / Decimal::from(MICRO_SCALE);
                let quote_shares = BuyFeeAmounts::share_ceiling(actual_notional, quantized_px)?;
                let fee_quote = self.fee_engine.quote_buy(QuoteBuyInput {
                    notional: actual_notional,
                    shares: quote_shares,
                    price: quantized_px,
                    fee_asset: "pUSD",
                    now: req.now,
                    live: req.live,
                    venue_evidence: resolved_venue_ev.as_ref(),
                    builder_evidence: resolved_builder_ev.as_ref(),
                    canonical_account_id: req.canonical_account_id,
                    chain_id: Some(self.chain_id),
                    token_id: Some(&parsed_token_id),
                })?;
                (
                    raw,
                    fee_quote.reserved_cash,
                    actual_shares,
                    json!({
                        "notional_usdc": fee_quote.notional.to_string(),
                        "venue_fee_usdc": fee_quote.venue_fee.to_string(),
                        "builder_fee_usdc": fee_quote.builder_fee.to_string(),
                        "reserved_cash_usdc": fee_quote.reserved_cash.to_string(),
                        "policy_version": fee_quote.policy_version,
                    }),
                )
            }
            OrderSide::Sell => {
                let req_sh = req.requested_shares.ok_or_else(|| {
                    BotError::Validation("SELL copy order requires requested_shares".into())
                })?;
                if req_sh < tick.min_order_size {
                    return Err(BotError::Risk("order_shares_below_venue_minimum".into()));
                }
                let raw = polymarket_raw_amounts(
                    OrderSide::Sell,
                    req_sh,
                    quantized_px,
                    tick.tick_size,
                    None,
                )?;
                let actual_shares = Decimal::from(raw.maker_amount) / Decimal::from(MICRO_SCALE);
                if actual_shares < tick.min_order_size {
                    return Err(BotError::Risk("order_shares_below_venue_minimum".into()));
                }
                (raw, Decimal::ZERO, actual_shares, json!({}))
            }
        };

        // 3b. Off-lock BUY metadata & per-held-token fee preparation (BEFORE acquiring DB locks).
        let prepared = if req.side == OrderSide::Buy
            && req.purpose == SubmissionPurpose::Standard
            && (self.account_risk_admission.is_some() || self.account_loss_policy.is_some())
        {
            self.prepare_buy_risk_evidence(req, resolved_venue_ev.as_ref())
                .await?
        } else {
            BuyPreparation {
                target_event_metadata_verified: true,
                ..BuyPreparation::default()
            }
        };

        // 4. Claim `IntentRegistry` per-scope guard.
        let leader_hex = req.leader_wallet.to_lower_hex();
        let intent_key_obj = OrderIntentKey {
            user_id: req.user_id.clone(),
            leader_wallet: leader_hex.clone(),
            condition_id: req.condition_id.clone(),
            token_id: req.token_id.clone(),
            side: req.side,
            reason: req.reason,
            source_event_id: req.source_event_id.clone(),
            task_id: req.task_id.clone(),
        };
        let intent_key = intent_key_obj.stable_key();
        let idempotency_key = intent_key_obj.submission_key();
        let reservation_id = format!("res:{}", Uuid::new_v4());
        let dispatch_attempt_id = Uuid::new_v4().to_string();

        let scope = PositionScope {
            user_id: req.user_id.clone(),
            condition_id: req.condition_id.clone(),
            token_id: req.token_id.clone(),
        };
        self.intent_registry.begin_scoped_intent(
            scope,
            &intent_key,
            reserved_usdc,
            reserved_shares,
        )?;

        // 5. Serialize BUY exposure/loss admission + reservation under ONE advisory-locked tx
        //    (or create advisory-locked SELL reservation).
        let res_meta = json!({
            "task_id": req.task_id,
            "leader_wallet": leader_hex,
            "source_event_id": req.source_event_id,
            "fee": fee_meta,
        });
        let reservation_res = match req.side {
            OrderSide::Buy => {
                self.admit_and_reserve_buy(
                    req,
                    &reservation_id,
                    &intent_key,
                    &raw_amounts,
                    reserved_usdc,
                    reserved_shares,
                    now_epoch,
                    res_meta,
                    resolved_builder_ev.as_ref(),
                    &prepared,
                )
                .await
            }
            OrderSide::Sell => {
                ReservationsRepo::create_sell_reservation_checked(
                    &self.pool,
                    &reservation_id,
                    &req.user_id,
                    &intent_key,
                    &req.condition_id,
                    &req.token_id,
                    req.reason.as_str(),
                    reserved_shares,
                    req.owned_shares,
                    now_epoch,
                    self.reservation_ttl_secs,
                    res_meta,
                )
                .await
            }
        };
        let reservation = match reservation_res {
            Ok(r) => r,
            Err(e) => {
                let _ = self
                    .intent_registry
                    .finalize_by_reconciler(&intent_key, IntentState::Error);
                return Err(e);
            }
        };

        // 6. Atomically acquire PostgreSQL submission lock (`orders.status = 'pending_lock'`) AND
        //    (for protective exits) persist `copy_task_risk_lots.pending_exits` keyed by
        //    `idempotency_key` in ONE SINGLE transaction so neither an orphan pending_exit nor an
        //    unlinked order can ever exist on crash or race against `VenueReconciler`.
        let request_json = json!({
            "reservation_id": reservation.id,
            "intent_key": intent_key,
            "task_id": req.task_id,
            "signal_id": req.source_event_id,
            "condition_id": req.condition_id,
            "token_id": req.token_id,
            "side": req.side.as_wire_str(),
            "maker": req.maker_address.to_lower_hex(),
            "price_limit": quantized_px.to_string(),
            "shares": reserved_shares.to_string(),
            "order_type": req.order_type.as_str(),
            "protective_exit": req.protective_exit_link,
        });
        let pending_exit_rec = req
            .protective_exit_link
            .as_ref()
            .map(|pe| PendingExitRecord {
                lot_id: pe.lot_id.as_str(),
                requested_shares: pe.requested_shares,
                target_shares: pe.target_shares,
                level_id: pe.level_id.as_deref(),
                reason: pe.reason.as_str(),
                terminal: pe.terminal,
                submitted_at: req.now,
            });
        let lock_acquired = match OrdersAndFillsRepo::try_acquire_submission_lock_with_pending_exit(
            &self.pool,
            &idempotency_key,
            &req.user_id,
            Some(&leader_hex),
            &req.promotion_id,
            &dispatch_attempt_id,
            request_json,
            pending_exit_rec,
        )
        .await
        {
            Ok(ok) => ok,
            Err(e) => {
                let _ = ReservationsRepo::mark_released(
                    &self.pool,
                    &req.user_id,
                    &reservation.id,
                    now_epoch,
                )
                .await;
                let _ = self
                    .intent_registry
                    .finalize_by_reconciler(&intent_key, IntentState::Error);
                return Err(e);
            }
        };

        if !lock_acquired {
            let _ = ReservationsRepo::mark_released(
                &self.pool,
                &req.user_id,
                &reservation.id,
                now_epoch,
            )
            .await;
            let _ = self
                .intent_registry
                .finalize_by_reconciler(&intent_key, IntentState::Cancelled);
            return Err(BotError::Conflict(
                "duplicate_order_idempotency_submission_lock".into(),
            ));
        }

        // 7. Sign `CanonicalOrderPayload` (`PreSignPool::claim_or_sign_local` or Paper)
        //    BEFORE admitting venue transport dispatch so signer errors never strand reservations!
        let order_expires_at = req.now + Duration::seconds(self.order_ttl_secs.max(5));

        let presign_key = PreSignKey {
            canonical_account_id: req.canonical_account_id.unwrap_or_else(Uuid::nil),
            grant_id: req.grant_id.unwrap_or_else(Uuid::nil),
            grant_revision: req.grant_revision.max(1),
            owner_epoch: req
                .owner_lease
                .as_ref()
                .and_then(|l| u64::try_from(l.epoch).ok())
                .unwrap_or(1),
            stop_generation: req.stop_generation.max(1),
            task_id: req.task_id.clone(),
            task_revision: req.task_revision.max(1),
            chain_id: self.chain_id,
            exchange_address,
            domain_version: domain_version.to_owned(),
            token_id: parsed_token_id.clone(),
            side: req.side,
            maker: req.maker_address,
            signer: req.maker_address,
            maker_amount_micro: raw_amounts.maker_amount,
            taker_amount_micro: raw_amounts.taker_amount,
            order_type: req.order_type,
            post_only: req.post_only,
            builder_bytes32: req.builder_bytes32,
            tick_size: tick.tick_size,
        };

        let sign_result: BotResult<(CanonicalOrderPayload, String, Option<u64>, bool)> =
            match &self.signer_mode {
                ExecutionSignerMode::Local(signer) => self
                    .presign_pool
                    .claim_or_sign_local(
                        signer,
                        &presign_key,
                        quantized_px,
                        req.now,
                        now_ms,
                        order_expires_at,
                    )
                    .map(|(claimed, hit)| {
                        let sig = claimed.signature_hex().to_owned();
                        (claimed.payload, sig, Some(claimed.candidate_id), hit)
                    }),
                ExecutionSignerMode::Paper => {
                    let salt = self.presign_pool.allocate_salt(now_ms);
                    let payload = CanonicalOrderPayload {
                        venue_id: "polymarket".to_owned(),
                        chain_id: self.chain_id,
                        exchange_address,
                        domain_version: domain_version.to_owned(),
                        token_id: parsed_token_id,
                        side: req.side,
                        maker: req.maker_address,
                        signer: req.maker_address,
                        maker_amount_micro: raw_amounts.maker_amount,
                        taker_amount_micro: raw_amounts.taker_amount,
                        signature_type: 3,
                        salt,
                        timestamp_ms: now_ms,
                        expiration_unix: 0,
                        order_type: req.order_type,
                        post_only: req.post_only,
                        metadata_bytes32: Bytes32::ZERO,
                        builder_bytes32: req.builder_bytes32,
                        price_limit: quantized_px,
                        order_expires_at,
                    };
                    Ok((payload, "0xpaper".to_owned(), None, false))
                }
            };

        let (payload, signature_hex, candidate_id_opt, presign_hit) = match sign_result {
            Ok(tuple) => tuple,
            Err(sign_err) => {
                if let Some(ref pe) = req.protective_exit_link {
                    let _ = RiskLotsRepo::clear_pending_exit(
                        &self.pool,
                        &pe.lot_id,
                        "",
                        &idempotency_key,
                    )
                    .await;
                }
                let _ = OrdersAndFillsRepo::save_attempt_outcome(
                    &self.pool,
                    &req.user_id,
                    &idempotency_key,
                    &dispatch_attempt_id,
                    None,
                    "submission_failed",
                    json!({"stage": "signing_failed"}),
                    Some(&sign_err.to_string()),
                )
                .await;
                let _ = ReservationsRepo::mark_released(
                    &self.pool,
                    &req.user_id,
                    &reservation.id,
                    now_epoch,
                )
                .await;
                let _ = self
                    .intent_registry
                    .finalize_by_reconciler(&intent_key, IntentState::Error);
                return Err(sign_err);
            }
        };

        if let Some(refresh) = position_allowance
            && !matches!(
                tokio::time::timeout(POSITION_ALLOWANCE_DEADLINE, refresh).await,
                Ok(Ok(Ok(())))
            )
        {
            // The venue may still know the approval, and an exit must not wait for it.
            tracing::warn!(token = %req.token_id, "position_allowance_refresh_failed");
        }

        // 8. Durable pre-transport dispatch fence (`AccountOwnershipRepo::admit_dispatch`) when lease active.
        let payload_sha256 = payload.payload_sha256_hex();
        let mut admission_id_opt = None;
        if let Some(ref lease) = req.owner_lease {
            let adm_id = Uuid::new_v4();
            if let Err(admit_err) = AccountOwnershipRepo::admit_dispatch(
                &self.pool,
                &req.user_id,
                lease,
                adm_id,
                &idempotency_key,
                &reservation.id,
                &idempotency_key,
                &dispatch_attempt_id,
                &payload_sha256,
            )
            .await
            {
                if let Some(ref pe) = req.protective_exit_link {
                    let _ = RiskLotsRepo::clear_pending_exit(
                        &self.pool,
                        &pe.lot_id,
                        "",
                        &idempotency_key,
                    )
                    .await;
                }
                let _ = OrdersAndFillsRepo::save_attempt_outcome(
                    &self.pool,
                    &req.user_id,
                    &idempotency_key,
                    &dispatch_attempt_id,
                    None,
                    "submission_failed",
                    json!({"stage": "dispatch_admission_refused"}),
                    Some(&admit_err.to_string()),
                )
                .await;
                let _ = ReservationsRepo::mark_released(
                    &self.pool,
                    &req.user_id,
                    &reservation.id,
                    now_epoch,
                )
                .await;
                let _ = self
                    .intent_registry
                    .finalize_by_reconciler(&intent_key, IntentState::Error);
                return Err(admit_err);
            }
            admission_id_opt = Some(adm_id);
        }

        // 9. Single-attempt venue dispatch (`gateway.submit_signed_order`) — NEVER auto-retries!
        if let Some(cid) = candidate_id_opt {
            self.presign_pool.mark_dispatched(cid);
        }
        let _ = self
            .intent_registry
            .transition_submitter(&intent_key, IntentState::Submitted);

        let submit_res = self
            .gateway
            .submit_signed_order(&payload, &signature_hex, now_epoch)
            .await;

        match submit_res {
            Ok(res) if res.accepted => {
                let Some(venue_order_id) = res.order_id.clone().filter(|s| !s.is_empty()) else {
                    // `accepted == true` without `order_id` is ambiguous!
                    if let Some(cid) = candidate_id_opt {
                        self.presign_pool.mark_uncertain(cid);
                    }
                    OrdersAndFillsRepo::save_attempt_outcome(
                        &self.pool,
                        &req.user_id,
                        &idempotency_key,
                        &dispatch_attempt_id,
                        None,
                        "submitted_unconfirmed",
                        json!({
                            "ambiguous_post_failure": true,
                            "reason": "accepted_without_order_id",
                            "payload_sha256": payload_sha256,
                        }),
                        Some("accepted_without_order_id"),
                    )
                    .await?;
                    if let Some(aid) = admission_id_opt {
                        AccountOwnershipRepo::mark_dispatch_unknown(&self.pool, aid).await?;
                    }
                    let _ = self
                        .intent_registry
                        .transition_submitter(&intent_key, IntentState::Confirming);
                    return Ok(CopyOrderExecutionOutcome::AmbiguousPendingRecovery {
                        reservation_id: reservation.id,
                        intent_key,
                        idempotency_key,
                        admission_id: admission_id_opt,
                        error_detail: "accepted_without_order_id".into(),
                    });
                };

                if let Some(cid) = candidate_id_opt {
                    self.presign_pool.mark_consumed(cid);
                }
                let resp_json = json!({
                    "orderID": venue_order_id,
                    "venue_status": res.status,
                    "transactionsHashes": res.transaction_hashes,
                    "takingAmount": res.taking_amount.map(|d| d.to_string()),
                    "makingAmount": res.making_amount.map(|d| d.to_string()),
                    SIMULATED: self.gateway.simulated_execution(&venue_order_id),
                });
                if let Some(ref pe) = req.protective_exit_link {
                    let _ = RiskLotsRepo::bind_pending_exit_order_id(
                        &self.pool,
                        &pe.lot_id,
                        &idempotency_key,
                        &venue_order_id,
                    )
                    .await;
                }
                OrdersAndFillsRepo::save_attempt_outcome(
                    &self.pool,
                    &req.user_id,
                    &idempotency_key,
                    &dispatch_attempt_id,
                    Some(&venue_order_id),
                    "submitted_unconfirmed",
                    resp_json,
                    None,
                )
                .await?;
                ReservationsRepo::bind_venue_order_id(
                    &self.pool,
                    &req.user_id,
                    &reservation.id,
                    &idempotency_key,
                    &venue_order_id,
                    now_epoch,
                )
                .await?;
                let _ = self
                    .intent_registry
                    .transition_submitter(&intent_key, IntentState::Confirming);
                self.market_store.evict(&req.token_id);

                Ok(CopyOrderExecutionOutcome::SubmittedUnconfirmed {
                    reservation_id: reservation.id,
                    intent_key,
                    idempotency_key,
                    venue_order_id,
                    admission_id: admission_id_opt,
                    presign_hit,
                })
            }

            Ok(res) => {
                // Explicit non-accepted zero-fill rejection (e.g. unfilled FOK / FAK cancelled at venue).
                let zero_fill = res.taking_amount.unwrap_or(Decimal::ZERO).is_zero()
                    && res.making_amount.unwrap_or(Decimal::ZERO).is_zero();
                if !zero_fill {
                    // Partial fill reported alongside `accepted == false`: treat as `submitted_unconfirmed` for reconciler!
                    if let Some(ref vid) = res.order_id {
                        if let Some(ref pe) = req.protective_exit_link {
                            let _ = RiskLotsRepo::bind_pending_exit_order_id(
                                &self.pool,
                                &pe.lot_id,
                                &idempotency_key,
                                vid,
                            )
                            .await;
                        }
                        OrdersAndFillsRepo::save_attempt_outcome(
                            &self.pool,
                            &req.user_id,
                            &idempotency_key,
                            &dispatch_attempt_id,
                            Some(vid),
                            "submitted_unconfirmed",
                            json!({
                                "orderID": vid,
                                "venue_status": res.status,
                                SIMULATED: self.gateway.simulated_execution(vid),
                            }),
                            None,
                        )
                        .await?;
                        ReservationsRepo::bind_venue_order_id(
                            &self.pool,
                            &req.user_id,
                            &reservation.id,
                            &idempotency_key,
                            vid,
                            now_epoch,
                        )
                        .await?;
                        let _ = self
                            .intent_registry
                            .transition_submitter(&intent_key, IntentState::Confirming);
                        return Ok(CopyOrderExecutionOutcome::SubmittedUnconfirmed {
                            reservation_id: reservation.id,
                            intent_key,
                            idempotency_key,
                            venue_order_id: vid.clone(),
                            admission_id: admission_id_opt,
                            presign_hit,
                        });
                    }
                }

                if let Some(cid) = candidate_id_opt {
                    self.presign_pool.mark_consumed(cid);
                }
                let reason = if res.error_msg.is_empty() {
                    res.status.clone()
                } else {
                    res.error_msg.clone()
                };
                OrdersAndFillsRepo::save_attempt_outcome(
                    &self.pool,
                    &req.user_id,
                    &idempotency_key,
                    &dispatch_attempt_id,
                    res.order_id.as_deref(),
                    "rejected",
                    json!({
                        "accepted": false,
                        "orderID": res.order_id,
                        "status": res.status,
                        "errorMsg": res.error_msg,
                    }),
                    Some(&reason),
                )
                .await?;
                if let Some(aid) = admission_id_opt {
                    AccountOwnershipRepo::resolve_dispatch(
                        &self.pool,
                        aid,
                        res.order_id.as_deref(),
                        "venue_rejected_zero_fill",
                    )
                    .await?;
                }
                if let Some(ref pe) = req.protective_exit_link {
                    let _ = RiskLotsRepo::clear_pending_exit(
                        &self.pool,
                        &pe.lot_id,
                        res.order_id.as_deref().unwrap_or(""),
                        &idempotency_key,
                    )
                    .await;
                }
                ReservationsRepo::mark_released(
                    &self.pool,
                    &req.user_id,
                    &reservation.id,
                    now_epoch,
                )
                .await?;
                let _ = self
                    .intent_registry
                    .finalize_by_reconciler(&intent_key, IntentState::Cancelled);

                Ok(CopyOrderExecutionOutcome::Rejected {
                    reservation_id: reservation.id,
                    intent_key,
                    idempotency_key,
                    reason,
                })
            }

            Err(BotError::PolymarketApi {
                ref code,
                status: Some(http_code @ (400 | 401 | 403 | 404 | 422)),
                ambiguous: false,
            }) => {
                // Proven unambiguous pre-engine HTTP rejection: safe to release!
                if let Some(cid) = candidate_id_opt {
                    self.presign_pool.mark_consumed(cid);
                }
                let err_str = format!("polymarket_rejected_{http_code}:{code}");
                OrdersAndFillsRepo::save_attempt_outcome(
                    &self.pool,
                    &req.user_id,
                    &idempotency_key,
                    &dispatch_attempt_id,
                    None,
                    "rejected",
                    json!({"http_status": http_code, "code": code}),
                    Some(&err_str),
                )
                .await?;
                if let Some(aid) = admission_id_opt {
                    AccountOwnershipRepo::resolve_dispatch(
                        &self.pool,
                        aid,
                        None,
                        "explicit_http_rejection",
                    )
                    .await?;
                }
                if let Some(ref pe) = req.protective_exit_link {
                    let _ = RiskLotsRepo::clear_pending_exit(
                        &self.pool,
                        &pe.lot_id,
                        "",
                        &idempotency_key,
                    )
                    .await;
                }
                ReservationsRepo::mark_released(
                    &self.pool,
                    &req.user_id,
                    &reservation.id,
                    now_epoch,
                )
                .await?;
                let _ = self
                    .intent_registry
                    .finalize_by_reconciler(&intent_key, IntentState::Error);
                Err(BotError::PolymarketApi {
                    code: code.clone(),
                    status: Some(http_code),
                    ambiguous: false,
                })
            }

            Err(ambig_err) => {
                // Ambiguous transport/HTTP failure (`429`, `5xx`, timeout, malformed body):
                // NEVER release reservation; mark dispatch `unknown` and hold for 3-scan recovery!
                if let Some(cid) = candidate_id_opt {
                    self.presign_pool.mark_uncertain(cid);
                }
                let err_detail = ambig_err.to_string();
                OrdersAndFillsRepo::save_attempt_outcome(
                    &self.pool,
                    &req.user_id,
                    &idempotency_key,
                    &dispatch_attempt_id,
                    None,
                    "submitted_unconfirmed",
                    json!({
                        "ambiguous_post_failure": true,
                        "payload_sha256": payload_sha256,
                        "salt": payload.salt,
                    }),
                    Some(&err_detail),
                )
                .await?;
                if let Some(aid) = admission_id_opt {
                    AccountOwnershipRepo::mark_dispatch_unknown(&self.pool, aid).await?;
                }
                let _ = self
                    .intent_registry
                    .transition_submitter(&intent_key, IntentState::Confirming);

                Ok(CopyOrderExecutionOutcome::AmbiguousPendingRecovery {
                    reservation_id: reservation.id,
                    intent_key,
                    idempotency_key,
                    admission_id: admission_id_opt,
                    error_detail: err_detail,
                })
            }
        }
    }
}

/// Live & paper venue reconciler constructing real `FourProbeOrderEvidence` and
/// `AmbiguousScanObservation` from `ClobGateway` + optional `PolymarketDataClient` and executing
/// `ReconciliationService` & `AmbiguousSubmissionRecoveryService`.
pub struct VenueReconciler {
    pub pool: Arc<PgPool>,
    pub gateway: Arc<dyn ClobGateway>,
    pub data_client: Option<Arc<PolymarketDataClient>>,
    pub intent_registry: Arc<IntentRegistry>,
    pub ambiguous_recovery: AmbiguousSubmissionRecoveryService,
}

impl VenueReconciler {
    #[must_use]
    pub fn new(
        pool: Arc<PgPool>,
        gateway: Arc<dyn ClobGateway>,
        data_client: Option<Arc<PolymarketDataClient>>,
        intent_registry: Arc<IntentRegistry>,
    ) -> Self {
        Self {
            pool,
            gateway,
            data_client,
            intent_registry,
            ambiguous_recovery: AmbiguousSubmissionRecoveryService::default(),
        }
    }

    pub async fn reconcile_pending_orders_for_user(
        &self,
        user_id: &str,
        dry_run: bool,
    ) -> BotResult<Value> {
        let now_epoch = Utc::now().timestamp();
        let rows = sqlx::query(
            "SELECT
                 o.idempotency_key,
                 o.user_id,
                 o.leader_id,
                 o.order_id,
                 o.status,
                 o.matched_total,
                 o.request_json,
                 NULLIF(o.response_json->'simulated', 'null'::jsonb) AS simulated,
                 EXTRACT(EPOCH FROM o.created_at)::bigint AS placed_at,
                 r.id AS res_id,
                 r.order_intent_key AS res_intent_key,
                 r.condition_id AS res_condition_id,
                 r.token_id AS res_token_id,
                 r.side AS res_side,
                 r.reason AS res_reason,
                 r.reserved_usdc AS res_usdc,
                 r.reserved_size AS res_size,
                 r.status AS res_status,
                 r.created_at AS res_created_at,
                 r.updated_at AS res_updated_at,
                 r.expires_at AS res_expires_at,
                 r.order_id AS res_order_id,
                 r.venue_order_id AS res_venue_order_id,
                 r.metadata_json AS res_meta,
                 d.admission_id AS disp_admission_id,
                 (o.status = ANY($2)) AS is_final
             FROM orders o
             LEFT JOIN order_reservations r
                 ON r.user_id = o.user_id
                AND (
                    r.id = COALESCE(o.request_json->>'reservation_id', '')
                    OR r.order_id = o.idempotency_key
                    OR (o.order_id IS NOT NULL AND r.venue_order_id = o.order_id)
                )
             LEFT JOIN trade_owner_dispatches d
                 ON d.intent_key = o.idempotency_key
                 OR (r.id IS NOT NULL AND d.reservation_id = r.id)
             WHERE o.user_id = $1
               AND (
                   NOT o.status = ANY($2)
                   -- The bot stopped after the last fill and before the money was released.
                   OR ((r.status = 'active' OR d.resolution = 'unresolved')
                       AND o.updated_at < now() - interval '10 seconds')
               )
             ORDER BY o.created_at ASC, o.idempotency_key ASC
             LIMIT 200",
        )
        .bind(user_id)
        .bind(FINAL_ORDER_STATUSES)
        .fetch_all(&*self.pool)
        .await
        .map_err(|e| {
            BotError::Storage(format!("fetch pending orders for reconcile failed: {e}"))
        })?;

        let mut items = Vec::with_capacity(rows.len());
        let mut reconciled_terminal_count = 0_usize;
        let mut recovered_order_ids_count = 0_usize;
        let mut confirmed_absent_count = 0_usize;

        for r in rows {
            let idem_key: String = r.get("idempotency_key");
            let leader_id: Option<String> = r.get("leader_id");
            let venue_oid_opt: Option<String> = r.get("order_id");
            let req_json: Value = r.get("request_json");

            let res_id_opt: Option<String> = r.get("res_id");
            let condition_id = r
                .get::<Option<String>, _>("res_condition_id")
                .or_else(|| {
                    req_json
                        .get("condition_id")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .unwrap_or_default();
            let token_id = r
                .get::<Option<String>, _>("res_token_id")
                .or_else(|| {
                    req_json
                        .get("token_id")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .unwrap_or_default();
            let side = r
                .get::<Option<String>, _>("res_side")
                .or_else(|| {
                    req_json
                        .get("side")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .unwrap_or_else(|| "BUY".into());
            let intent_key = r
                .get::<Option<String>, _>("res_intent_key")
                .or_else(|| {
                    req_json
                        .get("intent_key")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .unwrap_or_else(|| idem_key.clone());
            let maker_opt = req_json
                .get("maker")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
            let admission_id = r
                .get::<Option<Uuid>, _>("disp_admission_id")
                .unwrap_or_else(Uuid::nil);

            let reservation_opt = res_id_opt.map(|rid| {
                let usdc_s = r
                    .get::<Option<String>, _>("res_usdc")
                    .unwrap_or_else(|| "0".into());
                let size_s = r
                    .get::<Option<String>, _>("res_size")
                    .unwrap_or_else(|| "0".into());
                OrderReservationRow {
                    id: rid,
                    user_id: user_id.to_owned(),
                    order_intent_key: intent_key.clone(),
                    condition_id: condition_id.clone(),
                    token_id: token_id.clone(),
                    side: side.clone(),
                    reason: r.get::<Option<String>, _>("res_reason").unwrap_or_default(),
                    reserved_usdc: Decimal::from_str(&usdc_s).unwrap_or(Decimal::ZERO),
                    reserved_size: Decimal::from_str(&size_s).unwrap_or(Decimal::ZERO),
                    status: r
                        .get::<Option<String>, _>("res_status")
                        .unwrap_or_else(|| "active".into()),
                    created_at: r
                        .get::<Option<i64>, _>("res_created_at")
                        .unwrap_or(now_epoch),
                    updated_at: r
                        .get::<Option<i64>, _>("res_updated_at")
                        .unwrap_or(now_epoch),
                    expires_at: r
                        .get::<Option<i64>, _>("res_expires_at")
                        .unwrap_or(now_epoch),
                    order_id: r.get("res_order_id"),
                    venue_order_id: r.get("res_venue_order_id"),
                    metadata_json: r.get("res_meta"),
                }
            });

            if r.get::<bool, _>("is_final") {
                let released = !dry_run
                    && self
                        .release_final_order(
                            user_id,
                            &side,
                            venue_oid_opt.as_deref(),
                            admission_id,
                            reservation_opt.as_ref(),
                            now_epoch,
                        )
                        .await?;
                if released {
                    reconciled_terminal_count += 1;
                    let matched: String = r.get("matched_total");
                    let is_filled =
                        Decimal::from_str(&matched).is_ok_and(|shares| shares > Decimal::ZERO);
                    let state = if is_filled {
                        IntentState::Done
                    } else {
                        IntentState::Cancelled
                    };
                    let _ = self
                        .intent_registry
                        .finalize_by_reconciler(&intent_key, state);
                }
                items.push(json!({
                    "idempotency_key": idem_key,
                    "order_id": venue_oid_opt,
                    "mode": "final_order_release",
                    "dry_run": dry_run,
                    "released": released,
                }));
                continue;
            }

            if let Some(venue_oid) = venue_oid_opt.filter(|s| !s.is_empty()) {
                if let Some(simulated) = r.get::<Option<Value>, _>("simulated") {
                    match serde_json::from_value(simulated) {
                        Ok(execution) => self.gateway.restore_simulated(execution),
                        Err(error) => tracing::warn!(%error, "stored simulation not readable"),
                    }
                }
                let probe = match self
                    .build_four_probe_evidence(
                        &venue_oid,
                        &condition_id,
                        &token_id,
                        maker_opt,
                        r.get("placed_at"),
                        now_epoch,
                    )
                    .await
                {
                    // Tried again by the next scan; the other orders must not wait for it.
                    Err(BotError::ReconciliationRequired(code)) => {
                        items.push(json!({
                            "idempotency_key": idem_key,
                            "order_id": venue_oid,
                            "mode": code,
                        }));
                        continue;
                    }
                    other => other?,
                };

                if dry_run {
                    items.push(json!({
                        "idempotency_key": idem_key,
                        "order_id": venue_oid,
                        "mode": "venue_order_lookup",
                        "dry_run": true,
                        "direct_order_terminal": probe.direct_order_terminal,
                        "direct_matched_shares": probe.direct_matched_shares.to_string(),
                        "is_open_in_book": probe.is_open_in_book,
                        "has_pending_trades": probe.has_pending_trades,
                        "confirmed_fills_total_shares": probe.confirmed_fills_total_shares.to_string(),
                        "weighted_avg_fill_price": probe.weighted_avg_fill_price.to_string(),
                    }));
                    continue;
                }

                if let Some(ref res_row) = reservation_opt {
                    let outcome = ReconciliationService
                        .reconcile_order(
                            &self.pool,
                            user_id,
                            leader_id.as_deref(),
                            &idem_key,
                            &venue_oid,
                            &res_row.id,
                            admission_id,
                            &condition_id,
                            &token_id,
                            &side,
                            Some(&probe),
                            now_epoch,
                        )
                        .await?;
                    // Note: confirmed BUY risk lots and protective SELL exit decrements,
                    // pending_exit cleanup, and market re-entry locks are projected atomically
                    // inside `OrdersAndFillsRepo::book_reconciled_fill_and_position` and
                    // `OrdersAndFillsRepo::set_order_status`.
                    if outcome.terminal_closed && outcome.reservation_released {
                        reconciled_terminal_count += 1;
                        let _ = self
                            .intent_registry
                            .finalize_by_reconciler(&intent_key, outcome.intent_state());
                    }
                    items.push(json!({
                        "idempotency_key": idem_key,
                        "order_id": venue_oid,
                        "mode": "venue_order_lookup",
                        "booked_delta_shares": outcome.booked_delta_shares.to_string(),
                        "terminal_closed": outcome.terminal_closed,
                        "reservation_released": outcome.reservation_released,
                        "confirmation_source": outcome.confirmation_source,
                    }));
                } else {
                    if probe.direct_order_terminal
                        && !probe.is_open_in_book
                        && !probe.has_pending_trades
                    {
                        let term = if probe.confirmed_fills_total_shares.is_zero() {
                            "cancelled"
                        } else {
                            "filled_reconciled"
                        };
                        OrdersAndFillsRepo::set_order_status(&self.pool, user_id, &idem_key, term)
                            .await?;
                        reconciled_terminal_count += 1;
                    }
                    items.push(json!({
                        "idempotency_key": idem_key,
                        "order_id": venue_oid,
                        "mode": "venue_order_lookup_unreserved",
                        "direct_order_terminal": probe.direct_order_terminal,
                    }));
                }
            } else {
                // Ambiguous submission without `venue_order_id` -> 3-scan recovery observation.
                let obs = self
                    .build_ambiguous_observation(
                        user_id,
                        &condition_id,
                        &token_id,
                        &side,
                        &req_json,
                        maker_opt,
                        r.get("placed_at"),
                        now_epoch,
                    )
                    .await?;

                if dry_run {
                    items.push(json!({
                        "idempotency_key": idem_key,
                        "order_id": Value::Null,
                        "mode": "unknown_submission",
                        "dry_run": true,
                        "matched_venue_order_id": obs.matched_venue_order_id,
                        "qualifies_as_complete_absence": obs.qualifies_as_complete_absence(),
                    }));
                    continue;
                }

                if let Some(ref res_row) = reservation_opt {
                    let step = self
                        .ambiguous_recovery
                        .evaluate_submission(
                            &self.pool,
                            user_id,
                            &idem_key,
                            res_row,
                            admission_id,
                            now_epoch,
                            &obs,
                        )
                        .await?;
                    let step_label = match &step {
                        AmbiguousRecoveryStep::WaitingForGrace => "waiting_for_grace",
                        AmbiguousRecoveryStep::RecoveredOrderId(_) => {
                            recovered_order_ids_count += 1;
                            "recovered_order_id"
                        }
                        AmbiguousRecoveryStep::Inconclusive { .. } => "inconclusive",
                        AmbiguousRecoveryStep::PendingMoreScans { .. } => "pending_more_scans",
                        AmbiguousRecoveryStep::ConfirmedAbsentAndReleased => {
                            confirmed_absent_count += 1;
                            let _ = self
                                .intent_registry
                                .finalize_by_reconciler(&intent_key, IntentState::Cancelled);
                            "confirmed_absent_and_released"
                        }
                    };
                    items.push(json!({
                        "idempotency_key": idem_key,
                        "mode": "unknown_submission",
                        "step": step_label,
                        "matched_venue_order_id": obs.matched_venue_order_id,
                    }));
                } else {
                    items.push(json!({
                        "idempotency_key": idem_key,
                        "mode": "unknown_submission_unreserved",
                        "qualifies_as_complete_absence": obs.qualifies_as_complete_absence(),
                    }));
                }
            }
        }

        Ok(json!({
            "status": "completed",
            "dry_run": dry_run,
            "user_id": user_id,
            "inspected_count": items.len(),
            "reconciled_terminal_count": reconciled_terminal_count,
            "recovered_order_ids_count": recovered_order_ids_count,
            "confirmed_absent_count": confirmed_absent_count,
            "items": items,
        }))
    }

    /// Give back what an order with a final result still holds. Returns `false` when it has to stay:
    /// a buy whose fee is unknown may have cost more than its fills say.
    async fn release_final_order(
        &self,
        user_id: &str,
        side: &str,
        venue_order_id: Option<&str>,
        admission_id: Uuid,
        reservation: Option<&OrderReservationRow>,
        now_epoch: i64,
    ) -> BotResult<bool> {
        if let Some(order_id) = venue_order_id.filter(|id| !id.is_empty() && side == "BUY") {
            let fills =
                OrdersAndFillsRepo::get_accounted_order_fills(&self.pool, user_id, order_id)
                    .await?;
            if !fills.all_fees_known {
                return Ok(false);
            }
        }
        AccountOwnershipRepo::resolve_dispatch(
            &self.pool,
            admission_id,
            venue_order_id,
            "reconciled_terminal",
        )
        .await?;
        if let Some(reservation) = reservation {
            ReservationsRepo::mark_released(&self.pool, user_id, &reservation.id, now_epoch)
                .await?;
        }
        Ok(true)
    }

    async fn build_four_probe_evidence(
        &self,
        venue_order_id: &str,
        condition_id: &str,
        token_id: &str,
        maker_address: Option<&str>,
        placed_at: i64,
        now_epoch: i64,
    ) -> BotResult<FourProbeOrderEvidence> {
        let direct_opt: Option<ClobOrderRecord> =
            self.gateway.get_order(venue_order_id, now_epoch).await?;

        let (cond_filter, asset_filter) = if !condition_id.is_empty() && !token_id.is_empty() {
            (Some(condition_id), Some(token_id))
        } else if !condition_id.is_empty() {
            (Some(condition_id), None)
        } else {
            (None, None)
        };

        let open_orders = self
            .gateway
            .list_open_orders(cond_filter, asset_filter, Some(venue_order_id), now_epoch)
            .await?;
        let is_open_in_book = open_orders
            .iter()
            .any(|o| o.order_id.eq_ignore_ascii_case(venue_order_id));

        let fills: Vec<ClobTradeFill> = self
            .gateway
            .get_fills(cond_filter, maker_address, None, now_epoch)
            .await?;

        let assoc_ids: BTreeSet<&str> = direct_opt
            .as_ref()
            .map(|d| d.associate_trades.iter().map(String::as_str).collect())
            .unwrap_or_default();

        let mut has_pending_trades = false;
        let mut confirmed_shares = Decimal::ZERO;
        let mut confirmed_notional = Decimal::ZERO;
        let mut failed_shares = Decimal::ZERO;
        let mut known_fee_sum = Decimal::ZERO;
        let mut taker_rate: Option<Decimal> = None;

        for raw_fill in &fills {
            let expanded = raw_fill.expand_legs(maker_address, Some(venue_order_id), None);
            let legs: Vec<&ClobTradeFill> = if expanded.is_empty() {
                vec![raw_fill]
            } else {
                expanded.iter().collect()
            };
            for f in legs {
                if !belongs_to_order(f, venue_order_id, &assoc_ids) {
                    continue;
                }
                let st_uc = f.status.trim().to_ascii_uppercase();
                if st_uc == "CONFIRMED" {
                    confirmed_shares += f.size;
                    confirmed_notional += f.size * f.price;
                    if let Some(explicit_fee) = f.fee.filter(|v| *v >= Decimal::ZERO) {
                        known_fee_sum += explicit_fee;
                    } else if !f
                        .trader_side
                        .as_deref()
                        .is_some_and(|role| role.eq_ignore_ascii_case("MAKER"))
                    {
                        // The venue reports no fee on a trade and its `fee_rate_bps` is always
                        // empty or zero, so the fee follows from the market's schedule.
                        // Booking a fill without its fee would close the order and keep its
                        // reservation for good, so an unreadable schedule is an error.
                        let rate = match taker_rate {
                            Some(rate) => rate,
                            None => self
                                .gateway
                                .get_taker_fee_rate(token_id, condition_id)
                                .await
                                .ok()
                                .flatten()
                                .ok_or_else(|| {
                                    BotError::ReconciliationRequired(VENUE_FEE_UNAVAILABLE.into())
                                })?,
                        };
                        taker_rate = Some(rate);
                        known_fee_sum += (f.size * rate * f.price * (Decimal::ONE - f.price))
                            .round_dp_with_strategy(
                                VENUE_FEE_DECIMALS,
                                RoundingStrategy::MidpointAwayFromZero,
                            );
                    }
                } else if matches!(st_uc.as_str(), "FAILED" | "REJECTED" | "CANCELLED") {
                    failed_shares += f.size;
                } else {
                    has_pending_trades = true;
                }
            }
        }

        let weighted_avg_fill_price = if confirmed_shares > Decimal::ZERO {
            (confirmed_notional / confirmed_shares).round_dp(6)
        } else {
            Decimal::ZERO
        };

        let (direct_order_terminal, direct_matched_shares) = match &direct_opt {
            Some(ord) => {
                let mapped = OrderLifecycleStatus::from_venue_status(&ord.status);
                let matched_and_confirmed = mapped
                    == Some(OrderLifecycleStatus::MatchedPendingConfirmation)
                    && !is_open_in_book
                    && !has_pending_trades
                    && ord.size_matched > Decimal::ZERO
                    && confirmed_shares + failed_shares >= ord.size_matched;
                let is_term =
                    mapped.is_some_and(OrderLifecycleStatus::is_terminal) || matched_and_confirmed;
                // A trade that failed on the chain is final and moved nothing. Still waiting for
                // it would keep the market blocked for good.
                let matched = (ord.size_matched - failed_shares).max(Decimal::ZERO);
                (is_term, matched)
            }
            // The venue shows an order it accepted only after a moment. Until then its absence
            // says nothing, and a filled order must not be booked as cancelled.
            None => {
                let grace = if confirmed_shares > Decimal::ZERO {
                    UNLISTED_FILLED_ORDER_SECONDS
                } else {
                    UNLISTED_ORDER_SECONDS
                };
                let is_term = !is_open_in_book
                    && !has_pending_trades
                    && now_epoch.saturating_sub(placed_at) >= grace;
                (is_term, Decimal::ZERO)
            }
        };

        Ok(FourProbeOrderEvidence {
            direct_order_terminal,
            direct_matched_shares,
            is_open_in_book,
            has_pending_trades,
            confirmed_fills_total_shares: confirmed_shares,
            weighted_avg_fill_price,
            total_known_fee_usdc: Some(known_fee_sum.normalize()),
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_ambiguous_observation(
        &self,
        user_id: &str,
        condition_id: &str,
        token_id: &str,
        side: &str,
        request_json: &Value,
        maker_address: Option<&str>,
        placed_at: i64,
        now_epoch: i64,
    ) -> BotResult<AmbiguousScanObservation> {
        let (cond_filter, asset_filter) = if !condition_id.is_empty() && !token_id.is_empty() {
            (Some(condition_id), Some(token_id))
        } else if !condition_id.is_empty() {
            (Some(condition_id), None)
        } else {
            (None, None)
        };

        let open_res = self
            .gateway
            .list_open_orders(cond_filter, asset_filter, None, now_epoch)
            .await;
        let fills_res = self
            .gateway
            .get_fills(cond_filter, maker_address, None, now_epoch)
            .await;

        let private_orders_complete = open_res.is_ok();
        let private_fills_complete = fills_res.is_ok();

        let expected_shares = request_json
            .get("shares")
            .and_then(Value::as_str)
            .and_then(|s| Decimal::from_str(s).ok());
        let expected_px = request_json
            .get("price_limit")
            .and_then(Value::as_str)
            .and_then(|s| Decimal::from_str(s).ok());
        let expected_side = if side.eq_ignore_ascii_case("SELL") {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        };

        let mut candidate_ids = BTreeSet::new();
        if let Ok(ref open_orders) = open_res {
            for o in open_orders {
                if o.side == expected_side
                    && (token_id.is_empty() || o.asset_id == token_id)
                    && expected_shares.is_none_or(|sh| o.original_size == sh)
                    && expected_px.is_none_or(|px| o.price == px)
                {
                    candidate_ids.insert(o.order_id.clone());
                }
            }
        }
        // The wallet may have traded the same outcome before, or by hand. Only what fits the time,
        // the price and the size of the lost order can be its result.
        let mut unproven_fill = false;
        if let Ok(ref fills) = fills_res {
            let of_token: Vec<&ClobTradeFill> = fills
                .iter()
                .filter(|f| {
                    f.side == expected_side && (token_id.is_empty() || f.asset_id == token_id)
                })
                .collect();
            for (order_id, fit) in
                fits_of_lost_order(&of_token, expected_shares, expected_px, placed_at)
            {
                match fit {
                    LostOrderFit::Matches => {
                        candidate_ids.insert(order_id);
                    }
                    LostOrderFit::NoTime => unproven_fill = true,
                    LostOrderFit::Different => {}
                }
            }
        }

        // Exclude venue `order_id`s already bound to a different `orders` row in PostgreSQL!
        let mut unbound_candidates = Vec::new();
        for cid in candidate_ids {
            let already_bound: bool =
                sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM orders WHERE order_id = $1)")
                    .bind(&cid)
                    .fetch_one(&*self.pool)
                    .await
                    .map_err(|e| BotError::Storage(format!("check bound order_id failed: {e}")))?;
            if !already_bound {
                unbound_candidates.push(cid);
            }
        }

        let no_unbound_candidates = unbound_candidates.is_empty() && !unproven_fill;
        let matched_venue_order_id = if unbound_candidates.len() == 1 && !unproven_fill {
            unbound_candidates.into_iter().next()
        } else {
            None
        };

        // Position consistency check against Data API v2 when configured for a valid EVM wallet.
        let position_consistent = if let Some(ref dc) = self.data_client
            && EvmAddress::from_str(user_id).is_ok()
            && !condition_id.is_empty()
            && !token_id.is_empty()
        {
            match dc.list_positions(user_id, "OPEN", 100, 5).await {
                Ok(remote_positions) => {
                    let remote_shares = remote_positions
                        .iter()
                        .find(|p| {
                            p.condition_id.eq_ignore_ascii_case(condition_id)
                                && p.token_id == token_id
                        })
                        .map(|p| p.current_size)
                        .unwrap_or(Decimal::ZERO);
                    let local_shares = OrdersAndFillsRepo::get_position_shares(
                        &self.pool,
                        user_id,
                        condition_id,
                        token_id,
                    )
                    .await?;
                    (remote_shares - local_shares).abs() <= Decimal::new(1, 6)
                }
                Err(_) => false,
            }
        } else {
            no_unbound_candidates
        };

        // 5th independent absence verification: compare live venue collateral (`pUSD`) balance
        // against the account's latest verified cash observation minus settled deltas when available.
        let balance_consistent = match self.gateway.get_collateral_balance_usdc(3, now_epoch).await
        {
            Ok(Some(remote_cash)) => {
                // The cash without the lost order: what is reserved for it was not deducted.
                let mut conn = self
                    .pool
                    .acquire()
                    .await
                    .map_err(|e| BotError::Storage(format!("acquire cash check conn: {e}")))?;
                let account: Option<Uuid> = sqlx::query_scalar(
                    "SELECT canonical_account_id FROM trade_accounts WHERE financial_scope = $1",
                )
                .bind(user_id)
                .fetch_optional(&mut *conn)
                .await
                .map_err(|e| BotError::Storage(format!("look up account for cash check: {e}")))?;
                let expected_cash = match account {
                    Some(account) => SettledCash::read(&mut conn, account).await?,
                    None => None,
                };
                match expected_cash.map(|cash| cash.current_usdc()) {
                    Some(expected_cash) => {
                        let expected_notional = expected_shares
                            .zip(expected_px)
                            .map(|(sh, px)| (sh * px).abs())
                            .unwrap_or(Decimal::ZERO);
                        // If a BUY had silently executed, remote cash would have dropped by
                        // ~expected_notional. Rounded fees of other orders may miss a few cents.
                        let tolerance = (expected_notional / Decimal::TEN).max(Decimal::new(1, 2));
                        // By then the exchange lists every trade. A withdrawal at the wrong moment
                        // must not keep the market blocked for good.
                        if now_epoch.saturating_sub(placed_at) > TRADES_ARE_LISTED_SECONDS {
                            position_consistent && no_unbound_candidates
                        } else if expected_side == OrderSide::Buy
                            && expected_notional > Decimal::new(1, 2)
                        {
                            remote_cash + tolerance >= expected_cash
                        } else {
                            (remote_cash - expected_cash).abs() <= Decimal::new(1, 2)
                                || no_unbound_candidates
                        }
                    }
                    None => position_consistent && no_unbound_candidates,
                }
            }
            Ok(None) => position_consistent && no_unbound_candidates,
            // Venue collateral check failed in live mode -> fail closed (never claim confirmed absence!).
            Err(_) => false,
        };

        Ok(AmbiguousScanObservation {
            matched_venue_order_id,
            private_orders_complete,
            private_fills_complete,
            position_consistent_with_absence: position_consistent,
            balance_consistent_with_absence: balance_consistent && no_unbound_candidates,
        })
    }
}

fn is_maker(fill: &ClobTradeFill) -> bool {
    fill.trader_side
        .as_deref()
        .is_some_and(|role| role.eq_ignore_ascii_case("MAKER"))
}

/// The order of this wallet that `fill` belongs to, if the venue names it. For a maker the taker
/// is a stranger.
fn order_of_wallet(fill: &ClobTradeFill) -> Option<&str> {
    let taker = fill.taker_order_id.as_deref().filter(|_| !is_maker(fill));
    fill.order_id.as_deref().or(taker)
}

/// Whether `leg` is a fill of `venue_order_id`; `associated` are the trades the venue lists for it.
fn belongs_to_order(
    leg: &ClobTradeFill,
    venue_order_id: &str,
    associated: &BTreeSet<&str>,
) -> bool {
    match order_of_wallet(leg) {
        Some(order_id) => order_id.eq_ignore_ascii_case(venue_order_id),
        // One trade can fill several orders of the wallet. Only a trade that does not say which
        // ones is linked by its own id.
        None => leg.maker_orders.is_empty() && associated.contains(leg.trade_id.as_str()),
    }
}

/// How the fills of one venue order fit an order whose answer was lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LostOrderFit {
    Matches,
    /// Price and size fit, but the venue gave no time.
    NoTime,
    Different,
}

/// States in which an order gets no more fills.
const FINAL_ORDER_STATUSES: [&str; 12] = [
    "filled",
    "filled_reconciled",
    "trade_confirmed",
    "confirmed",
    "cancelled",
    "canceled",
    "expired",
    "rejected",
    "confirmed_absent",
    "auto_released_ambiguous",
    "terminal_failed",
    "submission_failed",
];

/// Where the stored answer to an order keeps what paper mode simulated.
const SIMULATED: &str = "simulated";

/// Refusal of a buy that has to wait until the cash of the account is known.
pub(crate) const CASH_UNCERTAIN: &str = "account_cash_uncertain";

/// After this long the exchange shows a trade for sure.
const TRADES_ARE_LISTED_SECONDS: i64 = 600;

/// The lost order was matched at once or never. The clocks may differ by a minute.
const LOST_ORDER_EARLIEST: i64 = -60;
const LOST_ORDER_LATEST: i64 = 300;

/// Compare every order of the wallet in `fills` with the lost one.
///
/// `shares` and `limit` are those of the lost order; nothing is known about it without them.
fn fits_of_lost_order(
    fills: &[&ClobTradeFill],
    shares: Option<Decimal>,
    limit: Option<Decimal>,
    placed_at: i64,
) -> BTreeMap<String, LostOrderFit> {
    let mut orders: BTreeMap<String, Vec<&ClobTradeFill>> = BTreeMap::new();
    for fill in fills {
        // The bot leaves no order resting, so a fill as a maker is not its own.
        if let Some(order_id) = order_of_wallet(fill)
            && !is_maker(fill)
        {
            orders.entry(order_id.to_owned()).or_default().push(fill);
        }
    }
    let cent = Decimal::new(1, 2);
    let fit = |fills: &[&ClobTradeFill]| {
        let (Some(shares), Some(limit)) = (shares, limit) else {
            return LostOrderFit::NoTime;
        };
        let size: Decimal = fills.iter().map(|f| f.size).sum();
        let paid: Decimal = fills.iter().map(|f| f.size * f.price).sum();
        let fits = fills.iter().all(|f| match f.side {
            OrderSide::Buy => f.price <= limit,
            OrderSide::Sell => f.price >= limit,
        }) && match fills.first().map(|f| f.side) {
            // A buy spends a fixed amount, so a better price gives more shares.
            Some(OrderSide::Buy) => paid <= shares * limit + cent,
            _ => size <= shares + cent,
        };
        if !fits {
            return LostOrderFit::Different;
        }
        let mut seen = LostOrderFit::Matches;
        for fill in fills {
            let Some(at) = fill.match_time.and_then(|at| i64::try_from(at).ok()) else {
                seen = LostOrderFit::NoTime;
                continue;
            };
            let at = if at > 10_000_000_000 { at / 1000 } else { at };
            if !(LOST_ORDER_EARLIEST..=LOST_ORDER_LATEST).contains(&(at - placed_at)) {
                return LostOrderFit::Different;
            }
        }
        seen
    };
    orders
        .into_iter()
        .map(|(order_id, fills)| (order_id, fit(&fills)))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::process::Command;

    use sqlx::postgres::PgConnectOptions;
    use tempfile::TempDir;
    use tokio::sync::watch;

    use super::*;
    use crate::adapters::polymarket::clob::{BookLevel, ClobOrderBook};
    use crate::adapters::polymarket::gateway::PaperExecutionGateway;

    use crate::market_data::SubscriptionReconciler;
    use crate::market_data::store::MarketDataSource;
    use crate::policy::domain::{CopyTask, CopyTaskStatus};
    use crate::signing::create2::derive_deposit_wallet_addresses;
    use crate::storage::postgres::locks_and_repos::CopyTaskRepo;
    use crate::storage::postgres::{
        ExtendedCopyTaskRepo, LeaderSellSafetyScopeRepo, PgPoolConfig, PostgresMigrationRunner,
        StaleLocksRepo, TaskListFilter,
    };

    fn leg(order_id: Option<&str>, taker: &str, role: &str) -> ClobTradeFill {
        ClobTradeFill {
            trade_id: "trade".into(),
            order_id: order_id.map(str::to_owned),
            taker_order_id: Some(taker.into()),
            market: "0xc".into(),
            asset_id: "1".into(),
            side: OrderSide::Buy,
            trader_side: Some(role.into()),
            maker_address: None,
            owner: None,
            size: Decimal::from(10),
            price: Decimal::new(50, 2),
            fee_rate_bps: None,
            fee: None,
            fee_currency: None,
            bucket_index: None,
            status: "CONFIRMED".into(),
            match_time: Some(1_000_005),
            transaction_hash: None,
            maker_orders: Vec::new(),
        }
    }

    #[test]
    fn a_leg_counts_for_its_own_order_only() {
        let trade = BTreeSet::from(["trade"]);
        // One trade filled two resting orders of the wallet.
        let of_a = leg(Some("0xa"), "0xstranger", "MAKER");
        assert!(belongs_to_order(&of_a, "0xA", &trade));
        assert!(!belongs_to_order(&of_a, "0xb", &trade));
        assert!(!belongs_to_order(&of_a, "0xstranger", &trade));

        let taker = leg(None, "0xa", "TAKER");
        assert!(belongs_to_order(&taker, "0xa", &BTreeSet::new()));
        assert!(!belongs_to_order(&taker, "0xb", &trade));

        // The venue names no order at all.
        let unnamed = leg(None, "0xstranger", "MAKER");
        assert!(belongs_to_order(&unnamed, "0xb", &trade));
        assert!(!belongs_to_order(&unnamed, "0xb", &BTreeSet::new()));
    }

    #[test]
    fn only_a_fitting_trade_is_the_result_of_a_lost_order() {
        let fit = |fill: ClobTradeFill| {
            let limit = Some(Decimal::new(54, 2));
            fits_of_lost_order(&[&fill], Some(Decimal::from(10)), limit, 1_000_000).remove("0xa")
        };
        let fill = || leg(None, "0xa", "TAKER");
        assert_eq!(fit(fill()), Some(LostOrderFit::Matches));
        // Five dollars at a better price buy more shares.
        let cheaper = ClobTradeFill {
            size: Decimal::from(13),
            price: Decimal::new(40, 2),
            ..fill()
        };
        assert_eq!(fit(cheaper), Some(LostOrderFit::Matches));

        let earlier = ClobTradeFill {
            match_time: Some(900_000),
            ..fill()
        };
        assert_eq!(fit(earlier), Some(LostOrderFit::Different));
        let too_dear = ClobTradeFill {
            price: Decimal::new(55, 2),
            ..fill()
        };
        assert_eq!(fit(too_dear), Some(LostOrderFit::Different));
        let too_big = ClobTradeFill {
            size: Decimal::from(20),
            ..fill()
        };
        assert_eq!(fit(too_big), Some(LostOrderFit::Different));
        let timeless = ClobTradeFill {
            match_time: None,
            ..fill()
        };
        assert_eq!(fit(timeless), Some(LostOrderFit::NoTime));
        assert_eq!(fit(leg(Some("0xa"), "0xstranger", "MAKER")), None);
    }

    struct TestPg {
        _dir: TempDir,
        pgdata: PathBuf,
        sock_dir: PathBuf,
        pg_ctl: PathBuf,
    }

    impl TestPg {
        fn start() -> Self {
            let configured = std::env::var("POSTGRES_BIN").ok();
            let bin_dir = [
                "/usr/lib/postgresql/16/bin",
                "/usr/lib/postgresql/17/bin",
                "/usr/bin",
            ]
            .into_iter()
            .map(PathBuf::from)
            .chain(configured.map(PathBuf::from))
            .find(|p| p.join("initdb").exists() && p.join("pg_ctl").exists())
            .expect("PostgreSQL binaries (initdb, pg_ctl) not found; set POSTGRES_BIN");

            let dir = TempDir::new().expect("tempdir");
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
            let pgdata = dir.path().join("pgdata");
            let sock_dir = dir.path().join("sock");
            std::fs::create_dir_all(&sock_dir).unwrap();
            std::fs::set_permissions(&sock_dir, std::fs::Permissions::from_mode(0o700)).unwrap();

            let init = Command::new(bin_dir.join("initdb"))
                .args([
                    "-D",
                    pgdata.to_str().unwrap(),
                    "-U",
                    "postgres",
                    "-A",
                    "trust",
                    "--encoding=UTF8",
                    "--no-locale",
                ])
                .output()
                .unwrap();
            assert!(init.status.success());

            let conf_path = pgdata.join("postgresql.conf");
            let mut conf = std::fs::read_to_string(&conf_path).unwrap();
            conf.push_str(&format!(
                "\nlisten_addresses = ''\nunix_socket_directories = '{}'\nmax_connections = 40\n",
                sock_dir.display()
            ));
            std::fs::write(&conf_path, conf).unwrap();

            let pg_ctl = bin_dir.join("pg_ctl");
            let start = Command::new(&pg_ctl)
                .args([
                    "-D",
                    pgdata.to_str().unwrap(),
                    "-l",
                    dir.path().join("pg.log").to_str().unwrap(),
                    "-w",
                    "start",
                ])
                .output()
                .unwrap();
            assert!(start.status.success());

            Self {
                _dir: dir,
                pgdata,
                sock_dir,
                pg_ctl,
            }
        }

        async fn pool(&self) -> PgPool {
            let opts = PgConnectOptions::new()
                .socket(&self.sock_dir)
                .port(5432)
                .username("postgres")
                .database("postgres");
            PgPoolConfig::from_connect_options(opts)
                .connect()
                .await
                .unwrap()
        }
    }

    impl Drop for TestPg {
        fn drop(&mut self) {
            let _ = Command::new(&self.pg_ctl)
                .args([
                    "-D",
                    self.pgdata.to_str().unwrap(),
                    "-m",
                    "immediate",
                    "-w",
                    "stop",
                ])
                .output();
        }
    }

    #[test]
    fn intent_registry_scope_exclusion_and_10k_terminal_pruning() {
        let reg = IntentRegistry::new();
        let scope = PositionScope {
            user_id: "u1".into(),
            condition_id: "c1".into(),
            token_id: "t1".into(),
        };
        reg.begin_scoped_intent(
            scope.clone(),
            "intent-1",
            Decimal::from(25),
            Decimal::from(50),
        )
        .unwrap();
        assert_eq!(
            reg.reserved_for_scope(&scope),
            (Decimal::from(25), Decimal::from(50))
        );

        // Concurrent active intent on same scope MUST fail with Conflict!
        let conflict = reg
            .begin_scoped_intent(
                scope.clone(),
                "intent-2",
                Decimal::from(10),
                Decimal::from(20),
            )
            .unwrap_err();
        assert!(matches!(conflict, BotError::Conflict(_)));

        // Finalize releases scope and prunes terminal entries past 10,000!
        reg.finalize_by_reconciler("intent-1", IntentState::Done)
            .unwrap();
        assert_eq!(
            reg.reserved_for_scope(&scope),
            (Decimal::ZERO, Decimal::ZERO)
        );

        for idx in 0..10_050 {
            reg.finalize_by_reconciler(&format!("term-{idx}"), IntentState::Cancelled)
                .unwrap();
        }
        assert_eq!(reg.tracked_len(), 10_000);
    }

    #[tokio::test]
    async fn end_to_end_p0_safety_extended_repos_coordinator_and_venue_reconciler() {
        let pg = TestPg::start();
        let pool = Arc::new(pg.pool().await);
        PostgresMigrationRunner::apply_all(&pool, Path::new("migrations"))
            .await
            .unwrap();

        let signer = LocalEoaSigner::from_hex_private_key(
            "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
        )
        .unwrap();
        let (uups_wallet, _) = derive_deposit_wallet_addresses(signer.address()).unwrap();
        let user_scope = uups_wallet.to_lower_hex();
        let leader = EvmAddress::from_str("0x7777777777777777777777777777777777777777").unwrap();
        let cond_id = format!("0x{}", "33".repeat(32));
        let token_id = "98765432109876543210";

        // 1. Canonical account + lease renewal & release!
        let acct_id = Uuid::new_v4();
        let owner_id = Uuid::new_v4();
        let rev = AccountOwnershipRepo::ensure_ready_account(
            &pool,
            acct_id,
            "polymarket",
            137,
            &user_scope,
            &user_scope,
        )
        .await
        .unwrap();
        let lease_rec = AccountOwnershipRepo::acquire_lease(&pool, acct_id, rev, owner_id, 30)
            .await
            .unwrap();
        let lease_active = AccountOwnershipRepo::activate_lease_after_recovery(&pool, &lease_rec)
            .await
            .unwrap();
        let lease_renewed = AccountOwnershipRepo::renew_lease(&pool, &lease_active, 120)
            .await
            .unwrap();
        assert!(lease_renewed.expires_at >= lease_active.expires_at);
        assert!(
            AccountOwnershipRepo::list_unresolved_dispatches(&pool, acct_id)
                .await
                .unwrap()
                .is_empty()
        );

        // 2. Guarded `bind_venue_order_id` + `has_linked_order_or_dispatch` + `mark_released` linked-order guard!
        let r_guard = ReservationsRepo::create_buy_reservation_checked(
            &pool,
            "res-guard-1",
            &user_scope,
            "intent-guard-1",
            &cond_id,
            token_id,
            "COPY_BUY",
            Decimal::from(10),
            Decimal::from(20),
            Decimal::from(500),
            1_765_000_000,
            120,
            json!({}),
        )
        .await
        .unwrap();
        OrdersAndFillsRepo::try_acquire_submission_lock(
            &pool,
            "idem-guard-1",
            &user_scope,
            Some(&leader.to_lower_hex()),
            "promo-guard-1",
            "att-guard-1",
            json!({"reservation_id": "res-guard-1"}),
        )
        .await
        .unwrap();
        assert!(
            ReservationsRepo::has_linked_order_or_dispatch(&pool, "res-guard-1", "idem-guard-1")
                .await
                .unwrap()
        );
        OrdersAndFillsRepo::save_attempt_outcome(
            &pool,
            &user_scope,
            "idem-guard-1",
            "att-guard-1",
            Some("0xvenue_guard_1"),
            "submitted_unconfirmed",
            json!({}),
            None,
        )
        .await
        .unwrap();
        ReservationsRepo::bind_venue_order_id(
            &pool,
            &user_scope,
            &r_guard.id,
            "idem-guard-1",
            "0xvenue_guard_1",
            1_765_000_001,
        )
        .await
        .unwrap();
        // Conflicting venue_order_id MUST fail with Conflict!
        assert!(matches!(
            ReservationsRepo::bind_venue_order_id(
                &pool,
                &user_scope,
                &r_guard.id,
                "idem-guard-1",
                "0xDIFFERENT_ORDER",
                1_765_000_002,
            )
            .await
            .unwrap_err(),
            BotError::Conflict(_)
        ));
        // `mark_released` MUST fail while `orders.status == 'submitted_unconfirmed'`!
        assert!(matches!(
            ReservationsRepo::mark_released(&pool, &user_scope, &r_guard.id, 1_765_000_003)
                .await
                .unwrap_err(),
            BotError::ReconciliationRequired(_)
        ));

        // 3. User-WS `CANCELLATION` with `size_matched = 15 > matched_total = 0` & `rest_probe = None`
        //    NEVER fabricates `$0.50` fill or `$0.00` fee — keeps order in `reconciliation_required`!
        OrdersAndFillsRepo::record_user_wss_order_evidence(
            &pool,
            &user_scope,
            "0xvenue_guard_1",
            "CANCELLATION",
            Decimal::from(15),
            1_765_000_004_000,
        )
        .await
        .unwrap();
        let wss_hold = ReconciliationService
            .reconcile_order(
                &pool,
                &user_scope,
                Some(&leader.to_lower_hex()),
                "idem-guard-1",
                "0xvenue_guard_1",
                &r_guard.id,
                Uuid::nil(),
                &cond_id,
                token_id,
                "BUY",
                None,
                1_765_000_005,
            )
            .await
            .unwrap();
        assert!(!wss_hold.terminal_closed);
        assert!(!wss_hold.reservation_released);
        assert_eq!(wss_hold.booked_delta_shares, Decimal::ZERO);
        assert_eq!(wss_hold.intent_state(), IntentState::Confirming);
        assert_eq!(
            OrdersAndFillsRepo::get_order(&pool, "idem-guard-1")
                .await
                .unwrap()
                .unwrap()
                .status,
            "reconciliation_required"
        );

        // Multi-fill incremental `AccountedOrderFill` delta math (`10 @ $0.40, fee $0.03` then `15 cum @ $0.44, cum fee $0.05` -> delta `5 @ $0.52, fee $0.02`)!
        let partial_1 = ReconciliationService
            .reconcile_order(
                &pool,
                &user_scope,
                Some(&leader.to_lower_hex()),
                "idem-guard-1",
                "0xvenue_guard_1",
                &r_guard.id,
                Uuid::nil(),
                &cond_id,
                token_id,
                "BUY",
                Some(&FourProbeOrderEvidence {
                    direct_order_terminal: false,
                    direct_matched_shares: Decimal::from(10),
                    is_open_in_book: false,
                    has_pending_trades: true,
                    confirmed_fills_total_shares: Decimal::from(10),
                    weighted_avg_fill_price: Decimal::new(40, 2),
                    total_known_fee_usdc: Some(Decimal::new(3, 2)),
                }),
                1_765_000_006,
            )
            .await
            .unwrap();
        assert_eq!(partial_1.booked_delta_shares, Decimal::from(10));
        assert!(!partial_1.reservation_released);

        let final_2 = ReconciliationService
            .reconcile_order(
                &pool,
                &user_scope,
                Some(&leader.to_lower_hex()),
                "idem-guard-1",
                "0xvenue_guard_1",
                &r_guard.id,
                Uuid::nil(),
                &cond_id,
                token_id,
                "BUY",
                Some(&FourProbeOrderEvidence {
                    direct_order_terminal: true,
                    direct_matched_shares: Decimal::from(15),
                    is_open_in_book: false,
                    has_pending_trades: false,
                    confirmed_fills_total_shares: Decimal::from(15),
                    weighted_avg_fill_price: Decimal::new(44, 2), // 10*0.40 + 5*0.52 = 6.60 -> 6.60/15 = 0.44
                    total_known_fee_usdc: Some(Decimal::new(5, 2)), // 0.03 + 0.02 = 0.05
                }),
                1_765_000_007,
            )
            .await
            .unwrap();
        assert_eq!(final_2.booked_delta_shares, Decimal::from(5));
        assert!(final_2.terminal_closed && final_2.reservation_released);

        let accounted =
            OrdersAndFillsRepo::get_accounted_order_fills(&pool, &user_scope, "0xvenue_guard_1")
                .await
                .unwrap();
        assert_eq!(accounted.fill_count, 2);
        assert_eq!(accounted.sum_shares.normalize(), Decimal::from(15));
        assert_eq!(accounted.sum_notional.normalize(), Decimal::new(66, 1)); // $6.60 exact
        assert_eq!(accounted.sum_known_fee.normalize(), Decimal::new(5, 2)); // $0.05 exact (NOT $0.08 double-counted!)

        // Binding onto now-released reservation MUST fail with ReconciliationRequired!
        assert!(matches!(
            ReservationsRepo::bind_venue_order_id(
                &pool,
                &user_scope,
                &r_guard.id,
                "idem-guard-1",
                "0xvenue_guard_1",
                1_765_000_008,
            )
            .await
            .unwrap_err(),
            BotError::ReconciliationRequired(_)
        ));

        // 4. Durable `AmbiguousSubmissionRecoveryService` surviving restart + incomplete scan guard!
        let r_amb = ReservationsRepo::create_buy_reservation_checked(
            &pool,
            "res-amb-restart",
            &user_scope,
            "intent-amb-restart",
            &cond_id,
            token_id,
            "COPY_BUY",
            Decimal::from(10),
            Decimal::from(20),
            Decimal::from(500),
            1_765_000_000,
            120,
            json!({}),
        )
        .await
        .unwrap();
        OrdersAndFillsRepo::try_acquire_submission_lock(
            &pool,
            "idem-amb-restart",
            &user_scope,
            Some(&leader.to_lower_hex()),
            "promo-amb-restart",
            "att-amb-restart",
            json!({"reservation_id": "res-amb-restart"}),
        )
        .await
        .unwrap();
        OrdersAndFillsRepo::save_attempt_outcome(
            &pool,
            &user_scope,
            "idem-amb-restart",
            "att-amb-restart",
            None,
            "submitted_unconfirmed",
            json!({"ambiguous_post_failure": true}),
            Some("timeout"),
        )
        .await
        .unwrap();

        let amb1 = AmbiguousSubmissionRecoveryService::default();
        // Matched venue order ID with `private_fills_complete == false` MUST be rejected!
        let incomplete_match = AmbiguousScanObservation {
            matched_venue_order_id: Some("0xpremature_id".into()),
            private_orders_complete: true,
            private_fills_complete: false,
            position_consistent_with_absence: false,
            balance_consistent_with_absence: false,
        };
        assert_eq!(
            amb1.evaluate_submission(
                &pool,
                &user_scope,
                "idem-amb-restart",
                &r_amb,
                Uuid::nil(),
                1_765_000_200,
                &incomplete_match,
            )
            .await
            .unwrap(),
            AmbiguousRecoveryStep::Inconclusive {
                consecutive_scans: 0
            }
        );

        let clean_obs = AmbiguousScanObservation {
            matched_venue_order_id: None,
            private_orders_complete: true,
            private_fills_complete: true,
            position_consistent_with_absence: true,
            balance_consistent_with_absence: true,
        };
        for expected in 1..=2 {
            assert_eq!(
                amb1.evaluate_submission(
                    &pool,
                    &user_scope,
                    "idem-amb-restart",
                    &r_amb,
                    Uuid::nil(),
                    1_765_000_210,
                    &clean_obs,
                )
                .await
                .unwrap(),
                AmbiguousRecoveryStep::PendingMoreScans {
                    consecutive_scans: expected
                }
            );
        }
        drop(amb1);

        // Fresh service instance after simulated process restart reads `2` from PG and completes scan 3!
        let amb2 = AmbiguousSubmissionRecoveryService::default();
        assert_eq!(
            amb2.evaluate_submission(
                &pool,
                &user_scope,
                "idem-amb-restart",
                &r_amb,
                Uuid::nil(),
                1_765_000_220,
                &clean_obs,
            )
            .await
            .unwrap(),
            AmbiguousRecoveryStep::ConfirmedAbsentAndReleased
        );

        // 5. Extended repositories (`ExtendedCopyTaskRepo`, `StaleLocksRepo`, `SubscriptionReconciler`)!
        let mut task =
            CopyTask::new_default("task-ext-1", "Task V1", leader.to_lower_hex(), &user_scope);
        CopyTaskRepo::create_task(&pool, &task).await.unwrap();
        task.name = "Task V2".into();
        let task_v2 = ExtendedCopyTaskRepo::update_task_cas(&pool, &task, 1)
            .await
            .unwrap();
        assert_eq!(task_v2.version, 2);
        let task_active = ExtendedCopyTaskRepo::set_task_status_cas(
            &pool,
            "task-ext-1",
            2,
            CopyTaskStatus::Active,
        )
        .await
        .unwrap();
        assert_eq!(task_active.version, 3);
        assert_eq!(
            ExtendedCopyTaskRepo::list_active_tasks(&pool)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            ExtendedCopyTaskRepo::list_tasks(&pool, &TaskListFilter::default())
                .await
                .unwrap()
                .len(),
            1
        );
        let (watch_tx, watch_rx) = watch::channel(Vec::<String>::new());
        let sub_rec = SubscriptionReconciler::new(Arc::clone(&pool), watch_tx);
        let watched_tokens = sub_rec.reconcile_once().await.unwrap();
        assert_eq!(watched_tokens, vec![token_id.to_owned()]);
        assert_eq!(*watch_rx.borrow(), vec![token_id.to_owned()]);

        // 6. End-to-End `ExecutionCoordinator::execute_copy_order` + `VenueReconciler::reconcile_pending_orders_for_user`!
        let intent_reg = Arc::new(IntentRegistry::new());
        let presign = Arc::new(PreSignPool::new(4, 128, 1_765_000_500_000));
        let mkt_store = Arc::new(MarketStateStore::new(256, Some(Arc::clone(&presign))));
        let tok_e2e = "55555555555555555555";
        let mono_now = Instant::now();
        mkt_store.begin_market_stream(&[tok_e2e.to_owned()], mono_now);
        mkt_store.set_execution_metadata(
            tok_e2e,
            Some(&cond_id),
            Decimal::new(1, 2),
            Decimal::from(5),
            false,
            MarketDataSource::Wss,
            mono_now,
        );
        let mut bids = std::collections::BTreeMap::new();
        bids.insert(Decimal::new(49, 2), Decimal::from(500));
        let mut asks = std::collections::BTreeMap::new();
        asks.insert(Decimal::new(50, 2), Decimal::from(500));
        mkt_store.replace_book_snapshot(
            tok_e2e,
            Some(&cond_id),
            bids,
            asks,
            Some(Decimal::new(49, 2)),
            Some(Decimal::new(50, 2)),
            Some(Decimal::new(1, 2)),
            None,
            MarketDataSource::Wss,
            mono_now,
        );

        let paper_gw = Arc::new(PaperExecutionGateway::new());
        paper_gw.set_book(ClobOrderBook {
            token_id: tok_e2e.to_owned(),
            condition_id: cond_id.clone(),
            timestamp: "1765000500".into(),
            hash: "h2".into(),
            bids: vec![BookLevel {
                price: Decimal::new(49, 2),
                size: Decimal::from(500),
            }],
            asks: vec![BookLevel {
                price: Decimal::new(50, 2),
                size: Decimal::from(500),
            }],
            minimum_order_size: Decimal::from(5),
            tick_size: Decimal::new(1, 2),
            negative_risk: false,
        });

        let perms = Arc::new(TradingPermissionService::default());
        let exec_coord = ExecutionCoordinator::new(
            Arc::clone(&pool),
            Arc::clone(&intent_reg),
            Arc::clone(&mkt_store),
            Arc::clone(&presign),
            paper_gw.clone(),
            ExecutionSignerMode::Local(signer.clone()),
            FeeReservationEngine::default(),
            Arc::clone(&perms),
        );

        let now_utc = Utc::now();
        let exec_out = exec_coord
            .execute_copy_order(&CopyOrderExecutionRequest {
                user_id: user_scope.clone(),
                canonical_account_id: Some(acct_id),
                grant_id: None,
                grant_revision: 1,
                stop_generation: 1,
                task_id: "task-ext-1".into(),
                task_revision: 3,
                leader_wallet: leader,
                condition_id: cond_id.clone(),
                token_id: tok_e2e.to_owned(),
                side: OrderSide::Buy,
                reason: IntentReason::CopyBuy,
                purpose: SubmissionPurpose::Standard,
                source_event_id: "evt-e2e-1".into(),
                promotion_id: "promo-e2e-1".into(),
                maker_address: uups_wallet,
                owner_address: signer.address(),
                requested_notional_usdc: Some(Decimal::from(10)),
                requested_shares: None,
                price_limit_override: None,
                max_slippage_bps: 100,
                available_balance_usdc: Decimal::from(500),
                owned_shares: Decimal::ZERO,
                order_type: VenueOrderType::FAK,
                post_only: false,
                builder_bytes32: Bytes32::ZERO,
                venue_fee_evidence: None,
                builder_fee_evidence: None,
                owner_lease: Some(lease_renewed.clone()),
                protective_exit_link: None,
                live: false,
                now: now_utc,
            })
            .await
            .unwrap();

        let (e2e_intent_key, e2e_venue_oid) = match exec_out {
            CopyOrderExecutionOutcome::SubmittedUnconfirmed {
                intent_key,
                venue_order_id,
                ..
            } => (intent_key, venue_order_id),
            other => panic!("expected SubmittedUnconfirmed, got {other:?}"),
        };
        assert!(!e2e_venue_oid.is_empty());
        assert_eq!(
            intent_reg.get(&e2e_intent_key),
            Some(IntentState::Confirming)
        );

        let reconciler =
            VenueReconciler::new(Arc::clone(&pool), paper_gw, None, Arc::clone(&intent_reg));
        let dry_summary = reconciler
            .reconcile_pending_orders_for_user(&user_scope, true)
            .await
            .unwrap();
        assert_eq!(dry_summary["inspected_count"], 1);
        assert_eq!(dry_summary["reconciled_terminal_count"], 0);

        let live_summary = reconciler
            .reconcile_pending_orders_for_user(&user_scope, false)
            .await
            .unwrap();
        assert_eq!(live_summary["reconciled_terminal_count"], 1);
        assert_eq!(intent_reg.get(&e2e_intent_key), Some(IntentState::Done));
        assert_eq!(
            OrdersAndFillsRepo::get_position_shares(&pool, &user_scope, &cond_id, tok_e2e)
                .await
                .unwrap(),
            Decimal::from(20)
        );

        // Degraded scope latch blocks subsequent BUY in `ExecutionCoordinator`!
        LeaderSellSafetyScopeRepo::latch_degraded_scope(
            &pool,
            leader,
            tok_e2e,
            "emergency_fallback_0_15",
        )
        .await
        .unwrap();
        assert!(
            LeaderSellSafetyScopeRepo::is_buy_paused(&pool, leader, tok_e2e)
                .await
                .unwrap()
        );
        assert!(
            LeaderSellSafetyScopeRepo::clear_degraded_scope(&pool, leader, tok_e2e)
                .await
                .unwrap()
        );

        // Stale pre-POST lock check & cleanup
        assert!(
            StaleLocksRepo::list_stale_submission_locks(&pool, 60, Some(&user_scope))
                .await
                .unwrap()
                .is_empty()
        );
        // Settled BUY fill must have opened a protective risk lot blocking premature task deletion!
        let open_lots = crate::storage::postgres::risk_repos::RiskLotsRepo::list_open_lots(
            &pool,
            Some(&user_scope),
        )
        .await
        .unwrap();
        assert_eq!(open_lots.len(), 1);
        assert!(
            ExtendedCopyTaskRepo::delete_task(&pool, "task-ext-1", Some(3))
                .await
                .is_err(),
            "task with open protective lot must not be deletable"
        );
        crate::storage::postgres::risk_repos::RiskLotsRepo::record_exit_fill(
            &pool,
            "fill-close-lot-1",
            &open_lots[0].lot.lot_id,
            open_lots[0].lot.remaining_shares,
            Decimal::new(55, 2),
            None,
            Utc::now(),
        )
        .await
        .unwrap();
        assert!(
            ExtendedCopyTaskRepo::delete_task(&pool, "task-ext-1", Some(3))
                .await
                .unwrap()
        );

        // Verify Round 2 + remote projection coverage fixes:
        // (a) `sync_open_position_snapshots` rejects missing or lagging remote projection watermarks
        //     so a lagging Data API snapshot can NEVER overwrite or clear a freshly filled position.
        let pre_fill_id = OrdersAndFillsRepo::get_max_fill_id(&pool, &user_scope)
            .await
            .unwrap();
        let skipped_none = OrdersAndFillsRepo::sync_open_position_snapshots(
            &pool,
            &user_scope,
            Some(pre_fill_id),
            None,
            &[],
        )
        .await
        .unwrap();
        assert_eq!(
            skipped_none, 0,
            "missing remote coverage watermark must skip sync"
        );
        let lagging_watermark = Utc::now() - chrono::Duration::seconds(60);
        let skipped_lag = OrdersAndFillsRepo::sync_open_position_snapshots(
            &pool,
            &user_scope,
            Some(pre_fill_id),
            Some(lagging_watermark),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(
            skipped_lag, 0,
            "lagging remote projection must NOT clear booked positions"
        );
        assert!(
            OrdersAndFillsRepo::get_position_shares(&pool, &user_scope, &cond_id, tok_e2e)
                .await
                .unwrap()
                > Decimal::ZERO,
            "booked position must remain intact when remote projection lags local fill"
        );

        let covered_watermark = Utc::now() + chrono::Duration::seconds(60);
        let cleared_partial = OrdersAndFillsRepo::sync_open_position_snapshots(
            &pool,
            &user_scope,
            Some(pre_fill_id),
            Some(covered_watermark),
            &[(
                cond_id.clone(),
                tok_e2e.to_owned(),
                Decimal::from(20),
                Decimal::new(50, 2),
            )],
        )
        .await
        .unwrap();
        assert_eq!(cleared_partial, 1, "only absent holding should be cleared");
        assert_eq!(
            OrdersAndFillsRepo::get_position_shares(&pool, &user_scope, &cond_id, tok_e2e)
                .await
                .unwrap(),
            Decimal::from(20)
        );
        let cleared = OrdersAndFillsRepo::sync_open_position_snapshots(
            &pool,
            &user_scope,
            Some(pre_fill_id),
            Some(covered_watermark),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(cleared, 1, "absent venue holding must be zeroed out");
        assert_eq!(
            OrdersAndFillsRepo::get_position_shares(&pool, &user_scope, &cond_id, tok_e2e)
                .await
                .unwrap(),
            Decimal::ZERO
        );

        // (b) `AccountExposureRepo::snapshot` reads net contributions from
        // `trade_account_cash_movements` and daily realized loss from `trade_account_loss_days`
        // populated atomically by confirmed SELL fill booking!
        let dep_sha = "11".repeat(32);
        let wd_sha = "22".repeat(32);
        let usdce_sha = "33".repeat(32);
        let leader_hex = leader.to_lower_hex();
        sqlx::query(
            "INSERT INTO trade_account_cash_movements (
                 canonical_account_id, financial_scope, movement_key, movement_kind,
                 collateral_asset, amount, occurred_at, evidence_reference, evidence_sha256
             ) VALUES
                 ($1, $2, 'dep-1', 'deposit', 'pUSD', 100::numeric, NOW(), 'ref-dep', $3),
                 ($1, $2, 'wd-1', 'withdrawal', 'pUSD', 40::numeric, NOW(), 'ref-wd', $4),
                 ($1, $2, 'wd-usdce-1', 'withdrawal', 'USDC.e', 100::numeric, NOW(), 'ref-usdce', $5)",
        )
        .bind(acct_id)
        .bind(&user_scope)
        .bind(&dep_sha)
        .bind(&wd_sha)
        .bind(&usdce_sha)
        .execute(&*pool)
        .await
        .unwrap();

        // Seed a 100-share position at $0.80 and book a SELL fill at $0.20 (-$60 realized loss).
        OrdersAndFillsRepo::upsert_position_snapshot(
            &pool,
            &user_scope,
            &cond_id,
            tok_e2e,
            Decimal::from(100),
            Decimal::new(80, 2),
        )
        .await
        .unwrap();
        let sell_idem = "idem-loss-sell-r2";
        sqlx::query(
            "INSERT INTO orders (
                 idempotency_key, user_id, leader_id, order_id,
                 status, matched_total, request_json
             ) VALUES ($1, $2, $3, 'venue-sell-r2', 'submitted_unconfirmed', '0', '{}'::jsonb)",
        )
        .bind(sell_idem)
        .bind(&user_scope)
        .bind(&leader_hex)
        .execute(&*pool)
        .await
        .unwrap();
        let booked_sell = OrdersAndFillsRepo::book_reconciled_fill_and_position(
            &pool,
            &user_scope,
            Some(&leader_hex),
            sell_idem,
            "venue-sell-r2",
            &cond_id,
            tok_e2e,
            "SELL",
            Decimal::ZERO,
            Decimal::from(100),
            Decimal::new(20, 2),
            None,
            Utc::now().timestamp(),
            "cum:100",
            Some("filled_reconciled"),
        )
        .await
        .unwrap();
        assert!(booked_sell);

        let exp_after =
            AccountExposureRepo::snapshot(&pool, &user_scope, Some(acct_id), &cond_id, &leader_hex)
                .await
                .unwrap();
        assert_eq!(exp_after.net_contributions_usdc, Decimal::from(60));
        // $60.00 round-trip price loss on SELL + $0.05 entry fee recognized on BUY fill = $60.05.
        assert_eq!(exp_after.daily_realized_loss_usdc, Decimal::new(6005, 2));

        AccountOwnershipRepo::release_lease(&pool, &lease_renewed)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn cash_checkpoint_alignment_prevents_false_drawdown_latch_after_sell_and_enforces_configured_limits()
     {
        let pg = TestPg::start();
        let pool = Arc::new(pg.pool().await);
        let migrations_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
        let _ = PostgresMigrationRunner::apply_all(&pool, &migrations_root)
            .await
            .unwrap();

        let owner_id = Uuid::new_v4();
        let user_scope = format!("user-cash-align-{}", Uuid::new_v4().simple());
        let uups_wallet =
            EvmAddress::from_str("0x7777777777777777777777777777777777777777").unwrap();
        let signer = LocalEoaSigner::from_hex_private_key(
            "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
        )
        .unwrap();
        let leader = EvmAddress::from_str("0x8888888888888888888888888888888888888888").unwrap();
        let leader_hex = leader.to_lower_hex();
        let cond_id = format!("0x{}", "cc".repeat(32));
        let tok_held = "5555555555555555555555555555555555555555";
        let tok_buy = "6666666666666666666666666666666666666666";
        let cond_buy = format!("0x{}", "dd".repeat(32));

        let acct_id = Uuid::new_v4();
        let rev = AccountOwnershipRepo::ensure_ready_account(
            &pool,
            acct_id,
            "polymarket",
            137,
            &uups_wallet.to_lower_hex(),
            &user_scope,
        )
        .await
        .unwrap();
        let lease_rec = AccountOwnershipRepo::acquire_lease(&pool, acct_id, rev, owner_id, 60)
            .await
            .unwrap();
        let lease = AccountOwnershipRepo::activate_lease_after_recovery(&pool, &lease_rec)
            .await
            .unwrap();

        let now = Utc::now();
        // Record $500 verified cash observation BEFORE the SELL fill (`covered_fill_id = 0`).
        AccountExposureRepo::record_cash_observation(
            &pool,
            acct_id,
            owner_id,
            lease.epoch,
            Decimal::from(500),
            "pUSD",
            "test:pre-sell-obs",
            now,
        )
        .await
        .unwrap();

        // Record outcome metadata for both markets so exposure coverage is complete.
        AccountExposureRepo::record_outcome_metadata(
            &pool,
            acct_id,
            tok_held,
            &cond_id,
            "evt-held",
            "sports",
            Decimal::new(1, 2),
            Decimal::ONE,
            false,
            now,
        )
        .await
        .unwrap();
        AccountExposureRepo::record_outcome_metadata(
            &pool,
            acct_id,
            tok_buy,
            &cond_buy,
            "evt-buy",
            "crypto",
            Decimal::new(1, 2),
            Decimal::ONE,
            false,
            now,
        )
        .await
        .unwrap();

        // Seed 1,000 held shares valued at $0.50 bid ($500 liquidation value before fee -> ~$495).
        OrdersAndFillsRepo::upsert_position_snapshot(
            &pool,
            &user_scope,
            &cond_id,
            tok_held,
            Decimal::from(1000),
            Decimal::new(50, 2),
        )
        .await
        .unwrap();

        let presign_pool = Arc::new(PreSignPool::new(4, 128, 1_765_000_500_000));
        let store = Arc::new(MarketStateStore::new(256, Some(Arc::clone(&presign_pool))));
        let mono_now = Instant::now();
        store.begin_market_stream(&[tok_held.to_owned(), tok_buy.to_owned()], mono_now);
        let paper_gw = Arc::new(PaperExecutionGateway::new());
        for (tok, cid) in [(tok_held, &cond_id), (tok_buy, &cond_buy)] {
            store.set_execution_metadata(
                tok,
                Some(cid),
                Decimal::new(1, 2),
                Decimal::ONE,
                false,
                MarketDataSource::Wss,
                mono_now,
            );
            let mut bids = std::collections::BTreeMap::new();
            bids.insert(Decimal::new(50, 2), Decimal::from(5000));
            let mut asks = std::collections::BTreeMap::new();
            asks.insert(Decimal::new(51, 2), Decimal::from(5000));
            store.replace_book_snapshot(
                tok,
                Some(cid),
                bids,
                asks,
                Some(Decimal::new(50, 2)),
                Some(Decimal::new(51, 2)),
                Some(Decimal::new(1, 2)),
                None,
                MarketDataSource::Wss,
                mono_now,
            );
            paper_gw.set_book(ClobOrderBook {
                token_id: tok.to_owned(),
                condition_id: cid.clone(),
                timestamp: "1765000500".into(),
                hash: format!("h-{tok}"),
                bids: vec![BookLevel {
                    price: Decimal::new(50, 2),
                    size: Decimal::from(5000),
                }],
                asks: vec![BookLevel {
                    price: Decimal::new(51, 2),
                    size: Decimal::from(5000),
                }],
                minimum_order_size: Decimal::ONE,
                tick_size: Decimal::new(1, 2),
                negative_risk: false,
            });
        }

        let cfg = crate::config::AppConfig::from_json(serde_json::json!({
            "risk": {
                "enable_balance_tiered_policy": true,
                "max_open_positions": 12,
                "balance_policy_reserve_pct": "0.10",
                "balance_policy_reserve_floor": "10",
                "balance_policy_hard_cap_pct": "0.20",
                "balance_policy_hard_cap_ceiling": "50",
                "max_market_exposure_usdc": "35",
                "max_event_exposure_usdc": "70",
                "max_category_exposure_usdc": "210",
                "max_leader_exposure_usdc": "140",
                "max_daily_drawdown_pct": "20",
                "daily_realized_net_loss_cap_usdc": "50",
                "mark_drawdown_cap_usdc": "100"
            }
        }));
        let cap_policy = AccountCapPolicy::from_config(&cfg);
        let risk_admission = AccountRiskAdmission::from_config(&cfg);
        let loss_policy = AccountLossPolicy::from_config(&cfg);

        // Establish initial high-water mark at $1,000 ($500 cash + $500 liquidation value).
        let (init_allowed, init_state) = AccountLossStateRepo::evaluate_and_persist(
            &pool,
            acct_id,
            &loss_policy,
            Decimal::from(1000),
            Decimal::ZERO,
            Decimal::ZERO,
            Decimal::from(500),
            0,
            lease.epoch,
            now,
        )
        .await
        .unwrap();
        assert!(init_allowed);
        assert_eq!(init_state.high_water_neutral_equity, Decimal::from(1000));

        // Now confirm a SELL fill of 300 shares @ $0.50 (+$150 proceeds, 0 fee) WITHOUT a new
        // cash observation: `positions` immediately drops from 1,000 to 700 shares (~$346.50 liq).
        let sell_idem = format!("idem-sell-align-{}", Uuid::new_v4().simple());
        sqlx::query(
            "INSERT INTO orders (
                 idempotency_key, user_id, leader_id, order_id,
                 status, matched_total, request_json
             ) VALUES ($1, $2, $3, 'venue-sell-align', 'submitted_unconfirmed', '0', '{}'::jsonb)",
        )
        .bind(&sell_idem)
        .bind(&user_scope)
        .bind(&leader_hex)
        .execute(&*pool)
        .await
        .unwrap();
        assert!(
            OrdersAndFillsRepo::book_reconciled_fill_and_position(
                &pool,
                &user_scope,
                Some(&leader_hex),
                &sell_idem,
                "venue-sell-align",
                &cond_id,
                tok_held,
                "SELL",
                Decimal::ZERO,
                Decimal::from(300),
                Decimal::new(50, 2),
                Some(Decimal::ZERO),
                now.timestamp(),
                "cum:300",
                Some("filled_reconciled"),
            )
            .await
            .unwrap()
        );

        let snap = AccountExposureRepo::snapshot(
            &pool,
            &user_scope,
            Some(acct_id),
            &cond_buy,
            &leader_hex,
        )
        .await
        .unwrap();
        assert_eq!(snap.cash_change_since_observation, Decimal::from(150));

        let intent_reg = Arc::new(IntentRegistry::new());
        let paper_gw_dyn: Arc<dyn ClobGateway> = paper_gw;
        let perms = Arc::new(TradingPermissionService::default());
        let coord = ExecutionCoordinator::new(
            Arc::clone(&pool),
            Arc::clone(&intent_reg),
            Arc::clone(&store),
            Arc::clone(&presign_pool),
            Arc::clone(&paper_gw_dyn),
            ExecutionSignerMode::Local(signer.clone()),
            FeeReservationEngine::default(),
            Arc::clone(&perms),
        )
        .with_safety_gates(
            cap_policy,
            risk_admission,
            loss_policy,
            false,
            Arc::new(AtomicBool::new(false)),
        );

        // Execute a $10 BUY on `tok_buy` while passing the STALE $500 observed cash in `req`.
        // Reconciled cash ($500 + $150 = $650) + remaining 700 shares (~$346.50) ~= $996.50
        // (drawdown ~$3.50 << $100 cap), so loss authority MUST stay unlatched and BUY succeeds!
        let buy_ok = coord
            .execute_copy_order(&CopyOrderExecutionRequest {
                user_id: user_scope.clone(),
                canonical_account_id: Some(acct_id),
                grant_id: None,
                grant_revision: 1,
                stop_generation: 1,
                task_id: "task-align-1".into(),
                task_revision: 1,
                leader_wallet: leader,
                condition_id: cond_buy.clone(),
                token_id: tok_buy.to_owned(),
                side: OrderSide::Buy,
                reason: IntentReason::CopyBuy,
                purpose: SubmissionPurpose::Standard,
                source_event_id: format!("evt-buy-ok-{}", Uuid::new_v4().simple()),
                promotion_id: "promo-align-1".into(),
                maker_address: uups_wallet,
                owner_address: signer.address(),
                requested_notional_usdc: Some(Decimal::from(10)),
                requested_shares: None,
                price_limit_override: None,
                max_slippage_bps: 100,
                available_balance_usdc: Decimal::from(500),
                owned_shares: Decimal::ZERO,
                order_type: VenueOrderType::FAK,
                post_only: false,
                builder_bytes32: Bytes32::ZERO,
                venue_fee_evidence: None,
                builder_fee_evidence: None,
                owner_lease: Some(lease.clone()),
                protective_exit_link: None,
                live: false,
                now,
            })
            .await;
        assert!(
            buy_ok.is_ok(),
            "post-SELL BUY must not falsely latch drawdown: {buy_ok:?}"
        );
        if let Ok(CopyOrderExecutionOutcome::SubmittedUnconfirmed { ref intent_key, .. }) = buy_ok {
            let _ = intent_reg.finalize_by_reconciler(intent_key, IntentState::Done);
        }
        let loss_after = AccountLossStateRepo::get(&pool, acct_id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            !loss_after.state.latched,
            "loss authority must remain unlatched after SELL proceeds reconciliation"
        );

        // Re-populate fresh book snapshot for `tok_buy` (since `buy_ok` evicted it post-submit),
        // then verify configured `risk.max_market_exposure_usdc = 35` blocks a $30 BUY on `cond_buy`
        // (already has ~$10 active reservation -> $40 > $35 configured limit, whereas default is $300).
        let mono_now2 = Instant::now();
        store.begin_market_stream(&[tok_held.to_owned(), tok_buy.to_owned()], mono_now2);
        for (tok, cid) in [(tok_held, &cond_id), (tok_buy, &cond_buy)] {
            store.set_execution_metadata(
                tok,
                Some(cid),
                Decimal::new(1, 2),
                Decimal::ONE,
                false,
                MarketDataSource::Wss,
                mono_now2,
            );
            let mut bids2 = std::collections::BTreeMap::new();
            bids2.insert(Decimal::new(50, 2), Decimal::from(5000));
            let mut asks2 = std::collections::BTreeMap::new();
            asks2.insert(Decimal::new(51, 2), Decimal::from(5000));
            store.replace_book_snapshot(
                tok,
                Some(cid),
                bids2,
                asks2,
                Some(Decimal::new(50, 2)),
                Some(Decimal::new(51, 2)),
                Some(Decimal::new(1, 2)),
                None,
                MarketDataSource::Wss,
                mono_now2,
            );
        }
        let buy_blocked = coord
            .execute_copy_order(&CopyOrderExecutionRequest {
                user_id: user_scope.clone(),
                canonical_account_id: Some(acct_id),
                grant_id: None,
                grant_revision: 1,
                stop_generation: 1,
                task_id: "task-align-1".into(),
                task_revision: 1,
                leader_wallet: leader,
                condition_id: cond_buy.clone(),
                token_id: tok_buy.to_owned(),
                side: OrderSide::Buy,
                reason: IntentReason::CopyBuy,
                purpose: SubmissionPurpose::Standard,
                source_event_id: format!("evt-buy-cap-{}", Uuid::new_v4().simple()),
                promotion_id: "promo-align-2".into(),
                maker_address: uups_wallet,
                owner_address: signer.address(),
                requested_notional_usdc: Some(Decimal::from(30)),
                requested_shares: None,
                price_limit_override: None,
                max_slippage_bps: 100,
                available_balance_usdc: Decimal::from(500),
                owned_shares: Decimal::ZERO,
                order_type: VenueOrderType::FAK,
                post_only: false,
                builder_bytes32: Bytes32::ZERO,
                venue_fee_evidence: None,
                builder_fee_evidence: None,
                owner_lease: Some(lease.clone()),
                protective_exit_link: None,
                live: false,
                now,
            })
            .await;
        assert!(
            matches!(buy_blocked, Err(BotError::Risk(ref msg)) if msg.contains("account_cap_notional_exceeded") || msg.contains("MARKET_EXPOSURE_LIMIT")),
            "configured $35 max_market_exposure_usdc must block $40 combined exposure: {buy_blocked:?}"
        );

        // Verify a newly committed `market_reentry_locks` row immediately blocks a sibling-task
        // BUY on `(user_scope, leader, cond_buy)` inside `ExecutionCoordinator` without restart!
        CopyTaskRepo::create_task(
            &pool,
            &CopyTask::new_default("task-align-1", "Align Task", &leader_hex, &user_scope),
        )
        .await
        .unwrap();
        ReentryLocksRepo::record_lock(
            &pool,
            &user_scope,
            "task-align-1",
            &leader_hex,
            &cond_buy,
            "stop_loss",
            "fill-sl-1",
            now,
        )
        .await
        .unwrap();
        let buy_locked = coord
            .execute_copy_order(&CopyOrderExecutionRequest {
                user_id: user_scope.clone(),
                canonical_account_id: Some(acct_id),
                grant_id: None,
                grant_revision: 1,
                stop_generation: 1,
                task_id: "task-align-sibling".into(),
                task_revision: 1,
                leader_wallet: leader,
                condition_id: cond_buy.clone(),
                token_id: tok_buy.to_owned(),
                side: OrderSide::Buy,
                reason: IntentReason::CopyBuy,
                purpose: SubmissionPurpose::Standard,
                source_event_id: format!("evt-buy-reentry-{}", Uuid::new_v4().simple()),
                promotion_id: "promo-align-3".into(),
                maker_address: uups_wallet,
                owner_address: signer.address(),
                requested_notional_usdc: Some(Decimal::from(5)),
                requested_shares: None,
                price_limit_override: None,
                max_slippage_bps: 100,
                available_balance_usdc: Decimal::from(500),
                owned_shares: Decimal::ZERO,
                order_type: VenueOrderType::FAK,
                post_only: false,
                builder_bytes32: Bytes32::ZERO,
                venue_fee_evidence: None,
                builder_fee_evidence: None,
                owner_lease: Some(lease.clone()),
                protective_exit_link: None,
                live: false,
                now,
            })
            .await;
        assert!(
            matches!(buy_locked, Err(BotError::Risk(ref msg)) if msg == "market_reentry_locked"),
            "durable market_reentry_locks must immediately block sibling BUY: {buy_locked:?}"
        );

        AccountOwnershipRepo::release_lease(&pool, &lease)
            .await
            .unwrap();
    }
}
