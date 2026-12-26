//! Background maintenance and strategy workers:
//! - `ManualSyncService` (Polymarket Data API `/v2/activity` + `/v2/positions` venue sync)
//! - `PreSignWarmer` (keeps `PreSignPool` warm for active local-signer copy tasks)
//! - `ConditionalStrategyWorker` (evaluates `ConditionalEvaluator` against `MarketStateStore`)
//! - `FakPartialFillRecoveryWorker` (triggers reconciliation/follow-up for partial FAK fills)

use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use rust_decimal::Decimal;
use serde_json::json;
use sqlx::Row;
use sqlx::postgres::PgPool;
use tokio::sync::{Notify, watch};
use uuid::Uuid;

use crate::adapters::polymarket::data::{DataApiFreshnessLimits, PolymarketDataClient};
use crate::adapters::polymarket::gateway::ClobGateway;
use crate::domain::contracts::{
    CTF_EXCHANGE_V2_ADDRESS, NEG_RISK_EXCHANGE_V2_ADDRESS, POLYGON_CHAIN_ID,
};
use crate::domain::orders::{IntentReason, VenueOrderType};
use crate::error::{BotError, BotResult};
use crate::execution::coordinator::{
    CopyOrderExecutionOutcome, CopyOrderExecutionRequest, ExecutionCoordinator,
};
use crate::market_data::store::{MarketFreshnessPolicy, MarketStateStore};
use crate::math::precision::polymarket_raw_amounts;
use crate::math::units::{Bytes32, EvmAddress, OrderSide, TokenId};
use crate::policy::codecs::task_policy_fingerprint;
use crate::policy::conditional::{
    ConditionalEvaluator, ConditionalTriggerState, ConditionalTriggerStatus,
};
use crate::policy::domain::{ConditionalMarketEvidence, TaskRunMode};
use crate::risk::SubmissionPurpose;
use crate::runtime::{has_order_owner, resolve_follower_user_id};
use crate::signing::eip712::LocalEoaSigner;
use crate::signing::presign::{PreSignKey, PreSignPool};
use crate::storage::postgres::extended_repos::ExtendedCopyTaskRepo;
use crate::storage::postgres::locks_and_repos::{AccountOwnerLease, OrdersAndFillsRepo};
use crate::storage::postgres::risk_repos::AccountExposureRepo;
use crate::telemetry::{TelemetryEventType, TelemetryHub};

/// Funder-scoped manual-trade detector + venue -> DB position seeder (Data API `/v2/activity`).
pub struct ManualSyncService {
    pool: Arc<PgPool>,
    data_client: Arc<PolymarketDataClient>,
    market_store: Arc<MarketStateStore>,
    funder_address: String,
    user_id: String,
    telemetry: Arc<TelemetryHub>,
}

impl ManualSyncService {
    #[must_use]
    pub fn new(
        pool: Arc<PgPool>,
        data_client: Arc<PolymarketDataClient>,
        market_store: Arc<MarketStateStore>,
        funder_address: String,
        user_id: String,
        telemetry: Arc<TelemetryHub>,
    ) -> Self {
        Self {
            pool,
            data_client,
            market_store,
            funder_address: funder_address.to_ascii_lowercase(),
            user_id,
            telemetry,
        }
    }

    /// Execute one bounded sweep of Data API `/v2/activity` (`type=TRADE`) and `/v2/positions` (`status=OPEN`).
    pub async fn sync_once(&self) -> BotResult<usize> {
        if EvmAddress::from_str(&self.funder_address).is_err() {
            return Ok(0);
        }
        let mut detected_manual = 0_usize;

        // 1. Inspect recent `/v2/activity?type=TRADE` rows (snake_case + `{data, pagination}`).
        let activity_page_opt = self
            .data_client
            .activity_page(&self.funder_address, Some("TRADE"), None, None, 20, None)
            .await
            .ok();
        if let Some(ref page) = activity_page_opt {
            for row in &page.items {
                let Some(tx_hash) = row.transaction_hash.as_deref().filter(|s| !s.is_empty())
                else {
                    continue;
                };
                let already_recorded: bool = sqlx::query_scalar(
                    "SELECT EXISTS (
                         SELECT 1 FROM user_activities
                         WHERE LOWER(wallet_address) = LOWER($1)
                           AND LOWER(transaction_hash) = LOWER($2)
                     ) OR EXISTS (
                         SELECT 1 FROM fills
                         WHERE LOWER(user_id) = LOWER($3)
                           AND (
                               LOWER(COALESCE(dedup_key, '')) = LOWER($2)
                               OR LOWER(COALESCE(fill_json->>'transaction_hash', '')) = LOWER($2)
                               OR LOWER(COALESCE(fill_json->>'transactionHash', '')) = LOWER($2)
                           )
                     ) OR EXISTS (
                         SELECT 1 FROM orders
                         WHERE LOWER(user_id) = LOWER($3)
                           AND response_json IS NOT NULL
                           AND jsonb_typeof(response_json->'transactionsHashes') = 'array'
                           AND EXISTS (
                               SELECT 1
                               FROM jsonb_array_elements_text(response_json->'transactionsHashes') th
                               WHERE LOWER(th) = LOWER($2)
                           )
                     )",
                )
                .bind(&self.funder_address)
                .bind(tx_hash)
                .bind(&self.user_id)
                .fetch_one(&*self.pool)
                .await
                .map_err(|e| {
                    BotError::Storage(format!("manual trade activity lookup failed: {e}"))
                })?;

                if already_recorded {
                    continue;
                }

                let now_f64 = Utc::now().timestamp() as f64;
                let payload = json!({
                    "bot": false,
                    "type": row.activity_type,
                    "proxy_wallet": row.wallet,
                    "token_id": row.token_id,
                    "condition_id": row.condition_id,
                    "side": row.side.map(|s| s.as_wire_str()),
                    "size": row.size.map(|d| d.to_string()),
                    "usdc_size": row.usdc_size.map(|d| d.to_string()),
                    "price": row.price.map(|d| d.to_string()),
                    "timestamp": row.timestamp,
                    "transaction_hash": tx_hash,
                });
                let _ = sqlx::query(
                    "INSERT INTO user_activities (wallet_address, external_id, transaction_hash, data_json, created_at, updated_at)
                     VALUES ($1, $2, $2, $3, $4, $4)",
                )
                .bind(&self.funder_address)
                .bind(tx_hash)
                .bind(&payload)
                .bind(now_f64)
                .execute(&*self.pool)
                .await;

                if let Some(ref tid) = row.token_id {
                    self.market_store.evict(tid);
                }
                detected_manual += 1;
            }
        }

        // 2. Seed/sync open venue positions into `positions` ONLY after proving that:
        //    (a) no local orders/reservations are unresolved,
        //    (b) Data API `/v2/status` is fresh (`ready == true`) and its conservative
        //        `projected_through` watermark strictly covers the latest locally booked fill,
        //    (c) if the latest local fill has known settlement tx hashes and `/v2/activity`
        //        covers that window, the settlement tx is already visible in Data API, and
        //    (d) no new fill commits while `/v2/positions` is in flight.
        let has_unresolved_orders: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM orders
                 WHERE LOWER(user_id) = LOWER($1)
                   AND status NOT IN (
                       'filled', 'filled_reconciled', 'trade_confirmed', 'confirmed',
                       'cancelled', 'canceled', 'expired', 'rejected',
                       'confirmed_absent', 'auto_released_ambiguous',
                       'terminal_failed', 'submission_failed'
                   )
             ) OR EXISTS (
                 SELECT 1 FROM order_reservations
                 WHERE user_id = $1 AND status = 'active'
             )",
        )
        .bind(&self.user_id)
        .fetch_one(&*self.pool)
        .await
        .unwrap_or(true);

        if !has_unresolved_orders
            && let Ok(checkpoint) =
                OrdersAndFillsRepo::get_fill_checkpoint(&self.pool, &self.user_id).await
            && let Ok(freshness) = self
                .data_client
                .get_status(Utc::now(), &DataApiFreshnessLimits::default())
                .await
            && freshness.ready
            && let Some(projected_through) = freshness.projected_through
        {
            let checkpoint_covered = if checkpoint.max_fill_id == 0 {
                true
            } else if let Some(latest_fill_at) = checkpoint.latest_fill_at {
                let time_covered = projected_through > latest_fill_at;
                let tx_lag_detected =
                    if !checkpoint.latest_tx_hashes.is_empty()
                        && let Some(ref page) = activity_page_opt
                    {
                        let page_spans_fill =
                            page.next_cursor.is_none()
                                || page.items.iter().map(|i| i.timestamp).min().is_some_and(
                                    |min_ts| {
                                        i64::try_from(min_ts).unwrap_or(i64::MAX)
                                            <= latest_fill_at.timestamp()
                                    },
                                );
                        let any_seen = page.items.iter().any(|item| {
                            item.transaction_hash.as_deref().is_some_and(|h| {
                                checkpoint
                                    .latest_tx_hashes
                                    .iter()
                                    .any(|expected| expected.eq_ignore_ascii_case(h))
                            })
                        });
                        page_spans_fill && !any_seen
                    } else {
                        false
                    };
                time_covered && !tx_lag_detected
            } else {
                false
            };

            if checkpoint_covered
                && let Ok(remote_positions) = self
                    .data_client
                    .list_positions(&self.funder_address, "OPEN", 200, 10)
                    .await
            {
                let snapshots: Vec<(String, String, Decimal, Decimal)> = remote_positions
                    .iter()
                    .filter(|pos| pos.current_size > Decimal::new(1, 3))
                    .map(|pos| {
                        (
                            pos.condition_id.clone(),
                            pos.token_id.clone(),
                            pos.current_size,
                            pos.average_price,
                        )
                    })
                    .collect();
                let _ = OrdersAndFillsRepo::sync_open_position_snapshots(
                    &self.pool,
                    &self.user_id,
                    Some(checkpoint.max_fill_id),
                    Some(projected_through),
                    &snapshots,
                )
                .await;
            }
        }

        if detected_manual > 0 {
            self.telemetry.emit(
                TelemetryEventType::Reconciliation,
                "manual_sync",
                json!({
                    "wallet": self.funder_address,
                    "manual_trades_detected": detected_manual,
                }),
            );
        }
        Ok(detected_manual)
    }

    /// Run periodic & WSS-notified manual sync loop until `shutdown_rx` signals stop.
    pub async fn run_until_shutdown(
        self: Arc<Self>,
        trigger_notify: Arc<Notify>,
        interval: Duration,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> BotResult<()> {
        let _ = self.sync_once().await;
        let mut ticker = tokio::time::interval(interval.max(Duration::from_secs(10)));
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        return Ok(());
                    }
                }
                () = trigger_notify.notified() => {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let _ = self.sync_once().await;
                }
                _ = ticker.tick() => {
                    let _ = self.sync_once().await;
                }
            }
        }
    }
}

/// Periodically refresh verified collateral cash observations into `trade_account_cash_observations`.
/// Binds each observation to an unambiguous `(covered_fill_id, movement_id)` checkpoint by checking
/// that no fill or external cash movement committed while the off-lock venue balance fetch was in flight.
#[allow(clippy::too_many_arguments)]
pub async fn refresh_account_cash_observation_once(
    pool: &PgPool,
    gateway: &dyn ClobGateway,
    canonical_account_id: Uuid,
    owner_id: Uuid,
    owner_epoch: i64,
) -> BotResult<bool> {
    for _ in 0..2 {
        let checkpoint =
            AccountExposureRepo::read_cash_checkpoint(pool, canonical_account_id, "pUSD").await?;
        let now = Utc::now();
        match gateway
            .get_collateral_balance_usdc(3, now.timestamp())
            .await
        {
            Ok(Some(cash_usdc)) => {
                let recorded = AccountExposureRepo::record_cash_observation_checked(
                    pool,
                    canonical_account_id,
                    owner_id,
                    owner_epoch,
                    cash_usdc,
                    "pUSD",
                    "clob:/balance-allowance",
                    now,
                    Some(checkpoint),
                )
                .await?;
                if recorded {
                    return Ok(true);
                }
            }
            Ok(None) => return Ok(false),
            Err(_) => return Ok(false),
        }
    }
    Ok(false)
}

/// Keep `PreSignPool` warm for local-key operator tasks using current `MarketStateStore` quotes.
#[allow(clippy::too_many_arguments)]
pub async fn warm_presign_pool_once(
    pool: &PgPool,
    market_store: &MarketStateStore,
    presign_pool: &PreSignPool,
    signer: &LocalEoaSigner,
    funder_address: EvmAddress,
    canonical_account_id: Uuid,
    owner_epoch: u64,
    stop_generation: u64,
) -> BotResult<usize> {
    let tasks = ExtendedCopyTaskRepo::list_active_tasks(pool).await?;
    let freshness = MarketFreshnessPolicy::default();
    let mono_now = Instant::now();
    let now = Utc::now();
    let now_ms = u64::try_from(now.timestamp_millis().max(1)).unwrap_or(1);
    let expires_at = now + chrono::Duration::seconds(25);

    let mut warmed = 0_usize;
    let watched_tokens: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT token_id FROM positions WHERE ABS(size_tokens::numeric) > 0.001 LIMIT 32",
    )
    .fetch_all(pool)
    .await
    .unwrap_or_default();

    for task in tasks.iter().take(16) {
        let fixed_amt = if task.sizing.fixed_amount > Decimal::ZERO {
            task.sizing.fixed_amount
        } else {
            Decimal::from(5)
        };
        for tid_str in &watched_tokens {
            let Ok(tok_id) = TokenId::parse(tid_str) else {
                continue;
            };
            let Ok(quote) = market_store.get_executable_quote(tid_str, &freshness, mono_now) else {
                continue;
            };
            let Some(tick) = market_store.get_tick(tid_str) else {
                continue;
            };
            if quote.best_ask <= Decimal::ZERO || quote.best_ask >= Decimal::ONE {
                continue;
            }
            let est_shares = (fixed_amt / quote.best_ask).round_dp(4);
            let Ok(raw) = polymarket_raw_amounts(
                OrderSide::Buy,
                est_shares,
                quote.best_ask,
                tick.tick_size,
                Some(fixed_amt),
            ) else {
                continue;
            };
            let exchange_hex = if tick.neg_risk {
                NEG_RISK_EXCHANGE_V2_ADDRESS
            } else {
                CTF_EXCHANGE_V2_ADDRESS
            };
            let Ok(exchange_address) = EvmAddress::from_str(exchange_hex) else {
                continue;
            };
            let key = PreSignKey {
                canonical_account_id,
                grant_id: Uuid::nil(),
                grant_revision: 1,
                owner_epoch: owner_epoch.max(1),
                stop_generation: stop_generation.max(1),
                task_id: task.task_id.clone(),
                task_revision: u64::try_from(task.version.max(1)).unwrap_or(1),
                chain_id: POLYGON_CHAIN_ID,
                exchange_address,
                domain_version: "2".to_owned(),
                token_id: tok_id,
                side: OrderSide::Buy,
                maker: funder_address,
                signer: funder_address,
                maker_amount_micro: raw.maker_amount,
                taker_amount_micro: raw.taker_amount,
                order_type: VenueOrderType::FAK,
                post_only: false,
                builder_bytes32: Bytes32::ZERO,
                tick_size: tick.tick_size,
            };
            if presign_pool
                .pre_sign_local(signer, key, quote.best_ask, now_ms, expires_at)
                .is_ok()
            {
                warmed += 1;
            }
        }
    }
    Ok(warmed)
}

/// Evaluate active `CopyTask`s with `task.conditional.enabled` against live quotes, durably
/// persist trigger state, and when triggered claim & dispatch the configured entry BUY order
/// through the account coordinator before marking the activation `fired`.
#[allow(clippy::too_many_arguments)]
pub async fn evaluate_conditional_strategies_once(
    pool: &PgPool,
    market_store: &MarketStateStore,
    execution_coordinator: &ExecutionCoordinator,
    held_lease: &Mutex<Option<AccountOwnerLease>>,
    default_funder: Option<EvmAddress>,
    default_owner: Option<EvmAddress>,
    is_live: bool,
    telemetry: &TelemetryHub,
    reconcile_notify: &Notify,
) -> BotResult<usize> {
    let tasks = ExtendedCopyTaskRepo::list_active_tasks(pool).await?;
    let freshness = MarketFreshnessPolicy::default();
    let mono_now = Instant::now();
    let now = Utc::now();
    let mut evaluated = 0_usize;

    for task in tasks {
        if !task.conditional.enabled {
            continue;
        }
        if task.trade.run_mode != TaskRunMode::Monitor {
            if is_live && task.trade.run_mode != TaskRunMode::Live {
                continue;
            }
            if !is_live && task.trade.run_mode == TaskRunMode::Live {
                continue;
            }
        }
        let target_token = task.conditional.token_id.trim();
        let target_market = task.conditional.market_id.trim();
        if target_token.is_empty() || target_market.is_empty() {
            continue;
        }
        let Ok(quote) = market_store.get_executable_quote(target_token, &freshness, mono_now)
        else {
            continue;
        };

        // Load durable conditional trigger state so `timeframe_seconds`, cooldowns,
        // edge-trigger watermarks, and one-shot consumption persist across sweeps and restarts.
        let mut trigger_state = match sqlx::query(
            "SELECT strategy_id, condition_true_since, activation_index,
                    last_activation_id, last_activation_true_since, last_fired_at,
                    cooldown_until, one_shot_consumed, last_evaluated_at,
                    last_reason, last_evidence_hash, version
             FROM copy_task_conditional_triggers
             WHERE task_id = $1",
        )
        .bind(&task.task_id)
        .fetch_optional(pool)
        .await
        .map_err(|e| BotError::Storage(format!("load conditional trigger state failed: {e}")))?
        {
            Some(row) if row.get::<String, _>("strategy_id") == task.conditional.strategy_id => {
                let condition_true_since: Option<DateTime<Utc>> = row.get("condition_true_since");
                let last_activation_true_since: Option<DateTime<Utc>> =
                    row.get("last_activation_true_since");
                let last_activation_id: Option<String> = row.get("last_activation_id");
                let act_idx: i32 = row.get("activation_index");
                let ver: i32 = row.get("version");
                ConditionalTriggerState {
                    task_id: task.task_id.clone(),
                    strategy_id: task.conditional.strategy_id.clone(),
                    condition_true_since,
                    fired_on_current_edge: condition_true_since.is_some()
                        && last_activation_id.is_some()
                        && condition_true_since == last_activation_true_since,
                    activation_index: u64::try_from(act_idx.max(0)).unwrap_or(0),
                    last_activation_id,
                    last_activation_true_since,
                    last_fired_at: row.get("last_fired_at"),
                    cooldown_until: row.get("cooldown_until"),
                    one_shot_consumed: row.get("one_shot_consumed"),
                    last_evaluated_at: row.get("last_evaluated_at"),
                    last_reason: row.get("last_reason"),
                    last_evidence_hash: row.get("last_evidence_hash"),
                    version: i64::from(ver.max(1)),
                }
            }
            _ => ConditionalTriggerState::initial(&task.task_id, &task.conditional.strategy_id),
        };

        struct ClaimedActivation {
            activation_id: String,
            activation_index: u64,
            condition_true_since: DateTime<Utc>,
            evidence_hash: String,
            strategy_id: String,
            task_revision: i64,
            policy_hash: String,
        }

        // Load any previously claimed (in-flight or crash-interrupted) activation BEFORE
        // running `ConditionalEvaluator` so a pending execution whose trigger row was not yet
        // flushed preserves its original `condition_true_since` edge watermark instead of
        // manufacturing a newer edge timestamp during recovery.
        let existing_claimed: Option<ClaimedActivation> = sqlx::query(
            "SELECT activation_id, activation_index, condition_true_since, evidence_hash,
                    strategy_id, task_revision, policy_hash
             FROM copy_task_conditional_activations
             WHERE task_id = $1 AND state = 'claimed'
             ORDER BY activation_index ASC
             LIMIT 1",
        )
        .bind(&task.task_id)
        .fetch_optional(pool)
        .await
        .map_err(|e| {
            BotError::Storage(format!("query claimed conditional activation failed: {e}"))
        })?
        .map(|r| {
            let act_idx: i32 = r.get("activation_index");
            let cl_rev: i32 = r.get("task_revision");
            ClaimedActivation {
                activation_id: r.get("activation_id"),
                activation_index: u64::try_from(act_idx.max(1)).unwrap_or(1),
                condition_true_since: r.get("condition_true_since"),
                evidence_hash: r.get("evidence_hash"),
                strategy_id: r.get("strategy_id"),
                task_revision: i64::from(cl_rev),
                policy_hash: r.get("policy_hash"),
            }
        });

        let edge_reset_after_claim = existing_claimed.as_ref().is_some_and(|claimed| {
            claimed.strategy_id == task.conditional.strategy_id
                && trigger_state.condition_true_since.is_none()
                && trigger_state
                    .last_evaluated_at
                    .is_some_and(|e| e > claimed.condition_true_since)
        });
        if let Some(ref claimed) = existing_claimed
            && claimed.strategy_id == task.conditional.strategy_id
            && trigger_state.condition_true_since.is_none()
            && !edge_reset_after_claim
        {
            trigger_state.condition_true_since = Some(claimed.condition_true_since);
        }

        let cond_max_age_secs = task
            .conditional
            .condition
            .as_ref()
            .map(|c| c.max_evidence_age_seconds.max(1))
            .unwrap_or(15);
        let cond_max_age = Duration::from_secs(u64::try_from(cond_max_age_secs).unwrap_or(15));
        let last_trade_opt =
            market_store.fresh_last_trade_price(target_token, cond_max_age, mono_now);
        let quote_age = mono_now.saturating_duration_since(quote.updated_at);
        let effective_age = match last_trade_opt {
            Some((_, lt_age)) => quote_age.max(lt_age),
            None => quote_age,
        };
        let observed_at = now
            - chrono::Duration::from_std(effective_age)
                .unwrap_or_else(|_| chrono::Duration::zero());
        let evidence = ConditionalMarketEvidence {
            market_id: target_market.to_owned(),
            token_id: target_token.to_owned(),
            observed_at,
            source: "market_state_store".to_owned(),
            best_bid: quote.best_bid,
            best_ask: quote.best_ask,
            last_price: last_trade_opt.map(|(px, _)| px),
            valid: true,
        };
        let policy_hash = task_policy_fingerprint(&task);

        let outcome = ConditionalEvaluator.evaluate(
            &task.conditional,
            &trigger_state,
            Some(&evidence),
            now,
            task.version,
            &policy_hash,
            None,
            None,
        );

        let mut dispatch_fired = false;
        let mut persist_state = outcome.state.clone();
        let mut skip_trigger_persist = false;

        let activation_to_execute: Option<ClaimedActivation> = if let Some(claimed) =
            existing_claimed
        {
            Some(claimed)
        } else if outcome.status == ConditionalTriggerStatus::Triggered
            && let Some(ref activation) = outcome.activation
            && activation.activation_id.len() == 64
            && activation.evidence_hash.len() == 64
            && activation.policy_hash.len() == 64
        {
            let ev_json = serde_json::to_value(&activation.evidence).unwrap_or_else(|_| json!({}));
            let claimed_opt: Option<String> = sqlx::query_scalar(
                "INSERT INTO copy_task_conditional_activations (
                         activation_id, task_id, strategy_id, activation_index,
                         task_revision, policy_hash, condition_true_since,
                         evidence_hash, evidence, state, claimed_at, completed_at, detail
                     ) VALUES (
                         $1, $2, $3, $4,
                         $5, $6, $7,
                         $8, $9, 'claimed', $10, NULL, '{}'::jsonb
                     )
                     ON CONFLICT (task_id, activation_index) DO NOTHING
                     RETURNING activation_id",
            )
            .bind(&activation.activation_id)
            .bind(&task.task_id)
            .bind(&activation.strategy_id)
            .bind(i32::try_from(activation.activation_index.max(1)).unwrap_or(1))
            .bind(i32::try_from(activation.task_revision.max(1)).unwrap_or(1))
            .bind(&activation.policy_hash)
            .bind(activation.condition_true_since)
            .bind(&activation.evidence_hash)
            .bind(ev_json)
            .bind(activation.claimed_at)
            .fetch_optional(pool)
            .await
            .map_err(|e| BotError::Storage(format!("claim conditional activation failed: {e}")))?;

            if let Some(id) = claimed_opt {
                Some(ClaimedActivation {
                    activation_id: id,
                    activation_index: activation.activation_index.max(1),
                    condition_true_since: activation.condition_true_since,
                    evidence_hash: activation.evidence_hash.clone(),
                    strategy_id: activation.strategy_id.clone(),
                    task_revision: activation.task_revision,
                    policy_hash: activation.policy_hash.clone(),
                })
            } else {
                let row_opt = sqlx::query(
                    "SELECT activation_id, state, condition_true_since, evidence_hash,
                                strategy_id, task_revision, policy_hash
                         FROM copy_task_conditional_activations
                         WHERE task_id = $1 AND activation_index = $2",
                )
                .bind(&task.task_id)
                .bind(i32::try_from(activation.activation_index.max(1)).unwrap_or(1))
                .fetch_optional(pool)
                .await
                .map_err(|e| {
                    BotError::Storage(format!("load conflicting activation failed: {e}"))
                })?;
                match row_opt {
                    Some(r) if r.get::<String, _>("state") == "claimed" => {
                        Some(ClaimedActivation {
                            activation_id: r.get("activation_id"),
                            activation_index: activation.activation_index.max(1),
                            condition_true_since: r.get("condition_true_since"),
                            evidence_hash: r.get("evidence_hash"),
                            strategy_id: r.get("strategy_id"),
                            task_revision: i64::from(r.get::<i32, _>("task_revision")),
                            policy_hash: r.get("policy_hash"),
                        })
                    }
                    Some(r) if r.get::<String, _>("state") == "fired" => {
                        dispatch_fired = true;
                        None
                    }
                    _ => {
                        persist_state.one_shot_consumed = trigger_state.one_shot_consumed;
                        None
                    }
                }
            }
        } else {
            None
        };

        if let Some(ClaimedActivation {
            activation_id: active_id,
            activation_index: active_idx,
            condition_true_since: active_true_since,
            evidence_hash: active_ev_hash,
            strategy_id: claimed_strategy_id,
            task_revision: claimed_task_revision,
            policy_hash: claimed_policy_hash,
        }) = activation_to_execute
        {
            let cond_source_event_id = format!("cond:{active_id}");
            // Match `ExecutionCoordinator`'s persisted `request_json.signal_id` (and fallback
            // `source_event_id`) + `matched_total` so crash recovery and ambiguous orders reconcile accurately.
            let prior_order: Option<(String, String, Decimal)> = sqlx::query(
                "SELECT idempotency_key, status, matched_total
                 FROM orders
                 WHERE LOWER(user_id) = LOWER($1)
                   AND (
                       request_json->>'signal_id' = $2
                       OR request_json->>'source_event_id' = $2
                   )
                 LIMIT 1",
            )
            .bind(&task.follower_account)
            .bind(&cond_source_event_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| BotError::Storage(format!("check prior conditional order failed: {e}")))?
            .map(|r| {
                let mt_s: String = r.get("matched_total");
                let mt = Decimal::from_str(&mt_s).unwrap_or(Decimal::ZERO);
                (r.get("idempotency_key"), r.get("status"), mt)
            });

            let policy_binding_matches = claimed_strategy_id == task.conditional.strategy_id
                && claimed_task_revision == task.version
                && claimed_policy_hash == policy_hash;

            let mut keep_claimed_pending = false;
            let (final_state, decision_id_opt, detail_json) = if let Some((
                idem_k,
                ord_status,
                matched_total,
            )) = prior_order
            {
                if matches!(
                    ord_status.as_str(),
                    "pending_lock"
                        | "pending"
                        | "submitted_unconfirmed"
                        | "reconciliation_required"
                        | "partially_filled"
                        | "created"
                ) {
                    // Order outcome is still unresolved (e.g., ambiguous submit or in-flight FAK):
                    // keep activation `'claimed'` until reconciliation proves filled or absent!
                    keep_claimed_pending = true;
                    reconcile_notify.notify_one();
                    (
                        "claimed",
                        Some(idem_k),
                        json!({"pending_order_status": ord_status}),
                    )
                } else if matches!(
                    ord_status.as_str(),
                    "filled" | "filled_reconciled" | "trade_confirmed" | "confirmed"
                ) || matched_total > Decimal::ZERO
                {
                    dispatch_fired = true;
                    (
                        "fired",
                        Some(idem_k),
                        json!({
                            "recovered_order_status": ord_status,
                            "matched_total": matched_total.to_string(),
                        }),
                    )
                } else {
                    (
                        "failed",
                        Some(idem_k),
                        json!({"recovered_order_status": ord_status}),
                    )
                }
            } else if !policy_binding_matches {
                // Claim was recorded under an earlier task/strategy revision before any order was
                // created: reject the stale claim instead of submitting under the revised policy.
                (
                    "rejected",
                    None,
                    json!({
                        "reason": "policy_revision_changed_before_dispatch",
                        "claimed_strategy_id": claimed_strategy_id,
                        "claimed_task_revision": claimed_task_revision,
                        "claimed_policy_hash": claimed_policy_hash,
                        "current_strategy_id": task.conditional.strategy_id,
                        "current_task_revision": task.version,
                        "current_policy_hash": policy_hash,
                    }),
                )
            } else if task.trade.run_mode == TaskRunMode::Monitor {
                dispatch_fired = true;
                ("fired", Some(active_id.clone()), json!({"mode": "monitor"}))
            } else if task.conditional.entry_notional <= Decimal::ZERO {
                (
                    "rejected",
                    None,
                    json!({"reason": "conditional_entry_notional_non_positive"}),
                )
            } else {
                let follower_user =
                    resolve_follower_user_id(&task.follower_account, default_funder);
                let resolved = {
                    let l = held_lease.lock().clone().filter(|x| x.phase == "active");
                    if is_live && !has_order_owner(&follower_user, default_funder, held_lease) {
                        Err("account_owner_unavailable".to_owned())
                    } else {
                        let cid = l.as_ref().map(|x| x.canonical_account_id);
                        let m = EvmAddress::from_str(&follower_user)
                            .ok()
                            .or(default_funder)
                            .unwrap_or(EvmAddress::ZERO);
                        let o = default_owner.unwrap_or(m);
                        Ok((
                            execution_coordinator,
                            l,
                            cid,
                            None,
                            1_u64,
                            m,
                            o,
                            reconcile_notify,
                        ))
                    }
                };

                match resolved {
                    Err(reason) => ("failed", None, json!({"error": reason})),
                    Ok((
                        coord,
                        lease_opt,
                        cid_opt,
                        grant_id_opt,
                        grant_rev,
                        maker_addr,
                        owner_addr,
                        rec_notify,
                    )) => {
                        let exp_res = AccountExposureRepo::snapshot(
                            pool,
                            &follower_user,
                            cid_opt,
                            target_market,
                            &task.leader_wallet,
                        )
                        .await;
                        let avail_cash_res = match exp_res {
                            Ok(exp) => {
                                // Pass gross collateral cash BEFORE reservations so `ExecutionCoordinator`
                                // and `ReservationsRepo::create_buy_reservation_checked` deduct active
                                // BUY reservations exactly once.
                                if let Some(obs) = exp.latest_observed_cash_usdc {
                                    Ok(obs.max(Decimal::ZERO))
                                } else if let Ok(Some(live_bal)) = coord
                                    .gateway
                                    .get_collateral_balance_usdc(3, now.timestamp())
                                    .await
                                {
                                    Ok(live_bal.max(Decimal::ZERO))
                                } else if is_live {
                                    Err("cash_evidence_unavailable".to_owned())
                                } else {
                                    Ok(Decimal::from(1000))
                                }
                            }
                            Err(e) => Err(format!("exposure_snapshot_failed:{e}")),
                        };
                        match avail_cash_res {
                            Err(reason) => ("failed", None, json!({"error": reason})),
                            Ok(avail_cash) => {
                                let leader_evm = EvmAddress::from_str(&task.leader_wallet)
                                    .unwrap_or(EvmAddress::ZERO);
                                let req = CopyOrderExecutionRequest {
                                    user_id: follower_user,
                                    canonical_account_id: cid_opt,
                                    grant_id: grant_id_opt,
                                    grant_revision: grant_rev,
                                    stop_generation: 0,
                                    task_id: task.task_id.clone(),
                                    task_revision: u64::try_from(task.version.max(1)).unwrap_or(1),
                                    leader_wallet: leader_evm,
                                    condition_id: target_market.to_owned(),
                                    token_id: target_token.to_owned(),
                                    side: OrderSide::Buy,
                                    reason: IntentReason::CopyBuy,
                                    purpose: SubmissionPurpose::Standard,
                                    source_event_id: cond_source_event_id,
                                    promotion_id: task.conditional.strategy_id.clone(),
                                    maker_address: maker_addr,
                                    owner_address: owner_addr,
                                    requested_notional_usdc: Some(task.conditional.entry_notional),
                                    requested_shares: None,
                                    price_limit_override: Some(quote.best_ask),
                                    max_slippage_bps: 200,
                                    available_balance_usdc: avail_cash,
                                    owned_shares: Decimal::ZERO,
                                    order_type: VenueOrderType::FAK,
                                    post_only: false,
                                    builder_bytes32: Bytes32::ZERO,
                                    venue_fee_evidence: None,
                                    builder_fee_evidence: None,
                                    owner_lease: lease_opt,
                                    protective_exit_link: None,
                                    live: is_live,
                                    now,
                                };
                                match coord.execute_copy_order(&req).await {
                                    Ok(CopyOrderExecutionOutcome::SubmittedUnconfirmed {
                                        venue_order_id,
                                        idempotency_key,
                                        ..
                                    }) => {
                                        // Keep accepted FAK submissions `'claimed'` until reconciliation
                                        // proves an actual fill so a zero-fill cancel never consumes one-shot!
                                        keep_claimed_pending = true;
                                        rec_notify.notify_one();
                                        (
                                            "claimed",
                                            Some(idempotency_key),
                                            json!({
                                                "venue_order_id": venue_order_id,
                                                "entry_notional": task.conditional.entry_notional.to_string(),
                                            }),
                                        )
                                    }
                                    Ok(CopyOrderExecutionOutcome::Rejected { reason, .. }) => {
                                        ("rejected", None, json!({"reason": reason}))
                                    }
                                    Ok(CopyOrderExecutionOutcome::AmbiguousPendingRecovery {
                                        idempotency_key,
                                        error_detail,
                                        ..
                                    }) => {
                                        // Keep activation `'claimed'` until reconciliation proves
                                        // filled or absent so one-shot cannot double-buy on re-edge!
                                        keep_claimed_pending = true;
                                        rec_notify.notify_one();
                                        (
                                            "claimed",
                                            Some(idempotency_key),
                                            json!({"ambiguous_pending": error_detail}),
                                        )
                                    }
                                    Err(e) => ("failed", None, json!({"error": e.to_string()})),
                                }
                            }
                        }
                    }
                }
            };

            if keep_claimed_pending {
                // Keep the activation `'claimed'` until reconciliation proves filled or absent,
                // while durably persisting the original edge watermark (`condition_true_since`)
                // so a continuously-true repeatable strategy binds its recovered fill to this
                // exact edge and NEVER double-fires on the same uninterrupted edge.
                let mut pending_state = trigger_state.clone();
                pending_state.strategy_id = task.conditional.strategy_id.clone();
                pending_state.condition_true_since = if edge_reset_after_claim {
                    outcome.state.condition_true_since
                } else {
                    outcome
                        .state
                        .condition_true_since
                        .map(|_| active_true_since)
                };
                pending_state.last_evaluated_at = Some(now);
                pending_state.last_reason = "conditional_entry_pending".to_owned();
                pending_state.last_evidence_hash = outcome
                    .evidence_hash
                    .clone()
                    .or_else(|| trigger_state.last_evidence_hash.clone());
                pending_state.version = trigger_state.version.saturating_add(1);
                persist_state = pending_state;
            } else if sqlx::query(
                "UPDATE copy_task_conditional_activations
                 SET state = $2,
                     completed_at = NOW(),
                     decision_id = $3,
                     detail = $4
                 WHERE activation_id = $1 AND state = 'claimed'",
            )
            .bind(&active_id)
            .bind(final_state)
            .bind(decision_id_opt.as_deref())
            .bind(&detail_json)
            .execute(pool)
            .await
            .is_err()
            {
                skip_trigger_persist = true;
            } else if dispatch_fired {
                persist_state.activation_index = persist_state.activation_index.max(active_idx);
                persist_state.last_activation_id = Some(active_id);
                persist_state.last_activation_true_since = Some(active_true_since);
                persist_state.last_fired_at = Some(now);
                persist_state.cooldown_until = if task.conditional.cooldown_seconds > 0 {
                    Some(now + chrono::Duration::seconds(task.conditional.cooldown_seconds))
                } else {
                    None
                };
                persist_state.last_evidence_hash = Some(active_ev_hash);
                persist_state.one_shot_consumed =
                    trigger_state.one_shot_consumed || task.conditional.one_shot;
                if persist_state.condition_true_since.is_some() && !edge_reset_after_claim {
                    persist_state.condition_true_since = Some(active_true_since);
                    persist_state.fired_on_current_edge = true;
                }
            } else {
                persist_state.activation_index = trigger_state.activation_index.max(active_idx);
                persist_state.last_activation_id = trigger_state.last_activation_id.clone();
                persist_state.last_activation_true_since = trigger_state.last_activation_true_since;
                persist_state.last_fired_at = trigger_state.last_fired_at;
                persist_state.cooldown_until = trigger_state.cooldown_until;
                persist_state.one_shot_consumed = trigger_state.one_shot_consumed;
                persist_state.fired_on_current_edge = trigger_state.fired_on_current_edge;
                persist_state.last_reason = if final_state == "rejected" {
                    "conditional_entry_rejected".to_owned()
                } else {
                    "conditional_entry_failed".to_owned()
                };
            }
        }

        if skip_trigger_persist {
            evaluated += 1;
            continue;
        }

        let next = &persist_state;
        let safe_reason: String = next
            .last_reason
            .chars()
            .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == '_')
            .take(64)
            .collect();
        let persisted_reason = if safe_reason.len() >= 2
            && safe_reason
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_lowercase())
        {
            safe_reason
        } else {
            "evaluated".to_owned()
        };
        let (act_id, act_true_since, act_fired_at) = match (
            next.last_activation_id.as_deref(),
            next.last_activation_true_since,
            next.last_fired_at,
        ) {
            (Some(id), Some(ts), Some(fa)) if id.len() == 64 => (Some(id), Some(ts), Some(fa)),
            _ => (None, None, None),
        };
        let ev_hash = next
            .last_evidence_hash
            .as_deref()
            .filter(|h| h.len() == 64 && h.chars().all(|c| c.is_ascii_hexdigit()));
        let act_idx_i32 = i32::try_from(next.activation_index).unwrap_or(i32::MAX);
        let ver_i32 = i32::try_from(next.version.max(1)).unwrap_or(1);

        sqlx::query(
            "INSERT INTO copy_task_conditional_triggers (
                 task_id, strategy_id, condition_true_since, activation_index,
                 last_activation_id, last_activation_true_since, last_fired_at,
                 cooldown_until, one_shot_consumed, last_evaluated_at,
                 last_reason, last_evidence_hash, version, updated_at
             ) VALUES (
                 $1, $2, $3, $4,
                 $5, $6, $7,
                 $8, $9, $10,
                 $11, $12, $13, NOW()
             )
             ON CONFLICT (task_id) DO UPDATE SET
                 strategy_id = EXCLUDED.strategy_id,
                 condition_true_since = EXCLUDED.condition_true_since,
                 activation_index = EXCLUDED.activation_index,
                 last_activation_id = EXCLUDED.last_activation_id,
                 last_activation_true_since = EXCLUDED.last_activation_true_since,
                 last_fired_at = EXCLUDED.last_fired_at,
                 cooldown_until = EXCLUDED.cooldown_until,
                 one_shot_consumed = EXCLUDED.one_shot_consumed,
                 last_evaluated_at = EXCLUDED.last_evaluated_at,
                 last_reason = EXCLUDED.last_reason,
                 last_evidence_hash = EXCLUDED.last_evidence_hash,
                 version = EXCLUDED.version,
                 updated_at = NOW()",
        )
        .bind(&task.task_id)
        .bind(&task.conditional.strategy_id)
        .bind(next.condition_true_since)
        .bind(act_idx_i32)
        .bind(act_id)
        .bind(act_true_since)
        .bind(act_fired_at)
        .bind(next.cooldown_until)
        .bind(next.one_shot_consumed)
        .bind(next.last_evaluated_at)
        .bind(&persisted_reason)
        .bind(ev_hash)
        .bind(ver_i32)
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("persist conditional trigger state failed: {e}")))?;

        evaluated += 1;
        if dispatch_fired {
            telemetry.emit(
                TelemetryEventType::TaskDecision,
                "conditional_strategy",
                json!({
                    "task_id": task.task_id,
                    "strategy_id": task.conditional.strategy_id,
                    "activated": true,
                    "reason": outcome.reason,
                }),
            );
        }
    }
    Ok(evaluated)
}

/// Detect partially filled FAK orders (`orders.status = 'submitted_unconfirmed'` with `0 < matched_total < requested_shares`)
/// and notify the reconciler so remaining inventory/reservations settle promptly.
pub async fn check_fak_partial_fills_once(
    pool: &PgPool,
    reconcile_notify: &Notify,
) -> BotResult<usize> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)
         FROM orders
         WHERE status = 'submitted_unconfirmed'
           AND COALESCE(request_json->>'order_type', 'FAK') = 'FAK'
           AND updated_at <= NOW() - interval '3 seconds'",
    )
    .fetch_one(pool)
    .await
    .unwrap_or(0);
    if count > 0 {
        reconcile_notify.notify_one();
    }
    Ok(count.max(0) as usize)
}
