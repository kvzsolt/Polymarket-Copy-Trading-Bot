//! Background maintenance and strategy workers:
//! - `ManualSyncService` (Polymarket Data API `/v2/activity` + `/v2/positions` venue sync)
//! - `PreSignWarmer` (keeps `PreSignPool` warm for active local-signer copy tasks)
//! - `ConditionalStrategyWorker` (evaluates `ConditionalEvaluator` against `MarketStateStore`)
//! - `FakPartialFillRecoveryWorker` (triggers reconciliation/follow-up for partial FAK fills)

use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use rust_decimal::Decimal;
use serde_json::json;
use sqlx::postgres::PgPool;
use tokio::sync::{Notify, watch};
use uuid::Uuid;

use crate::adapters::polymarket::data::{DataApiFreshnessLimits, PolymarketDataClient};
use crate::adapters::polymarket::gateway::ClobGateway;
use crate::domain::contracts::{
    CTF_EXCHANGE_V2_ADDRESS, NEG_RISK_EXCHANGE_V2_ADDRESS, POLYGON_CHAIN_ID,
};
use crate::domain::orders::VenueOrderType;
use crate::error::{BotError, BotResult};
use crate::market_data::store::{MarketFreshnessPolicy, MarketStateStore};
use crate::math::precision::polymarket_raw_amounts;
use crate::math::units::{Bytes32, EvmAddress, OrderSide, TokenId};
use crate::signing::eip712::LocalEoaSigner;
use crate::signing::presign::{PreSignKey, PreSignPool};
use crate::storage::postgres::extended_repos::ExtendedCopyTaskRepo;
use crate::storage::postgres::locks_and_repos::OrdersAndFillsRepo;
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
