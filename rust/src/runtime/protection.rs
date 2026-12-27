//! Stop-loss, take-profit and trailing stop of every copied position.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use futures_util::future::join_all;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::Row;
use sqlx::postgres::{PgPool, PgRow};
use tokio::sync::Notify;

use crate::domain::orders::{IntentReason, VenueOrderType};
use crate::error::{BotError, BotResult};
use crate::execution::coordinator::{
    CopyOrderExecutionOutcome, CopyOrderExecutionRequest, ExecutionCoordinator, ProtectiveExitLink,
};
use crate::market_data::service::MarketDataService;
use crate::market_data::store::{MarketDataSource, MarketFreshnessPolicy, MarketStateStore};
use crate::math::units::{Bytes32, EvmAddress, OrderSide};
use crate::policy::domain::CopyTask;
use crate::policy::protective::{
    FillRiskLot, PendingLayerExit, ProtectiveExitDecision, ProtectiveExitEngine,
};
use crate::risk::SubmissionPurpose;
use crate::runtime::{
    OWNER_UNAVAILABLE, OrderOwner, has_order_owner, query_follower_owned_shares,
    resolve_follower_user_id, sellable_shares,
};
use crate::storage::postgres::locks_and_repos::{CopyTaskRepo, ReservationsRepo};
use crate::storage::postgres::risk_repos::RiskLotsRepo;
use crate::telemetry::{TelemetryEventType, TelemetryHub};

/// Pause after the first failed exit of a lot. It doubles with every further one.
const FIRST_RETRY: Duration = Duration::from_secs(2);
const LONGEST_RETRY: Duration = Duration::from_secs(60);
/// Books read over REST in one round, and how many of them at the same time. The exchange allows
/// 1,500 in ten seconds.
const REST_READS: usize = 40;
const REST_READS_AT_ONCE: usize = 8;
/// Pause before a book without a buyer is read again. It doubles while nobody bids, as in a
/// market that ended.
const FIRST_REST_PAUSE: Duration = Duration::from_secs(5);
const LONGEST_REST_PAUSE: Duration = Duration::from_secs(60);
/// How far below the best bid an exit may sell.
const EXIT_SLIPPAGE_BPS: u32 = 300;

fn doubled(first: Duration, times: u32, longest: Duration) -> Duration {
    first
        .saturating_mul(2_u32.saturating_pow(times))
        .min(longest)
}

/// Shares to offer, so that a book with too few buyers leaves no rest that is too small to sell.
///
/// `bids` is what buyers near the best price take now. The exchange accepts no order below
/// `smallest` shares.
fn exit_size(wanted: Decimal, bids: Decimal, smallest: Decimal) -> Decimal {
    let rest = wanted - bids;
    if rest > Decimal::ZERO && rest < smallest && wanted >= smallest * Decimal::TWO {
        wanted - smallest
    } else {
        wanted
    }
}

/// When a lot whose exit failed may be tried again.
pub(crate) struct FailedExit {
    attempts: u32,
    next: Instant,
}

/// Watches the open lots and sells those that reach a limit of their task.
pub(crate) struct ExitMonitor {
    pub pool: Arc<PgPool>,
    pub market_store: Arc<MarketStateStore>,
    pub market_service: Arc<MarketDataService>,
    pub execution: Arc<ExecutionCoordinator>,
    pub owner: OrderOwner,
    pub is_live: bool,
    pub telemetry: Arc<TelemetryHub>,
    pub reconcile_notify: Arc<Notify>,
    pub failures: HashMap<String, FailedExit>,
    /// Per token: how often a read over REST found no buyer, and when it may be read again.
    pub rest_reads: HashMap<String, (u32, Instant)>,
}

impl ExitMonitor {
    /// Look at every open lot once.
    pub(crate) async fn check_once(&mut self) -> BotResult<()> {
        let rows = sqlx::query(
            "SELECT lot_id, task_id, follower_account, market_id, outcome_id,
                    ROUND(remaining_shares, 12)::text AS remaining_shares,
                    ROUND(original_shares, 12)::text AS original_shares,
                    ROUND(entry_price, 12)::text AS entry_price,
                    ROUND(peak_price, 12)::text AS peak_price,
                    triggered_levels, layer_claims, opened_at,
                    jsonb_array_length(pending_exits) > 0 AS has_pending_exit
             FROM copy_task_risk_lots
             WHERE status = 'open'
             ORDER BY opened_at, lot_id",
        )
        .fetch_all(&*self.pool)
        .await
        .map_err(|e| BotError::Storage(format!("read open lots: {e}")))?;

        let mut tasks: HashMap<String, Option<CopyTask>> = HashMap::new();
        let mut open = HashSet::with_capacity(rows.len());
        let mut watched = Vec::new();
        for row in &rows {
            let lot = lot_of(row)?;
            open.insert(lot.lot_id.clone());
            if !tasks.contains_key(&lot.task_id) {
                // A task that cannot be read must not leave the others without protection.
                let task = CopyTaskRepo::get_task(&self.pool, &lot.task_id)
                    .await
                    .unwrap_or_else(|error| {
                        tracing::error!(
                            task_id = %lot.task_id, %error, "exit limits of a task not read"
                        );
                        None
                    });
                tasks.insert(lot.task_id.clone(), task);
            }
            // The limits of the task as it is now, so a changed trader file also protects
            // positions that are already open.
            let Some(Some(task)) = tasks.get(&lot.task_id) else {
                continue;
            };
            if !task.protective_risk.requires_monitoring() {
                continue;
            }
            if !task.trade.run_mode.sends_orders(self.is_live) {
                if self.is_first_report(&lot.lot_id) {
                    tracing::warn!(
                        task_id = %task.task_id, lot_id = %lot.lot_id,
                        run_mode = task.trade.run_mode.as_str(),
                        "position without protection: its trader sends no orders in this mode"
                    );
                }
                continue;
            }
            // One order at a time: the result of the last one decides what is left to sell.
            if !row.get::<bool, _>("has_pending_exit") {
                watched.push((lot, task.clone(), row.get::<String, _>("follower_account")));
            }
        }
        self.failures.retain(|lot_id, _| open.contains(lot_id));
        let tokens: HashSet<&str> = watched
            .iter()
            .map(|(lot, _, _)| lot.outcome_id.as_str())
            .collect();
        self.rest_reads
            .retain(|token, _| tokens.contains(token.as_str()));

        // Reading takes time, so the positions whose price is known come first.
        let (priced, unpriced): (Vec<_>, Vec<_>) = watched
            .into_iter()
            .partition(|(lot, _, _)| self.stored_bid(&lot.outcome_id).is_some());
        for (lot, task, follower) in priced {
            self.check_lot(lot, &task, &follower).await;
        }
        // A position must stay protected when the stream is down, so the exchange is asked. Its
        // answer expires quickly: every group is checked before the next one is read.
        let mut waiting: BTreeMap<String, Vec<_>> = BTreeMap::new();
        for item in unpriced {
            waiting
                .entry(item.0.outcome_id.clone())
                .or_default()
                .push(item);
        }
        let now = Instant::now();
        let mut due: Vec<(Option<Instant>, String)> = waiting
            .keys()
            .map(|token| {
                (
                    self.rest_reads.get(token).map(|(_, next)| *next),
                    token.clone(),
                )
            })
            .filter(|(next, _)| next.is_none_or(|next| next <= now))
            .collect();
        // Whoever waits longest is first when there are more than one round can read.
        due.sort_unstable();
        due.truncate(REST_READS);
        for group in due.chunks(REST_READS_AT_ONCE) {
            let lots: Vec<_> = group
                .iter()
                .filter_map(|(_, token)| waiting.remove(token))
                .flatten()
                .collect();
            self.read_books(&lots).await;
            for (lot, task, follower) in lots {
                self.check_lot(lot, &task, &follower).await;
            }
        }
        Ok(())
    }

    async fn read_books(&mut self, lots: &[(FillRiskLot, CopyTask, String)]) {
        let markets: BTreeMap<&str, &str> = lots
            .iter()
            .map(|(lot, _, _)| (lot.outcome_id.as_str(), lot.market_id.as_str()))
            .collect();
        let market_service = &self.market_service;
        // An error is normal for a market that ended; its settlement closes the position.
        join_all(markets.iter().map(|(token_id, condition_id)| {
            market_service.hydrate_token_from_rest(
                token_id,
                Some(condition_id),
                MarketDataSource::RestDegraded,
            )
        }))
        .await;
        for token_id in markets.into_keys() {
            let now = Instant::now();
            let (misses, next) = if self.stored_bid(token_id).is_some() {
                (0, now)
            } else {
                let before = self
                    .rest_reads
                    .get(token_id)
                    .map_or(0, |(misses, _)| *misses);
                let pause = doubled(FIRST_REST_PAUSE, before, LONGEST_REST_PAUSE);
                (before.saturating_add(1), now + pause)
            };
            self.rest_reads.insert(token_id.to_owned(), (misses, next));
        }
    }

    /// Highest price somebody pays now, if the book of the token is current and its rules known.
    fn stored_bid(&self, token_id: &str) -> Option<Decimal> {
        self.market_store.get_tick(token_id)?;
        self.market_store
            .get_executable_bid_depth(token_id, &MarketFreshnessPolicy::default(), Instant::now())
            .ok()?
            .first()
            .map(|level| level.price)
    }

    async fn check_lot(&mut self, mut lot: FillRiskLot, task: &CopyTask, follower: &str) {
        let Some(bid) = self.stored_bid(&lot.outcome_id) else {
            return;
        };
        if bid > lot.peak_price {
            // Kept in the database, so a trailing stop survives a restart.
            if let Err(error) = RiskLotsRepo::update_peak_price(&self.pool, &lot.lot_id, bid).await
            {
                tracing::warn!(lot_id = %lot.lot_id, %error, "highest price not stored");
            }
            lot.peak_price = bid;
        }
        // A layer that is not in the trader file any more owes nothing.
        lot.pending_exits
            .retain(|claim| task.protective_risk.has_layer(&claim.level_id));
        let decision = match ProtectiveExitEngine.evaluate(&lot, &task.protective_risk, bid) {
            Ok(decision) if decision.should_exit => decision,
            Ok(_) => return,
            Err(error) => {
                tracing::error!(lot_id = %lot.lot_id, %error, "exit limits not evaluated");
                return;
            }
        };
        let now = Instant::now();
        let smallest = self
            .market_store
            .get_tick(&lot.outcome_id)
            .map_or(Decimal::ZERO, |tick| tick.min_order_size);
        if lot.remaining_shares < smallest {
            // The rest ends with the market.
            if self.is_first_report(&lot.lot_id) {
                tracing::warn!(
                    task_id = %task.task_id, lot_id = %lot.lot_id,
                    shares = %lot.remaining_shares.normalize(), %smallest,
                    "protective exit: the rest is too small for an order and stays"
                );
            }
            return;
        }
        if self
            .failures
            .get(&lot.lot_id)
            .is_some_and(|failed| now < failed.next)
        {
            return;
        }
        match self.sell(&lot, task, follower, &decision).await {
            Ok(venue_order_id) => {
                self.failures.remove(&lot.lot_id);
                tracing::info!(
                    task_id = %task.task_id, lot_id = %lot.lot_id, reason = %decision.reason,
                    %bid, "protective exit submitted"
                );
                self.telemetry.emit(
                    TelemetryEventType::ProtectiveExit,
                    "protective_risk_monitor",
                    json!({
                        "task_id": task.task_id,
                        "lot_id": lot.lot_id,
                        "reason": decision.reason,
                        "venue_order_id": venue_order_id,
                        "status": "pending_reconciliation",
                    }),
                );
                self.reconcile_notify.notify_one();
            }
            Err(error) => self.report_failure(&lot, &decision, &error.to_string()),
        }
    }

    /// Whether nothing was reported about the lot yet.
    fn is_first_report(&mut self, lot_id: &str) -> bool {
        let is_first = !self.failures.contains_key(lot_id);
        if is_first {
            let reported = FailedExit {
                attempts: 0,
                next: Instant::now(),
            };
            self.failures.insert(lot_id.to_owned(), reported);
        }
        is_first
    }

    fn report_failure(
        &mut self,
        lot: &FillRiskLot,
        decision: &ProtectiveExitDecision,
        error: &str,
    ) {
        let failed = self
            .failures
            .entry(lot.lot_id.clone())
            .or_insert(FailedExit {
                attempts: 0,
                next: Instant::now(),
            });
        let pause = doubled(FIRST_RETRY, failed.attempts, LONGEST_RETRY);
        failed.attempts = failed.attempts.saturating_add(1);
        failed.next = Instant::now() + pause;
        tracing::error!(
            task_id = %lot.task_id, lot_id = %lot.lot_id, reason = %decision.reason,
            attempts = failed.attempts, error, "protective exit failed, trying again"
        );
        self.telemetry.emit(
            TelemetryEventType::TradeFailure,
            "protective_exit",
            json!({
                "task_id": lot.task_id,
                "lot_id": lot.lot_id,
                "reason": decision.reason,
                "attempts": failed.attempts,
                "error": error,
            }),
        );
    }

    fn sized_for_the_book(&self, token_id: &str, wanted: Decimal) -> Decimal {
        let policy = MarketFreshnessPolicy::default();
        let (Some(tick), Ok(levels)) = (
            self.market_store.get_tick(token_id),
            self.market_store
                .get_executable_bid_depth(token_id, &policy, Instant::now()),
        ) else {
            return wanted;
        };
        let kept = Decimal::ONE - Decimal::from(EXIT_SLIPPAGE_BPS) / Decimal::from(10_000);
        let floor = levels
            .first()
            .map_or(Decimal::ZERO, |best| best.price * kept);
        let bids = levels
            .iter()
            .filter(|level| level.price >= floor)
            .map(|level| level.size)
            .sum();
        exit_size(wanted, bids, tick.min_order_size)
    }

    /// Submit the exit of one lot and return the order id.
    async fn sell(
        &self,
        lot: &FillRiskLot,
        task: &CopyTask,
        follower: &str,
        decision: &ProtectiveExitDecision,
    ) -> BotResult<String> {
        let user_id = resolve_follower_user_id(follower, self.owner.funder);
        if self.is_live && !has_order_owner(&user_id, self.owner.funder, &self.owner.lease) {
            return Err(BotError::Risk(OWNER_UNAVAILABLE.into()));
        }
        let owned =
            query_follower_owned_shares(&self.pool, &user_id, &lot.market_id, &lot.outcome_id)
                .await?;
        let held = lot.remaining_shares.min(owned);
        let smallest = self
            .market_store
            .get_tick(&lot.outcome_id)
            .map_or(Decimal::ZERO, |tick| tick.min_order_size);
        // A layer below the smallest order is rounded up to it. Refusing it would also hold back
        // the full stop-loss, which comes after the layers.
        let Some(wanted) = sellable_shares(decision.shares_to_exit, held, smallest) else {
            return Err(BotError::Risk(
                "the wallet holds too few shares of this lot".into(),
            ));
        };
        let shares = self.sized_for_the_book(&lot.outcome_id, wanted);
        let lease = self
            .owner
            .lease
            .lock()
            .clone()
            .filter(|lease| lease.phase == "active");
        let maker = user_id
            .parse::<EvmAddress>()
            .ok()
            .or(self.owner.funder)
            .unwrap_or(EvmAddress::ZERO);
        let now = Utc::now();
        let request = CopyOrderExecutionRequest {
            user_id,
            canonical_account_id: lease.as_ref().map(|lease| lease.canonical_account_id),
            grant_id: None,
            grant_revision: 1,
            stop_generation: 0,
            task_id: task.task_id.clone(),
            task_revision: u64::try_from(task.version.max(1)).unwrap_or(1),
            leader_wallet: task.leader_wallet.parse().unwrap_or(EvmAddress::ZERO),
            condition_id: lot.market_id.clone(),
            token_id: lot.outcome_id.clone(),
            side: OrderSide::Sell,
            reason: IntentReason::RiskExit,
            purpose: SubmissionPurpose::ProtectiveExit,
            // Every attempt is an order of its own. `pending_exits` keeps two from overlapping.
            source_event_id: format!(
                "lot_exit:{}:{}:{}",
                lot.lot_id,
                decision.reason,
                now.timestamp_millis()
            ),
            promotion_id: String::new(),
            maker_address: maker,
            owner_address: self.owner.signer.unwrap_or(maker),
            requested_notional_usdc: None,
            requested_shares: Some(shares),
            price_limit_override: None,
            max_slippage_bps: EXIT_SLIPPAGE_BPS,
            available_balance_usdc: Decimal::ZERO,
            owned_shares: owned,
            order_type: VenueOrderType::FAK,
            post_only: false,
            builder_bytes32: Bytes32::ZERO,
            venue_fee_evidence: None,
            builder_fee_evidence: None,
            owner_lease: lease,
            protective_exit_link: Some(ProtectiveExitLink {
                lot_id: lot.lot_id.clone(),
                level_id: decision.level_id.clone(),
                reason: decision.reason.clone(),
                terminal: decision.terminal || wanted >= lot.remaining_shares,
                requested_shares: shares,
                target_shares: decision.shares_to_exit,
            }),
            live: self.is_live,
            now,
        };
        match self.execution.execute_copy_order(&request).await? {
            CopyOrderExecutionOutcome::SubmittedUnconfirmed { venue_order_id, .. } => {
                Ok(venue_order_id)
            }
            // The reconciler finds out what happened; until then the lot has a pending exit.
            CopyOrderExecutionOutcome::AmbiguousPendingRecovery { error_detail, .. } => {
                self.reconcile_notify.notify_one();
                Err(BotError::Transport(format!(
                    "result unknown: {error_detail}"
                )))
            }
            CopyOrderExecutionOutcome::Rejected { reason, .. } => Err(BotError::Risk(reason)),
        }
    }
}

fn lot_of(row: &PgRow) -> BotResult<FillRiskLot> {
    let amount = |column: &str| {
        row.get::<String, _>(column)
            .parse::<Decimal>()
            .map_err(|error| BotError::Storage(format!("{column} of a lot: {error}")))
    };
    let levels: Value = row.get("triggered_levels");
    let claims: Value = row.get("layer_claims");
    let claims: BTreeMap<String, Decimal> = serde_json::from_value(claims)
        .map_err(|error| BotError::Storage(format!("layer_claims of a lot: {error}")))?;
    Ok(FillRiskLot {
        lot_id: row.get("lot_id"),
        task_id: row.get("task_id"),
        market_id: row.get("market_id"),
        outcome_id: row.get("outcome_id"),
        entry_price: amount("entry_price")?,
        original_shares: amount("original_shares")?,
        remaining_shares: amount("remaining_shares")?,
        opened_at: row.get::<DateTime<Utc>, _>("opened_at"),
        peak_price: amount("peak_price")?,
        triggered_levels: serde_json::from_value(levels).unwrap_or_default(),
        pending_exits: claims
            .into_iter()
            .map(|(level_id, remaining_shares)| PendingLayerExit {
                level_id,
                remaining_shares,
            })
            .collect(),
        retired_exits: Vec::new(),
    })
}

/// Give back money that is reserved for orders which never left.
pub(crate) async fn release_expired_reservations(pool: &PgPool) -> BotResult<()> {
    let now = Utc::now().timestamp();
    for reservation in ReservationsRepo::list_active(pool).await? {
        if reservation.expires_at > now
            || reservation.order_id.is_some()
            || reservation.venue_order_id.is_some()
            || ReservationsRepo::has_linked_order_or_dispatch(
                pool,
                &reservation.id,
                &reservation.order_intent_key,
            )
            .await?
        {
            continue;
        }
        ReservationsRepo::mark_released(pool, &reservation.user_id, &reservation.id, now).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_thin_book_leaves_a_rest_that_can_still_be_sold() {
        let size = |wanted: i64, bids: i64| {
            exit_size(Decimal::from(wanted), Decimal::from(bids), Decimal::from(5)).to_string()
        };
        assert_eq!(size(20, 100), "20", "enough buyers");
        assert_eq!(size(20, 17), "15", "3 would be left, so 5 stay");
        assert_eq!(size(20, 10), "20", "10 are left and can be sold next");
        assert_eq!(size(8, 6), "8", "too small to split");
    }

    #[test]
    fn a_pause_doubles_up_to_its_limit() {
        let pause = |times| doubled(FIRST_REST_PAUSE, times, LONGEST_REST_PAUSE).as_secs();
        assert_eq!(
            [0, 1, 2, 3, 4, u32::MAX].map(pause),
            [5, 10, 20, 40, 60, 60]
        );
    }
}
