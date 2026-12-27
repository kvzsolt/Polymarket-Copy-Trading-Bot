//! Execution engine, `IntentRegistry` startup recovery, 3-scan `AmbiguousSubmissionRecoveryService`,
//! `FakBuyRecoveryService`, `LeaderSellTargetService` (Path A & Path B), User-WS + 4-probe REST
//! and `ReconciliationService`.

pub mod coordinator;

pub use coordinator::{
    CopyOrderExecutionOutcome, CopyOrderExecutionRequest, ExecutionCoordinator,
    ExecutionSignerMode, VenueReconciler,
};

use std::collections::VecDeque;

use chrono::{DateTime, Utc};
use dashmap::DashMap;
use parking_lot::Mutex;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::postgres::PgPool;
use uuid::Uuid;

use crate::domain::orders::IntentState;
use crate::error::{BotError, BotResult};
use crate::storage::postgres::locks_and_repos::{
    AccountOwnershipRepo, OrderReservationRow, OrdersAndFillsRepo, ReservationsRepo,
};

const MAX_TERMINAL_INTENT_ENTRIES: usize = 10_000;

/// Per-position concurrency & obligation scope enforced in `IntentRegistry`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PositionScope {
    pub user_id: String,
    pub condition_id: String,
    pub token_id: String,
}

#[derive(Debug, Clone)]
struct ScopedIntentEntry {
    intent_key: String,
    reserved_usdc: Decimal,
    reserved_shares: Decimal,
}

/// Process-local `IntentRegistry` rehydrated on startup from active PostgreSQL `order_reservations`.
#[derive(Debug, Default)]
pub struct IntentRegistry {
    states: DashMap<String, IntentState>,
    active_scopes: DashMap<PositionScope, ScopedIntentEntry>,
    intent_to_scope: DashMap<String, PositionScope>,
    terminal_fifo: Mutex<VecDeque<String>>,
}

impl IntentRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Rehydrate in-memory `IntentRegistry` from `order_reservations WHERE status = 'active'`:
    /// rows with `order_id` or `venue_order_id` restore to `Confirming`; unadmitted rows restore to `IntentPending`.
    pub async fn restore_from_postgres(&self, pool: &PgPool) -> BotResult<usize> {
        let active = ReservationsRepo::list_active(pool).await?;
        let count = active.len();
        for row in active {
            let state = if row.order_id.is_some() || row.venue_order_id.is_some() {
                IntentState::Confirming
            } else {
                IntentState::IntentPending
            };
            let scope = PositionScope {
                user_id: row.user_id,
                condition_id: row.condition_id,
                token_id: row.token_id,
            };
            self.active_scopes.insert(
                scope.clone(),
                ScopedIntentEntry {
                    intent_key: row.order_intent_key.clone(),
                    reserved_usdc: row.reserved_usdc,
                    reserved_shares: row.reserved_size,
                },
            );
            self.intent_to_scope
                .insert(row.order_intent_key.clone(), scope);
            self.states.insert(row.order_intent_key, state);
        }
        Ok(count)
    }

    /// Atomically claim `PositionScope` for `intent_key`, rejecting concurrent active intents on the
    /// same `(user_id, condition_id, token_id)` scope with `BotError::Conflict`.
    pub fn begin_scoped_intent(
        &self,
        scope: PositionScope,
        intent_key: &str,
        reserved_usdc: Decimal,
        reserved_shares: Decimal,
    ) -> BotResult<()> {
        let key_trimmed = intent_key.trim();
        if key_trimmed.is_empty() {
            return Err(BotError::Validation("intent_key must be non-empty".into()));
        }
        if reserved_usdc < Decimal::ZERO || reserved_shares < Decimal::ZERO {
            return Err(BotError::Validation(
                "scoped intent reservations cannot be negative".into(),
            ));
        }
        // After an error nothing was sent, or the order is in the database, whose lock refuses a
        // second one. So the same trade may be tried again.
        if let Some(existing_state) = self.states.get(key_trimmed)
            && !matches!(*existing_state, IntentState::Idle | IntentState::Error)
        {
            return Err(BotError::Conflict(format!(
                "intent_key already exists in state {:?}",
                *existing_state
            )));
        }

        match self.active_scopes.entry(scope.clone()) {
            dashmap::mapref::entry::Entry::Occupied(mut occ) => {
                let holder_terminal = self
                    .states
                    .get(&occ.get().intent_key)
                    .is_some_and(|st| st.is_terminal());
                if !holder_terminal {
                    return Err(BotError::Conflict(
                        "concurrent_active_intent_on_position_scope".into(),
                    ));
                }
                occ.insert(ScopedIntentEntry {
                    intent_key: key_trimmed.to_owned(),
                    reserved_usdc,
                    reserved_shares,
                });
            }
            dashmap::mapref::entry::Entry::Vacant(vac) => {
                vac.insert(ScopedIntentEntry {
                    intent_key: key_trimmed.to_owned(),
                    reserved_usdc,
                    reserved_shares,
                });
            }
        }

        self.intent_to_scope.insert(key_trimmed.to_owned(), scope);
        self.states
            .insert(key_trimmed.to_owned(), IntentState::IntentPending);
        Ok(())
    }

    /// Whether an earlier order of this position is still without a final result.
    #[must_use]
    pub fn is_busy(&self, scope: &PositionScope) -> bool {
        // The holder is copied first: the two maps must not be locked at the same time.
        let holder = self
            .active_scopes
            .get(scope)
            .map(|entry| entry.intent_key.clone());
        holder.is_some_and(|key| !self.states.get(&key).is_some_and(|st| st.is_terminal()))
    }

    /// Return `(reserved_usdc, reserved_shares)` currently held in-memory on `scope`.
    #[must_use]
    pub fn reserved_for_scope(&self, scope: &PositionScope) -> (Decimal, Decimal) {
        match self.active_scopes.get(scope) {
            Some(entry) => (entry.reserved_usdc, entry.reserved_shares),
            None => (Decimal::ZERO, Decimal::ZERO),
        }
    }

    /// Release the `PositionScope` guard associated with `intent_key`.
    pub fn release_scope(&self, intent_key: &str) {
        if let Some((_, scope)) = self.intent_to_scope.remove(intent_key) {
            self.active_scopes
                .remove_if(&scope, |_, entry| entry.intent_key == intent_key);
        }
    }

    #[must_use]
    pub fn get(&self, intent_key: &str) -> Option<IntentState> {
        self.states.get(intent_key).map(|v| *v)
    }

    pub fn transition_submitter(&self, intent_key: &str, target: IntentState) -> BotResult<()> {
        if target.is_terminal() {
            return Err(BotError::InvalidStateTransition {
                from: "submitter".into(),
                to: format!("{target:?}"),
            });
        }
        let current = self
            .states
            .get(intent_key)
            .map(|v| *v)
            .unwrap_or(IntentState::Idle);
        if !current.can_submitter_transition_to(target) {
            return Err(BotError::InvalidStateTransition {
                from: format!("{current:?}"),
                to: format!("{target:?}"),
            });
        }
        self.states.insert(intent_key.to_owned(), target);
        Ok(())
    }

    pub fn finalize_by_reconciler(&self, intent_key: &str, terminal: IntentState) -> BotResult<()> {
        if !terminal.is_terminal() {
            return Err(BotError::Validation(
                "reconciler finalization requires terminal IntentState".into(),
            ));
        }
        self.release_scope(intent_key);
        self.states.insert(intent_key.to_owned(), terminal);

        let mut fifo = self.terminal_fifo.lock();
        fifo.push_back(intent_key.to_owned());
        while fifo.len() > MAX_TERMINAL_INTENT_ENTRIES {
            if let Some(evicted_key) = fifo.pop_front() {
                self.states
                    .remove_if(&evicted_key, |_, st| st.is_terminal());
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn tracked_len(&self) -> usize {
        self.states.len()
    }
}

/// Evidence snapshot evaluated by `AmbiguousSubmissionRecoveryService` for an order without `venue_order_id`.
#[derive(Debug, Clone)]
pub struct AmbiguousScanObservation {
    pub matched_venue_order_id: Option<String>,
    pub private_orders_complete: bool,
    pub private_fills_complete: bool,
    pub position_consistent_with_absence: bool,
    pub balance_consistent_with_absence: bool,
}

impl AmbiguousScanObservation {
    #[must_use]
    pub fn qualifies_as_complete_absence(&self) -> bool {
        self.matched_venue_order_id.is_none()
            && self.private_orders_complete
            && self.private_fills_complete
            && self.position_consistent_with_absence
            && self.balance_consistent_with_absence
    }
}

/// Outcome of one `AmbiguousSubmissionRecoveryService` pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AmbiguousRecoveryStep {
    WaitingForGrace,
    RecoveredOrderId(String),
    Inconclusive { consecutive_scans: u32 },
    PendingMoreScans { consecutive_scans: u32 },
    ConfirmedAbsentAndReleased,
}

/// 3-consecutive-complete-absence-scan recovery service (`AmbiguousSubmissionRecoveryService`).
/// NEVER retries or cancels an ambiguous submission!
#[derive(Debug)]
pub struct AmbiguousSubmissionRecoveryService {
    pub grace_period_secs: i64,
    pub required_absence_scans: u32,
    consecutive_scans: DashMap<String, u32>,
}

impl Default for AmbiguousSubmissionRecoveryService {
    fn default() -> Self {
        Self {
            grace_period_secs: 120,
            required_absence_scans: 3,
            consecutive_scans: DashMap::new(),
        }
    }
}

impl AmbiguousSubmissionRecoveryService {
    #[allow(clippy::too_many_arguments)]
    pub async fn evaluate_submission(
        &self,
        pool: &PgPool,
        user_id: &str,
        idempotency_key: &str,
        reservation: &OrderReservationRow,
        admission_id: Uuid,
        now_epoch: i64,
        obs: &AmbiguousScanObservation,
    ) -> BotResult<AmbiguousRecoveryStep> {
        if now_epoch - reservation.created_at < self.grace_period_secs {
            return Ok(AmbiguousRecoveryStep::WaitingForGrace);
        }

        if let Some(order_id) = &obs.matched_venue_order_id {
            // Require BOTH private order & fill scans to be complete before accepting a matched order ID!
            if !obs.private_orders_complete || !obs.private_fills_complete {
                self.consecutive_scans.insert(idempotency_key.to_owned(), 0);
                OrdersAndFillsRepo::set_ambiguous_clean_scans(pool, user_id, idempotency_key, 0)
                    .await?;
                return Ok(AmbiguousRecoveryStep::Inconclusive {
                    consecutive_scans: 0,
                });
            }

            OrdersAndFillsRepo::attach_recovered_venue_order_id(
                pool,
                user_id,
                idempotency_key,
                order_id,
            )
            .await?;
            ReservationsRepo::bind_venue_order_id(
                pool,
                user_id,
                &reservation.id,
                idempotency_key,
                order_id,
                now_epoch,
            )
            .await?;
            AccountOwnershipRepo::resolve_dispatch(
                pool,
                admission_id,
                Some(order_id),
                "recovered_order_identity",
            )
            .await?;
            self.consecutive_scans.remove(idempotency_key);
            return Ok(AmbiguousRecoveryStep::RecoveredOrderId(order_id.clone()));
        }

        if !obs.qualifies_as_complete_absence() {
            // Any incomplete or contradictory scan resets consecutive count to 0 in memory & PG!
            self.consecutive_scans.insert(idempotency_key.to_owned(), 0);
            OrdersAndFillsRepo::set_ambiguous_clean_scans(pool, user_id, idempotency_key, 0)
                .await?;
            return Ok(AmbiguousRecoveryStep::Inconclusive {
                consecutive_scans: 0,
            });
        }

        // Read-through cache: consult in-memory `DashMap` first, seeding from PostgreSQL on cold start!
        let prior_count = match self.consecutive_scans.get(idempotency_key) {
            Some(c) => *c,
            None => OrdersAndFillsRepo::get_ambiguous_clean_scans(pool, idempotency_key).await?,
        };
        let next_count = prior_count.saturating_add(1);

        OrdersAndFillsRepo::set_ambiguous_clean_scans(pool, user_id, idempotency_key, next_count)
            .await?;
        self.consecutive_scans
            .insert(idempotency_key.to_owned(), next_count);

        if next_count < self.required_absence_scans {
            return Ok(AmbiguousRecoveryStep::PendingMoreScans {
                consecutive_scans: next_count,
            });
        }

        // Proven complete absence across `required_absence_scans` consecutive 5-way scans:
        // 1. Reset durable scan counter and mark order `confirmed_absent`
        // 2. Resolve `trade_owner_dispatches` (`confirmed_absence`)
        // 3. Release `order_reservations`
        OrdersAndFillsRepo::set_ambiguous_clean_scans(pool, user_id, idempotency_key, 0).await?;
        OrdersAndFillsRepo::mark_order_confirmed_absent(pool, user_id, idempotency_key).await?;
        AccountOwnershipRepo::resolve_dispatch(pool, admission_id, None, "confirmed_absence")
            .await?;
        ReservationsRepo::mark_released(pool, user_id, &reservation.id, now_epoch).await?;
        self.consecutive_scans.remove(idempotency_key);

        Ok(AmbiguousRecoveryStep::ConfirmedAbsentAndReleased)
    }
}

/// Frozen terms for bounded partial-FAK BUY continuation (`FakBuyRecoveryTerms`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FakBuyRecoveryTerms {
    pub original_principal_usdc: Decimal,
    pub original_reserved_cash_usdc: Decimal,
    pub hard_price: Decimal,
    pub deadline: DateTime<Utc>,
    pub max_attempts: u32,
}

/// Evaluation outcome of `FakBuyRecoveryService::plan_continuation`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FakBuyContinuationDecision {
    Continue {
        remaining_principal_usdc: Decimal,
        remaining_cash_usdc: Decimal,
    },
    MarkNotSubmitted(&'static str),
    HoldForReconciliation(&'static str),
}

impl FakBuyRecoveryTerms {
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn plan_continuation(
        &self,
        attempts_completed: u32,
        spent_principal_usdc: Decimal,
        spent_cash_usdc: Decimal,
        prior_attempt_terminal_and_evidenced: bool,
        has_ledger_adjustment: bool,
        min_order_shares: Decimal,
        now: DateTime<Utc>,
    ) -> FakBuyContinuationDecision {
        if has_ledger_adjustment {
            return FakBuyContinuationDecision::HoldForReconciliation(
                "fill_ledger_adjustment_present",
            );
        }
        if !prior_attempt_terminal_and_evidenced {
            return FakBuyContinuationDecision::HoldForReconciliation(
                "prior_attempt_evidence_incomplete",
            );
        }
        // Fee rebates never synthesize extra spend capacity (`spent_cash >= spent_principal`).
        if spent_cash_usdc < spent_principal_usdc {
            return FakBuyContinuationDecision::HoldForReconciliation(
                "spent_cash_below_spent_principal",
            );
        }
        if attempts_completed >= self.max_attempts {
            return FakBuyContinuationDecision::MarkNotSubmitted("max_attempts_reached");
        }
        if now >= self.deadline {
            return FakBuyContinuationDecision::MarkNotSubmitted("deadline_expired");
        }
        let rem_principal = self.original_principal_usdc - spent_principal_usdc;
        let rem_cash = self.original_reserved_cash_usdc - spent_cash_usdc;
        if rem_principal < min_order_shares * self.hard_price || rem_cash < rem_principal {
            return FakBuyContinuationDecision::MarkNotSubmitted("residual_below_venue_minimum");
        }
        FakBuyContinuationDecision::Continue {
            remaining_principal_usdc: rem_principal,
            remaining_cash_usdc: rem_cash,
        }
    }
}

/// Frozen terms for Path A bounded partial-FAK SELL continuation (`FakSellRecoveryTerms`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FakSellRecoveryTerms {
    pub target_shares: Decimal,
    pub hard_price: Decimal,
    pub deadline: DateTime<Utc>,
    pub max_attempts: u32,
}

impl FakSellRecoveryTerms {
    /// Path A partial-FAK residual (`target_shares - settled_shares`, NEVER reapplying `leader_sell_fraction`).
    #[allow(clippy::too_many_arguments)]
    pub fn plan_path_a_residual(
        &self,
        attempts_completed: u32,
        settled_shares: Decimal,
        prior_attempt_terminal_and_evidenced: bool,
        has_ledger_adjustment: bool,
        superseded_by_newer_signal: bool,
        min_order_shares: Decimal,
        now: DateTime<Utc>,
    ) -> Result<Decimal, &'static str> {
        if has_ledger_adjustment {
            return Err("hold_fill_ledger_adjustment_present");
        }
        if !prior_attempt_terminal_and_evidenced {
            return Err("hold_prior_attempt_evidence_incomplete");
        }
        if superseded_by_newer_signal {
            return Err("superseded_by_newer_target");
        }
        if attempts_completed >= self.max_attempts {
            return Err("max_attempts_reached");
        }
        if now >= self.deadline {
            return Err("deadline_expired");
        }
        let remaining = self.target_shares - settled_shares;
        if remaining < min_order_shares {
            return Err("residual_below_venue_minimum");
        }
        Ok(remaining)
    }

    /// Path B terminal-no-fill target generation redrive (`redrive_after_terminal_no_fill`).
    #[must_use]
    pub fn plan_path_b_redrive(
        released_generation: u64,
        current_target_generation: u64,
        held_shares: Decimal,
        released_shares: Decimal,
        leader_sell_fraction: Decimal,
        target_residual_shares: Decimal,
        min_order_shares: Decimal,
    ) -> Option<Decimal> {
        if current_target_generation <= released_generation {
            return None;
        }
        let correction = held_shares
            .min(released_shares * leader_sell_fraction)
            .min(target_residual_shares);
        if correction >= min_order_shares {
            Some(correction)
        } else {
            None
        }
    }
}

/// 4-probe REST order & fill observation consumed by `ReconciliationService`.
#[derive(Debug, Clone)]
pub struct FourProbeOrderEvidence {
    pub direct_order_terminal: bool,
    pub direct_matched_shares: Decimal,
    pub is_open_in_book: bool,
    pub has_pending_trades: bool,
    pub confirmed_fills_total_shares: Decimal,
    pub weighted_avg_fill_price: Decimal,
    pub total_known_fee_usdc: Option<Decimal>,
}

/// Outcome of `ReconciliationService::reconcile_order`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderReconcileOutcome {
    pub booked_delta_shares: Decimal,
    pub terminal_closed: bool,
    pub reservation_released: bool,
    pub confirmation_source: &'static str,
}

impl OrderReconcileOutcome {
    #[must_use]
    pub fn intent_state(&self) -> IntentState {
        if self.terminal_closed && self.reservation_released {
            if self.confirmation_source == "user_wss_order" && self.booked_delta_shares.is_zero() {
                IntentState::Cancelled
            } else {
                IntentState::Done
            }
        } else {
            IntentState::Confirming
        }
    }
}

const BOOKING_ATTEMPTS: usize = 3;

/// User-WS + 4-probe REST `ReconciliationService` (sole writer of live fill deltas & reservation release).
#[derive(Debug, Clone, Copy, Default)]
pub struct ReconciliationService;

impl ReconciliationService {
    /// Book what `rest_probe` shows on top of what is booked already.
    #[allow(clippy::too_many_arguments)]
    pub async fn reconcile_order(
        &self,
        pool: &PgPool,
        user_id: &str,
        leader_id: Option<&str>,
        idempotency_key: &str,
        venue_order_id: &str,
        reservation_id: &str,
        admission_id: Uuid,
        condition_id: &str,
        token_id: &str,
        side: &str,
        rest_probe: Option<&FourProbeOrderEvidence>,
        now_epoch: i64,
    ) -> BotResult<OrderReconcileOutcome> {
        // `pmcopy reconcile` may book the same order at the same moment. The slower one starts over.
        for _ in 0..BOOKING_ATTEMPTS {
            if let Some(outcome) = self
                .reconcile_order_once(
                    pool,
                    user_id,
                    leader_id,
                    idempotency_key,
                    venue_order_id,
                    reservation_id,
                    admission_id,
                    condition_id,
                    token_id,
                    side,
                    rest_probe,
                    now_epoch,
                )
                .await?
            {
                return Ok(outcome);
            }
        }
        Ok(OrderReconcileOutcome {
            booked_delta_shares: Decimal::ZERO,
            terminal_closed: false,
            reservation_released: false,
            confirmation_source: "booked_elsewhere",
        })
    }

    /// Returns `None` when another pass booked for this order in between.
    #[allow(clippy::too_many_arguments)]
    async fn reconcile_order_once(
        &self,
        pool: &PgPool,
        user_id: &str,
        leader_id: Option<&str>,
        idempotency_key: &str,
        venue_order_id: &str,
        reservation_id: &str,
        admission_id: Uuid,
        condition_id: &str,
        token_id: &str,
        side: &str,
        rest_probe: Option<&FourProbeOrderEvidence>,
        now_epoch: i64,
    ) -> BotResult<Option<OrderReconcileOutcome>> {
        let ord = OrdersAndFillsRepo::get_order(pool, idempotency_key)
            .await?
            .ok_or_else(|| BotError::Validation(format!("order not found: {idempotency_key}")))?;

        // 1. Check terminal User-WS `CANCELLATION` evidence:
        //    - Short-circuits REST polling ONLY when `ws_matched <= ord.matched_total`!
        //    - NEVER fabricates `$0.50` fill price or `$0.00` fee! When `ws_matched > ord.matched_total`
        //      and `rest_probe` is `None`, holds the order in `reconciliation_required` (`Confirming`)
        //      until authoritative REST fill price/fee evidence arrives.
        let wss_cancel_matched = ord
            .response_json
            .as_ref()
            .and_then(|v| v.get("user_wss_order_evidence"))
            .filter(|ev| ev.get("kind").and_then(Value::as_str) == Some("CANCELLATION"))
            .map(|ev| {
                ev.get("size_matched")
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<Decimal>().ok())
                    .unwrap_or(Decimal::ZERO)
            });

        if let Some(ws_matched) = wss_cancel_matched {
            if ws_matched <= ord.matched_total {
                OrdersAndFillsRepo::set_order_status(pool, user_id, idempotency_key, "cancelled")
                    .await?;
                AccountOwnershipRepo::resolve_dispatch(
                    pool,
                    admission_id,
                    Some(venue_order_id),
                    "cancelled_via_user_wss",
                )
                .await?;
                ReservationsRepo::mark_released(pool, user_id, reservation_id, now_epoch).await?;
                return Ok(Some(OrderReconcileOutcome {
                    booked_delta_shares: Decimal::ZERO,
                    terminal_closed: true,
                    reservation_released: true,
                    confirmation_source: "user_wss_order",
                }));
            }
            if rest_probe.is_none() {
                OrdersAndFillsRepo::set_order_status(
                    pool,
                    user_id,
                    idempotency_key,
                    "reconciliation_required",
                )
                .await?;
                return Ok(Some(OrderReconcileOutcome {
                    booked_delta_shares: Decimal::ZERO,
                    terminal_closed: false,
                    reservation_released: false,
                    confirmation_source: "pending_rest",
                }));
            }
        }

        // 2. Evaluate 4-probe REST confirmation with incremental `AccountedOrderFill` delta math.
        let Some(probe) = rest_probe else {
            return Ok(Some(OrderReconcileOutcome {
                booked_delta_shares: Decimal::ZERO,
                terminal_closed: false,
                reservation_released: false,
                confirmation_source: "pending_rest",
            }));
        };

        let prior =
            OrdersAndFillsRepo::get_accounted_order_fills(pool, user_id, venue_order_id).await?;
        let prior_matched = ord.matched_total.max(prior.sum_shares);
        let ws_floor = wss_cancel_matched.unwrap_or(Decimal::ZERO);

        let target_matched = probe
            .confirmed_fills_total_shares
            .max(probe.direct_matched_shares)
            .max(ws_floor);
        let terminal_confirmed = (probe.direct_order_terminal || wss_cancel_matched.is_some())
            && !probe.is_open_in_book
            && !probe.has_pending_trades
            && probe.confirmed_fills_total_shares >= probe.direct_matched_shares.max(ws_floor);

        let bookable_delta = if probe.weighted_avg_fill_price > Decimal::ZERO {
            Decimal::ZERO.max(probe.confirmed_fills_total_shares - prior_matched)
        } else {
            Decimal::ZERO
        };

        if bookable_delta > Decimal::ZERO {
            let cumulative_notional =
                probe.confirmed_fills_total_shares * probe.weighted_avg_fill_price;
            let incremental_notional = cumulative_notional - prior.sum_notional;
            if incremental_notional <= Decimal::ZERO {
                return Err(BotError::ReconciliationRequired(
                    "incremental_fill_notional_non_positive".into(),
                ));
            }
            let incremental_px = (incremental_notional / bookable_delta).normalize();

            let incremental_fee = match (probe.total_known_fee_usdc, prior.all_fees_known) {
                (Some(cum_fee), true) if cum_fee >= prior.sum_known_fee => {
                    Some((cum_fee - prior.sum_known_fee).normalize())
                }
                _ => None,
            };

            let term_status = if terminal_confirmed {
                Some(if wss_cancel_matched.is_some() {
                    "cancelled"
                } else {
                    "filled_reconciled"
                })
            } else {
                None
            };

            let booked = OrdersAndFillsRepo::book_reconciled_fill_and_position(
                pool,
                user_id,
                leader_id,
                idempotency_key,
                venue_order_id,
                condition_id,
                token_id,
                side,
                prior_matched,
                bookable_delta,
                incremental_px,
                incremental_fee,
                now_epoch,
                &probe.confirmed_fills_total_shares.to_string(),
                term_status,
            )
            .await?;
            if !booked {
                return Ok(None);
            }
        } else if terminal_confirmed {
            let term_status = if target_matched.is_zero() || wss_cancel_matched.is_some() {
                "cancelled"
            } else {
                "filled_reconciled"
            };
            OrdersAndFillsRepo::set_order_status(pool, user_id, idempotency_key, term_status)
                .await?;
        }

        // Never treat unknown or non-monotone fee (`total_known_fee_usdc == None`) on a filled BUY as zero — retain reservation!
        let fee_proven_or_zero_fill = target_matched.is_zero()
            || side == "SELL"
            || (prior.all_fees_known
                && probe
                    .total_known_fee_usdc
                    .is_some_and(|cf| cf >= prior.sum_known_fee));

        let mut released = false;
        if terminal_confirmed && fee_proven_or_zero_fill {
            AccountOwnershipRepo::resolve_dispatch(
                pool,
                admission_id,
                Some(venue_order_id),
                "reconciled_terminal",
            )
            .await?;
            ReservationsRepo::mark_released(pool, user_id, reservation_id, now_epoch).await?;
            released = true;
        }

        Ok(Some(OrderReconcileOutcome {
            booked_delta_shares: bookable_delta,
            terminal_closed: terminal_confirmed,
            reservation_released: released,
            confirmation_source: "rest_four_probe",
        }))
    }
}
