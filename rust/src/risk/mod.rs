//! Account Risk Engine (`account_risk.v1`), `NewBuyLossAuthority` (`settled_net_liquidation.v1`),
//! `LiquidationMarkPolicy`, `FullRiskExitArbitrator`, spread gates, circuit breakers, and `TradingPermissionService`.

use std::collections::BTreeMap;
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use dashmap::DashMap;
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{BotError, BotResult};
use crate::market_data::store::DepthLevel;
use crate::policy::protective::{FillRiskLot, ProtectiveExitEngine, ProtectiveRiskPolicy};

/// Canonical account-wide reservation admission version.
pub const ACCOUNT_RISK_POLICY_VERSION: &str = "account_risk.v1";
/// Canonical net-liquidation loss policy version.
pub const ACCOUNT_LOSS_POLICY_VERSION: &str = "settled_net_liquidation.v1";
/// Step-up reset domain version.
pub const ACCOUNT_LOSS_RESET_VERSION: &str = "account_loss_reset.v1";

/// Conservative account cap policy (`AccountCapPolicy`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountCapPolicy {
    pub reserve_pct: Decimal,
    pub reserve_floor: Decimal,
    pub hard_cap_pct: Decimal,
    pub hard_cap_ceiling: Decimal,
    pub max_open_positions: usize,
    pub allow_pyramiding: bool,
}

impl Default for AccountCapPolicy {
    fn default() -> Self {
        Self {
            reserve_pct: Decimal::new(12, 2),   // 0.12
            reserve_floor: Decimal::from(7),    // $7
            hard_cap_pct: Decimal::new(15, 2),  // 0.15
            hard_cap_ceiling: Decimal::from(8), // $8
            max_open_positions: 12,
            allow_pyramiding: false,
        }
    }
}

impl AccountCapPolicy {
    /// Resolve account-cap policy limits from runtime configuration (`risk.*`).
    #[must_use]
    pub fn from_config(cfg: &crate::config::AppConfig) -> Self {
        let defaults = Self::default();
        let tiered = cfg.bool_at(&["risk", "enable_balance_tiered_policy"], true);
        let raw_max_open = if tiered
            && cfg
                .value_at(&["risk", "balance_policy_max_open_positions"])
                .is_some()
        {
            cfg.u64_at(
                &["risk", "balance_policy_max_open_positions"],
                defaults.max_open_positions as u64,
            )
        } else if cfg.value_at(&["risk", "max_open_positions"]).is_some() {
            cfg.u64_at(
                &["risk", "max_open_positions"],
                defaults.max_open_positions as u64,
            )
        } else {
            cfg.u64_at(
                &["risk", "balance_policy_max_open_positions"],
                defaults.max_open_positions as u64,
            )
        };
        Self {
            reserve_pct: cfg
                .decimal_at(
                    &["risk", "balance_policy_reserve_pct"],
                    defaults.reserve_pct,
                )
                .max(Decimal::ZERO)
                .min(Decimal::ONE),
            reserve_floor: cfg
                .decimal_at(
                    &["risk", "balance_policy_reserve_floor"],
                    defaults.reserve_floor,
                )
                .max(Decimal::ZERO),
            hard_cap_pct: cfg
                .decimal_at(
                    &["risk", "balance_policy_hard_cap_pct"],
                    defaults.hard_cap_pct,
                )
                .max(Decimal::ZERO)
                .min(Decimal::ONE),
            hard_cap_ceiling: cfg
                .decimal_at(
                    &["risk", "balance_policy_hard_cap_ceiling"],
                    defaults.hard_cap_ceiling,
                )
                .max(Decimal::ZERO),
            max_open_positions: usize::try_from(raw_max_open)
                .unwrap_or(defaults.max_open_positions),
            allow_pyramiding: cfg.bool_at(
                &["risk", "balance_policy_allow_pyramiding"],
                defaults.allow_pyramiding,
            ),
        }
    }

    /// Returns `(hard_cap, soft_cap)` for given `equity`, `free_cash`, and `score_norm` in `[0, 1]`.
    #[must_use]
    pub fn compute_caps(
        &self,
        equity: Decimal,
        free_cash: Decimal,
        score_norm: Decimal,
    ) -> (Decimal, Decimal) {
        let reserve = self.reserve_floor.max(equity * self.reserve_pct);
        let tradable = Decimal::ZERO.max(free_cash - reserve);
        let hard_cap = tradable
            .min(equity * self.hard_cap_pct)
            .min(self.hard_cap_ceiling)
            .max(Decimal::ZERO);
        let clamped_score = score_norm.max(Decimal::ZERO).min(Decimal::ONE);
        let soft_cap = hard_cap * (Decimal::new(55, 2) + Decimal::new(45, 2) * clamped_score);
        (hard_cap, soft_cap)
    }
}

/// Account-wide gross exposure limits (`AccountRiskLimits`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountRiskLimits {
    pub max_market_usdc: Decimal,
    pub max_event_usdc: Decimal,
    pub max_category_usdc: Decimal,
    pub max_leader_usdc: Decimal,
    pub max_drawdown_percent: Decimal,
}

impl Default for AccountRiskLimits {
    fn default() -> Self {
        Self {
            max_market_usdc: Decimal::from(300),
            max_event_usdc: Decimal::from(450),
            max_category_usdc: Decimal::from(600),
            max_leader_usdc: Decimal::from(500),
            max_drawdown_percent: Decimal::from(20),
        }
    }
}

impl AccountRiskLimits {
    /// Resolve account-wide exposure and daily drawdown limits from runtime configuration (`risk.*`).
    #[must_use]
    pub fn from_config(cfg: &crate::config::AppConfig) -> Self {
        let defaults = Self::default();
        Self {
            max_market_usdc: cfg
                .decimal_at(
                    &["risk", "max_market_exposure_usdc"],
                    defaults.max_market_usdc,
                )
                .max(Decimal::ZERO),
            max_event_usdc: cfg
                .decimal_at(
                    &["risk", "max_event_exposure_usdc"],
                    defaults.max_event_usdc,
                )
                .max(Decimal::ZERO),
            max_category_usdc: cfg
                .decimal_at(
                    &["risk", "max_category_exposure_usdc"],
                    defaults.max_category_usdc,
                )
                .max(Decimal::ZERO),
            max_leader_usdc: cfg
                .decimal_at(
                    &["risk", "max_leader_exposure_usdc"],
                    defaults.max_leader_usdc,
                )
                .max(Decimal::ZERO),
            max_drawdown_percent: cfg
                .decimal_at(
                    &["risk", "max_daily_drawdown_pct"],
                    defaults.max_drawdown_percent,
                )
                .max(Decimal::ZERO),
        }
    }
}

/// Admissible BUY headroom result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RiskHeadroom {
    pub allow: bool,
    pub reason: &'static str,
    pub cap_notional_usdc: Decimal,
}

/// Account-wide reserve, open-position, market/category/leader exposure, and daily loss cap evaluator (`AccountRiskCaps`).
#[derive(Debug, Clone, Copy, Default)]
pub struct AccountRiskCaps;

impl AccountRiskCaps {
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn evaluate(
        &self,
        equity_usdc: Decimal,
        free_cash_usdc: Decimal,
        open_positions_count: usize,
        policy: &AccountCapPolicy,
        limits: &AccountRiskLimits,
        market_exposure_usdc: Decimal,
        category_exposure_usdc: Decimal,
        leader_exposure_usdc: Decimal,
        daily_loss_usdc: Decimal,
        day_start_equity_usdc: Option<Decimal>,
    ) -> RiskHeadroom {
        if open_positions_count >= policy.max_open_positions {
            return RiskHeadroom {
                allow: false,
                reason: "max_open_positions_reached",
                cap_notional_usdc: Decimal::ZERO,
            };
        }
        let reserve = policy.reserve_floor.max(equity_usdc * policy.reserve_pct);
        let tradable = Decimal::ZERO.max(free_cash_usdc - reserve);
        if tradable <= Decimal::ZERO {
            return RiskHeadroom {
                allow: false,
                reason: "no_tradable_cash_after_reserve",
                cap_notional_usdc: Decimal::ZERO,
            };
        }
        let hard_cap = tradable
            .min(equity_usdc * policy.hard_cap_pct)
            .min(policy.hard_cap_ceiling);
        let day_start = day_start_equity_usdc
            .filter(|&d| d > Decimal::ZERO)
            .unwrap_or(equity_usdc);
        let max_daily_loss =
            Decimal::new(25, 1).max(day_start * limits.max_drawdown_percent / Decimal::from(100));
        let cap = hard_cap
            .min(Decimal::ZERO.max(limits.max_market_usdc - market_exposure_usdc))
            .min(Decimal::ZERO.max(limits.max_category_usdc - category_exposure_usdc))
            .min(Decimal::ZERO.max(limits.max_leader_usdc - leader_exposure_usdc))
            .min(Decimal::ZERO.max(max_daily_loss - daily_loss_usdc));
        if cap <= Decimal::ZERO {
            return RiskHeadroom {
                allow: false,
                reason: "no_buy_headroom",
                cap_notional_usdc: Decimal::ZERO,
            };
        }
        RiskHeadroom {
            allow: true,
            reason: "ok",
            cap_notional_usdc: cap,
        }
    }
}

/// Rolling 24-hour spend & headroom ledger (`BalanceRegime`).
#[derive(Debug)]
pub struct BalanceRegime {
    pub max_position_size_usdc: Decimal,
    pub max_daily_spend_usdc: Decimal,
    pub min_balance_headroom_usdc: Decimal,
    inner: Mutex<BalanceRegimeInner>,
}

#[derive(Debug, Default)]
struct BalanceRegimeInner {
    active_reservations: BTreeMap<String, (Decimal, i64)>,
    committed_24h: Vec<(Decimal, i64)>,
}

impl BalanceRegime {
    #[must_use]
    pub fn new(
        max_position_size_usdc: Decimal,
        max_daily_spend_usdc: Decimal,
        min_balance_headroom_usdc: Decimal,
    ) -> Self {
        Self {
            max_position_size_usdc,
            max_daily_spend_usdc,
            min_balance_headroom_usdc,
            inner: Mutex::new(BalanceRegimeInner::default()),
        }
    }

    pub fn reserve(
        &self,
        reservation_id: &str,
        requested_usdc: Decimal,
        free_cash_usdc: Decimal,
        now_epoch_secs: i64,
    ) -> BotResult<()> {
        if requested_usdc <= Decimal::ZERO {
            return Err(BotError::Risk("requested_usdc must be positive".into()));
        }
        if self.max_position_size_usdc > Decimal::ZERO
            && requested_usdc > self.max_position_size_usdc
        {
            return Err(BotError::Risk("exceeds max_position_size_usdc".into()));
        }
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| BotError::Internal("BalanceRegime mutex poisoned".into()))?;
        let cutoff = now_epoch_secs - 86_400;
        guard.committed_24h.retain(|(_, ts)| *ts >= cutoff);

        let reserved_sum: Decimal = guard.active_reservations.values().map(|(a, _)| *a).sum();
        let committed_sum: Decimal = guard.committed_24h.iter().map(|(a, _)| *a).sum();

        if free_cash_usdc - reserved_sum - requested_usdc < self.min_balance_headroom_usdc {
            return Err(BotError::Risk("insufficient free cash headroom".into()));
        }
        if self.max_daily_spend_usdc > Decimal::ZERO
            && committed_sum + reserved_sum + requested_usdc > self.max_daily_spend_usdc
        {
            return Err(BotError::Risk(
                "exceeds rolling 24h max_daily_spend_usdc".into(),
            ));
        }
        guard
            .active_reservations
            .insert(reservation_id.to_owned(), (requested_usdc, now_epoch_secs));
        Ok(())
    }

    pub fn commit(
        &self,
        reservation_id: &str,
        settled_usdc: Decimal,
        now_epoch_secs: i64,
    ) -> BotResult<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| BotError::Internal("BalanceRegime mutex poisoned".into()))?;
        guard.active_reservations.remove(reservation_id);
        if settled_usdc > Decimal::ZERO {
            guard.committed_24h.push((settled_usdc, now_epoch_secs));
        }
        Ok(())
    }

    pub fn release(&self, reservation_id: &str) -> BotResult<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| BotError::Internal("BalanceRegime mutex poisoned".into()))?;
        guard.active_reservations.remove(reservation_id);
        Ok(())
    }
}

/// Locked account admission snapshot evaluated by `AccountRiskAdmission` (`account_risk.v1`).
#[derive(Debug, Clone)]
pub struct AccountAdmissionSnapshot {
    pub observed_at: DateTime<Utc>,
    pub coverage_complete: bool,
    pub cash_before_reservations: Option<Decimal>,
    pub cash_change_since_observation: Decimal,
    pub active_reserved_cash: Decimal,
    /// Historical cost basis + active BUY reservations (active SELL reservations NEVER reduce gross exposure).
    pub market_exposure_usdc: Option<Decimal>,
    pub event_exposure_usdc: Option<Decimal>,
    pub category_exposure_usdc: Option<Decimal>,
    pub owned_shares: Option<Decimal>,
    pub active_sell_reserved_shares: Decimal,
    pub loss_authority_allows_buy: Option<bool>,
}

/// Canonical account-wide reservation admission decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountAdmissionDecision {
    pub allowed: bool,
    pub reason_code: &'static str,
}

/// Canonical account-wide reservation admission gate (`account_risk.v1`).
#[derive(Debug, Clone, Copy)]
pub struct AccountRiskAdmission {
    pub limits: AccountRiskLimits,
    pub max_snapshot_age_seconds: i64,
}

impl Default for AccountRiskAdmission {
    fn default() -> Self {
        Self {
            limits: AccountRiskLimits::default(),
            max_snapshot_age_seconds: 300,
        }
    }
}

impl AccountRiskAdmission {
    /// Resolve account-wide BUY/SELL admission policy from runtime configuration (`risk.*`).
    #[must_use]
    pub fn from_config(cfg: &crate::config::AppConfig) -> Self {
        let defaults = Self::default();
        let max_age = cfg
            .i64_at(
                &["risk", "max_snapshot_age_seconds"],
                defaults.max_snapshot_age_seconds,
            )
            .max(1);
        Self {
            limits: AccountRiskLimits::from_config(cfg),
            max_snapshot_age_seconds: max_age,
        }
    }

    #[must_use]
    pub fn admit_buy(
        &self,
        snap: &AccountAdmissionSnapshot,
        now: DateTime<Utc>,
        notional_usdc: Decimal,
        maximum_fee_usdc: Option<Decimal>,
    ) -> AccountAdmissionDecision {
        if !snap.coverage_complete
            || (now - snap.observed_at).num_seconds() > self.max_snapshot_age_seconds
            || now < snap.observed_at
        {
            return AccountAdmissionDecision {
                allowed: false,
                reason_code: "METADATA_UNKNOWN",
            };
        }
        match snap.loss_authority_allows_buy {
            None => {
                return AccountAdmissionDecision {
                    allowed: false,
                    reason_code: "LOSS_EVIDENCE_UNKNOWN",
                };
            }
            Some(false) => {
                return AccountAdmissionDecision {
                    allowed: false,
                    reason_code: "ACCOUNT_LOSS_LIMIT_BREACHED",
                };
            }
            Some(true) => {}
        }
        let Some(max_fee) = maximum_fee_usdc else {
            return AccountAdmissionDecision {
                allowed: false,
                reason_code: "FEE_UNKNOWN",
            };
        };
        let Some(cash_base) = snap.cash_before_reservations else {
            return AccountAdmissionDecision {
                allowed: false,
                reason_code: "CASH_UNKNOWN",
            };
        };
        let Some(mkt_exp) = snap.market_exposure_usdc else {
            return AccountAdmissionDecision {
                allowed: false,
                reason_code: "EXPOSURE_UNKNOWN",
            };
        };
        let Some(evt_exp) = snap.event_exposure_usdc else {
            return AccountAdmissionDecision {
                allowed: false,
                reason_code: "EXPOSURE_UNKNOWN",
            };
        };
        let Some(cat_exp) = snap.category_exposure_usdc else {
            return AccountAdmissionDecision {
                allowed: false,
                reason_code: "EXPOSURE_UNKNOWN",
            };
        };

        let available_cash =
            cash_base + snap.cash_change_since_observation - snap.active_reserved_cash;
        if notional_usdc + max_fee > available_cash {
            return AccountAdmissionDecision {
                allowed: false,
                reason_code: "INSUFFICIENT_FREE_CASH",
            };
        }
        if mkt_exp + notional_usdc > self.limits.max_market_usdc {
            return AccountAdmissionDecision {
                allowed: false,
                reason_code: "MARKET_EXPOSURE_LIMIT",
            };
        }
        if evt_exp + notional_usdc > self.limits.max_event_usdc {
            return AccountAdmissionDecision {
                allowed: false,
                reason_code: "EVENT_EXPOSURE_LIMIT",
            };
        }
        if cat_exp + notional_usdc > self.limits.max_category_usdc {
            return AccountAdmissionDecision {
                allowed: false,
                reason_code: "CATEGORY_EXPOSURE_LIMIT",
            };
        }

        AccountAdmissionDecision {
            allowed: true,
            reason_code: "ADMITTED",
        }
    }

    #[must_use]
    pub fn admit_sell(
        &self,
        snap: &AccountAdmissionSnapshot,
        now: DateTime<Utc>,
        shares: Decimal,
        fee_funding_cash: bool,
        maximum_fee_usdc: Option<Decimal>,
    ) -> AccountAdmissionDecision {
        if !snap.coverage_complete
            || (now - snap.observed_at).num_seconds() > self.max_snapshot_age_seconds
            || now < snap.observed_at
        {
            return AccountAdmissionDecision {
                allowed: false,
                reason_code: "METADATA_UNKNOWN",
            };
        }
        let Some(owned) = snap.owned_shares else {
            return AccountAdmissionDecision {
                allowed: false,
                reason_code: "EXPOSURE_UNKNOWN",
            };
        };
        let available_shares = owned - snap.active_sell_reserved_shares;
        if shares <= Decimal::ZERO || shares > available_shares {
            return AccountAdmissionDecision {
                allowed: false,
                reason_code: "OWN_SHARES_LIMIT",
            };
        }
        if fee_funding_cash {
            let Some(max_fee) = maximum_fee_usdc else {
                return AccountAdmissionDecision {
                    allowed: false,
                    reason_code: "FEE_UNKNOWN",
                };
            };
            let Some(cash_base) = snap.cash_before_reservations else {
                return AccountAdmissionDecision {
                    allowed: false,
                    reason_code: "CASH_UNKNOWN",
                };
            };
            let available_cash =
                cash_base + snap.cash_change_since_observation - snap.active_reserved_cash;
            if max_fee > available_cash {
                return AccountAdmissionDecision {
                    allowed: false,
                    reason_code: "INSUFFICIENT_FREE_CASH",
                };
            }
        }
        AccountAdmissionDecision {
            allowed: true,
            reason_code: "ADMITTED",
        }
    }
}

/// Conservative liquidation mark policy:
/// walks live bid depth (`PaperSimulation`) minus `ceil_5dp(shares * sell_fee_ceiling) + len(bids) * 0.00001` minus `builder_fee`.
#[derive(Debug, Clone, Copy, Default)]
pub struct LiquidationMarkPolicy;

impl LiquidationMarkPolicy {
    pub fn net_liquidation_value(
        owned_shares: Decimal,
        bids: &[DepthLevel],
        fee_rate: Decimal,
        builder_fee_bps: u32,
    ) -> BotResult<Decimal> {
        if owned_shares <= Decimal::ZERO {
            return Ok(Decimal::ZERO);
        }
        if bids.is_empty() {
            return Err(BotError::Risk(
                "missing bid depth for conservative liquidation mark".into(),
            ));
        }
        let mut remaining = owned_shares;
        let mut gross_proceeds = Decimal::ZERO;
        let mut levels_used: usize = 0;

        for level in bids {
            if remaining <= Decimal::ZERO {
                break;
            }
            let take = remaining.min(level.size);
            if take > Decimal::ZERO {
                gross_proceeds += take * level.price;
                remaining -= take;
                levels_used += 1;
            }
        }
        // Unfillable tail beyond visible bid depth is conservatively marked at $0.
        if fee_rate < Decimal::ZERO || fee_rate > Decimal::ONE {
            return Err(BotError::VenueFeeCurve(
                "venue_fee_curve_rate_out_of_range".into(),
            ));
        }
        let sell_ceiling = fee_rate * Decimal::new(25, 2);
        let venue_fee = (owned_shares * sell_ceiling)
            .round_dp_with_strategy(5, RoundingStrategy::ToPositiveInfinity)
            + Decimal::from(levels_used) * Decimal::new(1, 5);
        let builder_fee = if builder_fee_bps == 0 {
            Decimal::ZERO
        } else {
            (gross_proceeds * Decimal::from(builder_fee_bps) / Decimal::from(10_000))
                .round_dp_with_strategy(6, RoundingStrategy::ToPositiveInfinity)
        };
        Ok(Decimal::ZERO.max(gross_proceeds - venue_fee - builder_fee))
    }
}

/// Account loss limits (`settled_net_liquidation.v1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountLossPolicy {
    pub daily_realized_net_loss_cap: Decimal,
    pub mark_drawdown_cap: Decimal,
    pub maximum_age_seconds: i64,
}

impl Default for AccountLossPolicy {
    fn default() -> Self {
        Self {
            daily_realized_net_loss_cap: Decimal::from(50),
            mark_drawdown_cap: Decimal::from(100),
            maximum_age_seconds: 30,
        }
    }
}

impl AccountLossPolicy {
    /// Resolve settled net-liquidation loss-authority limits from runtime configuration (`risk.*`).
    #[must_use]
    pub fn from_config(cfg: &crate::config::AppConfig) -> Self {
        let defaults = Self::default();
        let daily_cap = cfg.decimal_at(
            &["risk", "daily_realized_net_loss_cap_usdc"],
            defaults.daily_realized_net_loss_cap,
        );
        let drawdown_cap = cfg.decimal_at(
            &["risk", "mark_drawdown_cap_usdc"],
            defaults.mark_drawdown_cap,
        );
        let max_age = cfg
            .i64_at(
                &["risk", "loss_evidence_max_age_seconds"],
                defaults.maximum_age_seconds,
            )
            .max(1);
        Self {
            daily_realized_net_loss_cap: daily_cap.max(Decimal::ZERO),
            mark_drawdown_cap: drawdown_cap.max(Decimal::ZERO),
            maximum_age_seconds: max_age,
        }
    }
}

/// Persistent cash-neutral drawdown & latch state (`AccountLossState`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountLossState {
    pub epoch: u64,
    pub revision: u64,
    pub high_water_neutral_equity: Decimal,
    pub latched: bool,
    pub latch_reason: Option<String>,
}

impl Default for AccountLossState {
    fn default() -> Self {
        Self {
            epoch: 1,
            revision: 1,
            high_water_neutral_equity: Decimal::ZERO,
            latched: false,
            latch_reason: None,
        }
    }
}

/// Transaction-bound gate on new BUY orders (`NewBuyLossAuthority`).
/// Protective SELLs and reconciliation are NEVER blocked when latched.
#[derive(Debug, Clone, Copy, Default)]
pub struct NewBuyLossAuthority;

impl NewBuyLossAuthority {
    /// Evaluate current account equity, net deposits/withdrawals (`contributions`), and realized daily net loss.
    /// Latches `latched = true` across UTC midnight and restarts if breached.
    #[must_use]
    pub fn evaluate_and_transition(
        policy: &AccountLossPolicy,
        current: &AccountLossState,
        settled_equity_usdc: Decimal,
        net_contributions_usdc: Decimal,
        daily_realized_net_loss_usdc: Decimal,
        evidence_age_seconds: i64,
    ) -> (bool, AccountLossState) {
        if current.latched {
            return (false, current.clone());
        }
        if evidence_age_seconds < 0 || evidence_age_seconds > policy.maximum_age_seconds {
            return (false, current.clone());
        }

        // Cash-neutral equity prevents deposits from masking losses or withdrawals from faking drawdowns!
        let neutral = settled_equity_usdc - net_contributions_usdc;
        let peak = current.high_water_neutral_equity.max(neutral);
        let drawdown = peak - neutral;

        let mut next = AccountLossState {
            epoch: current.epoch,
            revision: current.revision + 1,
            high_water_neutral_equity: peak,
            latched: false,
            latch_reason: None,
        };

        if policy.daily_realized_net_loss_cap > Decimal::ZERO
            && daily_realized_net_loss_usdc >= policy.daily_realized_net_loss_cap
        {
            next.latched = true;
            next.latch_reason = Some("daily_realized_net_loss_breached".into());
            return (false, next);
        }
        if policy.mark_drawdown_cap > Decimal::ZERO && drawdown >= policy.mark_drawdown_cap {
            next.latched = true;
            next.latch_reason = Some("mark_drawdown_breached".into());
            return (false, next);
        }

        (true, next)
    }

    /// Clear a tripped loss stop. Refused while the realized loss of today is still over its cap,
    /// or while the drawdown is and `rebase` does not accept the current equity as the new peak.
    ///
    /// # Errors
    /// Returns why the stop has to stay.
    pub fn reset_loss_stop(
        policy: &AccountLossPolicy,
        current: &AccountLossState,
        expected_revision: u64,
        rebase: bool,
        settled_equity_usdc: Decimal,
        net_contributions_usdc: Decimal,
        daily_realized_net_loss_usdc: Decimal,
    ) -> BotResult<AccountLossState> {
        if current.revision != expected_revision {
            return Err(BotError::Conflict(
                "account loss state revision mismatch".into(),
            ));
        }
        if policy.daily_realized_net_loss_cap > Decimal::ZERO
            && daily_realized_net_loss_usdc >= policy.daily_realized_net_loss_cap
        {
            return Err(BotError::Risk(
                "cannot reset loss latch while daily realized loss still breaches cap".into(),
            ));
        }
        let neutral = settled_equity_usdc - net_contributions_usdc;
        let high_water = if rebase {
            neutral
        } else {
            current.high_water_neutral_equity.max(neutral)
        };
        if !rebase
            && policy.mark_drawdown_cap > Decimal::ZERO
            && (high_water - neutral) >= policy.mark_drawdown_cap
        {
            return Err(BotError::Risk(
                "cannot reset drawdown latch without rebase while drawdown still breaches cap"
                    .into(),
            ));
        }
        Ok(AccountLossState {
            epoch: current.epoch + 1,
            revision: current.revision + 1,
            high_water_neutral_equity: high_water,
            latched: false,
            latch_reason: None,
        })
    }
}

/// Active SELL reservation claim on a `DurableRiskLot`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveLotSellClaim {
    pub reservation_id: String,
    pub order_id: Option<String>,
    pub shares: Decimal,
    /// `true` ONLY for partial protective layer claims (`sl:*`, `tp:*`); `false` for leader `COPY_SELL` and `CLOSE_ALL`.
    pub partial_layer: bool,
}

/// Outcome of `FullRiskExitArbitrator::arbitrate`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtectiveArbitrationOutcome {
    pub cancel_partial_reservation_id: Option<String>,
    pub free_allocation_id: Option<String>,
    pub free_shares_to_exit: Decimal,
    pub reason: String,
}

/// Arbitrates full-risk exits (`SL`, `TP`, `trailing_stop`) against active partial-layer, leader `COPY_SELL`, and `CLOSE_ALL` claims.
#[derive(Debug, Default)]
pub struct FullRiskExitArbitrator {
    round_robin_cursor: Mutex<usize>,
}

impl FullRiskExitArbitrator {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn arbitrate(
        &self,
        lot: &FillRiskLot,
        policy: &ProtectiveRiskPolicy,
        fresh_best_bid: Decimal,
        active_claims: &[ActiveLotSellClaim],
    ) -> BotResult<ProtectiveArbitrationOutcome> {
        let decision = ProtectiveExitEngine.evaluate(lot, policy, fresh_best_bid)?;
        if !decision.should_exit || !decision.terminal || decision.level_id.is_some() {
            return Ok(ProtectiveArbitrationOutcome {
                cancel_partial_reservation_id: None,
                free_allocation_id: None,
                free_shares_to_exit: Decimal::ZERO,
                reason: decision.reason,
            });
        }

        // 1. Select at most ONE `partial_layer == true` claim round-robin for venue cancellation;
        // NEVER cancel leader `COPY_SELL` or `CLOSE_ALL` (`partial_layer == false`).
        let partials: Vec<&ActiveLotSellClaim> =
            active_claims.iter().filter(|c| c.partial_layer).collect();
        let cancel_partial_reservation_id = if partials.is_empty() {
            None
        } else {
            let mut guard = self
                .round_robin_cursor
                .lock()
                .map_err(|_| BotError::Internal("arbitrator cursor poisoned".into()))?;
            let idx = *guard % partials.len();
            *guard = guard.wrapping_add(1);
            Some(partials[idx].reservation_id.clone())
        };

        // 2. Compute `free_shares = lot.remaining_shares - sum(all active claims)`.
        let claimed_total: Decimal = active_claims.iter().map(|c| c.shares).sum();
        let free_shares = Decimal::ZERO.max(lot.remaining_shares - claimed_total);
        let free_allocation_id = if free_shares > Decimal::ZERO {
            let mut hasher = Sha256::new();
            hasher.update(
                format!(
                    "{}|{}|{}|{}",
                    lot.lot_id, decision.reason, lot.remaining_shares, free_shares
                )
                .as_bytes(),
            );
            Some(format!(
                "protective-free:{}",
                hex::encode(hasher.finalize())
            ))
        } else {
            None
        };

        Ok(ProtectiveArbitrationOutcome {
            cancel_partial_reservation_id,
            free_allocation_id,
            free_shares_to_exit: free_shares,
            reason: decision.reason,
        })
    }
}

/// Spread check modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BookSpreadMode {
    AbsoluteBps,
    RelativeBps,
    Ticks,
}

/// Execution & risk-mark book sanity checks.
#[derive(Debug, Clone, Copy)]
pub struct BookSpreadGate {
    pub mode: BookSpreadMode,
    pub max_spread_bps: Decimal,
    pub max_spread_ticks: u32,
}

impl Default for BookSpreadGate {
    fn default() -> Self {
        Self {
            mode: BookSpreadMode::AbsoluteBps,
            max_spread_bps: Decimal::from(500),
            max_spread_ticks: 5,
        }
    }
}

impl BookSpreadGate {
    pub fn check_execution_book(
        &self,
        best_bid: Option<Decimal>,
        best_ask: Option<Decimal>,
        tick_size: Decimal,
    ) -> Result<(), &'static str> {
        let (Some(bid), Some(ask)) = (best_bid, best_ask) else {
            return Err("book_no_liquidity");
        };
        if bid <= Decimal::new(1, 2) && ask >= Decimal::new(99, 2) {
            return Err("book_no_liquidity");
        }
        if bid <= Decimal::ZERO || ask <= Decimal::ZERO || bid > ask {
            return Err("book_no_liquidity");
        }
        let spread = ask - bid;
        match self.mode {
            BookSpreadMode::AbsoluteBps => {
                if spread * Decimal::from(10_000) > self.max_spread_bps {
                    return Err("book_spread_wide");
                }
            }
            BookSpreadMode::RelativeBps => {
                let mid = (bid + ask) / Decimal::from(2);
                if mid <= Decimal::ZERO
                    || (spread / mid) * Decimal::from(10_000) > self.max_spread_bps
                {
                    return Err("book_spread_wide");
                }
            }
            BookSpreadMode::Ticks => {
                if tick_size > Decimal::ZERO
                    && spread > tick_size * Decimal::from(self.max_spread_ticks)
                {
                    return Err("book_spread_wide");
                }
            }
        }
        Ok(())
    }

    /// Risk-monitor mark sanity (`_risk_mark_passes_sanity`): prevents corrupt books from triggering false stop-losses.
    pub fn check_risk_mark_sanity(
        best_bid: Decimal,
        best_ask: Decimal,
        max_spread_bps: Decimal,
        max_abs_distance: Decimal,
    ) -> Result<(), &'static str> {
        if best_bid > best_ask {
            return Err("crossed_book");
        }
        let spread = best_ask - best_bid;
        if max_abs_distance > Decimal::ZERO && spread > max_abs_distance {
            return Err("wide_abs_distance");
        }
        let mid = (best_bid + best_ask) / Decimal::from(2);
        if mid <= Decimal::ZERO || (spread / mid) * Decimal::from(10_000) > max_spread_bps {
            return Err("wide_spread");
        }
        Ok(())
    }
}

/// Three-state circuit breaker (`Closed -> Open -> HalfOpen`; `.state()` is pure, transitions occur in `allow_request()`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
}

#[derive(Debug)]
pub struct CircuitBreaker {
    failure_threshold: u32,
    cooldown_ms: u64,
    half_open_max_probes: u32,
    inner: Mutex<CircuitInner>,
}

#[derive(Debug)]
struct CircuitInner {
    state: CircuitState,
    failures: u32,
    opened_at_ms: u64,
    half_open_probes: u32,
    half_open_successes: u32,
}

impl CircuitBreaker {
    #[must_use]
    pub fn new(failure_threshold: u32, cooldown_ms: u64, half_open_max_probes: u32) -> Self {
        Self {
            failure_threshold: failure_threshold.max(1),
            cooldown_ms,
            half_open_max_probes: half_open_max_probes.max(1),
            inner: Mutex::new(CircuitInner {
                state: CircuitState::Closed,
                failures: 0,
                opened_at_ms: 0,
                half_open_probes: 0,
                half_open_successes: 0,
            }),
        }
    }

    #[must_use]
    pub fn state(&self) -> CircuitState {
        self.inner
            .lock()
            .map(|g| g.state)
            .unwrap_or(CircuitState::Open)
    }

    #[must_use]
    pub fn allow_request(&self, now_ms: u64) -> bool {
        let Ok(mut g) = self.inner.lock() else {
            return false;
        };
        match g.state {
            CircuitState::Closed => true,
            CircuitState::Open => {
                if now_ms.saturating_sub(g.opened_at_ms) >= self.cooldown_ms {
                    g.state = CircuitState::HalfOpen;
                    g.half_open_probes = 1;
                    g.half_open_successes = 0;
                    true
                } else {
                    false
                }
            }
            CircuitState::HalfOpen => {
                if g.half_open_probes < self.half_open_max_probes {
                    g.half_open_probes += 1;
                    true
                } else {
                    false
                }
            }
        }
    }

    pub fn record_success(&self) {
        if let Ok(mut g) = self.inner.lock() {
            match g.state {
                CircuitState::Closed => g.failures = 0,
                CircuitState::HalfOpen => {
                    g.half_open_successes += 1;
                    if g.half_open_successes >= self.half_open_max_probes {
                        g.state = CircuitState::Closed;
                        g.failures = 0;
                        g.half_open_probes = 0;
                        g.half_open_successes = 0;
                    }
                }
                CircuitState::Open => {}
            }
        }
    }

    pub fn record_failure(&self, now_ms: u64) {
        if let Ok(mut g) = self.inner.lock() {
            g.failures += 1;
            if g.state == CircuitState::HalfOpen || g.failures >= self.failure_threshold {
                g.state = CircuitState::Open;
                g.opened_at_ms = now_ms;
                g.half_open_probes = 0;
                g.half_open_successes = 0;
            }
        }
    }
}

/// Submission purpose evaluated by `TradingPermissionService`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmissionPurpose {
    Standard,
    ProtectiveExit,
}

/// Monotone trading control state (`TradingPermissionService`):
/// standard pause blocks `Standard` while allowing `ProtectiveExit`;
/// `reason == "runtime.full_stop"` blocks ALL venue dispatches including protective exits!
#[derive(Debug)]
/// Monotone generation-guarded trading permission service with independent platform
/// and per-account control scopes (live control latching).
pub struct TradingPermissionService {
    inner: Mutex<DualScopeControlState>,
    dormant_tokens_until_ms: DashMap<String, u64>,
}

#[derive(Debug, Clone)]
struct DualScopeControlState {
    platform: TradingControlSnapshot,
    account: TradingControlSnapshot,
}

#[derive(Debug, Clone)]
pub struct TradingControlSnapshot {
    pub paused: bool,
    pub reason: String,
    pub generation: u64,
}

impl Default for TradingPermissionService {
    fn default() -> Self {
        Self {
            inner: Mutex::new(DualScopeControlState {
                platform: TradingControlSnapshot {
                    paused: false,
                    reason: String::new(),
                    generation: 0,
                },
                account: TradingControlSnapshot {
                    paused: false,
                    reason: String::new(),
                    generation: 0,
                },
            }),
            dormant_tokens_until_ms: DashMap::new(),
        }
    }
}

impl TradingPermissionService {
    /// Apply a platform-scoped control state update using its independent monotone generation.
    pub fn apply_state(
        &self,
        paused: bool,
        reason: impl Into<String>,
        generation: u64,
    ) -> BotResult<bool> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| BotError::Internal("TradingPermissionService poisoned".into()))?;
        if generation >= guard.platform.generation {
            guard.platform.paused = paused;
            guard.platform.reason = reason.into();
            guard.platform.generation = generation;
            return Ok(true);
        }
        Ok(false)
    }

    /// Apply an account-scoped control state update using its independent monotone generation.
    pub fn apply_account_state(
        &self,
        paused: bool,
        reason: impl Into<String>,
        generation: u64,
    ) -> BotResult<bool> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| BotError::Internal("TradingPermissionService poisoned".into()))?;
        if generation >= guard.account.generation {
            guard.account.paused = paused;
            guard.account.reason = reason.into();
            guard.account.generation = generation;
            return Ok(true);
        }
        Ok(false)
    }

    #[must_use]
    pub fn platform_generation(&self) -> u64 {
        self.inner
            .lock()
            .map(|g| g.platform.generation)
            .unwrap_or(0)
    }

    #[must_use]
    pub fn account_generation(&self) -> u64 {
        self.inner.lock().map(|g| g.account.generation).unwrap_or(0)
    }

    #[must_use]
    pub fn snapshot(&self) -> TradingControlSnapshot {
        self.inner
            .lock()
            .map(|g| {
                let plat_full = g.platform.paused && g.platform.reason == "runtime.full_stop";
                let acct_full = g.account.paused && g.account.reason == "runtime.full_stop";
                let paused = g.platform.paused || g.account.paused;
                let reason = if plat_full || acct_full {
                    "runtime.full_stop".to_owned()
                } else if g.platform.paused {
                    g.platform.reason.clone()
                } else if g.account.paused {
                    g.account.reason.clone()
                } else {
                    String::new()
                };
                TradingControlSnapshot {
                    paused,
                    reason,
                    generation: g.platform.generation.max(g.account.generation),
                }
            })
            .unwrap_or_else(|_| TradingControlSnapshot {
                paused: true,
                reason: "lock_poisoned".into(),
                generation: 0,
            })
    }

    #[must_use]
    pub fn allows_dispatch(&self, purpose: SubmissionPurpose) -> bool {
        let Ok(guard) = self.inner.lock() else {
            return false;
        };
        let plat_full = guard.platform.paused && guard.platform.reason == "runtime.full_stop";
        let acct_full = guard.account.paused && guard.account.reason == "runtime.full_stop";
        if plat_full || acct_full {
            return false;
        }
        if !guard.platform.paused && !guard.account.paused {
            return true;
        }
        purpose == SubmissionPurpose::ProtectiveExit
    }

    pub fn park_token_dormant(&self, token_id: &str, now_ms: u64, duration_ms: u64) {
        self.dormant_tokens_until_ms
            .insert(token_id.to_owned(), now_ms.saturating_add(duration_ms));
    }

    #[must_use]
    pub fn is_token_dormant(&self, token_id: &str, now_ms: u64) -> bool {
        self.dormant_tokens_until_ms
            .get(token_id)
            .is_some_and(|until| now_ms < *until)
    }
}

#[cfg(test)]
mod dual_scope_permission_tests {
    use super::*;

    #[test]
    fn platform_and_account_generations_do_not_collide() {
        let perms = TradingPermissionService::default();
        assert!(perms.allows_dispatch(SubmissionPurpose::Standard));

        // Account advances to high revision 50 and resumes.
        assert!(
            perms
                .apply_account_state(true, "account_pause", 49)
                .unwrap()
        );
        assert!(perms.apply_account_state(false, "", 50).unwrap());
        assert_eq!(perms.account_generation(), 50);
        assert!(perms.allows_dispatch(SubmissionPurpose::Standard));

        // Platform pause at much lower generation 2 MUST still latch and block trading!
        assert!(perms.apply_state(true, "runtime.full_stop", 2).unwrap());
        assert_eq!(perms.platform_generation(), 2);
        assert!(!perms.allows_dispatch(SubmissionPurpose::Standard));
        assert!(!perms.allows_dispatch(SubmissionPurpose::ProtectiveExit));

        // Platform resumes at gen 3 while account latches its own pause at gen 51.
        assert!(perms.apply_state(false, "", 3).unwrap());
        assert!(perms.allows_dispatch(SubmissionPurpose::Standard));
        assert!(
            perms
                .apply_account_state(true, "account_pause", 51)
                .unwrap()
        );
        assert!(!perms.allows_dispatch(SubmissionPurpose::Standard));
        assert!(perms.allows_dispatch(SubmissionPurpose::ProtectiveExit));

        // Stale platform gen 1 is rejected without disturbing current state.
        assert!(!perms.apply_state(true, "stale", 1).unwrap());
        assert_eq!(perms.platform_generation(), 3);
    }

    #[test]
    fn risk_policies_from_config_enforce_configured_limits() {
        let cfg = crate::config::AppConfig::from_json(serde_json::json!({
            "risk": {
                "enable_balance_tiered_policy": true,
                "max_open_positions": 25,
                "balance_policy_max_open_positions": 6,
                "balance_policy_reserve_pct": "0.40",
                "balance_policy_reserve_floor": "35",
                "balance_policy_hard_cap_pct": "0.05",
                "balance_policy_hard_cap_ceiling": "17.5",
                "balance_policy_allow_pyramiding": true,
                "max_market_exposure_usdc": "35",
                "max_event_exposure_usdc": "70",
                "max_category_exposure_usdc": "210",
                "max_leader_exposure_usdc": "140",
                "max_daily_drawdown_pct": "10",
                "daily_realized_net_loss_cap_usdc": "25",
                "mark_drawdown_cap_usdc": "45",
                "loss_evidence_max_age_seconds": 45,
                "max_snapshot_age_seconds": 120
            }
        }));

        let cap = AccountCapPolicy::from_config(&cfg);
        assert_eq!(cap.max_open_positions, 6);
        assert_eq!(cap.reserve_pct, Decimal::new(40, 2));
        assert_eq!(cap.reserve_floor, Decimal::from(35));
        assert_eq!(cap.hard_cap_pct, Decimal::new(5, 2));
        assert_eq!(cap.hard_cap_ceiling, Decimal::new(175, 1));
        assert!(cap.allow_pyramiding);

        let adm = AccountRiskAdmission::from_config(&cfg);
        assert_eq!(adm.limits.max_market_usdc, Decimal::from(35));
        assert_eq!(adm.limits.max_event_usdc, Decimal::from(70));
        assert_eq!(adm.limits.max_category_usdc, Decimal::from(210));
        assert_eq!(adm.limits.max_leader_usdc, Decimal::from(140));
        assert_eq!(adm.limits.max_drawdown_percent, Decimal::from(10));
        assert_eq!(adm.max_snapshot_age_seconds, 120);

        let loss = AccountLossPolicy::from_config(&cfg);
        assert_eq!(loss.daily_realized_net_loss_cap, Decimal::from(25));
        assert_eq!(loss.mark_drawdown_cap, Decimal::from(45));
        assert_eq!(loss.maximum_age_seconds, 45);

        // Configured $35 market ceiling blocks a BUY pushing market exposure to $40
        // (whereas AccountRiskAdmission::default() allows $300).
        let now = Utc::now();
        let snap = AccountAdmissionSnapshot {
            observed_at: now,
            coverage_complete: true,
            cash_before_reservations: Some(Decimal::from(500)),
            cash_change_since_observation: Decimal::ZERO,
            active_reserved_cash: Decimal::ZERO,
            market_exposure_usdc: Some(Decimal::from(30)),
            event_exposure_usdc: Some(Decimal::from(30)),
            category_exposure_usdc: Some(Decimal::from(30)),
            owned_shares: Some(Decimal::ZERO),
            active_sell_reserved_shares: Decimal::ZERO,
            loss_authority_allows_buy: Some(true),
        };
        let dec = adm.admit_buy(&snap, now, Decimal::from(10), Some(Decimal::ZERO));
        assert!(!dec.allowed);
        assert_eq!(dec.reason_code, "MARKET_EXPOSURE_LIMIT");

        // When tiered policy is disabled, max_open_positions takes precedence over balance_policy_max_open_positions.
        let untiered_cfg = crate::config::AppConfig::from_json(serde_json::json!({
            "risk": {
                "enable_balance_tiered_policy": false,
                "max_open_positions": 25,
                "balance_policy_max_open_positions": 12
            }
        }));
        assert_eq!(
            AccountCapPolicy::from_config(&untiered_cfg).max_open_positions,
            25
        );
    }
}
