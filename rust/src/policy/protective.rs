//! Protective exit evaluation (`ProtectiveExitEngine`) and durable lot accounting (`RiskLotExitReducer`).

use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::error::{BotError, BotResult};

/// Audit version label for durable single-lot exit arbitration.
pub const EXIT_ARBITRATION_VERSION: &str = "full_risk_reconciliation/2";

/// Documented protective exit rule priority, highest first.
pub const PROTECTIVE_ARBITRATION_ORDER: [&str; 5] = [
    "layered_stop_loss",
    "stop_loss",
    "trailing_stop",
    "layered_take_profit",
    "take_profit",
];

const LAYERED_STOP_PRIORITY: u8 = 10;
const STOP_LOSS_PRIORITY: u8 = 20;
const TRAILING_PRIORITY: u8 = 30;
const LAYERED_TAKE_PRIORITY: u8 = 40;
const TAKE_PROFIT_PRIORITY: u8 = 50;

/// Unit of one layered exit trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LayerTriggerKind {
    Percent,
    Price,
}

impl LayerTriggerKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Percent => "percent",
            Self::Price => "price",
        }
    }
}

impl FromStr for LayerTriggerKind {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "percent" => Ok(Self::Percent),
            "price" => Ok(Self::Price),
            other => Err(BotError::Policy(format!(
                "unsupported LayerTriggerKind: {other}"
            ))),
        }
    }
}

/// Protective exit reason (`market_reentry_locks` trigger classification).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProtectiveExitReason {
    LayeredStopLoss,
    StopLoss,
    TrailingStop,
    LayeredTakeProfit,
    TakeProfit,
}

impl ProtectiveExitReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LayeredStopLoss => "layered_stop_loss",
            Self::StopLoss => "stop_loss",
            Self::TrailingStop => "trailing_stop",
            Self::LayeredTakeProfit => "layered_take_profit",
            Self::TakeProfit => "take_profit",
        }
    }
}

/// One layered trigger and fraction of remaining shares to exit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LayeredLevel {
    pub trigger_percent: Option<Decimal>,
    pub exit_fraction: Decimal,
    pub trigger_price: Option<Decimal>,
}

impl LayeredLevel {
    pub fn validate(&self) -> BotResult<()> {
        match (self.trigger_percent, self.trigger_price) {
            (Some(pct), None) => {
                if pct <= Decimal::ZERO {
                    return Err(BotError::Policy("trigger_percent must be positive".into()));
                }
            }
            (None, Some(px)) => {
                if px <= Decimal::ZERO || px >= Decimal::ONE {
                    return Err(BotError::Policy("trigger_price must be in (0, 1)".into()));
                }
            }
            _ => {
                return Err(BotError::Policy(
                    "layer requires exactly one trigger kind".into(),
                ));
            }
        }
        if self.exit_fraction <= Decimal::ZERO || self.exit_fraction > Decimal::ONE {
            return Err(BotError::Policy("exit_fraction must be in (0, 1]".into()));
        }
        Ok(())
    }

    #[must_use]
    pub const fn trigger_kind(&self) -> LayerTriggerKind {
        if self.trigger_percent.is_some() {
            LayerTriggerKind::Percent
        } else {
            LayerTriggerKind::Price
        }
    }
}

/// Per-fill immutable protective settings (`protective_risk` section).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtectiveRiskPolicy {
    pub enabled: bool,
    pub stop_loss_percent: Option<Decimal>,
    pub stop_loss_price: Option<Decimal>,
    pub take_profit_percent: Option<Decimal>,
    pub take_profit_price: Option<Decimal>,
    pub trailing_stop_percent: Option<Decimal>,
    pub layered_stop_loss: Vec<LayeredLevel>,
    pub layered_take_profit: Vec<LayeredLevel>,
    pub trailing_activation_gain_percent: Option<Decimal>,
    pub policy_schema_version: i64,
}

impl Default for ProtectiveRiskPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            stop_loss_percent: None,
            stop_loss_price: None,
            take_profit_percent: None,
            take_profit_price: None,
            trailing_stop_percent: None,
            layered_stop_loss: Vec::new(),
            layered_take_profit: Vec::new(),
            trailing_activation_gain_percent: None,
            policy_schema_version: 2,
        }
    }
}

impl ProtectiveRiskPolicy {
    #[must_use]
    pub fn requires_monitoring(&self) -> bool {
        self.enabled
            && (!self.layered_stop_loss.is_empty()
                || !self.layered_take_profit.is_empty()
                || self.stop_loss_percent.is_some()
                || self.stop_loss_price.is_some()
                || self.take_profit_percent.is_some()
                || self.take_profit_price.is_some()
                || self.trailing_stop_percent.is_some())
    }

    /// Whether `level_id` (`sl:0`, `tp:1`) names a layer of this policy.
    #[must_use]
    pub fn has_layer(&self, level_id: &str) -> bool {
        RiskLotExitReducer::lookup_policy_level(self, level_id).is_some()
    }

    pub fn validate(&self) -> BotResult<()> {
        if self.policy_schema_version != 1 && self.policy_schema_version != 2 {
            return Err(BotError::Policy(
                "policy_schema_version must be 1 or 2".into(),
            ));
        }
        let hundred = Decimal::from(100);
        for (name, val) in [
            ("stop_loss_percent", self.stop_loss_percent),
            ("trailing_stop_percent", self.trailing_stop_percent),
        ] {
            if let Some(v) = val
                && (v <= Decimal::ZERO || v >= hundred)
            {
                return Err(BotError::Policy(format!("{name} must be in (0, 100)")));
            }
        }
        for (name, val) in [
            ("stop_loss_price", self.stop_loss_price),
            ("take_profit_price", self.take_profit_price),
        ] {
            if let Some(v) = val
                && (v <= Decimal::ZERO || v >= Decimal::ONE)
            {
                return Err(BotError::Policy(format!("{name} must be in (0, 1)")));
            }
        }
        if let Some(tp) = self.take_profit_percent
            && tp <= Decimal::ZERO
        {
            return Err(BotError::Policy(
                "take_profit_percent must be positive".into(),
            ));
        }
        if let Some(act) = self.trailing_activation_gain_percent {
            if act < Decimal::ZERO {
                return Err(BotError::Policy(
                    "trailing_activation_gain_percent must be >= 0".into(),
                ));
            }
            if self.trailing_stop_percent.is_none() {
                return Err(BotError::Policy(
                    "trailing_activation_gain_percent requires trailing_stop_percent".into(),
                ));
            }
        }
        if let (Some(sl_px), Some(tp_px)) = (self.stop_loss_price, self.take_profit_price)
            && sl_px >= tp_px
        {
            return Err(BotError::Policy(
                "stop_loss_price must be below take_profit_price".into(),
            ));
        }
        if self.policy_schema_version == 1 {
            let has_price_layer = self
                .layered_stop_loss
                .iter()
                .chain(self.layered_take_profit.iter())
                .any(|l| l.trigger_kind() == LayerTriggerKind::Price);
            if self.trailing_activation_gain_percent.is_some() || has_price_layer {
                return Err(BotError::Policy(
                    "legacy policy_schema_version=1 cannot carry layered price or trailing activation fields".into(),
                ));
            }
        }
        Self::validate_layers(
            "layered_stop_loss",
            &self.layered_stop_loss,
            true,
            self.policy_schema_version >= 2,
        )?;
        Self::validate_layers(
            "layered_take_profit",
            &self.layered_take_profit,
            false,
            self.policy_schema_version >= 2,
        )?;
        Ok(())
    }

    fn validate_layers(
        name: &str,
        levels: &[LayeredLevel],
        stop: bool,
        enforce_total: bool,
    ) -> BotResult<()> {
        if levels.is_empty() {
            return Ok(());
        }
        for level in levels {
            level.validate()?;
        }
        let kind = levels[0].trigger_kind();
        if levels.iter().any(|l| l.trigger_kind() != kind) {
            return Err(BotError::Policy(format!(
                "{name} must use a single trigger kind"
            )));
        }
        let descending = stop && kind == LayerTriggerKind::Price;
        let mut prev: Option<Decimal> = None;
        let mut total = Decimal::ZERO;
        for level in levels {
            let trig = match kind {
                LayerTriggerKind::Percent => level.trigger_percent.unwrap_or(Decimal::ZERO),
                LayerTriggerKind::Price => level.trigger_price.unwrap_or(Decimal::ZERO),
            };
            if stop && kind == LayerTriggerKind::Percent && trig >= Decimal::from(100) {
                return Err(BotError::Policy(
                    "layered_stop_loss trigger_percent must be in (0, 100)".into(),
                ));
            }
            if let Some(p) = prev {
                let ok = if descending { trig < p } else { trig > p };
                if !ok {
                    return Err(BotError::Policy(format!(
                        "{name} triggers are out of strict monotonic order"
                    )));
                }
            }
            prev = Some(trig);
            total += level.exit_fraction;
        }
        if enforce_total && total > Decimal::ONE {
            return Err(BotError::Policy(format!(
                "{name} exit fractions must be at most 100% in total"
            )));
        }
        Ok(())
    }
}

/// Funded or retired outstanding layer completion threshold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingLayerExit {
    pub level_id: String,
    pub remaining_shares: Decimal,
}

/// Follower fill lot with its entry and protective state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillRiskLot {
    pub lot_id: String,
    pub task_id: String,
    pub market_id: String,
    pub outcome_id: String,
    pub entry_price: Decimal,
    pub original_shares: Decimal,
    pub remaining_shares: Decimal,
    pub opened_at: DateTime<Utc>,
    pub peak_price: Decimal,
    pub triggered_levels: Vec<String>,
    pub pending_exits: Vec<PendingLayerExit>,
    pub retired_exits: Vec<PendingLayerExit>,
}

/// Persistent status of a `DurableRiskLot`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RiskLotStatus {
    Open,
    Closed,
}

/// Restart-safe lot aggregate created from one authoritative BUY fill.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableRiskLot {
    pub follower_account: String,
    pub leader_wallet: String,
    pub entry_fill_id: String,
    pub lot: FillRiskLot,
    pub policy: ProtectiveRiskPolicy,
    pub status: RiskLotStatus,
    pub version: i64,
}

/// Pure protective evaluation decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtectiveExitDecision {
    pub should_exit: bool,
    pub reason: String,
    pub shares_to_exit: Decimal,
    pub terminal: bool,
    pub level_id: Option<String>,
    pub warnings: Vec<String>,
    pub priority: u8,
}

/// Evaluates explicit protective rules in strict priority order:
/// `layered_stop_loss (10) -> stop_loss (20) -> trailing_stop (30) -> layered_take_profit (40) -> take_profit (50)`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ProtectiveExitEngine;

impl ProtectiveExitEngine {
    pub fn evaluate(
        &self,
        lot: &FillRiskLot,
        policy: &ProtectiveRiskPolicy,
        current_price: Decimal,
    ) -> BotResult<ProtectiveExitDecision> {
        if current_price <= Decimal::ZERO || current_price > Decimal::ONE {
            return Err(BotError::Policy(
                "current_price must be an executable quote in (0, 1]".into(),
            ));
        }
        if !policy.enabled || lot.remaining_shares <= Decimal::ZERO {
            return Ok(ProtectiveExitDecision {
                should_exit: false,
                reason: "protective_exit_disabled".into(),
                shares_to_exit: Decimal::ZERO,
                terminal: false,
                level_id: None,
                warnings: Vec::new(),
                priority: 0,
            });
        }

        let hundred = Decimal::from(100);
        let mut warnings = Vec::new();

        if let Some(d) = Self::layered_stop(lot, policy, current_price) {
            return Ok(d);
        }
        if let Some(sl_px) = policy.stop_loss_price
            && current_price <= sl_px
        {
            return Ok(Self::full(lot, "stop_loss", STOP_LOSS_PRIORITY));
        }
        if let Some(sl_pct) = policy.stop_loss_percent {
            let threshold = lot.entry_price * (hundred - sl_pct) / hundred;
            if current_price <= threshold {
                return Ok(Self::full(lot, "stop_loss", STOP_LOSS_PRIORITY));
            }
        }
        if let Some(d) = Self::trailing(lot, policy, current_price, &mut warnings) {
            return Ok(d);
        }
        if let Some(d) = Self::layered_take(lot, policy, current_price, &mut warnings) {
            return Ok(d);
        }
        if let Some(tp_px) = policy.take_profit_price
            && current_price >= tp_px
        {
            return Ok(Self::full(lot, "take_profit", TAKE_PROFIT_PRIORITY));
        }
        if let Some(tp_pct) = policy.take_profit_percent {
            let threshold = lot.entry_price * (hundred + tp_pct) / hundred;
            if threshold > Decimal::ONE {
                warnings.push("take_profit_unreachable".into());
            } else if current_price >= threshold {
                return Ok(Self::full(lot, "take_profit", TAKE_PROFIT_PRIORITY));
            }
        }

        Ok(ProtectiveExitDecision {
            should_exit: false,
            reason: "no_protective_trigger".into(),
            shares_to_exit: Decimal::ZERO,
            terminal: false,
            level_id: None,
            warnings,
            priority: 0,
        })
    }

    fn trailing(
        lot: &FillRiskLot,
        policy: &ProtectiveRiskPolicy,
        price: Decimal,
        warnings: &mut Vec<String>,
    ) -> Option<ProtectiveExitDecision> {
        let trailing_pct = policy.trailing_stop_percent?;
        let hundred = Decimal::from(100);
        if let Some(act_pct) = policy.trailing_activation_gain_percent {
            let activation_px = lot.entry_price * (hundred + act_pct) / hundred;
            if activation_px > Decimal::ONE {
                warnings.push("trailing_activation_unreachable".into());
                return None;
            }
            if lot.peak_price < activation_px {
                return None;
            }
        }
        let threshold = lot.peak_price * (hundred - trailing_pct) / hundred;
        if price <= threshold {
            return Some(Self::full(lot, "trailing_stop", TRAILING_PRIORITY));
        }
        None
    }

    fn layered_stop(
        lot: &FillRiskLot,
        policy: &ProtectiveRiskPolicy,
        price: Decimal,
    ) -> Option<ProtectiveExitDecision> {
        if let Some(p) = Self::pending(lot, "sl:", "layered_stop_loss", LAYERED_STOP_PRIORITY) {
            return Some(p);
        }
        for (index, level) in policy.layered_stop_loss.iter().enumerate() {
            let level_id = format!("sl:{index}");
            if Self::is_completed_or_retired(lot, &level_id) {
                continue;
            }
            let threshold = Self::layer_threshold(lot, level, true);
            if price <= threshold {
                return Some(Self::fraction(
                    lot,
                    "layered_stop_loss",
                    level,
                    level_id,
                    LAYERED_STOP_PRIORITY,
                ));
            }
        }
        None
    }

    fn layered_take(
        lot: &FillRiskLot,
        policy: &ProtectiveRiskPolicy,
        price: Decimal,
        warnings: &mut Vec<String>,
    ) -> Option<ProtectiveExitDecision> {
        if let Some(p) = Self::pending(lot, "tp:", "layered_take_profit", LAYERED_TAKE_PRIORITY) {
            return Some(p);
        }
        for (index, level) in policy.layered_take_profit.iter().enumerate() {
            let level_id = format!("tp:{index}");
            if Self::is_completed_or_retired(lot, &level_id) {
                continue;
            }
            let threshold = Self::layer_threshold(lot, level, false);
            if threshold > Decimal::ONE {
                let warn = format!("layered_take_profit_unreachable:{level_id}");
                if !warnings.contains(&warn) {
                    warnings.push(warn);
                }
                continue;
            }
            if price >= threshold {
                return Some(Self::fraction(
                    lot,
                    "layered_take_profit",
                    level,
                    level_id,
                    LAYERED_TAKE_PRIORITY,
                ));
            }
        }
        None
    }

    fn is_completed_or_retired(lot: &FillRiskLot, level_id: &str) -> bool {
        lot.triggered_levels.iter().any(|l| l == level_id)
            || lot.retired_exits.iter().any(|r| r.level_id == level_id)
    }

    fn layer_threshold(lot: &FillRiskLot, level: &LayeredLevel, stop: bool) -> Decimal {
        if let Some(px) = level.trigger_price {
            return px;
        }
        let pct = level.trigger_percent.unwrap_or(Decimal::ZERO);
        let hundred = Decimal::from(100);
        if stop {
            lot.entry_price * (hundred - pct) / hundred
        } else {
            lot.entry_price * (hundred + pct) / hundred
        }
    }

    fn pending(
        lot: &FillRiskLot,
        prefix: &str,
        reason: &str,
        priority: u8,
    ) -> Option<ProtectiveExitDecision> {
        for item in &lot.pending_exits {
            if item.level_id.starts_with(prefix) {
                let shares = item.remaining_shares.min(lot.remaining_shares);
                return Some(ProtectiveExitDecision {
                    should_exit: true,
                    reason: reason.to_owned(),
                    shares_to_exit: shares,
                    terminal: shares == lot.remaining_shares,
                    level_id: Some(item.level_id.clone()),
                    warnings: Vec::new(),
                    priority,
                });
            }
        }
        None
    }

    fn full(lot: &FillRiskLot, reason: &str, priority: u8) -> ProtectiveExitDecision {
        ProtectiveExitDecision {
            should_exit: true,
            reason: reason.to_owned(),
            shares_to_exit: lot.remaining_shares,
            terminal: true,
            level_id: None,
            warnings: Vec::new(),
            priority,
        }
    }

    fn fraction(
        lot: &FillRiskLot,
        reason: &str,
        level: &LayeredLevel,
        level_id: String,
        priority: u8,
    ) -> ProtectiveExitDecision {
        let shares = lot.remaining_shares * level.exit_fraction;
        ProtectiveExitDecision {
            should_exit: true,
            reason: reason.to_owned(),
            shares_to_exit: shares,
            terminal: shares >= lot.remaining_shares,
            level_id: Some(level_id),
            warnings: Vec::new(),
            priority,
        }
    }
}

/// Authoritative exit fill applied to a `DurableRiskLot`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtectiveLotExitFill {
    pub fill_id: String,
    pub lot_id: String,
    pub shares: Decimal,
    pub price: Decimal,
    pub occurred_at: DateTime<Utc>,
    pub level_id: Option<String>,
    pub level_target_shares: Option<Decimal>,
    pub protective_reason: Option<ProtectiveExitReason>,
}

/// Pure single-lot exit reducer (`full_risk_reconciliation/2`).
pub struct RiskLotExitReducer;

impl RiskLotExitReducer {
    pub fn apply(
        current: &DurableRiskLot,
        fill: &ProtectiveLotExitFill,
    ) -> BotResult<DurableRiskLot> {
        if fill.lot_id != current.lot.lot_id {
            return Err(BotError::Policy(
                "protective fill belongs to another risk lot".into(),
            ));
        }
        if current.status == RiskLotStatus::Closed {
            return Err(BotError::Policy(
                "cannot apply a new fill to a closed risk lot".into(),
            ));
        }
        if fill.shares <= Decimal::ZERO || fill.shares > current.lot.remaining_shares {
            return Err(BotError::Policy(
                "protective fill shares invalid or exceed lot remaining shares".into(),
            ));
        }

        let remaining = current.lot.remaining_shares - fill.shares;
        let mut triggered_levels = current.lot.triggered_levels.clone();
        let mut pending: BTreeMap<String, Decimal> = current
            .lot
            .pending_exits
            .iter()
            .map(|p| (p.level_id.clone(), p.remaining_shares))
            .collect();
        let mut retired: BTreeMap<String, Decimal> = current
            .lot
            .retired_exits
            .iter()
            .map(|r| (r.level_id.clone(), r.remaining_shares))
            .collect();

        if let Some(level_id) = &fill.level_id {
            if triggered_levels.iter().any(|l| l == level_id) {
                return Err(BotError::Policy(
                    "protective layer already completed".into(),
                ));
            }
            let target = pending
                .get(level_id)
                .copied()
                .or_else(|| retired.get(level_id).copied())
                .or(fill.level_target_shares)
                .or_else(|| {
                    Self::lookup_policy_level(&current.policy, level_id)
                        .map(|lvl| current.lot.remaining_shares * lvl.exit_fraction)
                })
                .ok_or_else(|| BotError::Policy("protective layer policy is unavailable".into()))?;

            if fill.shares > target {
                return Err(BotError::Policy(
                    "protective fill exceeds the layer target".into(),
                ));
            }
            let outstanding = target - fill.shares;
            if outstanding.is_zero() {
                triggered_levels.push(level_id.clone());
                pending.remove(level_id);
                retired.remove(level_id);
            } else if retired.contains_key(level_id) {
                retired.insert(level_id.clone(), outstanding);
            } else {
                pending.insert(level_id.clone(), outstanding);
            }
        }

        // Reconcile pending claims in arbitration priority (`sl:0..n`, then `tp:0..n`).
        let mut ordered_keys: Vec<String> = pending.keys().cloned().collect();
        ordered_keys.sort_by_key(|k| Self::claim_priority(k, &current.policy));

        let mut funded = BTreeMap::new();
        let mut budget = remaining;
        for key in ordered_keys {
            if let Some(&shares) = pending.get(&key) {
                if shares <= budget {
                    funded.insert(key, shares);
                    budget -= shares;
                } else {
                    retired.insert(key, shares);
                }
            }
        }

        let mut updated_lot = current.lot.clone();
        updated_lot.remaining_shares = remaining;
        updated_lot.triggered_levels = triggered_levels;
        updated_lot.pending_exits = funded
            .into_iter()
            .map(|(level_id, remaining_shares)| PendingLayerExit {
                level_id,
                remaining_shares,
            })
            .collect();
        updated_lot.retired_exits = retired
            .into_iter()
            .map(|(level_id, remaining_shares)| PendingLayerExit {
                level_id,
                remaining_shares,
            })
            .collect();

        // Sanity check uniqueness across pending, retired, and triggered.
        let mut seen = BTreeSet::new();
        for id in updated_lot
            .triggered_levels
            .iter()
            .chain(updated_lot.pending_exits.iter().map(|p| &p.level_id))
            .chain(updated_lot.retired_exits.iter().map(|r| &r.level_id))
        {
            if !seen.insert(id.clone()) {
                return Err(BotError::Policy("duplicate protective level state".into()));
            }
        }

        Ok(DurableRiskLot {
            follower_account: current.follower_account.clone(),
            leader_wallet: current.leader_wallet.clone(),
            entry_fill_id: current.entry_fill_id.clone(),
            lot: updated_lot,
            policy: current.policy.clone(),
            status: if remaining.is_zero() {
                RiskLotStatus::Closed
            } else {
                RiskLotStatus::Open
            },
            version: current.version + 1,
        })
    }

    fn lookup_policy_level<'a>(
        policy: &'a ProtectiveRiskPolicy,
        level_id: &str,
    ) -> Option<&'a LayeredLevel> {
        let (kind, idx_str) = level_id.split_once(':')?;
        let idx: usize = idx_str.parse().ok()?;
        match kind {
            "sl" => policy.layered_stop_loss.get(idx),
            "tp" => policy.layered_take_profit.get(idx),
            _ => None,
        }
    }

    fn claim_priority(level_id: &str, policy: &ProtectiveRiskPolicy) -> (u8, usize, String) {
        if let Some((kind, idx_str)) = level_id.split_once(':')
            && let Ok(idx) = idx_str.parse::<usize>()
        {
            if kind == "sl" && idx < policy.layered_stop_loss.len() {
                return (0, idx, level_id.to_owned());
            }
            if kind == "tp" && idx < policy.layered_take_profit.len() {
                return (1, idx, level_id.to_owned());
            }
        }
        (2, 0, level_id.to_owned())
    }
}
