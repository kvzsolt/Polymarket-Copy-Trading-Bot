//! Pure exact-decimal V5 sizing engine (`copy_sizing_v5.replay/2`).

use std::collections::BTreeMap;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::error::{BotError, BotResult};
use crate::policy::codecs::canonical_json;
use crate::policy::domain::TaskSizingMode;

/// Shared sizing engine identity (`copy_sizing_v5.replay/2`).
pub const COPY_SIZING_ENGINE_VERSION: &str = "copy_sizing_v5.replay/2";

/// IEEE 754-2008 exact decimal division matching Python `decimal.Decimal.__truediv__` scale semantics:
/// preserves `ideal_scale = max(0, a.scale() - b.scale())` when exact, or minimal exact scale if larger.
fn py_div(a: Decimal, b: Decimal) -> Decimal {
    let raw = a / b;
    let ideal_scale = (a.scale() as i32 - b.scale() as i32).max(0) as u32;
    // Check if `raw * b == a` (exact quotient in `rust_decimal` 28-digit precision).
    if raw * b == a {
        let norm = raw.normalize();
        let target_scale = norm.scale().max(ideal_scale).min(28);
        let mut exact = norm;
        exact.rescale(target_scale);
        exact
    } else {
        raw
    }
}

/// Validated configuration for V5 copy-sizing modes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopySizingPolicy {
    pub mode: String,
    pub percentage: Decimal,
    pub fixed_amount: Decimal,
    pub trade_multiplier: Decimal,
    pub tiered_trade_multipliers: String,
    pub adaptive_basis: String,
    pub adaptive_min_percent: Decimal,
    pub adaptive_max_percent: Decimal,
    pub adaptive_threshold_usdc: Decimal,
    pub buy_min_amount: Decimal,
    pub buy_max_amount: Decimal,
    pub position_threshold: i64,
    pub max_position_pct: Decimal,
    pub enable_trust_size_multipliers: bool,
    pub trust_size_multiplier_min: Decimal,
    pub trust_size_multiplier_max: Decimal,
    pub copyable_balance_percent: Decimal,
    pub proportional_balance_cap_enabled: bool,
    pub require_leader_balance_for_proportional: bool,
    pub portfolio_weight_multiplier: Decimal,
    pub strict_fixed_amount: bool,
    pub strict_exact_mirror: bool,
    pub leader_snapshot_max_age_seconds: Decimal,
    pub configured_mode: String,
    pub legacy_alias: Option<String>,
}

impl Default for CopySizingPolicy {
    fn default() -> Self {
        Self {
            mode: "proportional".to_owned(),
            percentage: Decimal::new(40, 1),       // "4.0"
            fixed_amount: Decimal::new(30, 1),     // "3.0"
            trade_multiplier: Decimal::new(10, 1), // "1.0"
            tiered_trade_multipliers: String::new(),
            adaptive_basis: "trade_size".to_owned(),
            adaptive_min_percent: Decimal::new(0, 1), // "0.0"
            adaptive_max_percent: Decimal::new(0, 1), // "0.0"
            adaptive_threshold_usdc: Decimal::new(5000, 1), // "500.0"
            buy_min_amount: Decimal::new(50, 1),      // "5.0"
            buy_max_amount: Decimal::new(80, 1),      // "8.0"
            position_threshold: 0,
            max_position_pct: Decimal::new(10, 2), // "0.10"
            enable_trust_size_multipliers: false,
            trust_size_multiplier_min: Decimal::new(5, 1), // "0.5"
            trust_size_multiplier_max: Decimal::new(125, 2), // "1.25"
            copyable_balance_percent: Decimal::from(75),   // "75"
            proportional_balance_cap_enabled: true,
            require_leader_balance_for_proportional: true,
            portfolio_weight_multiplier: Decimal::ONE, // "1"
            strict_fixed_amount: true,
            strict_exact_mirror: true,
            leader_snapshot_max_age_seconds: Decimal::from(60), // "60"
            configured_mode: "proportional".to_owned(),
            legacy_alias: None,
        }
    }
}

impl CopySizingPolicy {
    pub fn validated(mut self) -> BotResult<Self> {
        let raw_mode = if self.mode.trim().is_empty() {
            "proportional".to_owned()
        } else {
            self.mode.trim().to_ascii_lowercase().replace('-', "_")
        };
        let (canonical, alias) = TaskSizingMode::parse_alias(&raw_mode)?;
        self.mode = canonical.as_str().to_owned();
        self.configured_mode = raw_mode;
        self.legacy_alias = alias;

        if self.leader_snapshot_max_age_seconds <= Decimal::ZERO {
            return Err(BotError::Policy(
                "leader_snapshot_max_age_seconds must be positive".into(),
            ));
        }
        if self.copyable_balance_percent <= Decimal::ZERO
            || self.copyable_balance_percent > Decimal::from(100)
        {
            return Err(BotError::Policy(
                "copyable_balance_percent must be in (0, 100]".into(),
            ));
        }
        if self.max_position_pct <= Decimal::ZERO || self.max_position_pct > Decimal::ONE {
            return Err(BotError::Policy(
                "max_position_pct must be in (0, 1]".into(),
            ));
        }
        if self.buy_max_amount > Decimal::ZERO && self.buy_max_amount < self.buy_min_amount {
            return Err(BotError::Policy(
                "buy_max_amount must be zero/disabled or >= buy_min_amount".into(),
            ));
        }
        if self.adaptive_basis != "trade_size" && self.adaptive_basis != "performance" {
            return Err(BotError::Policy(
                "adaptive_basis must be trade_size or performance".into(),
            ));
        }
        if self.mode == "fixed" && self.fixed_amount < self.buy_min_amount {
            return Err(BotError::Policy(
                "fixed_amount must be >= buy_min_amount in fixed mode".into(),
            ));
        }
        Ok(self)
    }

    #[must_use]
    pub fn copyable_balance_fraction(&self) -> Decimal {
        py_div(self.copyable_balance_percent, Decimal::from(100))
    }

    /// Exact SHA-256 over all 25 `CopySizingPolicy.__dataclass_fields__` matching Python `_policy_hash`.
    #[must_use]
    pub fn policy_hash(&self) -> String {
        let payload = json!({
            "mode": self.mode,
            "percentage": self.percentage.to_string(),
            "fixed_amount": self.fixed_amount.to_string(),
            "trade_multiplier": self.trade_multiplier.to_string(),
            "tiered_trade_multipliers": self.tiered_trade_multipliers,
            "adaptive_basis": self.adaptive_basis,
            "adaptive_min_percent": self.adaptive_min_percent.to_string(),
            "adaptive_max_percent": self.adaptive_max_percent.to_string(),
            "adaptive_threshold_usdc": self.adaptive_threshold_usdc.to_string(),
            "buy_min_amount": self.buy_min_amount.to_string(),
            "buy_max_amount": self.buy_max_amount.to_string(),
            "position_threshold": self.position_threshold,
            "max_position_pct": self.max_position_pct.to_string(),
            "enable_trust_size_multipliers": self.enable_trust_size_multipliers,
            "trust_size_multiplier_min": self.trust_size_multiplier_min.to_string(),
            "trust_size_multiplier_max": self.trust_size_multiplier_max.to_string(),
            "copyable_balance_percent": self.copyable_balance_percent.to_string(),
            "proportional_balance_cap_enabled": self.proportional_balance_cap_enabled,
            "require_leader_balance_for_proportional": self.require_leader_balance_for_proportional,
            "portfolio_weight_multiplier": self.portfolio_weight_multiplier.to_string(),
            "strict_fixed_amount": self.strict_fixed_amount,
            "strict_exact_mirror": self.strict_exact_mirror,
            "leader_snapshot_max_age_seconds": self.leader_snapshot_max_age_seconds.to_string(),
            "configured_mode": self.configured_mode,
            "legacy_alias": self.legacy_alias,
        });
        let encoded = canonical_json(&payload);
        let mut hasher = Sha256::new();
        hasher.update(encoded.as_bytes());
        hex::encode(hasher.finalize())
    }
}

/// Immutable request to `CopySizingEngine::size`.
#[derive(Debug, Clone)]
pub struct CopySizingRequest {
    pub leader_wallet: String,
    pub leader_trade_notional: Decimal,
    pub follower_pusd_balance: Decimal,
    pub leader_pusd_balance: Option<Decimal>,
    pub side: String,
    pub follower_market_exposure: Decimal,
    pub follower_reserved_notional: Decimal,
    pub leader_market_position_notional: Option<Decimal>,
    pub leader_total_portfolio_notional: Option<Decimal>,
    pub leader_market_weight: Option<Decimal>,
    pub current_open_positions: i64,
    pub is_existing_market: bool,
    pub trust_multiplier: Decimal,
    pub leader_snapshot_as_of: Option<DateTime<Utc>>,
    pub leader_snapshot_source: String,
    pub decision_at: Option<DateTime<Utc>>,
    pub adaptive_signal: Option<Decimal>,
}

impl CopySizingRequest {
    #[must_use]
    pub fn new_buy(
        leader_wallet: impl Into<String>,
        leader_trade_notional: Decimal,
        follower_pusd_balance: Decimal,
    ) -> Self {
        Self {
            leader_wallet: leader_wallet.into(),
            leader_trade_notional,
            follower_pusd_balance,
            leader_pusd_balance: None,
            side: "BUY".to_owned(),
            follower_market_exposure: Decimal::ZERO,
            follower_reserved_notional: Decimal::ZERO,
            leader_market_position_notional: None,
            leader_total_portfolio_notional: None,
            leader_market_weight: None,
            current_open_positions: 0,
            is_existing_market: false,
            trust_multiplier: Decimal::ONE,
            leader_snapshot_as_of: None,
            leader_snapshot_source: String::new(),
            decision_at: None,
            adaptive_signal: None,
        }
    }
}

/// Immutable V5 sizing decision with audit dictionary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopySizingDecision {
    pub allowed: bool,
    pub mode: String,
    pub reason: String,
    pub requested_notional: Decimal,
    pub final_notional: Decimal,
    pub copyable_wallet_budget: Decimal,
    pub available_wallet_budget: Decimal,
    pub configured_percentage: Option<Decimal>,
    pub effective_configured_percentage: Option<Decimal>,
    pub balance_ratio_percent: Option<Decimal>,
    pub balance_adjusted_copy_percent: Option<Decimal>,
    pub market_target_notional: Option<Decimal>,
    pub combined_multiplier: Decimal,
    pub flags: Vec<String>,
    pub audit: BTreeMap<String, Value>,
}

/// Pure exact-decimal BUY sizing engine (`CopySizingEngine`).
#[derive(Debug, Clone)]
pub struct CopySizingEngine {
    policy: CopySizingPolicy,
    policy_hash: String,
}

impl CopySizingEngine {
    pub fn new(policy: CopySizingPolicy) -> BotResult<Self> {
        let validated = policy.validated()?;
        let policy_hash = validated.policy_hash();
        Ok(Self {
            policy: validated,
            policy_hash,
        })
    }

    #[must_use]
    pub fn policy(&self) -> &CopySizingPolicy {
        &self.policy
    }

    #[must_use]
    pub fn policy_hash(&self) -> &str {
        &self.policy_hash
    }

    #[must_use]
    pub fn size(&self, request: &CopySizingRequest) -> CopySizingDecision {
        let mode = self.policy.mode.as_str();
        if !request.side.eq_ignore_ascii_case("BUY") {
            return self.reject(request, "sell_sizing_remains_existing_exit_path");
        }
        if request.leader_trade_notional <= Decimal::ZERO {
            return self.reject(request, "leader_trade_notional must be positive");
        }
        if request.follower_pusd_balance <= Decimal::ZERO {
            return self.reject(request, "follower_pusd_balance must be positive");
        }
        if request.follower_reserved_notional < Decimal::ZERO
            || request.follower_market_exposure < Decimal::ZERO
        {
            return self.reject(
                request,
                "follower exposure/reservation must be non-negative",
            );
        }
        if let Some(lb) = request.leader_pusd_balance
            && lb <= Decimal::ZERO
        {
            return self.reject(request, "leader_pusd_balance_invalid");
        }

        let hundred = Decimal::from(100);
        let copy_budget = request.follower_pusd_balance * self.policy.copyable_balance_fraction();
        let available_budget = Decimal::ZERO.max(copy_budget - request.follower_reserved_notional);

        if let Some(rejection) = self.leader_snapshot_rejection(mode, request) {
            return self.build_decision(
                request,
                false,
                &rejection,
                Decimal::ZERO,
                Decimal::ZERO,
                copy_budget,
                available_budget,
                if matches!(mode, "proportional" | "adaptive" | "tiered") {
                    Some(self.policy.percentage)
                } else {
                    None
                },
                None,
                None,
                None,
                None,
                Decimal::ONE,
                Vec::new(),
            );
        }

        let position_room = Decimal::ZERO.max(
            request.follower_pusd_balance * self.policy.max_position_pct
                - request.follower_market_exposure,
        );
        let balance_ratio_pct = request
            .leader_pusd_balance
            .map(|lb| py_div(request.follower_pusd_balance, lb) * hundred);
        let balance_adjusted_pct =
            balance_ratio_pct.map(|r| r * self.policy.copyable_balance_fraction());

        if self.policy.position_threshold > 0
            && request.current_open_positions >= self.policy.position_threshold
            && !request.is_existing_market
        {
            return self.build_decision(
                request,
                false,
                "position_threshold_reached",
                Decimal::ZERO,
                Decimal::ZERO,
                copy_budget,
                available_budget,
                Some(self.policy.percentage),
                None,
                balance_ratio_pct,
                balance_adjusted_pct,
                None,
                Decimal::ONE,
                Vec::new(),
            );
        }

        let mut flags = Vec::new();
        let mut configured_pct: Option<Decimal> = None;
        let mut effective_pct: Option<Decimal> = None;
        let mut market_target: Option<Decimal> = None;
        let mut multiplier = Decimal::ONE;

        let requested_res: Result<Decimal, String> = (|| match mode {
            "fixed" => Ok(self.policy.fixed_amount),
            "exact_mirror" => Ok(request.leader_trade_notional),
            "proportional" | "adaptive" | "tiered" => {
                let cfg_p = self.configured_percent(mode, request)?;
                configured_pct = Some(cfg_p);
                multiplier = self.combined_multiplier(request)?;
                let intended_pct = cfg_p * multiplier;
                let mut eff_p = intended_pct;
                if self.policy.proportional_balance_cap_enabled {
                    match balance_adjusted_pct {
                        None => {
                            if self.policy.require_leader_balance_for_proportional {
                                return Err("__REJECT__:leader_pusd_balance_required".into());
                            }
                        }
                        Some(cap_p) if eff_p > cap_p => {
                            eff_p = cap_p;
                            flags.push("balance_adjusted_percentage_cap".into());
                        }
                        _ => {}
                    }
                }
                effective_pct = Some(eff_p);
                Ok(py_div(request.leader_trade_notional * eff_p, hundred))
            }
            "balance_weighted" => {
                let Some(lb) = request.leader_pusd_balance else {
                    return Err("__REJECT__:leader_pusd_balance_required".into());
                };
                let leader_fraction = py_div(request.leader_trade_notional, lb);
                if leader_fraction > Decimal::ONE {
                    return Err("__REJECT__:leader_trade_exceeds_available_balance".into());
                }
                multiplier = self.combined_multiplier(request)?;
                let target = copy_budget
                    * leader_fraction
                    * self.policy.portfolio_weight_multiplier
                    * multiplier;
                market_target = Some(target);
                Ok(Decimal::ZERO.max(target))
            }
            "portfolio_weighted" => {
                let weight = Self::portfolio_weight(request)?;
                multiplier = self.combined_multiplier(request)?;
                let target =
                    copy_budget * weight * self.policy.portfolio_weight_multiplier * multiplier;
                market_target = Some(target);
                Ok(Decimal::ZERO.max(target - request.follower_market_exposure))
            }
            _ => Err("__REJECT__:unsupported_sizing_mode".into()),
        })();

        let requested = match requested_res {
            Ok(req) => Decimal::ZERO.max(req),
            Err(e) => {
                let reason = e
                    .strip_prefix("__REJECT__:")
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| format!("invalid_sizing_input:{e}"));
                return self.build_decision(
                    request,
                    false,
                    &reason,
                    Decimal::ZERO,
                    Decimal::ZERO,
                    copy_budget,
                    available_budget,
                    configured_pct,
                    effective_pct,
                    balance_ratio_pct,
                    balance_adjusted_pct,
                    market_target,
                    multiplier,
                    flags,
                );
            }
        };

        let strict_mode = (mode == "fixed" && self.policy.strict_fixed_amount)
            || (mode == "exact_mirror" && self.policy.strict_exact_mirror);
        let buy_max = if self.policy.buy_max_amount > Decimal::ZERO {
            Some(self.policy.buy_max_amount)
        } else {
            None
        };

        let candidates: [(&str, Option<Decimal>); 3] = [
            ("wallet_copy_budget_cap", Some(available_budget)),
            ("market_position_cap", Some(position_room)),
            ("buy_max_amount_cap", buy_max),
        ];
        let mut min_cap: Option<Decimal> = None;
        for (_, val) in candidates {
            if let Some(v) = val
                && v >= Decimal::ZERO
            {
                min_cap = Some(match min_cap {
                    None => v,
                    Some(cur) if v < cur => v,
                    Some(cur) => cur,
                });
            }
        }
        let cap = min_cap.unwrap_or(Decimal::ZERO);
        let mut cap_names: Vec<String> = candidates
            .iter()
            .filter_map(|(name, val)| {
                if val.is_some_and(|v| v == cap) {
                    Some((*name).to_owned())
                } else {
                    None
                }
            })
            .collect();

        if strict_mode && requested > cap {
            cap_names.sort();
            cap_names.dedup();
            return self.build_decision(
                request,
                false,
                "strict_mode_exceeds_available_budget",
                requested,
                Decimal::ZERO,
                copy_budget,
                available_budget,
                configured_pct,
                effective_pct,
                balance_ratio_pct,
                balance_adjusted_pct,
                market_target,
                multiplier,
                cap_names,
            );
        }

        // Preserve Python `min(requested, cap)` exact scale (returns first operand when equal!).
        let final_notional = if requested <= cap { requested } else { cap };
        if final_notional < requested {
            for name in cap_names {
                if !flags.contains(&name) {
                    flags.push(name);
                }
            }
        }
        if final_notional < self.policy.buy_min_amount {
            return self.build_decision(
                request,
                false,
                "sized_trade_below_buy_minimum",
                requested,
                Decimal::ZERO,
                copy_budget,
                available_budget,
                configured_pct,
                effective_pct,
                balance_ratio_pct,
                balance_adjusted_pct,
                market_target,
                multiplier,
                flags,
            );
        }

        self.build_decision(
            request,
            true,
            "sized",
            requested,
            final_notional,
            copy_budget,
            available_budget,
            configured_pct,
            effective_pct,
            balance_ratio_pct,
            balance_adjusted_pct,
            market_target,
            multiplier,
            flags,
        )
    }

    fn leader_snapshot_rejection(&self, mode: &str, request: &CopySizingRequest) -> Option<String> {
        if mode == "portfolio_weighted"
            && request.leader_market_weight.is_none()
            && (request.leader_market_position_notional.is_none()
                || request
                    .leader_total_portfolio_notional
                    .is_none_or(|t| t <= Decimal::ZERO))
        {
            return Some("leader_portfolio_snapshot_required".into());
        }
        if mode == "balance_weighted" && request.leader_pusd_balance.is_none() {
            return Some("leader_pusd_balance_required".into());
        }
        let proportional_cap = matches!(mode, "proportional" | "adaptive" | "tiered")
            && self.policy.proportional_balance_cap_enabled
            && (self.policy.require_leader_balance_for_proportional
                || request.leader_pusd_balance.is_some());
        if proportional_cap && request.leader_pusd_balance.is_none() {
            return Some("leader_pusd_balance_required".into());
        }
        if mode != "balance_weighted" && mode != "portfolio_weighted" && !proportional_cap {
            return None;
        }
        let Some(as_of) = request.leader_snapshot_as_of else {
            return Some("leader_snapshot_as_of_required".into());
        };
        let Some(decision_at) = request.decision_at else {
            return Some("leader_snapshot_decision_time_required".into());
        };
        if decision_at < as_of {
            return Some("leader_snapshot_as_of_in_future".into());
        }
        if let Some(age) = Self::snapshot_age_seconds(request)
            && age > self.policy.leader_snapshot_max_age_seconds
        {
            return Some("leader_snapshot_stale".into());
        }
        None
    }

    fn snapshot_age_seconds(request: &CopySizingRequest) -> Option<Decimal> {
        let decision_at = request.decision_at?;
        let as_of = request.leader_snapshot_as_of?;
        let micros = (decision_at - as_of).num_microseconds()?;
        Some(Decimal::new(micros, 6))
    }

    fn configured_percent(
        &self,
        mode: &str,
        request: &CopySizingRequest,
    ) -> Result<Decimal, String> {
        if mode == "proportional" {
            return Ok(self.policy.percentage);
        }
        if mode == "tiered" {
            let tier_mult = parse_tier_multiplier(
                &self.policy.tiered_trade_multipliers,
                request.leader_trade_notional,
            )?;
            return Ok(self.policy.percentage * tier_mult);
        }
        if self.policy.adaptive_max_percent <= Decimal::ZERO {
            return Ok(self.policy.percentage);
        }
        let signal = if self.policy.adaptive_basis == "performance" {
            let s = request.adaptive_signal.unwrap_or(Decimal::ZERO);
            if s < Decimal::ZERO {
                return Err("adaptive_signal must be non-negative".into());
            }
            Decimal::ONE.min(s)
        } else {
            let min_thresh = Decimal::new(1, 8);
            let threshold = if self.policy.adaptive_threshold_usdc > min_thresh {
                self.policy.adaptive_threshold_usdc
            } else {
                min_thresh
            };
            let ratio = py_div(request.leader_trade_notional, threshold);
            if ratio < Decimal::ONE {
                ratio
            } else {
                Decimal::ONE
            }
        };
        Ok(self.policy.adaptive_min_percent
            + (self.policy.adaptive_max_percent - self.policy.adaptive_min_percent) * signal)
    }

    fn combined_multiplier(&self, request: &CopySizingRequest) -> Result<Decimal, String> {
        let mut mult = self.policy.trade_multiplier;
        if self.policy.enable_trust_size_multipliers {
            if request.trust_multiplier <= Decimal::ZERO {
                return Err("trust_multiplier must be positive".into());
            }
            let clamped = request
                .trust_multiplier
                .max(self.policy.trust_size_multiplier_min)
                .min(self.policy.trust_size_multiplier_max);
            mult *= clamped;
        }
        Ok(mult)
    }

    fn portfolio_weight(request: &CopySizingRequest) -> Result<Decimal, String> {
        let weight = if let Some(w) = request.leader_market_weight {
            w
        } else if let (Some(mkt), Some(total)) = (
            request.leader_market_position_notional,
            request.leader_total_portfolio_notional,
        ) {
            if mkt < Decimal::ZERO || total <= Decimal::ZERO {
                return Err("invalid leader portfolio notionals".into());
            }
            py_div(mkt, total)
        } else {
            return Err("portfolio_weighted mode requires leader market weight".into());
        };
        if weight < Decimal::ZERO || weight > Decimal::ONE {
            return Err("leader market weight must be in [0, 1]".into());
        }
        Ok(weight)
    }

    fn reject(&self, request: &CopySizingRequest, reason: &str) -> CopySizingDecision {
        let budget = if request.follower_pusd_balance > Decimal::ZERO {
            request.follower_pusd_balance * self.policy.copyable_balance_fraction()
        } else {
            Decimal::ZERO
        };
        self.build_decision(
            request,
            false,
            reason,
            Decimal::ZERO,
            Decimal::ZERO,
            budget,
            Decimal::ZERO,
            if matches!(
                self.policy.mode.as_str(),
                "proportional" | "adaptive" | "tiered"
            ) {
                Some(self.policy.percentage)
            } else {
                None
            },
            None,
            None,
            None,
            None,
            Decimal::ONE,
            Vec::new(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_decision(
        &self,
        request: &CopySizingRequest,
        allowed: bool,
        reason: &str,
        requested: Decimal,
        final_notional: Decimal,
        copy_budget: Decimal,
        available_budget: Decimal,
        configured_pct: Option<Decimal>,
        effective_pct: Option<Decimal>,
        balance_ratio_pct: Option<Decimal>,
        balance_adjusted_pct: Option<Decimal>,
        market_target: Option<Decimal>,
        multiplier: Decimal,
        flags: Vec<String>,
    ) -> CopySizingDecision {
        let mut audit = BTreeMap::new();
        audit.insert(
            "sizing_engine_version".into(),
            Value::String(COPY_SIZING_ENGINE_VERSION.to_owned()),
        );
        audit.insert(
            "policy_hash".into(),
            Value::String(self.policy_hash.clone()),
        );
        audit.insert(
            "leader_wallet".into(),
            Value::String(request.leader_wallet.clone()),
        );
        audit.insert(
            "leader_trade_notional".into(),
            Value::String(request.leader_trade_notional.to_string()),
        );
        audit.insert(
            "leader_pusd_balance".into(),
            match request.leader_pusd_balance {
                Some(lb) => Value::String(lb.to_string()),
                None => Value::Null,
            },
        );
        audit.insert(
            "follower_pusd_balance".into(),
            Value::String(request.follower_pusd_balance.to_string()),
        );
        audit.insert(
            "configured_mode".into(),
            Value::String(self.policy.configured_mode.clone()),
        );
        audit.insert(
            "legacy_mode_alias".into(),
            match &self.policy.legacy_alias {
                Some(a) => Value::String(a.clone()),
                None => Value::Null,
            },
        );
        if let Some(age) = Self::snapshot_age_seconds(request) {
            audit.insert(
                "leader_snapshot_age_seconds".into(),
                Value::String(age.to_string()),
            );
        }

        CopySizingDecision {
            allowed,
            mode: self.policy.mode.clone(),
            reason: reason.to_owned(),
            requested_notional: requested,
            final_notional,
            copyable_wallet_budget: copy_budget,
            available_wallet_budget: available_budget,
            configured_percentage: configured_pct,
            effective_configured_percentage: effective_pct,
            balance_ratio_percent: balance_ratio_pct,
            balance_adjusted_copy_percent: balance_adjusted_pct,
            market_target_notional: market_target,
            combined_multiplier: multiplier,
            flags,
            audit,
        }
    }
}

fn parse_tier_multiplier(spec: &str, notional: Decimal) -> Result<Decimal, String> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return Ok(Decimal::ONE);
    }
    let mut rows: Vec<(Decimal, Decimal)> = Vec::new();
    for piece in trimmed.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let Some((thresh_s, mult_s)) = piece.split_once(':') else {
            return Err("tiered_trade_multipliers entries must be threshold:multiplier".into());
        };
        let threshold = Decimal::from_str_exact(thresh_s.trim())
            .or_else(|_| Decimal::from_str(thresh_s.trim()))
            .map_err(|_| "invalid tier threshold".to_owned())?;
        let mult = Decimal::from_str_exact(mult_s.trim())
            .or_else(|_| Decimal::from_str(mult_s.trim()))
            .map_err(|_| "invalid tier multiplier".to_owned())?;
        if threshold < Decimal::ZERO || mult <= Decimal::ZERO {
            return Err("tier threshold/multiplier out of bounds".into());
        }
        rows.push((threshold, mult));
    }
    if rows.is_empty() {
        return Ok(Decimal::ONE);
    }
    rows.sort_by_key(|r| r.0);
    let mut selected = rows[0].1;
    for (threshold, mult) in rows {
        if notional >= threshold {
            selected = mult;
        } else {
            break;
        }
    }
    Ok(selected)
}

/// Venue minimum order sizing.
#[derive(Debug, Clone, Copy)]
pub struct MinimumOrderPolicy {
    pub min_order_usdc: Decimal,
    pub lot_size: Decimal,
}

impl Default for MinimumOrderPolicy {
    fn default() -> Self {
        Self {
            min_order_usdc: Decimal::ONE,
            lot_size: Decimal::new(1, 4), // 0.0001
        }
    }
}

impl MinimumOrderPolicy {
    /// Minimum executable shares: `max(market_min_size, $1 / price)` rounded UP to `lot_size`.
    pub fn minimum_shares(&self, price: Decimal, market_min_size: Decimal) -> BotResult<Decimal> {
        if price <= Decimal::ZERO || price > Decimal::ONE {
            return Err(BotError::Validation("price must be in (0, 1]".into()));
        }
        let min_from_dollar = (self.min_order_usdc / price)
            .round_dp_with_strategy(self.lot_size.scale(), RoundingStrategy::ToPositiveInfinity);
        Ok(market_min_size.max(min_from_dollar))
    }

    /// Size a BUY order at worst-case protected `price`, upsizing sub-min orders only if `max_notional_usdc` covers it.
    pub fn size_buy_order(
        &self,
        desired_notional_usdc: Decimal,
        max_notional_usdc: Decimal,
        price: Decimal,
        market_min_size: Decimal,
    ) -> BotResult<Option<Decimal>> {
        let min_shares = self.minimum_shares(price, market_min_size)?;
        let raw_shares = (desired_notional_usdc / price)
            .round_dp_with_strategy(self.lot_size.scale(), RoundingStrategy::ToZero);
        if raw_shares >= min_shares {
            return Ok(Some(raw_shares));
        }
        let min_notional = min_shares * price;
        if min_notional <= max_notional_usdc {
            Ok(Some(min_shares))
        } else {
            Ok(None)
        }
    }

    /// Size a SELL order clamped to `held_shares`, upsizing to `min_shares` only if `held_shares >= min_shares`.
    pub fn size_sell_order(
        &self,
        desired_shares: Decimal,
        held_shares: Decimal,
        price: Decimal,
        market_min_size: Decimal,
    ) -> BotResult<Option<Decimal>> {
        let min_shares = self.minimum_shares(price, market_min_size)?;
        let clamped = desired_shares
            .min(held_shares)
            .round_dp_with_strategy(self.lot_size.scale(), RoundingStrategy::ToZero);
        if clamped >= min_shares {
            return Ok(Some(clamped));
        }
        if held_shares >= min_shares {
            Ok(Some(min_shares))
        } else {
            Ok(None)
        }
    }
}
