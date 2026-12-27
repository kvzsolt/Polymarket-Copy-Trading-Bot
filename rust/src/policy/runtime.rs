//! 10-stage `CopyTaskRuntimeCoordinator`, reaction/admission/entry-price/conflict/cooldown gates,
//! `DecisionEvidenceFactory`, `PresetService` (`MAX_PRESETS = 100`), and `BulkEditService` (`MAX_ITEMS = 100`).

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use dashmap::{DashMap, DashSet};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::domain::flash_feed::FlashFeedHealth;
use crate::error::{BotError, BotResult};
use crate::math::tick::{TickRounding, quantize_price_to_tick};
use crate::math::units::OrderSide;
use crate::policy::codecs::{canonical_json, task_policy_fingerprint, task_policy_payload};
pub use crate::policy::conditional::*;
pub use crate::policy::domain::{
    ConditionalMarketEvidence, SportsEventEvidence, SportsEventMapping, SportsEventStatus,
    conditional_activation_id,
};
use crate::policy::domain::{
    CopySideFilter, CopyTask, LimitFallbackPolicy, LimitOffsetDirection, LimitOffsetMode,
    PriceOffsetDirection, PriceOffsetMode, ReactionPolicy, SourceTrade, TaskAdmissionContext,
    TaskDetectionMode, TaskLimitPolicy, TaskRunMode, TaskRuntimeSupport,
};
use crate::policy::sizing_v5::{
    CopySizingDecision, CopySizingEngine, CopySizingPolicy, CopySizingRequest,
};

/// Durable decision evidence schema (`copy_task_decision_evidence.v1`).
pub const DECISION_EVIDENCE_SCHEMA: &str = "copy_task_decision_evidence.v1";
/// Canonical decision input schema (`copy_task_decision_input.v1`).
pub const DECISION_INPUT_SCHEMA: &str = "copy_task_decision_input.v1";
const GENERIC_REASONS: &[&str] = &[
    "denied", "error", "failed", "failure", "none", "null", "reject", "rejected", "skip",
    "skipped", "unknown",
];

/// Stage that produced a `CopyTaskDecisionEvidence`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionStage {
    TradeSupport,
    Monitoring,
    Reaction,
    ReentryLock,
    EntryPrice,
    Admission,
    Sizing,
    AdmissionSized,
    TaskBudget,
    ExecutionOutcome,
    Routing,
    Conflict,
    ConditionalStrategy,
}

impl DecisionStage {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TradeSupport => "trade_support",
            Self::Monitoring => "monitoring",
            Self::Reaction => "reaction",
            Self::ReentryLock => "reentry_lock",
            Self::EntryPrice => "entry_price",
            Self::Admission => "admission",
            Self::Sizing => "sizing",
            Self::AdmissionSized => "admission_sized",
            Self::TaskBudget => "task_budget",
            Self::ExecutionOutcome => "execution_outcome",
            Self::Routing => "routing",
            Self::Conflict => "conflict",
            Self::ConditionalStrategy => "conditional_strategy",
        }
    }
}

/// Durable, deterministic evidence record of one task decision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopyTaskDecisionEvidence {
    pub decision_id: String,
    pub task_id: String,
    pub task_revision: i64,
    pub policy_hash: String,
    pub input_hash: String,
    pub stage: DecisionStage,
    pub action: String,
    pub allowed: bool,
    pub reason_code: String,
    pub decided_at: DateTime<Utc>,
    pub market_id: Option<String>,
    pub outcome_label: Option<String>,
    pub policy_snapshot: Value,
    pub input_identity: Value,
    pub detail: BTreeMap<String, Value>,
}

/// Factory computing canonical `input_hash` and `decision_id` without I/O.
#[derive(Debug, Clone, Copy, Default)]
pub struct DecisionEvidenceFactory;

impl DecisionEvidenceFactory {
    #[allow(clippy::too_many_arguments)]
    pub fn build(
        &self,
        task: &CopyTask,
        stage: DecisionStage,
        action: &str,
        allowed: bool,
        reason: &str,
        decided_at: DateTime<Utc>,
        source_trade: Option<&SourceTrade>,
        execution_tick_size: Option<Decimal>,
        detail: BTreeMap<String, Value>,
    ) -> BotResult<CopyTaskDecisionEvidence> {
        let policy_hash = task_policy_fingerprint(task);
        let policy_snapshot = task_policy_payload(task);
        self.build_with_precomputed(
            task,
            policy_hash,
            policy_snapshot,
            stage,
            action,
            allowed,
            reason,
            decided_at,
            source_trade,
            execution_tick_size,
            detail,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn build_with_precomputed(
        &self,
        task: &CopyTask,
        policy_hash: String,
        policy_snapshot: Value,
        stage: DecisionStage,
        action: &str,
        allowed: bool,
        reason: &str,
        decided_at: DateTime<Utc>,
        source_trade: Option<&SourceTrade>,
        execution_tick_size: Option<Decimal>,
        detail: BTreeMap<String, Value>,
    ) -> BotResult<CopyTaskDecisionEvidence> {
        let normalized_action = action.trim().to_ascii_uppercase();
        if !matches!(normalized_action.as_str(), "BUY" | "SELL" | "NONE") {
            return Err(BotError::Policy(
                "decision action must be BUY, SELL or NONE".into(),
            ));
        }
        let reason_code = sanitize_reason_code(reason)?;

        let mut input_obj = serde_json::Map::new();
        input_obj.insert("schema".into(), Value::String(DECISION_INPUT_SCHEMA.into()));
        input_obj.insert("task_id".into(), Value::String(task.task_id.clone()));
        input_obj.insert("task_revision".into(), json!(task.version));
        input_obj.insert("policy_hash".into(), Value::String(policy_hash.clone()));
        input_obj.insert("stage".into(), Value::String(stage.as_str().into()));
        input_obj.insert("action".into(), Value::String(normalized_action.clone()));
        if let Some(st) = source_trade {
            input_obj.insert(
                "source_trade".into(),
                json!({
                    "event_id": st.event_id,
                    "leader_wallet": st.leader_wallet,
                    "market_id": st.market_id,
                    "token_id": st.token_id,
                    "outcome_label": st.outcome_label,
                    "side": st.side,
                    "price": st.price.to_string(),
                    "shares": st.shares.to_string(),
                    "notional_usdc": st.notional_usdc.to_string(),
                    "confirmed": st.confirmed,
                }),
            );
        } else {
            input_obj.insert("source_trade".into(), Value::Null);
        }
        if let Some(tick) = execution_tick_size {
            input_obj.insert(
                "execution_tick_size".into(),
                Value::String(tick.to_string()),
            );
        }

        let input_identity = Value::Object(input_obj);
        let input_hash = sha256_hex(&canonical_json(&input_identity));
        let decision_id = sha256_hex(&canonical_json(&json!({
            "schema": DECISION_EVIDENCE_SCHEMA,
            "task_id": task.task_id,
            "policy_hash": policy_hash,
            "input_hash": input_hash,
            "stage": stage.as_str(),
        })));

        Ok(CopyTaskDecisionEvidence {
            decision_id,
            task_id: task.task_id.clone(),
            task_revision: task.version,
            policy_hash,
            input_hash,
            stage,
            action: normalized_action,
            allowed,
            reason_code,
            decided_at,
            market_id: source_trade.map(|s| s.market_id.clone()),
            outcome_label: source_trade.map(|s| s.outcome_label.clone()),
            policy_snapshot,
            input_identity,
            detail,
        })
    }
}

fn sanitize_reason_code(raw: &str) -> BotResult<String> {
    let base = raw
        .split(':')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if base.len() < 2
        || base.len() > 64
        || !base.as_bytes()[0].is_ascii_lowercase()
        || !base
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(BotError::Policy(format!(
            "reason_code must be a stable snake_case code: {raw}"
        )));
    }
    if GENERIC_REASONS.contains(&base.as_str()) {
        return Err(BotError::Policy(format!(
            "reason_code is too generic: {base}"
        )));
    }
    Ok(base)
}

fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    hex::encode(hasher.finalize())
}

/// Protocol-level CTF operation methods.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CopyMethod {
    Merge,
    Split,
    Conversion,
    Redeem,
}

impl CopyMethod {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Merge => "merge",
            Self::Split => "split",
            Self::Conversion => "conversion",
            Self::Redeem => "redeem",
        }
    }
}

impl FromStr for CopyMethod {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "merge" => Ok(Self::Merge),
            "split" => Ok(Self::Split),
            "conversion" => Ok(Self::Conversion),
            "redeem" => Ok(Self::Redeem),
            other => Err(BotError::Policy(format!(
                "unsupported protocol copy method: {other}"
            ))),
        }
    }
}

/// Auditable method admission decision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopyMethodDecision {
    pub allowed: bool,
    pub protocol_method: Option<CopyMethod>,
    pub reason: String,
    pub evidence: BTreeMap<String, String>,
}

/// Gate preventing non-trade CTF protocol operations (`merge`, `split`, `conversion`, `redeem`)
/// from ever being emulated as ordinary CLOB BUY/SELL orders (`CopyMethodAdmission`).
#[derive(Debug, Clone, Copy, Default)]
pub struct CopyMethodAdmission;

impl CopyMethodAdmission {
    #[must_use]
    pub fn evaluate(&self, kind: &str, task: Option<&CopyTask>) -> CopyMethodDecision {
        let normalized = kind.trim().to_ascii_lowercase();
        let mut evidence = BTreeMap::new();
        if let Some(t) = task {
            evidence.insert("task_id".into(), t.task_id.clone());
            evidence.insert("copy_merges".into(), t.reaction.copy_merges.to_string());
            evidence.insert("copy_splits".into(), t.reaction.copy_splits.to_string());
            evidence.insert(
                "copy_conversions".into(),
                t.reaction.copy_conversions.to_string(),
            );
        }
        if let Ok(method) = CopyMethod::from_str(&normalized) {
            evidence.insert("order_emulation".into(), "forbidden".into());
            evidence.insert("implementation".into(), "protocol_operation".into());
            return CopyMethodDecision {
                allowed: false,
                protocol_method: Some(method),
                reason: "unsupported_protocol_method_for_order_copy".into(),
                evidence,
            };
        }
        if matches!(
            normalized.as_str(),
            "" | "trade" | "fill" | "order_filled" | "clob_trade"
        ) {
            return CopyMethodDecision {
                allowed: true,
                protocol_method: None,
                reason: "order_copy_method_allowed".into(),
                evidence,
            };
        }
        CopyMethodDecision {
            allowed: false,
            protocol_method: None,
            reason: "unsupported_protocol_method_for_order_copy".into(),
            evidence,
        }
    }
}

/// Follower reaction decision (`CopyReactionEngine`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReactionDecision {
    pub action: String, // "BUY", "SELL", or "SKIP"
    pub outcome_label: String,
    pub counter_trade: bool,
    pub reason: String,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct CopyReactionEngine;

impl CopyReactionEngine {
    #[must_use]
    pub fn decide(&self, policy: &ReactionPolicy, source: &SourceTrade) -> ReactionDecision {
        if !policy.enabled {
            return ReactionDecision {
                action: "SKIP".into(),
                outcome_label: source.outcome_label.clone(),
                counter_trade: false,
                reason: "reaction_policy_disabled".into(),
            };
        }
        let method_check = CopyMethodAdmission.evaluate(&source.kind, None);
        if !method_check.allowed {
            return ReactionDecision {
                action: "SKIP".into(),
                outcome_label: source.outcome_label.clone(),
                counter_trade: false,
                reason: method_check.reason,
            };
        }

        let side = source.side.to_ascii_uppercase();
        let raw_action = if side == "BUY" {
            if !policy.follow_buys {
                return ReactionDecision {
                    action: "SKIP".into(),
                    outcome_label: source.outcome_label.clone(),
                    counter_trade: false,
                    reason: "leader_buys_ignored".into(),
                };
            }
            "BUY"
        } else if side == "SELL" {
            if policy.buy_on_sells {
                "BUY"
            } else if policy.copy_sells {
                "SELL"
            } else {
                return ReactionDecision {
                    action: "SKIP".into(),
                    outcome_label: source.outcome_label.clone(),
                    counter_trade: false,
                    reason: "leader_sells_ignored".into(),
                };
            }
        } else {
            return ReactionDecision {
                action: "SKIP".into(),
                outcome_label: source.outcome_label.clone(),
                counter_trade: false,
                reason: "unknown_source_side".into(),
            };
        };

        let mut outcome = source.outcome_label.trim().to_ascii_uppercase();
        if policy.counter_trade {
            outcome = match outcome.as_str() {
                "YES" => "NO".into(),
                "NO" => "YES".into(),
                _ => {
                    return ReactionDecision {
                        action: "SKIP".into(),
                        outcome_label: outcome,
                        counter_trade: true,
                        reason: "counter_trade_requires_binary_outcome".into(),
                    };
                }
            };
        }

        match policy.copy_side {
            CopySideFilter::Both => {}
            CopySideFilter::YesOnly if outcome != "YES" => {
                return ReactionDecision {
                    action: "SKIP".into(),
                    outcome_label: outcome,
                    counter_trade: policy.counter_trade,
                    reason: "outcome_filtered_yes_only".into(),
                };
            }
            CopySideFilter::NoOnly if outcome != "NO" => {
                return ReactionDecision {
                    action: "SKIP".into(),
                    outcome_label: outcome,
                    counter_trade: policy.counter_trade,
                    reason: "outcome_filtered_no_only".into(),
                };
            }
            _ => {}
        }

        ReactionDecision {
            action: raw_action.into(),
            outcome_label: outcome,
            counter_trade: policy.counter_trade,
            reason: "reaction_admitted".into(),
        }
    }
}

/// Entry price decision (`FAK` or `GTC`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskEntryPriceDecision {
    pub allowed: bool,
    pub order_type: String, // "FAK" or "GTC"
    pub limit_price: Option<Decimal>,
    pub reference_price: Option<Decimal>,
    pub post_only: bool,
    pub reason: String,
}

/// Fresh executable quote required for `GTC` target-price limit orders.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutableQuote {
    pub best_bid: Decimal,
    pub best_ask: Decimal,
    pub observed_at: DateTime<Utc>,
}

/// Marketable `FAK` cap/floor price service (`CopyTaskEntryPriceService`).
#[derive(Debug, Clone, Copy, Default)]
pub struct CopyTaskEntryPriceService;

impl CopyTaskEntryPriceService {
    #[must_use]
    pub fn evaluate(
        &self,
        task: &CopyTask,
        follower_action: &str,
        source_price: Decimal,
        execution_reference_price: Option<Decimal>,
        counter_trade: bool,
        tick_size: Option<Decimal>,
    ) -> TaskEntryPriceDecision {
        let action = follower_action.trim().to_ascii_uppercase();
        if !matches!(action.as_str(), "BUY" | "SELL") {
            return TaskEntryPriceDecision {
                allowed: false,
                order_type: "FAK".into(),
                limit_price: None,
                reference_price: None,
                post_only: false,
                reason: "invalid_follower_action".into(),
            };
        }
        if source_price <= Decimal::ZERO || source_price >= Decimal::ONE {
            return TaskEntryPriceDecision {
                allowed: false,
                order_type: "FAK".into(),
                limit_price: None,
                reference_price: None,
                post_only: false,
                reason: "reference_price_out_of_bounds".into(),
            };
        }

        let ref_price = if counter_trade {
            // NEVER synthesize `1 - source_price`; require explicit opposite-token reference quote.
            let Some(px) = execution_reference_price else {
                return TaskEntryPriceDecision {
                    allowed: false,
                    order_type: "FAK".into(),
                    limit_price: None,
                    reference_price: None,
                    post_only: false,
                    reason: "counter_trade_execution_price_missing".into(),
                };
            };
            px
        } else if action == "BUY" {
            // Never the current price: a late copy would follow the market anywhere.
            source_price
        } else {
            execution_reference_price.unwrap_or(source_price)
        };

        if ref_price <= Decimal::ZERO || ref_price >= Decimal::ONE {
            return TaskEntryPriceDecision {
                allowed: false,
                order_type: "FAK".into(),
                limit_price: None,
                reference_price: None,
                post_only: false,
                reason: "reference_price_out_of_bounds".into(),
            };
        }
        if let Some(t) = tick_size
            && (t <= Decimal::ZERO || t >= Decimal::ONE)
        {
            return TaskEntryPriceDecision {
                allowed: false,
                order_type: "FAK".into(),
                limit_price: None,
                reference_price: Some(ref_price),
                post_only: false,
                reason: "invalid_tick_size".into(),
            };
        }

        let hundred = Decimal::from(100);
        let is_buy = action == "BUY";
        // The direction is about buys. A sell always accepts less than the leader got: above that
        // price nobody buys, and the exit would never fill.
        let allowed_to = |offset: Decimal| {
            if is_buy && task.price.offset_direction == PriceOffsetDirection::Above {
                ref_price + offset
            } else {
                ref_price - offset
            }
        };
        let raw_bound = if !task.price.enabled {
            ref_price
        } else {
            match task.price.offset_mode {
                PriceOffsetMode::Disabled => {
                    if task.price.max_slippage_percent > Decimal::ZERO {
                        let slip = task.price.max_slippage_percent / hundred;
                        if is_buy {
                            ref_price * (Decimal::ONE + slip)
                        } else {
                            ref_price * (Decimal::ONE - slip)
                        }
                    } else {
                        ref_price
                    }
                }
                PriceOffsetMode::Fixed => allowed_to(task.price.offset),
                PriceOffsetMode::Percentage => allowed_to(ref_price * task.price.offset / hundred),
            }
        };
        // An exit is worth more than its price: below the lowest price it asks for the lowest one.
        let raw_bound = if is_buy {
            raw_bound
        } else {
            raw_bound.max(tick_size.unwrap_or(Decimal::new(1, 3)))
        };

        // Fail closed when unquantized derived limit falls outside (0, 1); NEVER clamp to 0.999999!
        if raw_bound <= Decimal::ZERO || raw_bound >= Decimal::ONE {
            return TaskEntryPriceDecision {
                allowed: false,
                order_type: "FAK".into(),
                limit_price: None,
                reference_price: Some(ref_price),
                post_only: false,
                reason: "derived_price_limit_out_of_range".into(),
            };
        }

        if is_buy
            && task.price.enabled
            && task.price.offset_mode != PriceOffsetMode::Disabled
            && task.price.max_slippage_percent > Decimal::ZERO
        {
            let diff_pct = (raw_bound - ref_price).abs() / ref_price * hundred;
            if diff_pct > task.price.max_slippage_percent {
                return TaskEntryPriceDecision {
                    allowed: false,
                    order_type: "FAK".into(),
                    limit_price: None,
                    reference_price: Some(ref_price),
                    post_only: false,
                    reason: "task_price_offset_exceeds_slippage".into(),
                };
            }
        }

        let final_limit = if let Some(tick) = tick_size {
            let side = if is_buy {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            };
            let Ok(quantized) =
                quantize_price_to_tick(raw_bound, tick, side, TickRounding::Conservative)
            else {
                return TaskEntryPriceDecision {
                    allowed: false,
                    order_type: "FAK".into(),
                    limit_price: None,
                    reference_price: Some(ref_price),
                    post_only: false,
                    reason: "quantized_price_limit_out_of_range".into(),
                };
            };
            quantized
        } else {
            raw_bound
        };

        if is_buy && execution_reference_price.is_some_and(|ask| ask > final_limit) {
            return TaskEntryPriceDecision {
                allowed: false,
                order_type: "FAK".into(),
                limit_price: None,
                reference_price: Some(ref_price),
                post_only: false,
                reason: "price_above_task_limit".into(),
            };
        }

        TaskEntryPriceDecision {
            allowed: true,
            order_type: "FAK".into(),
            limit_price: Some(final_limit),
            reference_price: Some(ref_price),
            post_only: false,
            reason: "entry_price_admitted".into(),
        }
    }
}

/// Target-price `GTC` limit pricing service (`CopyTaskLimitPriceService`).
#[derive(Debug, Clone, Copy, Default)]
pub struct CopyTaskLimitPriceService;

impl CopyTaskLimitPriceService {
    #[must_use]
    pub fn evaluate(
        &self,
        policy: &TaskLimitPolicy,
        follower_action: &str,
        quote: Option<ExecutableQuote>,
        now: DateTime<Utc>,
        counter_trade: bool,
        tick_size: Option<Decimal>,
    ) -> TaskEntryPriceDecision {
        if policy.fallback == LimitFallbackPolicy::BoundedMarketSell {
            return TaskEntryPriceDecision {
                allowed: false,
                order_type: "GTC".into(),
                limit_price: None,
                reference_price: None,
                post_only: policy.post_only,
                reason: "limit_fallback_unavailable".into(),
            };
        }
        if policy.ttl_seconds <= 0 {
            return TaskEntryPriceDecision {
                allowed: false,
                order_type: "GTC".into(),
                limit_price: None,
                reference_price: None,
                post_only: policy.post_only,
                reason: "limit_ttl_required".into(),
            };
        }
        let Some(q) = quote else {
            return TaskEntryPriceDecision {
                allowed: false,
                order_type: "GTC".into(),
                limit_price: None,
                reference_price: None,
                post_only: policy.post_only,
                reason: if counter_trade {
                    "counter_trade_executable_quote_missing".into()
                } else {
                    "limit_executable_quote_missing".into()
                },
            };
        };
        let age_secs = (now - q.observed_at).num_seconds();
        if age_secs < 0 || age_secs > policy.max_quote_age_seconds {
            return TaskEntryPriceDecision {
                allowed: false,
                order_type: "GTC".into(),
                limit_price: None,
                reference_price: None,
                post_only: policy.post_only,
                reason: "limit_executable_quote_stale".into(),
            };
        }

        let is_buy = follower_action == "BUY";
        let base = if is_buy { q.best_ask } else { q.best_bid };
        if base <= Decimal::ZERO || base >= Decimal::ONE {
            return TaskEntryPriceDecision {
                allowed: false,
                order_type: "GTC".into(),
                limit_price: None,
                reference_price: None,
                post_only: policy.post_only,
                reason: "limit_executable_quote_missing".into(),
            };
        }
        let offset = if is_buy {
            &policy.buy_offset
        } else {
            &policy.sell_offset
        };
        if policy.post_only {
            let non_crossing = (is_buy && offset.direction == LimitOffsetDirection::Below)
                || (!is_buy && offset.direction == LimitOffsetDirection::Above);
            if !non_crossing || offset.value <= Decimal::ZERO {
                return TaskEntryPriceDecision {
                    allowed: false,
                    order_type: "GTC".into(),
                    limit_price: None,
                    reference_price: Some(base),
                    post_only: true,
                    reason: "limit_post_only_would_cross".into(),
                };
            }
        }

        let hundred = Decimal::from(100);
        let delta = match offset.mode {
            LimitOffsetMode::Fixed => offset.value,
            LimitOffsetMode::Percentage => base * offset.value / hundred,
        };
        let raw = match offset.direction {
            LimitOffsetDirection::Above => base + delta,
            LimitOffsetDirection::Below => base - delta,
        };
        if raw <= Decimal::ZERO || raw >= Decimal::ONE {
            return TaskEntryPriceDecision {
                allowed: false,
                order_type: "GTC".into(),
                limit_price: None,
                reference_price: Some(base),
                post_only: policy.post_only,
                reason: "limit_price_out_of_bounds".into(),
            };
        }
        let tick = tick_size.unwrap_or_else(|| Decimal::new(1, 2));
        let side = if is_buy {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let Ok(quantized) = quantize_price_to_tick(raw, tick, side, TickRounding::Conservative)
        else {
            return TaskEntryPriceDecision {
                allowed: false,
                order_type: "GTC".into(),
                limit_price: None,
                reference_price: Some(base),
                post_only: policy.post_only,
                reason: "limit_price_out_of_bounds".into(),
            };
        };
        TaskEntryPriceDecision {
            allowed: true,
            order_type: "GTC".into(),
            limit_price: Some(quantized),
            reference_price: Some(base),
            post_only: policy.post_only,
            reason: "limit_price_admitted".into(),
        }
    }
}

/// BUY admission engine (`CopyTaskAdmissionEngine`).
#[derive(Debug, Clone, Copy, Default)]
pub struct CopyTaskAdmissionEngine;

impl CopyTaskAdmissionEngine {
    #[must_use]
    pub fn evaluate(
        &self,
        task: &CopyTask,
        ctx: &TaskAdmissionContext,
        include_spend: bool,
    ) -> (bool, String) {
        if ctx.action != "BUY" {
            return (true, "sell_bypasses_entry_admission".into());
        }
        match task.schedule.evaluate(ctx.now) {
            Ok(dec) if !dec.admitted => return (false, dec.reason),
            Err(_) => return (false, "schedule_evaluation_failed".into()),
            _ => {}
        }
        if task.trigger.enabled {
            if task.trigger.min_notional > Decimal::ZERO
                && ctx.leader_trade_notional < task.trigger.min_notional
            {
                return (false, "below_trigger_min_notional".into());
            }
            if task.trigger.max_notional > Decimal::ZERO
                && ctx.leader_trade_notional > task.trigger.max_notional
            {
                return (false, "above_trigger_max_notional".into());
            }
        }
        if task.price.enabled
            && (ctx.leader_price < task.price.min_price || ctx.leader_price > task.price.max_price)
        {
            return (false, "outside_entry_price_band".into());
        }
        if task.market_filter.enabled {
            let mf = &task.market_filter;
            if ctx.expired_unresolved && !mf.allow_expired_unresolved {
                return (false, "market_expired_unresolved".into());
            }
            if mf.min_liquidity_usdc > Decimal::ZERO && ctx.liquidity_usdc < mf.min_liquidity_usdc {
                return (false, "below_min_market_liquidity".into());
            }
            if mf.min_volume_24h_usdc > Decimal::ZERO
                && ctx.volume_24h_usdc < mf.min_volume_24h_usdc
            {
                return (false, "below_min_market_volume_24h".into());
            }
            if mf.max_days_until_close > Decimal::ZERO
                && ctx
                    .days_until_close
                    .is_some_and(|d| d > mf.max_days_until_close)
            {
                return (false, "exceeds_max_days_until_close".into());
            }
            let title_lc = ctx.market_title.to_lowercase();
            if !mf.include_keywords.is_empty()
                && !mf.include_keywords.iter().any(|kw| title_lc.contains(kw))
            {
                return (false, "missing_required_keyword".into());
            }
            if mf.exclude_keywords.iter().any(|kw| title_lc.contains(kw)) {
                return (false, "matched_excluded_keyword".into());
            }
            if !mf.categories.is_empty() && !mf.categories.contains(&ctx.category.to_lowercase()) {
                return (false, "category_not_allowed".into());
            }
            if !mf.tokens.is_empty() && !mf.tokens.contains(&ctx.token_symbol.to_lowercase()) {
                return (false, "token_not_allowed".into());
            }
            if !mf.timeframes.is_empty() && !mf.timeframes.contains(&ctx.timeframe.to_lowercase()) {
                return (false, "timeframe_not_allowed".into());
            }
        }
        if task.spend.enabled {
            if task.spend.one_entry_per_market && ctx.has_task_market_entry {
                return (false, "task_one_entry_per_market_reached".into());
            }
            if task.spend.global_one_entry_per_market && ctx.has_global_market_entry {
                return (false, "global_one_entry_per_market_reached".into());
            }
            if task.spend.one_entry_per_sports_type
                && !ctx.sports_market_type.is_empty()
                && ctx.has_sports_type_entry
            {
                return (false, "one_entry_per_sports_type_reached".into());
            }
            if include_spend {
                if task.spend.max_total > Decimal::ZERO
                    && ctx.spent_total_usdc + ctx.proposed_notional > task.spend.max_total
                {
                    return (false, "exceeds_task_max_total_spend".into());
                }
                if task.spend.max_daily > Decimal::ZERO
                    && ctx.spent_daily_usdc + ctx.proposed_notional > task.spend.max_daily
                {
                    return (false, "exceeds_task_max_daily_spend".into());
                }
                if task.spend.max_per_market > Decimal::ZERO
                    && ctx.spent_market_usdc + ctx.proposed_notional > task.spend.max_per_market
                {
                    return (false, "exceeds_task_max_per_market_spend".into());
                }
            }
        }
        (true, "admission_passed".into())
    }
}

/// Protective exit market re-entry lock service (`MarketReentryLockService`).
#[derive(Debug, Clone, Default)]
pub struct MarketReentryLockService {
    locks: Arc<DashSet<(String, String, String, String)>>,
}

impl MarketReentryLockService {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn lock(
        &self,
        follower_account: &str,
        task_id: &str,
        leader_wallet: &str,
        market_id: &str,
    ) {
        self.locks.insert((
            follower_account.to_owned(),
            task_id.to_owned(),
            leader_wallet.to_ascii_lowercase(),
            market_id.to_owned(),
        ));
    }

    #[must_use]
    pub fn is_locked(
        &self,
        follower_account: &str,
        task_id: &str,
        leader_wallet: &str,
        market_id: &str,
    ) -> bool {
        self.locks.contains(&(
            follower_account.to_owned(),
            task_id.to_owned(),
            leader_wallet.to_ascii_lowercase(),
            market_id.to_owned(),
        ))
    }

    /// Sibling-task check (`AccountReentryLockReader`): prevents bypassing a protective re-entry lock by duplicating a task.
    #[must_use]
    pub fn is_account_sibling_locked(
        &self,
        follower_account: &str,
        excluding_task_id: &str,
        leader_wallet: &str,
        market_id: &str,
    ) -> bool {
        let lw = leader_wallet.to_ascii_lowercase();
        self.locks.iter().any(|entry| {
            let (acct, tid, l, m) = entry.key();
            acct == follower_account && tid != excluding_task_id && l == &lw && m == market_id
        })
    }

    pub fn clear_market(&self, market_id: &str) {
        self.locks.retain(|(_, _, _, m)| m != market_id);
    }

    /// Replace all cached re-entry lock entries for `(follower_account, leader_wallet, market_id)`
    /// with the exact durable `task_ids` currently present in PostgreSQL `market_reentry_locks`.
    pub fn replace_scope_locks(
        &self,
        follower_account: &str,
        leader_wallet: &str,
        market_id: &str,
        task_ids: &[String],
    ) {
        let lw = leader_wallet.to_ascii_lowercase();
        self.locks.retain(|(acct, _, l, m)| {
            !(acct.eq_ignore_ascii_case(follower_account) && l == &lw && m == market_id)
        });
        for tid in task_ids {
            self.lock(follower_account, tid, &lw, market_id);
        }
    }
}

/// Entry cooldown identity scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CooldownScope {
    Task,
    Market,
}

impl CooldownScope {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Task => "task",
            Self::Market => "market",
        }
    }
}

/// Outcome of evaluating `EntryCooldownGate` (`EntryCooldownDecision`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryCooldownDecision {
    pub allowed: bool,
    pub reason: String,
    pub scope: Option<CooldownScope>,
    pub evidence_at: Option<DateTime<Utc>>,
    pub until: Option<DateTime<Utc>>,
    pub remaining_seconds: i64,
}

/// Per-task and per-market entry cooldown gate.
/// Tracks `(follower_account, task_id)` and `(follower_account, task_id, market_id)` timestamps.
#[derive(Debug, Default)]
pub struct EntryCooldownGate {
    task_entries: DashMap<(String, String), DateTime<Utc>>,
    market_entries: DashMap<(String, String, String), DateTime<Utc>>,
}

impl EntryCooldownGate {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Record an entry/exit timestamp for `(follower_account, task_id)` and `(follower_account, task_id, market_id)`.
    pub fn record_entry(
        &self,
        follower_account: &str,
        task_id: &str,
        market_id: &str,
        at: DateTime<Utc>,
    ) {
        let acct = follower_account.trim().to_owned();
        let tid = task_id.trim().to_owned();
        let mid = market_id.trim().to_owned();
        self.task_entries
            .entry((acct.clone(), tid.clone()))
            .and_modify(|prev| {
                if at > *prev {
                    *prev = at;
                }
            })
            .or_insert(at);
        if !mid.is_empty() {
            self.market_entries
                .entry((acct, tid, mid))
                .and_modify(|prev| {
                    if at > *prev {
                        *prev = at;
                    }
                })
                .or_insert(at);
        }
    }

    pub fn clear_task(&self, follower_account: &str, task_id: &str) {
        let acct = follower_account.trim();
        let tid = task_id.trim();
        self.task_entries.remove(&(acct.to_owned(), tid.to_owned()));
        self.market_entries
            .retain(|(a, t, _), _| a != acct || t != tid);
    }

    #[must_use]
    pub fn evaluate(
        &self,
        task: &CopyTask,
        market_id: &str,
        now: DateTime<Utc>,
    ) -> EntryCooldownDecision {
        let normalized_market = market_id.trim();
        if task.cooldown.market_seconds > 0 && normalized_market.is_empty() {
            return EntryCooldownDecision {
                allowed: false,
                reason: "market_cooldown_scope_unavailable".into(),
                scope: Some(CooldownScope::Market),
                evidence_at: None,
                until: None,
                remaining_seconds: 0,
            };
        }
        if !task.cooldown.enabled {
            return EntryCooldownDecision {
                allowed: true,
                reason: "cooldown_disabled".into(),
                scope: None,
                evidence_at: None,
                until: None,
                remaining_seconds: 0,
            };
        }

        let acct = task.follower_account.trim();
        let tid = task.task_id.trim();
        let mut saw_evidence = false;

        if task.cooldown.market_seconds > 0
            && let Some(entry) = self.market_entries.get(&(
                acct.to_owned(),
                tid.to_owned(),
                normalized_market.to_owned(),
            ))
        {
            saw_evidence = true;
            let evidence_at = *entry.value();
            let until = evidence_at + Duration::seconds(task.cooldown.market_seconds);
            if now < until {
                let rem_ms = (until - now).num_milliseconds();
                let remaining = ((rem_ms + 999) / 1000).max(1);
                return EntryCooldownDecision {
                    allowed: false,
                    reason: "market_cooldown_active".into(),
                    scope: Some(CooldownScope::Market),
                    evidence_at: Some(evidence_at),
                    until: Some(until),
                    remaining_seconds: remaining,
                };
            }
        }

        if task.cooldown.task_seconds > 0
            && let Some(entry) = self.task_entries.get(&(acct.to_owned(), tid.to_owned()))
        {
            saw_evidence = true;
            let evidence_at = *entry.value();
            let until = evidence_at + Duration::seconds(task.cooldown.task_seconds);
            if now < until {
                let rem_ms = (until - now).num_milliseconds();
                let remaining = ((rem_ms + 999) / 1000).max(1);
                return EntryCooldownDecision {
                    allowed: false,
                    reason: "task_cooldown_active".into(),
                    scope: Some(CooldownScope::Task),
                    evidence_at: Some(evidence_at),
                    until: Some(until),
                    remaining_seconds: remaining,
                };
            }
        }

        EntryCooldownDecision {
            allowed: true,
            reason: if saw_evidence {
                "cooldown_elapsed".into()
            } else {
                "no_reconciled_exit".into()
            },
            scope: None,
            evidence_at: None,
            until: None,
            remaining_seconds: 0,
        }
    }
}

/// Normalized execution envelope emitted by `CopyTaskRuntimeCoordinator` when all 10 stages pass.
#[derive(Debug, Clone)]
pub struct RuntimeExecutionEnvelope {
    pub task: CopyTask,
    pub source_trade: SourceTrade,
    pub reaction: ReactionDecision,
    pub entry_price: TaskEntryPriceDecision,
    pub sizing_decision: Option<CopySizingDecision>,
    pub effective_notional: Option<Decimal>,
}

/// Result of `CopyTaskRuntimeCoordinator::process`.
#[derive(Debug, Clone)]
pub struct RuntimeDecision {
    pub allowed: bool,
    pub stage: DecisionStage,
    pub reason: String,
    pub reason_code: String,
    pub policy_hash: String,
    pub input_hash: String,
    pub decision_id: String,
    pub envelope: Option<RuntimeExecutionEnvelope>,
    pub evidence: CopyTaskDecisionEvidence,
}

/// Precompiled task policy artifacts cached per `(task_id, version)` in `CopyTaskRuntimeCoordinator`.
#[derive(Debug, Clone)]
pub struct CompiledTaskPolicy {
    pub task_snapshot: CopyTask,
    pub policy_hash: String,
    pub policy_snapshot: Value,
    pub sizing_engine: CopySizingEngine,
}

/// Zero-JSON hot-path decision returned by `CopyTaskRuntimeCoordinator::evaluate_fast` when durable
/// `CopyTaskDecisionEvidence` serialization is deferred to the asynchronous outbox worker.
#[derive(Debug, Clone)]
pub struct FastRuntimeDecision {
    pub allowed: bool,
    pub stage: DecisionStage,
    pub action: String,
    pub reason: String,
    pub policy_hash: String,
    pub effective_notional: Option<Decimal>,
    pub limit_price: Option<Decimal>,
    pub sizing_decision: Option<CopySizingDecision>,
}

/// 10-stage `CopyTaskRuntimeCoordinator` (`TRADE_SUPPORT -> REACTION -> MONITORING -> REENTRY_LOCK -> ENTRY_PRICE -> ADMISSION -> SIZING -> ADMISSION_SIZED -> TASK_BUDGET -> EXECUTION`).
pub struct CopyTaskRuntimeCoordinator {
    pub trade_support: TaskRuntimeSupport,
    /// Live state of the pending-fill feed that Flash (`lighting`) tasks depend on.
    pub flash_feed: Arc<FlashFeedHealth>,
    pub locks: MarketReentryLockService,
    pub cooldowns: EntryCooldownGate,
    pub reactions: CopyReactionEngine,
    pub admission: CopyTaskAdmissionEngine,
    pub entry_prices: CopyTaskEntryPriceService,
    pub limit_prices: CopyTaskLimitPriceService,
    pub evidence_factory: DecisionEvidenceFactory,
    compiled_cache: DashMap<(String, i64), Arc<CompiledTaskPolicy>>,
}

impl CopyTaskRuntimeCoordinator {
    /// Build the coordinator of an engine that trades in `run_mode`.
    ///
    /// The mode has no default: it decides which tasks may act, and a silent `Paper` refuses
    /// every live task.
    #[must_use]
    pub fn new(run_mode: TaskRunMode) -> Self {
        Self {
            trade_support: TaskRuntimeSupport {
                run_mode,
                ..TaskRuntimeSupport::default()
            },
            flash_feed: Arc::default(),
            locks: MarketReentryLockService::new(),
            cooldowns: EntryCooldownGate::new(),
            reactions: CopyReactionEngine,
            admission: CopyTaskAdmissionEngine,
            entry_prices: CopyTaskEntryPriceService,
            limit_prices: CopyTaskLimitPriceService,
            evidence_factory: DecisionEvidenceFactory,
            compiled_cache: DashMap::new(),
        }
    }

    /// Runtime capabilities at `now`, with Flash following the actual state of its feed.
    fn support_at(&self, now: DateTime<Utc>) -> TaskRuntimeSupport {
        TaskRuntimeSupport {
            lightning_detection_available: self.trade_support.lightning_detection_available
                || self.flash_feed.is_available(now.timestamp_millis()),
            ..self.trade_support
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn process(
        &self,
        task: &CopyTask,
        source_trade: &SourceTrade,
        admission_ctx: &TaskAdmissionContext,
        sizing_request: Option<&CopySizingRequest>,
        execution_reference_price: Option<Decimal>,
        execution_tick_size: Option<Decimal>,
        execution_quote: Option<ExecutableQuote>,
    ) -> BotResult<RuntimeDecision> {
        let now = admission_ctx.now;
        if task.conditional.enabled {
            return self.finish(
                task,
                DecisionStage::Routing,
                "NONE",
                false,
                "conditional_strategy_requires_strategy_runtime",
                now,
                Some(source_trade),
                execution_tick_size,
                None,
            );
        }

        // Stage 1: TRADE_SUPPORT
        let support = self.support_at(now);
        if let Some(denial) = support.denial(&task.trade, task.limit.enabled) {
            return self.finish(
                task,
                DecisionStage::TradeSupport,
                "NONE",
                false,
                &denial,
                now,
                Some(source_trade),
                execution_tick_size,
                None,
            );
        }

        // Stage 2: REACTION
        let reaction = self.reactions.decide(&task.reaction, source_trade);
        if reaction.action == "SKIP" {
            return self.finish(
                task,
                DecisionStage::Reaction,
                "NONE",
                false,
                &reaction.reason,
                now,
                Some(source_trade),
                execution_tick_size,
                None,
            );
        }
        let action_owned = reaction.action.clone();
        let action = action_owned.as_str();

        // Stage 3: MONITORING (finality gate for BUY and SELL; legacy `monitoring_mode` NEVER bypasses confirmation on Standard!)
        let effective_lightning = task.trade.detection_mode == TaskDetectionMode::Lightning
            && support.lightning_detection_available;
        if !effective_lightning && !source_trade.confirmed {
            return self.finish(
                task,
                DecisionStage::Monitoring,
                action,
                false,
                "normal_mode_waiting_for_confirmation",
                now,
                Some(source_trade),
                execution_tick_size,
                None,
            );
        }

        // Stage 4: REENTRY_LOCK & COOLDOWN (BUY-only)
        if action == "BUY" {
            if self.locks.is_locked(
                &task.follower_account,
                &task.task_id,
                &source_trade.leader_wallet,
                &source_trade.market_id,
            ) || self.locks.is_account_sibling_locked(
                &task.follower_account,
                &task.task_id,
                &source_trade.leader_wallet,
                &source_trade.market_id,
            ) {
                return self.finish(
                    task,
                    DecisionStage::ReentryLock,
                    action,
                    false,
                    "market_reentry_locked",
                    now,
                    Some(source_trade),
                    execution_tick_size,
                    None,
                );
            }
            if task.cooldown.enabled {
                let cd = self.cooldowns.evaluate(task, &source_trade.market_id, now);
                if !cd.allowed {
                    return self.finish(
                        task,
                        DecisionStage::ReentryLock,
                        action,
                        false,
                        &cd.reason,
                        now,
                        Some(source_trade),
                        execution_tick_size,
                        None,
                    );
                }
            }
        }

        // Stage 5: ENTRY_PRICE
        let entry_price = if task.limit.enabled {
            self.limit_prices.evaluate(
                &task.limit,
                action,
                execution_quote,
                now,
                reaction.counter_trade,
                execution_tick_size,
            )
        } else {
            self.entry_prices.evaluate(
                task,
                action,
                source_trade.price,
                execution_reference_price,
                reaction.counter_trade,
                execution_tick_size,
            )
        };
        if !entry_price.allowed {
            return self.finish(
                task,
                DecisionStage::EntryPrice,
                action,
                false,
                &entry_price.reason,
                now,
                Some(source_trade),
                execution_tick_size,
                None,
            );
        }
        let Some(effective_ref_price) = entry_price.reference_price else {
            return self.finish(
                task,
                DecisionStage::EntryPrice,
                action,
                false,
                "execution_reference_price_missing",
                now,
                Some(source_trade),
                execution_tick_size,
                None,
            );
        };

        // Stage 6: ADMISSION (Pass 1: include_spend = false, evaluating effective target reference price against price band)
        let mut ctx_pass1 = admission_ctx.clone();
        ctx_pass1.action = action.to_owned();
        ctx_pass1.outcome_label = reaction.outcome_label.clone();
        ctx_pass1.leader_price = effective_ref_price;
        let (adm1_ok, adm1_reason) = self.admission.evaluate(task, &ctx_pass1, false);
        if !adm1_ok {
            return self.finish(
                task,
                DecisionStage::Admission,
                action,
                false,
                &adm1_reason,
                now,
                Some(source_trade),
                execution_tick_size,
                None,
            );
        }

        // Stage 7 & 8: SIZING + ADMISSION_SIZED (BUY-only)
        let mut sizing_decision = None;
        let mut effective_notional = None;
        if action == "BUY" {
            let Some(sreq) = sizing_request else {
                return self.finish(
                    task,
                    DecisionStage::Sizing,
                    action,
                    false,
                    "sizing_request_missing",
                    now,
                    Some(source_trade),
                    execution_tick_size,
                    None,
                );
            };
            let compiled = self.compiled_policy(task)?;
            let sdec = compiled.sizing_engine.size(sreq);
            if !sdec.allowed {
                return self.finish(
                    task,
                    DecisionStage::Sizing,
                    action,
                    false,
                    &sdec.reason,
                    now,
                    Some(source_trade),
                    execution_tick_size,
                    None,
                );
            }
            let eff = sdec.final_notional;
            sizing_decision = Some(sdec);
            effective_notional = Some(eff);

            let mut ctx_pass2 = ctx_pass1;
            ctx_pass2.proposed_notional = eff;
            let (adm2_ok, adm2_reason) = self.admission.evaluate(task, &ctx_pass2, true);
            if !adm2_ok {
                return self.finish(
                    task,
                    DecisionStage::AdmissionSized,
                    action,
                    false,
                    &adm2_reason,
                    now,
                    Some(source_trade),
                    execution_tick_size,
                    None,
                );
            }
        }

        // Stage 9 & 10: TASK_BUDGET & EXECUTION_OUTCOME envelope handoff
        let envelope = RuntimeExecutionEnvelope {
            task: task.clone(),
            source_trade: source_trade.clone(),
            reaction,
            entry_price,
            sizing_decision,
            effective_notional,
        };
        self.finish(
            task,
            DecisionStage::ExecutionOutcome,
            action,
            true,
            "execution_envelope_ready",
            now,
            Some(source_trade),
            execution_tick_size,
            Some(envelope),
        )
    }

    fn task_sizing_engine(task: &CopyTask) -> BotResult<CopySizingEngine> {
        let is_fixed = task.sizing.mode.as_str() == "fixed";
        let pol = CopySizingPolicy {
            mode: task.sizing.mode.as_str().to_owned(),
            percentage: task.sizing.percentage,
            fixed_amount: task.sizing.fixed_amount,
            trade_multiplier: task.sizing.trade_multiplier,
            portfolio_weight_multiplier: task.sizing.weighted_multiplier,
            // Kreo-style fixed sizing zeros buy_min/buy_max so fixed_amount is not clamped by calculated bounds.
            buy_min_amount: if is_fixed {
                Decimal::ZERO
            } else {
                task.sizing.buy_min_amount
            },
            buy_max_amount: if is_fixed {
                Decimal::ZERO
            } else {
                task.sizing.buy_max_amount
            },
            copyable_balance_percent: task.sizing.copyable_balance_percent,
            proportional_balance_cap_enabled: task.sizing.proportional_balance_cap_enabled,
            require_leader_balance_for_proportional: task.sizing.require_leader_balance,
            strict_fixed_amount: task.sizing.strict_fixed_amount,
            strict_exact_mirror: task.sizing.strict_exact_mirror,
            max_position_pct: Decimal::ONE,
            ..CopySizingPolicy::default()
        };
        CopySizingEngine::new(pol)
    }

    fn compiled_policy(&self, task: &CopyTask) -> BotResult<Arc<CompiledTaskPolicy>> {
        let key = (task.task_id.clone(), task.version);
        if let Some(entry) = self.compiled_cache.get(&key)
            && &entry.task_snapshot == task
        {
            return Ok(Arc::clone(entry.value()));
        }
        let compiled = Arc::new(CompiledTaskPolicy {
            task_snapshot: task.clone(),
            policy_hash: task_policy_fingerprint(task),
            policy_snapshot: task_policy_payload(task),
            sizing_engine: Self::task_sizing_engine(task)?,
        });
        self.compiled_cache.insert(key, Arc::clone(&compiled));
        Ok(compiled)
    }

    /// Ultra-low-latency synchronous hot-path 10-stage evaluation (zero JSON serialization on the
    /// critical path; `DecisionEvidenceFactory` outbox payload is built off-path after dispatch).
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_fast(
        &self,
        task: &CopyTask,
        source_trade: &SourceTrade,
        admission_ctx: &TaskAdmissionContext,
        sizing_request: Option<&CopySizingRequest>,
        execution_reference_price: Option<Decimal>,
        execution_tick_size: Option<Decimal>,
        execution_quote: Option<ExecutableQuote>,
    ) -> BotResult<FastRuntimeDecision> {
        let compiled = self.compiled_policy(task)?;
        let now = admission_ctx.now;
        if task.conditional.enabled {
            return Ok(FastRuntimeDecision {
                allowed: false,
                stage: DecisionStage::Routing,
                action: "NONE".into(),
                reason: "conditional_strategy_requires_strategy_runtime".into(),
                policy_hash: compiled.policy_hash.clone(),
                effective_notional: None,
                limit_price: None,
                sizing_decision: None,
            });
        }
        let support = self.support_at(now);
        if let Some(denial) = support.denial(&task.trade, task.limit.enabled) {
            return Ok(FastRuntimeDecision {
                allowed: false,
                stage: DecisionStage::TradeSupport,
                action: "NONE".into(),
                reason: denial,
                policy_hash: compiled.policy_hash.clone(),
                effective_notional: None,
                limit_price: None,
                sizing_decision: None,
            });
        }
        let reaction = self.reactions.decide(&task.reaction, source_trade);
        if reaction.action == "SKIP" {
            return Ok(FastRuntimeDecision {
                allowed: false,
                stage: DecisionStage::Reaction,
                action: "NONE".into(),
                reason: reaction.reason,
                policy_hash: compiled.policy_hash.clone(),
                effective_notional: None,
                limit_price: None,
                sizing_decision: None,
            });
        }
        let action = reaction.action;
        let effective_lightning = task.trade.detection_mode == TaskDetectionMode::Lightning
            && support.lightning_detection_available;
        if !effective_lightning && !source_trade.confirmed {
            return Ok(FastRuntimeDecision {
                allowed: false,
                stage: DecisionStage::Monitoring,
                action,
                reason: "normal_mode_waiting_for_confirmation".into(),
                policy_hash: compiled.policy_hash.clone(),
                effective_notional: None,
                limit_price: None,
                sizing_decision: None,
            });
        }
        if action == "BUY" {
            if self.locks.is_locked(
                &task.follower_account,
                &task.task_id,
                &source_trade.leader_wallet,
                &source_trade.market_id,
            ) || self.locks.is_account_sibling_locked(
                &task.follower_account,
                &task.task_id,
                &source_trade.leader_wallet,
                &source_trade.market_id,
            ) {
                return Ok(FastRuntimeDecision {
                    allowed: false,
                    stage: DecisionStage::ReentryLock,
                    action,
                    reason: "market_reentry_locked".into(),
                    policy_hash: compiled.policy_hash.clone(),
                    effective_notional: None,
                    limit_price: None,
                    sizing_decision: None,
                });
            }
            if task.cooldown.enabled {
                let cd = self.cooldowns.evaluate(task, &source_trade.market_id, now);
                if !cd.allowed {
                    return Ok(FastRuntimeDecision {
                        allowed: false,
                        stage: DecisionStage::ReentryLock,
                        action,
                        reason: cd.reason,
                        policy_hash: compiled.policy_hash.clone(),
                        effective_notional: None,
                        limit_price: None,
                        sizing_decision: None,
                    });
                }
            }
        }
        let entry_price = if task.limit.enabled {
            self.limit_prices.evaluate(
                &task.limit,
                &action,
                execution_quote,
                now,
                reaction.counter_trade,
                execution_tick_size,
            )
        } else {
            self.entry_prices.evaluate(
                task,
                &action,
                source_trade.price,
                execution_reference_price,
                reaction.counter_trade,
                execution_tick_size,
            )
        };
        if !entry_price.allowed {
            return Ok(FastRuntimeDecision {
                allowed: false,
                stage: DecisionStage::EntryPrice,
                action,
                reason: entry_price.reason,
                policy_hash: compiled.policy_hash.clone(),
                effective_notional: None,
                limit_price: None,
                sizing_decision: None,
            });
        }
        let Some(effective_ref_price) = entry_price.reference_price else {
            return Ok(FastRuntimeDecision {
                allowed: false,
                stage: DecisionStage::EntryPrice,
                action,
                reason: "execution_reference_price_missing".into(),
                policy_hash: compiled.policy_hash.clone(),
                effective_notional: None,
                limit_price: None,
                sizing_decision: None,
            });
        };

        let mut ctx_pass1 = admission_ctx.clone();
        ctx_pass1.action.clone_from(&action);
        ctx_pass1.outcome_label = reaction.outcome_label;
        ctx_pass1.leader_price = effective_ref_price;
        let (adm1_ok, adm1_reason) = self.admission.evaluate(task, &ctx_pass1, false);
        if !adm1_ok {
            return Ok(FastRuntimeDecision {
                allowed: false,
                stage: DecisionStage::Admission,
                action,
                reason: adm1_reason,
                policy_hash: compiled.policy_hash.clone(),
                effective_notional: None,
                limit_price: None,
                sizing_decision: None,
            });
        }

        let mut sizing_decision = None;
        let mut effective_notional = None;
        if action == "BUY" {
            let Some(sreq) = sizing_request else {
                return Ok(FastRuntimeDecision {
                    allowed: false,
                    stage: DecisionStage::Sizing,
                    action,
                    reason: "sizing_request_missing".into(),
                    policy_hash: compiled.policy_hash.clone(),
                    effective_notional: None,
                    limit_price: None,
                    sizing_decision: None,
                });
            };
            let sdec = compiled.sizing_engine.size(sreq);
            if !sdec.allowed {
                return Ok(FastRuntimeDecision {
                    allowed: false,
                    stage: DecisionStage::Sizing,
                    action,
                    reason: sdec.reason,
                    policy_hash: compiled.policy_hash.clone(),
                    effective_notional: None,
                    limit_price: None,
                    sizing_decision: None,
                });
            }
            let eff = sdec.final_notional;
            sizing_decision = Some(sdec);
            effective_notional = Some(eff);

            let mut ctx_pass2 = ctx_pass1;
            ctx_pass2.proposed_notional = eff;
            let (adm2_ok, adm2_reason) = self.admission.evaluate(task, &ctx_pass2, true);
            if !adm2_ok {
                return Ok(FastRuntimeDecision {
                    allowed: false,
                    stage: DecisionStage::AdmissionSized,
                    action,
                    reason: adm2_reason,
                    policy_hash: compiled.policy_hash.clone(),
                    effective_notional: None,
                    limit_price: None,
                    sizing_decision: None,
                });
            }
        }

        Ok(FastRuntimeDecision {
            allowed: true,
            stage: DecisionStage::ExecutionOutcome,
            action,
            reason: "execution_envelope_ready".into(),
            policy_hash: compiled.policy_hash.clone(),
            effective_notional,
            limit_price: entry_price.limit_price,
            sizing_decision,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn finish(
        &self,
        task: &CopyTask,
        stage: DecisionStage,
        action: &str,
        allowed: bool,
        reason: &str,
        now: DateTime<Utc>,
        source_trade: Option<&SourceTrade>,
        execution_tick_size: Option<Decimal>,
        envelope: Option<RuntimeExecutionEnvelope>,
    ) -> BotResult<RuntimeDecision> {
        let compiled = self.compiled_policy(task)?;
        let mut detail = BTreeMap::new();
        detail.insert("raw_reason".into(), Value::String(reason.to_owned()));
        let evidence = self.evidence_factory.build_with_precomputed(
            task,
            compiled.policy_hash.clone(),
            compiled.policy_snapshot.clone(),
            stage,
            action,
            allowed,
            reason,
            now,
            source_trade,
            execution_tick_size,
            detail,
        )?;
        Ok(RuntimeDecision {
            allowed,
            stage,
            reason: reason.to_owned(),
            reason_code: evidence.reason_code.clone(),
            policy_hash: evidence.policy_hash.clone(),
            input_hash: evidence.input_hash.clone(),
            decision_id: evidence.decision_id.clone(),
            envelope,
            evidence,
        })
    }
}

#[cfg(test)]
mod tests {
    use chrono::{NaiveTime, TimeZone, Utc};

    use super::*;
    use crate::policy::domain::{
        CONDITIONAL_SPORT_SCHEMA, CONDITIONAL_STRATEGY_SCHEMA, ConditionalCondition,
        ConditionalMetric, ConditionalOperator, ConditionalSportRequirement,
        ConditionalStrategyPolicy, MonitoringMode, TaskCooldownPolicy, TaskFallbackPolicy,
        TaskSchedule, TaskSizingMode,
    };

    fn sample_trade(now: DateTime<Utc>) -> SourceTrade {
        SourceTrade {
            event_id: "evt-u1".into(),
            leader_wallet: "0x7777777777777777777777777777777777777777".into(),
            market_id: "mkt-u1".into(),
            token_id: "tok-u1".into(),
            outcome_label: "YES".into(),
            side: "BUY".into(),
            kind: "trade".into(),
            price: Decimal::new(50, 2),
            shares: Decimal::from(100),
            notional_usdc: Decimal::from(50),
            confirmed: true,
            observed_at: now,
        }
    }

    fn sample_adm_ctx(now: DateTime<Utc>) -> TaskAdmissionContext {
        TaskAdmissionContext {
            now,
            action: "BUY".into(),
            outcome_label: "YES".into(),
            leader_trade_notional: Decimal::from(50),
            leader_price: Decimal::new(50, 2),
            market_id: "mkt-u1".into(),
            market_title: "Election outcome".into(),
            category: "politics".into(),
            token_symbol: String::new(),
            timeframe: "24h".into(),
            liquidity_usdc: Decimal::from(100_000),
            volume_24h_usdc: Decimal::from(50_000),
            days_until_close: Some(Decimal::from(5)),
            expired_unresolved: false,
            sports_market_type: String::new(),
            spent_total_usdc: Decimal::ZERO,
            spent_daily_usdc: Decimal::ZERO,
            spent_market_usdc: Decimal::ZERO,
            has_task_market_entry: false,
            has_global_market_entry: false,
            has_sports_type_entry: false,
            proposed_notional: Decimal::ZERO,
        }
    }

    /// Above the leader's price a sell finds no buyer, so the exit would never fill.
    #[test]
    fn a_sell_always_accepts_less_than_the_leader_got() {
        use PriceOffsetDirection::{Above, Below};
        use PriceOffsetMode::{Fixed, Percentage};
        let limit = |mode, direction, offset: Decimal, side: &str, price: Decimal| {
            let mut task = CopyTask::new_default("t", "T", "0xleader", "acct");
            task.price.enabled = true;
            task.price.offset_mode = mode;
            task.price.offset_direction = direction;
            task.price.offset = offset;
            task.price.max_slippage_percent = Decimal::ZERO;
            CopyTaskEntryPriceService
                .evaluate(&task, side, price, None, false, Some(Decimal::new(1, 2)))
                .limit_price
        };
        let cents = |value| Decimal::new(value, 2);
        for (mode, offset) in [(Fixed, cents(4)), (Percentage, Decimal::from(8))] {
            assert_eq!(
                limit(mode, Above, offset, "BUY", cents(50)),
                Some(cents(54))
            );
            assert_eq!(
                limit(mode, Below, offset, "BUY", cents(50)),
                Some(cents(46))
            );
            for direction in [Above, Below] {
                assert_eq!(
                    limit(mode, direction, offset, "SELL", cents(50)),
                    Some(cents(46))
                );
            }
        }
        // The leader leaves at 3 cents: the exit goes to the lowest price instead of nowhere.
        assert_eq!(
            limit(Fixed, Above, cents(4), "SELL", cents(3)),
            Some(cents(1))
        );
    }

    #[test]
    fn entry_price_sell_slippage_floor_and_buy_out_of_range_fail_closed() {
        let mut task = CopyTask::new_default(
            "t-ep",
            "EP Task",
            "0x7777777777777777777777777777777777777777",
            "acct-1",
        );
        task.price.offset_mode = PriceOffsetMode::Disabled;
        task.price.max_slippage_percent = Decimal::from(5); // 5%

        // SELL shifts floor down by 5%: 0.60 * (1 - 0.05) = 0.57
        let sell_dec = CopyTaskEntryPriceService.evaluate(
            &task,
            "SELL",
            Decimal::new(60, 2),
            None,
            false,
            Some(Decimal::new(1, 2)),
        );
        assert!(sell_dec.allowed);
        assert_eq!(sell_dec.limit_price, Some(Decimal::new(57, 2)));

        // BUY with unquantized raw_limit >= 1.0 (0.98 * 1.05 = 1.029 >= 1) rejects fail-closed!
        let buy_oor = CopyTaskEntryPriceService.evaluate(
            &task,
            "BUY",
            Decimal::new(98, 2),
            None,
            false,
            Some(Decimal::new(1, 2)),
        );
        assert!(!buy_oor.allowed);
        assert_eq!(buy_oor.reason, "derived_price_limit_out_of_range");
        assert_eq!(buy_oor.limit_price, None);
    }

    #[test]
    fn coordinator_counter_trade_price_band_finality_gate_and_cooldown_enforcement() {
        let now = Utc.with_ymd_and_hms(2026, 12, 7, 14, 0, 0).unwrap();
        let leader = "0x7777777777777777777777777777777777777777";
        let mut task = CopyTask::new_default("t-coord", "Coord", leader, "acct-1");
        task.reaction.counter_trade = true;
        // Default band is [0.20, 0.80]. Source price is 0.50 (inside), opposite quote is 0.92 (outside!).
        let st = sample_trade(now);
        let adm = sample_adm_ctx(now);
        let mut sreq = CopySizingRequest::new_buy(leader, Decimal::from(200), Decimal::from(1000));
        sreq.leader_pusd_balance = Some(Decimal::from(2000));
        sreq.leader_snapshot_as_of = Some(now - Duration::seconds(2));
        sreq.decision_at = Some(now);

        let coord = CopyTaskRuntimeCoordinator::new(TaskRunMode::Paper);
        let band_rej = coord
            .process(
                &task,
                &st,
                &adm,
                Some(&sreq),
                Some(Decimal::new(92, 2)),
                Some(Decimal::new(1, 2)),
                None,
            )
            .unwrap();
        assert!(!band_rej.allowed);
        assert_eq!(band_rej.stage, DecisionStage::Admission);
        assert_eq!(band_rej.reason_code, "outside_entry_price_band");

        // Legacy `MonitoringMode::Priority` MUST NOT bypass confirmation on `TaskDetectionMode::Standard`!
        let mut std_priority = CopyTask::new_default("t-mon", "Mon", leader, "acct-1");
        std_priority.trade.detection_mode = TaskDetectionMode::Standard;
        std_priority.monitoring_mode = MonitoringMode::Priority;
        let mut unconfirmed = sample_trade(now);
        unconfirmed.confirmed = false;
        let mon_rej = coord
            .process(
                &std_priority,
                &unconfirmed,
                &adm,
                Some(&sreq),
                None,
                Some(Decimal::new(1, 2)),
                None,
            )
            .unwrap();
        assert!(!mon_rej.allowed);
        assert_eq!(mon_rej.stage, DecisionStage::Monitoring);
        assert_eq!(mon_rej.reason_code, "normal_mode_waiting_for_confirmation");

        // The finality gate covers SELL too: a pending leader exit may still revert.
        let mut unconfirmed_sell = unconfirmed.clone();
        unconfirmed_sell.side = "SELL".into();
        let decide = |task: &CopyTask, trade: &SourceTrade| {
            let mut ctx = adm.clone();
            ctx.action = trade.side.clone();
            coord
                .process(task, trade, &ctx, Some(&sreq), None, None, None)
                .unwrap()
        };
        let sell_rej = decide(&std_priority, &unconfirmed_sell);
        assert!(!sell_rej.allowed);
        assert_eq!(sell_rej.reason_code, "normal_mode_waiting_for_confirmation");

        // Flash follows the real state of the pending feed and then the task's own fallback.
        let mut flash = CopyTask::new_default("t-flash", "Flash", leader, "acct-1");
        flash.trade.detection_mode = TaskDetectionMode::Lightning;
        flash.trade.fallback_policy = TaskFallbackPolicy::Pause;
        let paused = decide(&flash, &unconfirmed);
        assert_eq!(paused.stage, DecisionStage::TradeSupport);
        assert_eq!(paused.reason_code, "lightning_detection_unavailable");
        coord.flash_feed.mark_live();
        assert_ne!(
            decide(&flash, &unconfirmed).reason_code,
            "lightning_detection_unavailable"
        );
        assert_eq!(
            decide(&std_priority, &unconfirmed).reason_code,
            "normal_mode_waiting_for_confirmation",
            "a live feed never upgrades a Standard task"
        );
        coord.flash_feed.mark_lost(now.timestamp_millis() - 60_000);
        assert_eq!(
            decide(&flash, &unconfirmed).reason_code,
            "lightning_detection_unavailable"
        );

        // EntryCooldownGate enforcement on market and task scopes inside process & evaluate_fast
        let mut cd_task = CopyTask::new_default("t-cd", "CD", leader, "acct-1");
        cd_task.cooldown = TaskCooldownPolicy {
            enabled: true,
            market_seconds: 60,
            task_seconds: 120,
        };
        coord
            .cooldowns
            .record_entry("acct-1", "t-cd", "mkt-u1", now - Duration::seconds(30));
        let mkt_cd = coord
            .process(
                &cd_task,
                &st,
                &adm,
                Some(&sreq),
                None,
                Some(Decimal::new(1, 2)),
                None,
            )
            .unwrap();
        assert!(!mkt_cd.allowed);
        assert_eq!(mkt_cd.reason_code, "market_cooldown_active");

        let mut other_mkt_st = st.clone();
        other_mkt_st.market_id = "mkt-u2".into();
        let fast_task_cd = coord
            .evaluate_fast(
                &cd_task,
                &other_mkt_st,
                &adm,
                Some(&sreq),
                None,
                Some(Decimal::new(1, 2)),
                None,
            )
            .unwrap();
        assert!(!fast_task_cd.allowed);
        assert_eq!(fast_task_cd.reason, "task_cooldown_active");
    }

    #[test]
    fn conditional_edge_trigger_does_not_refire_without_false_reset_and_gates_sports() {
        let t0 = Utc.with_ymd_and_hms(2026, 12, 7, 15, 0, 0).unwrap();
        let policy = ConditionalStrategyPolicy {
            schema_version: CONDITIONAL_STRATEGY_SCHEMA.into(),
            enabled: true,
            strategy_id: "cond-1".into(),
            market_id: "mkt-s1".into(),
            token_id: "tok-s1".into(),
            outcome_label: "YES".into(),
            condition: Some(ConditionalCondition {
                metric: ConditionalMetric::BestAsk,
                operator: ConditionalOperator::Lte,
                threshold: Decimal::new(45, 2),
                timeframe_seconds: 0,
                max_evidence_age_seconds: 30,
            }),
            entry_notional: Decimal::from(10),
            window_expires_at: None,
            cooldown_seconds: 10,
            one_shot: false,
            sport: Some(ConditionalSportRequirement {
                schema_version: CONDITIONAL_SPORT_SCHEMA.into(),
                event_state_source: "opticodds".into(),
                sports_market_type: "nba_moneyline".into(),
                max_event_state_age_seconds: 30,
                max_scheduled_start_lag_seconds: 300,
            }),
        };
        let policy_hash = "a".repeat(64);
        let mk_ev = |at: DateTime<Utc>, ask: Decimal| ConditionalMarketEvidence {
            market_id: "mkt-s1".into(),
            token_id: "tok-s1".into(),
            observed_at: at,
            source: "clob_ws".into(),
            best_bid: ask - Decimal::new(1, 2),
            best_ask: ask,
            last_price: None,
            valid: true,
        };
        let mk_sport = |at: DateTime<Utc>, status: SportsEventStatus| SportsEventEvidence {
            event_id: "game-1".into(),
            league_id: "nba".into(),
            market_id: "mkt-s1".into(),
            sports_market_type: "nba_moneyline".into(),
            status,
            observed_at: at,
            scheduled_start_at: t0 - Duration::minutes(5),
            source: "opticodds".into(),
            home_score: Some(50),
            away_score: Some(48),
            valid: true,
        };

        let eval = ConditionalEvaluator;
        let s0 = ConditionalTriggerState::initial("task-c1", "cond-1");

        // Non-tradable sports statuses block activation!
        for blocked_status in [
            SportsEventStatus::Suspended,
            SportsEventStatus::Postponed,
            SportsEventStatus::Ended,
            SportsEventStatus::Cancelled,
        ] {
            let b = eval.evaluate(
                &policy,
                &s0,
                Some(&mk_ev(t0, Decimal::new(40, 2))),
                t0,
                1,
                &policy_hash,
                None,
                Some(&mk_sport(t0, blocked_status)),
            );
            assert_eq!(b.status, ConditionalTriggerStatus::Blocked);
            assert!(!b.activates());
        }

        // Live sports status + true condition fires edge #1!
        let e1 = eval.evaluate(
            &policy,
            &s0,
            Some(&mk_ev(t0, Decimal::new(40, 2))),
            t0,
            1,
            &policy_hash,
            None,
            Some(&mk_sport(t0, SportsEventStatus::Live)),
        );
        assert_eq!(e1.status, ConditionalTriggerStatus::Triggered);
        assert!(e1.state.fired_on_current_edge);
        let act1 = e1.activation.unwrap();
        assert_eq!(
            act1.activation_id,
            conditional_activation_id("task-c1", "cond-1", 1, t0)
        );

        // After cooldown_seconds (t0 + 25s > t0 + 10s), condition STILL continuously true -> MUST NOT re-fire!
        let t_after_cd = t0 + Duration::seconds(25);
        let e2 = eval.evaluate(
            &policy,
            &e1.state,
            Some(&mk_ev(t_after_cd, Decimal::new(40, 2))),
            t_after_cd,
            1,
            &policy_hash,
            None,
            Some(&mk_sport(t_after_cd, SportsEventStatus::Live)),
        );
        assert_eq!(e2.status, ConditionalTriggerStatus::Consumed);
        assert!(!e2.activates());

        // Transition to false resets `fired_on_current_edge` -> next `false -> true` edge fires #2!
        let t_false = t0 + Duration::seconds(30);
        let e3 = eval.evaluate(
            &policy,
            &e2.state,
            Some(&mk_ev(t_false, Decimal::new(55, 2))),
            t_false,
            1,
            &policy_hash,
            None,
            Some(&mk_sport(t_false, SportsEventStatus::Live)),
        );
        assert_eq!(e3.status, ConditionalTriggerStatus::Armed);
        assert!(!e3.state.fired_on_current_edge);

        let t_rearm = t0 + Duration::seconds(35);
        let e4 = eval.evaluate(
            &policy,
            &e3.state,
            Some(&mk_ev(t_rearm, Decimal::new(42, 2))),
            t_rearm,
            1,
            &policy_hash,
            None,
            Some(&mk_sport(t_rearm, SportsEventStatus::Live)),
        );
        assert_eq!(e4.status, ConditionalTriggerStatus::Triggered);
        assert_eq!(e4.state.activation_index, 2);
    }

    #[test]
    fn schedule_window_close_and_legacy_sizing_aliases() {
        // Legacy sizing aliases decode cleanly and keep canonical `as_str()`
        let cases = [
            ("fixed_amount", TaskSizingMode::Fixed, "fixed"),
            ("fixed_buy_amount", TaskSizingMode::Fixed, "fixed"),
            ("exact", TaskSizingMode::ExactMirror, "exact_mirror"),
            ("mirror", TaskSizingMode::ExactMirror, "exact_mirror"),
            ("percentage", TaskSizingMode::Proportional, "proportional"),
            (
                "percentage_based",
                TaskSizingMode::Proportional,
                "proportional",
            ),
            (
                "balance",
                TaskSizingMode::BalanceWeighted,
                "balance_weighted",
            ),
            (
                "portfolio",
                TaskSizingMode::PortfolioWeighted,
                "portfolio_weighted",
            ),
        ];
        for (alias, expected, canonical) in cases {
            let parsed = TaskSizingMode::from_str(alias).unwrap();
            assert_eq!(parsed, expected);
            assert_eq!(parsed.as_str(), canonical);
            let deser: TaskSizingMode = serde_json::from_str(&format!("\"{alias}\"")).unwrap();
            assert_eq!(deser, expected);
            assert_eq!(
                serde_json::to_string(&deser).unwrap(),
                format!("\"{canonical}\"")
            );
        }

        // TaskSchedule::current_window_closes_at
        let sched = TaskSchedule::new(
            true,
            "Europe/Budapest",
            NaiveTime::from_hms_opt(22, 0, 0).unwrap(),
            NaiveTime::from_hms_opt(6, 0, 0).unwrap(),
            Some(vec![1]),
        )
        .unwrap();
        let tue_0330_utc = Utc.with_ymd_and_hms(2026, 12, 8, 3, 30, 0).unwrap();
        let closes = sched.current_window_closes_at(tue_0330_utc).unwrap();
        assert_eq!(
            closes,
            Some(Utc.with_ymd_and_hms(2026, 12, 8, 5, 0, 0).unwrap())
        );
    }

    #[test]
    fn copy_method_admission_blocks_emulated_ctf_ops() {
        let now = Utc.with_ymd_and_hms(2026, 12, 7, 14, 0, 0).unwrap();
        for method_kind in ["merge", "split", "conversion", "redeem"] {
            let mut st = sample_trade(now);
            st.kind = method_kind.into();
            let r = CopyReactionEngine.decide(&ReactionPolicy::default(), &st);
            assert_eq!(r.action, "SKIP");
            assert_eq!(r.reason, "unsupported_protocol_method_for_order_copy");
            let m = CopyMethodAdmission.evaluate(method_kind, None);
            assert!(!m.allowed);
            assert_eq!(m.reason, "unsupported_protocol_method_for_order_copy");
        }
    }
}
