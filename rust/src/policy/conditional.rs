//! Autonomous conditional-strategy state machine with strict `false -> true` edge triggering,
//! sports event lifecycle gating (`SportsEventStatus`, `SportsEventEvidence`), and deterministic
//! SHA-256 `conditional_activation_id`.

use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::policy::domain::{
    ConditionalMarketEvidence, ConditionalSportRequirement, ConditionalStrategyPolicy,
    SportsEventEvidence, SportsEventMapping, SportsEventStatus, conditional_activation_id,
};

/// Closed evaluation states exposed by `ConditionalEvaluator` (`ConditionalTriggerStatus`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConditionalTriggerStatus {
    Disabled,
    Armed,
    Observing,
    Triggered,
    Consumed,
    Expired,
    Blocked,
}

impl ConditionalTriggerStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Armed => "armed",
            Self::Observing => "observing",
            Self::Triggered => "triggered",
            Self::Consumed => "consumed",
            Self::Expired => "expired",
            Self::Blocked => "blocked",
        }
    }
}

/// Durable trigger episode and activation watermark for one conditional task (`ConditionalTriggerState`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConditionalTriggerState {
    pub task_id: String,
    pub strategy_id: String,
    pub condition_true_since: Option<DateTime<Utc>>,
    /// Records whether the current uninterrupted `true` episode has already fired.
    /// Ensures a continuously `true` condition NEVER re-fires after `cooldown_seconds`
    /// until it first transitions `false -> true`!
    pub fired_on_current_edge: bool,
    pub activation_index: u64,
    pub last_activation_id: Option<String>,
    pub last_activation_true_since: Option<DateTime<Utc>>,
    pub last_fired_at: Option<DateTime<Utc>>,
    pub cooldown_until: Option<DateTime<Utc>>,
    pub one_shot_consumed: bool,
    pub last_evaluated_at: Option<DateTime<Utc>>,
    pub last_reason: String,
    pub last_evidence_hash: Option<String>,
    pub version: i64,
}

impl ConditionalTriggerState {
    #[must_use]
    pub fn initial(task_id: impl Into<String>, strategy_id: impl Into<String>) -> Self {
        Self {
            task_id: task_id.into(),
            strategy_id: strategy_id.into(),
            condition_true_since: None,
            fired_on_current_edge: false,
            activation_index: 0,
            last_activation_id: None,
            last_activation_true_since: None,
            last_fired_at: None,
            cooldown_until: None,
            one_shot_consumed: false,
            last_evaluated_at: None,
            last_reason: "never_evaluated".to_owned(),
            last_evidence_hash: None,
            version: 1,
        }
    }
}

/// Deterministic activation identity and evidence record (`ConditionalActivation`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConditionalActivation {
    pub activation_id: String,
    pub task_id: String,
    pub strategy_id: String,
    pub activation_index: u64,
    pub task_revision: i64,
    pub policy_hash: String,
    pub condition_true_since: DateTime<Utc>,
    pub evidence_hash: String,
    pub evidence: ConditionalMarketEvidence,
    pub claimed_at: DateTime<Utc>,
    pub cooldown_until: Option<DateTime<Utc>>,
    pub one_shot: bool,
}

/// Explicit state-machine result for one evidence observation (`ConditionalEvaluation`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConditionalEvaluation {
    pub status: ConditionalTriggerStatus,
    pub reason: String,
    pub state: ConditionalTriggerState,
    pub activation: Option<ConditionalActivation>,
    pub evidence_hash: Option<String>,
    pub value: Option<Decimal>,
}

impl ConditionalEvaluation {
    #[must_use]
    pub const fn activates(&self) -> bool {
        self.activation.is_some()
    }
}

/// Validate an explicit `SportsEventMapping` against `ConditionalStrategyPolicy`.
#[must_use]
pub fn sports_mapping_conflict_reason(
    policy: &ConditionalStrategyPolicy,
    mapping: Option<&SportsEventMapping>,
) -> Option<&'static str> {
    let Some(req) = &policy.sport else {
        return Some("sports_mapping_conflict");
    };
    let Some(m) = mapping else {
        return Some("sports_mapping_missing");
    };
    if m.strategy_id != policy.strategy_id
        || m.market_id != policy.market_id
        || m.token_id != policy.token_id
        || !m.outcome_label.eq_ignore_ascii_case(&policy.outcome_label)
        || !m
            .sports_market_type
            .eq_ignore_ascii_case(&req.sports_market_type)
    {
        return Some("sports_mapping_conflict");
    }
    None
}

/// Validate `SportsEventEvidence` (identity, source, freshness, lifecycle status, and schedule lag).
/// Blocks activation when `status` is `Suspended | Postponed | Ended | Cancelled`.
#[must_use]
pub fn sports_event_reason(
    policy: &ConditionalStrategyPolicy,
    mapping: Option<&SportsEventMapping>,
    event: Option<&SportsEventEvidence>,
    now: DateTime<Utc>,
) -> Option<&'static str> {
    let Some(req) = &policy.sport else {
        return Some("sports_mapping_conflict");
    };
    if let Some(m) = mapping
        && (m.strategy_id != policy.strategy_id
            || m.market_id != policy.market_id
            || m.token_id != policy.token_id
            || !m.outcome_label.eq_ignore_ascii_case(&policy.outcome_label)
            || !m
                .sports_market_type
                .eq_ignore_ascii_case(&req.sports_market_type))
    {
        return Some("sports_mapping_conflict");
    }
    let Some(ev) = event else {
        return Some("sports_event_evidence_missing");
    };
    if !ev.valid {
        return Some("sports_event_evidence_unknown");
    }
    if ev.market_id != policy.market_id
        || !ev
            .sports_market_type
            .eq_ignore_ascii_case(&req.sports_market_type)
    {
        return Some("sports_event_scope_mismatch");
    }
    if let Some(m) = mapping
        && (ev.event_id != m.event_id || ev.league_id != m.league_id)
    {
        return Some("sports_event_scope_mismatch");
    }
    if ev.source != req.event_state_source {
        return Some("sports_event_source_mismatch");
    }
    if ev.observed_at > now {
        return Some("sports_event_evidence_from_future");
    }
    if (now - ev.observed_at).num_seconds() > req.max_event_state_age_seconds {
        return Some("sports_event_evidence_stale");
    }
    if let Some(status_block) = ev.status.blocking_reason() {
        return Some(status_block);
    }
    sports_schedule_reason(ev, req)
}

fn sports_schedule_reason(
    event: &SportsEventEvidence,
    req: &ConditionalSportRequirement,
) -> Option<&'static str> {
    let lag = Duration::seconds(req.max_scheduled_start_lag_seconds.max(0));
    if event.status == SportsEventStatus::Scheduled
        && event.observed_at > event.scheduled_start_at + lag
    {
        return Some("sports_event_schedule_conflict");
    }
    if event.status == SportsEventStatus::Live && event.observed_at < event.scheduled_start_at - lag
    {
        return Some("sports_event_schedule_conflict");
    }
    None
}

/// Pure edge-triggered conditional strategy evaluator (`ConditionalEvaluator`).
#[derive(Debug, Clone, Copy, Default)]
pub struct ConditionalEvaluator;

/// Alias matching Python `ConditionalStrategyEvaluator`.
pub type ConditionalStrategyEvaluator = ConditionalEvaluator;

impl ConditionalEvaluator {
    #[must_use]
    pub fn blocked(
        &self,
        policy: &ConditionalStrategyPolicy,
        state: &ConditionalTriggerState,
        reason: &str,
        now: DateTime<Utc>,
    ) -> ConditionalEvaluation {
        let mut next_state = state.clone();
        next_state.strategy_id.clone_from(&policy.strategy_id);
        next_state.last_evaluated_at = Some(now);
        next_state.last_reason = reason.to_owned();
        let status = if reason == "conditional_window_expired" {
            ConditionalTriggerStatus::Expired
        } else {
            ConditionalTriggerStatus::Blocked
        };
        ConditionalEvaluation {
            status,
            reason: reason.to_owned(),
            state: next_state,
            activation: None,
            evidence_hash: None,
            value: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn evaluate(
        &self,
        policy: &ConditionalStrategyPolicy,
        state: &ConditionalTriggerState,
        evidence: Option<&ConditionalMarketEvidence>,
        now: DateTime<Utc>,
        task_revision: i64,
        policy_hash: &str,
        sports_mapping: Option<&SportsEventMapping>,
        sports_event: Option<&SportsEventEvidence>,
    ) -> ConditionalEvaluation {
        if !policy.enabled {
            let mut next_state = state.clone();
            next_state.strategy_id.clone_from(&policy.strategy_id);
            next_state.last_evaluated_at = Some(now);
            next_state.last_reason = "conditional_strategy_disabled".to_owned();
            return ConditionalEvaluation {
                status: ConditionalTriggerStatus::Disabled,
                reason: "conditional_strategy_disabled".to_owned(),
                state: next_state,
                activation: None,
                evidence_hash: None,
                value: None,
            };
        }

        if policy.window_expires_at.is_some_and(|exp| now >= exp) {
            let mut next_state = state.clone();
            next_state.strategy_id.clone_from(&policy.strategy_id);
            next_state.condition_true_since = None;
            next_state.fired_on_current_edge = false;
            next_state.last_evaluated_at = Some(now);
            next_state.last_reason = "conditional_window_expired".to_owned();
            return ConditionalEvaluation {
                status: ConditionalTriggerStatus::Expired,
                reason: "conditional_window_expired".to_owned(),
                state: next_state,
                activation: None,
                evidence_hash: None,
                value: None,
            };
        }

        // Sports lifecycle & mapping gate BEFORE market condition can fire.
        if policy.sport.is_some() {
            if let Some(reason) = sports_event_reason(policy, sports_mapping, sports_event, now) {
                return self.blocked(policy, state, reason, now);
            }
        } else if sports_mapping.is_some() || sports_event.is_some() {
            return self.blocked(policy, state, "sports_mapping_conflict", now);
        }

        let Some(ev) = evidence else {
            return self.blocked(policy, state, "conditional_evidence_missing", now);
        };
        if ev.market_id != policy.market_id || ev.token_id != policy.token_id {
            return self.blocked(policy, state, "conditional_evidence_scope_mismatch", now);
        }
        if let Err(book_reason) = ev.validate_book() {
            return self.blocked(policy, state, book_reason, now);
        }
        if ev.observed_at > now {
            return self.blocked(policy, state, "conditional_evidence_from_future", now);
        }
        let Some(condition) = &policy.condition else {
            return self.blocked(policy, state, "conditional_condition_missing", now);
        };
        if (now - ev.observed_at).num_seconds() > condition.max_evidence_age_seconds {
            return self.blocked(policy, state, "conditional_evidence_stale", now);
        }
        let value = match ev.metric_value(condition.metric) {
            Ok(v) => v,
            Err(metric_reason) => return self.blocked(policy, state, metric_reason, now),
        };

        let evidence_hash = ev.fingerprint();
        if !condition.matches(value) {
            // Condition evaluated FALSE -> clear current edge so a future `false -> true` transition can arm & fire!
            let reason = if state.condition_true_since.is_some() || state.fired_on_current_edge {
                "conditional_no_longer_true"
            } else {
                "conditional_condition_false"
            };
            let mut next_state = state.clone();
            next_state.strategy_id.clone_from(&policy.strategy_id);
            next_state.condition_true_since = None;
            next_state.fired_on_current_edge = false;
            next_state.last_evaluated_at = Some(now);
            next_state.last_reason = reason.to_owned();
            next_state.last_evidence_hash = Some(evidence_hash.clone());
            next_state.version = state.version.saturating_add(1);
            return ConditionalEvaluation {
                status: ConditionalTriggerStatus::Armed,
                reason: reason.to_owned(),
                state: next_state,
                activation: None,
                evidence_hash: Some(evidence_hash),
                value: Some(value),
            };
        }

        let true_since = state.condition_true_since.unwrap_or(now);

        // Edge-trigger lock: once fired on the current uninterrupted `true` edge, NEVER re-fire
        // even after `cooldown_seconds` elapses, until a `false` observation resets `fired_on_current_edge`!
        if state.fired_on_current_edge
            || (state.last_activation_id.is_some()
                && state.last_activation_true_since == Some(true_since))
        {
            let mut next_state = state.clone();
            next_state.strategy_id.clone_from(&policy.strategy_id);
            next_state.condition_true_since = Some(true_since);
            next_state.fired_on_current_edge = true;
            next_state.last_evaluated_at = Some(now);
            next_state.last_reason = "conditional_activation_already_consumed".to_owned();
            next_state.last_evidence_hash = Some(evidence_hash.clone());
            return ConditionalEvaluation {
                status: ConditionalTriggerStatus::Consumed,
                reason: "conditional_activation_already_consumed".to_owned(),
                state: next_state,
                activation: None,
                evidence_hash: Some(evidence_hash),
                value: Some(value),
            };
        }

        if state.one_shot_consumed {
            let mut next_state = state.clone();
            next_state.strategy_id.clone_from(&policy.strategy_id);
            next_state.condition_true_since = Some(true_since);
            next_state.last_evaluated_at = Some(now);
            next_state.last_reason = "conditional_one_shot_consumed".to_owned();
            next_state.last_evidence_hash = Some(evidence_hash.clone());
            return ConditionalEvaluation {
                status: ConditionalTriggerStatus::Consumed,
                reason: "conditional_one_shot_consumed".to_owned(),
                state: next_state,
                activation: None,
                evidence_hash: Some(evidence_hash),
                value: Some(value),
            };
        }

        if state.cooldown_until.is_some_and(|until| now < until) {
            let mut next_state = state.clone();
            next_state.strategy_id.clone_from(&policy.strategy_id);
            next_state.condition_true_since = Some(true_since);
            next_state.last_evaluated_at = Some(now);
            next_state.last_reason = "conditional_cooldown_active".to_owned();
            next_state.last_evidence_hash = Some(evidence_hash.clone());
            return ConditionalEvaluation {
                status: ConditionalTriggerStatus::Observing,
                reason: "conditional_cooldown_active".to_owned(),
                state: next_state,
                activation: None,
                evidence_hash: Some(evidence_hash),
                value: Some(value),
            };
        }

        if (now - true_since).num_seconds() < condition.timeframe_seconds {
            let mut next_state = state.clone();
            next_state.strategy_id.clone_from(&policy.strategy_id);
            next_state.condition_true_since = Some(true_since);
            next_state.last_evaluated_at = Some(now);
            next_state.last_reason = "conditional_timeframe_pending".to_owned();
            next_state.last_evidence_hash = Some(evidence_hash.clone());
            return ConditionalEvaluation {
                status: ConditionalTriggerStatus::Observing,
                reason: "conditional_timeframe_pending".to_owned(),
                state: next_state,
                activation: None,
                evidence_hash: Some(evidence_hash),
                value: Some(value),
            };
        }

        let activation_index = state.activation_index + 1;
        let activation_id = conditional_activation_id(
            &state.task_id,
            &policy.strategy_id,
            activation_index,
            true_since,
        );
        let cooldown_until = if policy.cooldown_seconds <= 0 {
            None
        } else {
            Some(now + Duration::seconds(policy.cooldown_seconds))
        };
        let activation = ConditionalActivation {
            activation_id: activation_id.clone(),
            task_id: state.task_id.clone(),
            strategy_id: policy.strategy_id.clone(),
            activation_index,
            task_revision,
            policy_hash: policy_hash.to_owned(),
            condition_true_since: true_since,
            evidence_hash: evidence_hash.clone(),
            evidence: ev.clone(),
            claimed_at: now,
            cooldown_until,
            one_shot: policy.one_shot,
        };
        let next_state = ConditionalTriggerState {
            task_id: state.task_id.clone(),
            strategy_id: policy.strategy_id.clone(),
            condition_true_since: Some(true_since),
            fired_on_current_edge: true,
            activation_index,
            last_activation_id: Some(activation_id),
            last_activation_true_since: Some(true_since),
            last_fired_at: Some(now),
            cooldown_until,
            one_shot_consumed: state.one_shot_consumed || policy.one_shot,
            last_evaluated_at: Some(now),
            last_reason: "conditional_activation_ready".to_owned(),
            last_evidence_hash: Some(evidence_hash.clone()),
            version: state.version.saturating_add(1),
        };
        ConditionalEvaluation {
            status: ConditionalTriggerStatus::Triggered,
            reason: "conditional_activation_ready".to_owned(),
            state: next_state,
            activation: Some(activation),
            evidence_hash: Some(evidence_hash),
            value: Some(value),
        }
    }
}
