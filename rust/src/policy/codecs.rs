//! Canonical policy codecs, strict JSON field allowlist, and SHA-256 policy fingerprints.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::str::FromStr;

use chrono::DateTime;
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::adapters::strict_json::parse_json_no_duplicate_keys;
use crate::error::{BotError, BotResult};
use crate::policy::domain::{
    CONDITIONAL_SPORT_SCHEMA, CONDITIONAL_STRATEGY_SCHEMA, ConditionalCondition, ConditionalMetric,
    ConditionalOperator, ConditionalSportRequirement, ConditionalStrategyPolicy, CopySideFilter,
    CopyTask, CopyTaskStatus, LimitFallbackPolicy, LimitOffset, LimitOffsetDirection,
    LimitOffsetMode, MonitoringMode, PriceOffsetDirection, PriceOffsetMode, ReactionPolicy,
    TaskCooldownPolicy, TaskDetectionMode, TaskExecutionPolicy, TaskFallbackPolicy,
    TaskLimitPolicy, TaskMarketFilter, TaskOrderType, TaskPricePolicy, TaskRunMode, TaskSchedule,
    TaskSizingMode, TaskSizingPolicy, TaskSpendPolicy, TaskTradePolicy, TaskTriggerPolicy,
};
use crate::policy::protective::{
    LayerTriggerKind, LayeredLevel, PendingLayerExit, ProtectiveRiskPolicy,
};

/// Canonical task-policy identity schema (`copy_task_policy_identity.v1`).
pub const TASK_POLICY_IDENTITY_SCHEMA: &str = "copy_task_policy_identity.v1";
/// Protective policy migration schema (`protective_policy_migration.v1`).
pub const PROTECTIVE_POLICY_MIGRATION_SCHEMA: &str = "protective_policy_migration.v1";
/// Durable pending/retired layer schema (`protective_exit_targets.v2`).
pub const PROTECTIVE_EXIT_TARGETS_V2_SCHEMA: &str = "protective_exit_targets.v2";

/// Render `serde_json::Value` identically to Python `json.dumps(v, sort_keys=True, separators=(",", ":"))`
/// (compact, sorted object keys, `\uXXXX` escaping for non-ASCII).
#[must_use]
pub fn canonical_json(value: &Value) -> String {
    let mut out = String::new();
    write_canonical_value(value, &mut out);
    out
}

fn write_canonical_value(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(n) => out.push_str(&n.to_string()),
        Value::String(s) => write_python_json_string(s, out),
        Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_canonical_value(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let sorted: BTreeMap<&str, &Value> = map.iter().map(|(k, v)| (k.as_str(), v)).collect();
            out.push('{');
            for (idx, (k, v)) in sorted.into_iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_python_json_string(k, out);
                out.push(':');
                write_canonical_value(v, out);
            }
            out.push('}');
        }
    }
}

fn write_python_json_string(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c if (c as u32) <= 0x7f => out.push(c),
            c if (c as u32) <= 0xffff => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => {
                let mut buf = [0_u16; 2];
                for unit in c.encode_utf16(&mut buf) {
                    let _ = write!(out, "\\u{unit:04x}");
                }
            }
        }
    }
    out.push('"');
}

/// Strict recursive field allowlist matching `CopyTaskConfigurationFields`.
pub fn validate_configuration_fields(config: &Map<String, Value>) -> BotResult<()> {
    const TOP_ALLOWED: &[&str] = &[
        "trade",
        "trigger",
        "spend",
        "price",
        "reaction",
        "market_filter",
        "schedule",
        "cooldown",
        "sizing",
        "limit",
        "protective_risk",
        "conditional",
        "task",
    ];
    check_keys(config, TOP_ALLOWED, "configuration")?;

    if let Some(v) = config.get("trade") {
        let obj = as_obj(v, "configuration.trade")?;
        check_keys(
            obj,
            &[
                "schema_version",
                "policy_version",
                "detection_mode",
                "run_mode",
                "fallback_policy",
                "execution_policy",
            ],
            "configuration.trade",
        )?;
        if let Some(ep) = obj.get("execution_policy") {
            check_keys(
                as_obj(ep, "configuration.trade.execution_policy")?,
                &["order_type"],
                "configuration.trade.execution_policy",
            )?;
        }
    }
    if let Some(v) = config.get("trigger") {
        check_keys(
            as_obj(v, "configuration.trigger")?,
            &["enabled", "min_notional", "max_notional"],
            "configuration.trigger",
        )?;
    }
    if let Some(v) = config.get("spend") {
        check_keys(
            as_obj(v, "configuration.spend")?,
            &[
                "enabled",
                "max_total",
                "max_daily",
                "max_per_market",
                "one_entry_per_market",
                "global_one_entry_per_market",
                "one_entry_per_sports_type",
            ],
            "configuration.spend",
        )?;
    }
    if let Some(v) = config.get("price") {
        check_keys(
            as_obj(v, "configuration.price")?,
            &[
                "enabled",
                "min_price",
                "max_price",
                "offset_mode",
                "offset_direction",
                "offset",
                "max_slippage_percent",
            ],
            "configuration.price",
        )?;
    }
    if let Some(v) = config.get("reaction") {
        check_keys(
            as_obj(v, "configuration.reaction")?,
            &[
                "enabled",
                "follow_buys",
                "copy_sells",
                "buy_on_sells",
                "counter_trade",
                "copy_side",
                "copy_merges",
                "copy_splits",
                "copy_conversions",
            ],
            "configuration.reaction",
        )?;
    }
    if let Some(v) = config.get("market_filter") {
        check_keys(
            as_obj(v, "configuration.market_filter")?,
            &[
                "enabled",
                "include_keywords",
                "exclude_keywords",
                "categories",
                "tokens",
                "timeframes",
                "min_liquidity_usdc",
                "min_volume_24h_usdc",
                "max_days_until_close",
                "allow_expired_unresolved",
            ],
            "configuration.market_filter",
        )?;
    }
    if let Some(v) = config.get("schedule") {
        check_keys(
            as_obj(v, "configuration.schedule")?,
            &["enabled", "timezone_name", "start", "end", "weekdays"],
            "configuration.schedule",
        )?;
    }
    if let Some(v) = config.get("cooldown")
        && !v.is_null()
    {
        check_keys(
            as_obj(v, "configuration.cooldown")?,
            &["enabled", "market_seconds", "task_seconds"],
            "configuration.cooldown",
        )?;
    }
    if let Some(v) = config.get("sizing")
        && !v.is_null()
    {
        check_keys(
            as_obj(v, "configuration.sizing")?,
            &[
                "enabled",
                "mode",
                "percentage",
                "fixed_amount",
                "trade_multiplier",
                "weighted_multiplier",
                "buy_min_amount",
                "buy_max_amount",
                "copyable_balance_percent",
                "proportional_balance_cap_enabled",
                "require_leader_balance",
                "strict_fixed_amount",
                "strict_exact_mirror",
            ],
            "configuration.sizing",
        )?;
    }
    if let Some(v) = config.get("limit")
        && !v.is_null()
    {
        let obj = as_obj(v, "configuration.limit")?;
        check_keys(
            obj,
            &[
                "enabled",
                "buy_offset",
                "sell_offset",
                "ttl_seconds",
                "max_quote_age_seconds",
                "post_only",
                "cancel_on_expiry",
                "fallback",
            ],
            "configuration.limit",
        )?;
        for off in ["buy_offset", "sell_offset"] {
            if let Some(ov) = obj.get(off) {
                check_keys(
                    as_obj(ov, off)?,
                    &["mode", "direction", "value"],
                    &format!("configuration.limit.{off}"),
                )?;
            }
        }
    }
    if let Some(v) = config.get("protective_risk")
        && !v.is_null()
    {
        let obj = as_obj(v, "configuration.protective_risk")?;
        check_keys(
            obj,
            &[
                "enabled",
                "stop_loss_percent",
                "stop_loss_price",
                "take_profit_percent",
                "take_profit_price",
                "trailing_stop_percent",
                "trailing_activation_gain_percent",
                "policy_schema_version",
                "layered_stop_loss",
                "layered_take_profit",
            ],
            "configuration.protective_risk",
        )?;
    }
    if let Some(v) = config.get("conditional")
        && !v.is_null()
    {
        let obj = as_obj(v, "configuration.conditional")?;
        check_keys(
            obj,
            &[
                "schema_version",
                "enabled",
                "strategy_id",
                "market_id",
                "token_id",
                "outcome_label",
                "condition",
                "entry_notional",
                "window_expires_at",
                "cooldown_seconds",
                "one_shot",
                "sport",
            ],
            "configuration.conditional",
        )?;
    }
    Ok(())
}

fn check_keys(obj: &Map<String, Value>, allowed: &[&str], path: &str) -> BotResult<()> {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(BotError::Policy(format!(
                "unknown policy configuration field: {path}.{key}"
            )));
        }
    }
    Ok(())
}

fn as_obj<'a>(value: &'a Value, path: &str) -> BotResult<&'a Map<String, Value>> {
    value
        .as_object()
        .ok_or_else(|| BotError::Policy(format!("{path} must be a JSON object")))
}

/// Codec for `ProtectiveRiskPolicy` and durable `DurableRiskLot` targets.
#[derive(Debug, Clone, Copy, Default)]
pub struct RiskLotCodec;

impl RiskLotCodec {
    #[must_use]
    pub fn encode_policy(&self, policy: &ProtectiveRiskPolicy) -> Value {
        let encode_level = |lvl: &LayeredLevel| -> Value {
            json!({
                "trigger_kind": lvl.trigger_kind().as_str(),
                "trigger_percent": lvl.trigger_percent.map(|d| d.to_string()),
                "trigger_price": lvl.trigger_price.map(|d| d.to_string()),
                "exit_fraction": lvl.exit_fraction.to_string(),
            })
        };
        json!({
            "enabled": policy.enabled,
            "stop_loss_percent": policy.stop_loss_percent.map(|d| d.to_string()),
            "stop_loss_price": policy.stop_loss_price.map(|d| d.to_string()),
            "take_profit_percent": policy.take_profit_percent.map(|d| d.to_string()),
            "take_profit_price": policy.take_profit_price.map(|d| d.to_string()),
            "trailing_stop_percent": policy.trailing_stop_percent.map(|d| d.to_string()),
            "trailing_activation_gain_percent": policy.trailing_activation_gain_percent.map(|d| d.to_string()),
            "policy_schema_version": policy.policy_schema_version,
            "layered_stop_loss": policy.layered_stop_loss.iter().map(encode_level).collect::<Vec<_>>(),
            "layered_take_profit": policy.layered_take_profit.iter().map(encode_level).collect::<Vec<_>>(),
        })
    }

    pub fn decode_policy(
        &self,
        payload: &Map<String, Value>,
        absent_version: i64,
    ) -> BotResult<ProtectiveRiskPolicy> {
        let version = match payload.get("policy_schema_version") {
            None | Some(Value::Null) => {
                if payload.is_empty() {
                    2
                } else {
                    absent_version
                }
            }
            Some(v) => v.as_i64().ok_or_else(|| {
                BotError::Policy("policy_schema_version must be an integer".into())
            })?,
        };
        let enabled = match payload.get("enabled") {
            None => true,
            Some(v) => v
                .as_bool()
                .ok_or_else(|| BotError::Policy("protective_risk.enabled must be bool".into()))?,
        };
        let policy = ProtectiveRiskPolicy {
            enabled,
            stop_loss_percent: opt_nonneg_decimal(payload, "stop_loss_percent")?,
            stop_loss_price: opt_nonneg_decimal(payload, "stop_loss_price")?,
            take_profit_percent: opt_nonneg_decimal(payload, "take_profit_percent")?,
            take_profit_price: opt_nonneg_decimal(payload, "take_profit_price")?,
            trailing_stop_percent: opt_nonneg_decimal(payload, "trailing_stop_percent")?,
            trailing_activation_gain_percent: opt_nonneg_decimal(
                payload,
                "trailing_activation_gain_percent",
            )?,
            layered_stop_loss: decode_levels(
                payload.get("layered_stop_loss"),
                "protective_risk.layered_stop_loss",
            )?,
            layered_take_profit: decode_levels(
                payload.get("layered_take_profit"),
                "protective_risk.layered_take_profit",
            )?,
            policy_schema_version: version,
        };
        policy.validate()?;
        Ok(policy)
    }

    #[must_use]
    pub fn encode_pending(pending: &[PendingLayerExit], retired: &[PendingLayerExit]) -> String {
        let active: Vec<Value> = pending
            .iter()
            .map(|p| {
                json!({
                    "level_id": p.level_id,
                    "remaining_shares": p.remaining_shares.to_string(),
                })
            })
            .collect();
        if retired.is_empty() {
            canonical_json(&Value::Array(active))
        } else {
            let ret: Vec<Value> = retired
                .iter()
                .map(|r| {
                    json!({
                        "level_id": r.level_id,
                        "remaining_shares": r.remaining_shares.to_string(),
                    })
                })
                .collect();
            canonical_json(&json!({
                "schema": PROTECTIVE_EXIT_TARGETS_V2_SCHEMA,
                "pending": active,
                "retired": ret,
            }))
        }
    }

    pub fn decode_exit_targets(
        raw_json: &str,
    ) -> BotResult<(Vec<PendingLayerExit>, Vec<PendingLayerExit>)> {
        let val = parse_json_no_duplicate_keys(raw_json.as_bytes(), 2 * 1024 * 1024)?;
        let parse_list = |v: &Value| -> BotResult<Vec<PendingLayerExit>> {
            let arr = v.as_array().ok_or_else(|| {
                BotError::Policy("pending_exits target list must be array".into())
            })?;
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let obj = as_obj(item, "pending_exits[]")?;
                let level_id = req_str(obj, "level_id")?;
                let remaining_shares = req_decimal(obj, "remaining_shares")?;
                out.push(PendingLayerExit {
                    level_id,
                    remaining_shares,
                });
            }
            Ok(out)
        };
        if let Some(obj) = val.as_object() {
            if obj.get("schema").and_then(Value::as_str) != Some(PROTECTIVE_EXIT_TARGETS_V2_SCHEMA)
            {
                return Err(BotError::Policy(
                    "Unknown protective exit target schema".into(),
                ));
            }
            let pending = obj
                .get("pending")
                .ok_or_else(|| BotError::Policy("missing pending list".into()))?;
            let retired = obj
                .get("retired")
                .ok_or_else(|| BotError::Policy("missing retired list".into()))?;
            Ok((parse_list(pending)?, parse_list(retired)?))
        } else {
            Ok((parse_list(&val)?, Vec::new()))
        }
    }
}

fn decode_levels(raw: Option<&Value>, path: &str) -> BotResult<Vec<LayeredLevel>> {
    let Some(v) = raw else {
        return Ok(Vec::new());
    };
    let arr = v
        .as_array()
        .ok_or_else(|| BotError::Policy(format!("{path} must be an array")))?;
    let mut levels = Vec::with_capacity(arr.len());
    for (idx, item) in arr.iter().enumerate() {
        let obj = as_obj(item, path)?;
        let kind = match obj.get("trigger_kind") {
            None | Some(Value::Null) => LayerTriggerKind::Percent,
            Some(kv) => LayerTriggerKind::from_str(
                kv.as_str()
                    .ok_or_else(|| BotError::Policy("trigger_kind must be string".into()))?,
            )?,
        };
        let contradictory = match kind {
            LayerTriggerKind::Percent => "trigger_price",
            LayerTriggerKind::Price => "trigger_percent",
        };
        if obj.get(contradictory).is_some_and(|cv| !cv.is_null()) {
            return Err(BotError::Policy(format!(
                "{path}[{idx}].{contradictory} conflicts with trigger_kind"
            )));
        }
        let trigger_percent = if kind == LayerTriggerKind::Percent {
            Some(req_decimal(obj, "trigger_percent")?)
        } else {
            None
        };
        let trigger_price = if kind == LayerTriggerKind::Price {
            Some(req_decimal(obj, "trigger_price")?)
        } else {
            None
        };
        let lvl = LayeredLevel {
            trigger_percent,
            exit_fraction: req_decimal(obj, "exit_fraction")?,
            trigger_price,
        };
        lvl.validate()?;
        levels.push(lvl);
    }
    Ok(levels)
}

/// Codec for `CopyTask` configurations with hash-critical section omissions.
#[derive(Debug, Clone, Copy, Default)]
pub struct CopyTaskCodec;

impl CopyTaskCodec {
    #[must_use]
    pub fn encode_configuration_value(&self, task: &CopyTask) -> Value {
        let mut schedule_map = Map::new();
        schedule_map.insert("enabled".into(), Value::Bool(task.schedule.enabled));
        schedule_map.insert(
            "timezone_name".into(),
            Value::String(task.schedule.timezone_name.clone()),
        );
        schedule_map.insert(
            "start".into(),
            Value::String(TaskSchedule::format_hh_mm(task.schedule.start)),
        );
        schedule_map.insert(
            "end".into(),
            Value::String(TaskSchedule::format_hh_mm(task.schedule.end)),
        );
        if let Some(days) = &task.schedule.weekdays {
            schedule_map.insert(
                "weekdays".into(),
                Value::Array(days.iter().map(|&d| json!(d)).collect()),
            );
        }

        let mut root = Map::new();
        root.insert(
            "trade".into(),
            json!({
                "schema_version": task.trade.schema_version,
                "policy_version": task.trade.policy_version,
                "detection_mode": task.trade.detection_mode.as_wire_str(),
                "run_mode": task.trade.run_mode.as_str(),
                "fallback_policy": task.trade.fallback_policy.as_str(),
                "execution_policy": {
                    "order_type": task.trade.execution_policy.order_type.as_str(),
                },
            }),
        );
        root.insert(
            "protective_risk".into(),
            RiskLotCodec.encode_policy(&task.protective_risk),
        );
        root.insert(
            "trigger".into(),
            json!({
                "enabled": task.trigger.enabled,
                "min_notional": task.trigger.min_notional.to_string(),
                "max_notional": task.trigger.max_notional.to_string(),
            }),
        );
        root.insert(
            "spend".into(),
            json!({
                "enabled": task.spend.enabled,
                "max_total": task.spend.max_total.to_string(),
                "max_daily": task.spend.max_daily.to_string(),
                "max_per_market": task.spend.max_per_market.to_string(),
                "one_entry_per_market": task.spend.one_entry_per_market,
                "global_one_entry_per_market": task.spend.global_one_entry_per_market,
                "one_entry_per_sports_type": task.spend.one_entry_per_sports_type,
            }),
        );
        root.insert(
            "price".into(),
            json!({
                "enabled": task.price.enabled,
                "min_price": task.price.min_price.to_string(),
                "max_price": task.price.max_price.to_string(),
                "offset_mode": task.price.offset_mode.as_str(),
                "offset_direction": task.price.offset_direction.as_str(),
                "offset": task.price.offset.to_string(),
                "max_slippage_percent": task.price.max_slippage_percent.to_string(),
            }),
        );
        root.insert(
            "reaction".into(),
            json!({
                "enabled": task.reaction.enabled,
                "follow_buys": task.reaction.follow_buys,
                "copy_sells": task.reaction.copy_sells,
                "buy_on_sells": task.reaction.buy_on_sells,
                "counter_trade": task.reaction.counter_trade,
                "copy_side": task.reaction.copy_side.as_str(),
                "copy_merges": task.reaction.copy_merges,
                "copy_splits": task.reaction.copy_splits,
                "copy_conversions": task.reaction.copy_conversions,
            }),
        );
        root.insert(
            "market_filter".into(),
            json!({
                "enabled": task.market_filter.enabled,
                "include_keywords": task.market_filter.include_keywords,
                "exclude_keywords": task.market_filter.exclude_keywords,
                "categories": task.market_filter.categories,
                "tokens": task.market_filter.tokens,
                "timeframes": task.market_filter.timeframes,
                "min_liquidity_usdc": task.market_filter.min_liquidity_usdc.to_string(),
                "min_volume_24h_usdc": task.market_filter.min_volume_24h_usdc.to_string(),
                "max_days_until_close": task.market_filter.max_days_until_close.to_string(),
                "allow_expired_unresolved": task.market_filter.allow_expired_unresolved,
            }),
        );
        root.insert("schedule".into(), Value::Object(schedule_map));

        // Hash-critical omission #1: omit `cooldown` when equal to default!
        if task.cooldown != TaskCooldownPolicy::default() {
            root.insert(
                "cooldown".into(),
                json!({
                    "enabled": task.cooldown.enabled,
                    "market_seconds": task.cooldown.market_seconds,
                    "task_seconds": task.cooldown.task_seconds,
                }),
            );
        }

        root.insert(
            "limit".into(),
            json!({
                "enabled": task.limit.enabled,
                "buy_offset": {
                    "mode": task.limit.buy_offset.mode.as_str(),
                    "direction": task.limit.buy_offset.direction.as_str(),
                    "value": task.limit.buy_offset.value.to_string(),
                },
                "sell_offset": {
                    "mode": task.limit.sell_offset.mode.as_str(),
                    "direction": task.limit.sell_offset.direction.as_str(),
                    "value": task.limit.sell_offset.value.to_string(),
                },
                "ttl_seconds": task.limit.ttl_seconds,
                "max_quote_age_seconds": task.limit.max_quote_age_seconds,
                "post_only": task.limit.post_only,
                "cancel_on_expiry": task.limit.cancel_on_expiry,
                "fallback": task.limit.fallback.as_str(),
            }),
        );

        // Hash-critical omission #2: omit `conditional` when `enabled == false`!
        if task.conditional.enabled {
            let mut cond = Map::new();
            cond.insert(
                "schema_version".into(),
                Value::String(task.conditional.schema_version.clone()),
            );
            cond.insert("enabled".into(), Value::Bool(task.conditional.enabled));
            cond.insert(
                "strategy_id".into(),
                Value::String(task.conditional.strategy_id.clone()),
            );
            cond.insert(
                "market_id".into(),
                Value::String(task.conditional.market_id.clone()),
            );
            cond.insert(
                "token_id".into(),
                Value::String(task.conditional.token_id.clone()),
            );
            cond.insert(
                "outcome_label".into(),
                Value::String(task.conditional.outcome_label.clone()),
            );
            cond.insert(
                "condition".into(),
                match &task.conditional.condition {
                    None => Value::Null,
                    Some(c) => json!({
                        "metric": c.metric.as_str(),
                        "operator": c.operator.as_str(),
                        "threshold": c.threshold.to_string(),
                        "timeframe_seconds": c.timeframe_seconds,
                        "max_evidence_age_seconds": c.max_evidence_age_seconds,
                    }),
                },
            );
            cond.insert(
                "entry_notional".into(),
                Value::String(task.conditional.entry_notional.to_string()),
            );
            cond.insert(
                "window_expires_at".into(),
                match task.conditional.window_expires_at {
                    None => Value::Null,
                    Some(dt) => Value::String(dt.to_rfc3339()),
                },
            );
            cond.insert(
                "cooldown_seconds".into(),
                json!(task.conditional.cooldown_seconds),
            );
            cond.insert("one_shot".into(), Value::Bool(task.conditional.one_shot));
            if let Some(sport) = &task.conditional.sport {
                cond.insert(
                    "sport".into(),
                    json!({
                        "schema_version": sport.schema_version,
                        "event_state_source": sport.event_state_source,
                        "sports_market_type": sport.sports_market_type,
                        "max_event_state_age_seconds": sport.max_event_state_age_seconds,
                        "max_scheduled_start_lag_seconds": sport.max_scheduled_start_lag_seconds,
                    }),
                );
            }
            root.insert("conditional".into(), Value::Object(cond));
        }

        root.insert(
            "sizing".into(),
            json!({
                "enabled": task.sizing.enabled,
                "mode": task.sizing.mode.as_str(),
                "percentage": task.sizing.percentage.to_string(),
                "fixed_amount": task.sizing.fixed_amount.to_string(),
                "trade_multiplier": task.sizing.trade_multiplier.to_string(),
                "weighted_multiplier": task.sizing.weighted_multiplier.to_string(),
                "buy_min_amount": task.sizing.buy_min_amount.to_string(),
                "buy_max_amount": task.sizing.buy_max_amount.to_string(),
                "copyable_balance_percent": task.sizing.copyable_balance_percent.to_string(),
                "proportional_balance_cap_enabled": task.sizing.proportional_balance_cap_enabled,
                "require_leader_balance": task.sizing.require_leader_balance,
                "strict_fixed_amount": task.sizing.strict_fixed_amount,
                "strict_exact_mirror": task.sizing.strict_exact_mirror,
            }),
        );

        Value::Object(root)
    }

    #[must_use]
    pub fn encode_configuration(&self, task: &CopyTask) -> String {
        canonical_json(&self.encode_configuration_value(task))
    }

    pub fn decode_row(&self, row: &Map<String, Value>) -> BotResult<CopyTask> {
        let cfg_val = match row.get("configuration") {
            Some(Value::String(s)) => parse_json_no_duplicate_keys(s.as_bytes(), 2 * 1024 * 1024)?,
            Some(v @ Value::Object(_)) => v.clone(),
            _ => {
                return Err(BotError::Policy(
                    "copy task configuration must be a JSON object or string".into(),
                ));
            }
        };
        let cfg = as_obj(&cfg_val, "configuration")?;
        validate_configuration_fields(cfg)?;

        let trade = match cfg.get("trade") {
            None => TaskTradePolicy::default(),
            Some(tv) => {
                let tobj = as_obj(tv, "configuration.trade")?;
                let ep = as_obj(
                    tobj.get("execution_policy")
                        .ok_or_else(|| BotError::Policy("missing trade.execution_policy".into()))?,
                    "configuration.trade.execution_policy",
                )?;
                let tp = TaskTradePolicy {
                    schema_version: req_str(tobj, "schema_version")?,
                    policy_version: req_str(tobj, "policy_version")?,
                    detection_mode: TaskDetectionMode::from_str(&req_str(tobj, "detection_mode")?)?,
                    run_mode: TaskRunMode::from_str(&req_str(tobj, "run_mode")?)?,
                    fallback_policy: TaskFallbackPolicy::from_str(&req_str(
                        tobj,
                        "fallback_policy",
                    )?)?,
                    execution_policy: TaskExecutionPolicy {
                        order_type: TaskOrderType::from_str(&req_str(ep, "order_type")?)?,
                    },
                };
                tp.validate()?;
                tp
            }
        };

        let trig = req_obj(cfg, "trigger")?;
        let spend = req_obj(cfg, "spend")?;
        let price = req_obj(cfg, "price")?;
        let reaction = req_obj(cfg, "reaction")?;
        let mf = req_obj(cfg, "market_filter")?;
        let sched = req_obj(cfg, "schedule")?;

        let weekdays = match sched.get("weekdays") {
            None => None,
            Some(wv) => {
                let arr = wv.as_array().ok_or_else(|| {
                    BotError::Policy("schedule.weekdays must be integer array".into())
                })?;
                let mut days = Vec::with_capacity(arr.len());
                for d in arr {
                    let v = d.as_u64().ok_or_else(|| {
                        BotError::Policy("schedule.weekdays item must be int".into())
                    })?;
                    let day = u8::try_from(v).map_err(|_| {
                        BotError::Policy("schedule.weekdays item out of range".into())
                    })?;
                    days.push(day);
                }
                Some(days)
            }
        };
        let schedule = TaskSchedule::new(
            req_bool(sched, "enabled")?,
            req_str(sched, "timezone_name")?,
            TaskSchedule::parse_hh_mm(&req_str(sched, "start")?, true)?,
            TaskSchedule::parse_hh_mm(&req_str(sched, "end")?, true)?,
            weekdays,
        )?;

        let cooldown = match cfg.get("cooldown") {
            None | Some(Value::Null) => TaskCooldownPolicy::default(),
            Some(cv) => {
                let cobj = as_obj(cv, "configuration.cooldown")?;
                let cp = TaskCooldownPolicy {
                    enabled: req_bool(cobj, "enabled")?,
                    market_seconds: req_i64(cobj, "market_seconds")?,
                    task_seconds: req_i64(cobj, "task_seconds")?,
                };
                cp.validate()?;
                cp
            }
        };

        let limit = match cfg.get("limit") {
            None | Some(Value::Null) => TaskLimitPolicy::default(),
            Some(lv) => {
                let lobj = as_obj(lv, "configuration.limit")?;
                let buy = req_obj(lobj, "buy_offset")?;
                let sell = req_obj(lobj, "sell_offset")?;
                TaskLimitPolicy {
                    enabled: req_bool(lobj, "enabled")?,
                    buy_offset: LimitOffset {
                        mode: LimitOffsetMode::from_str(&req_str(buy, "mode")?)?,
                        direction: LimitOffsetDirection::from_str(&req_str(buy, "direction")?)?,
                        value: req_decimal(buy, "value")?,
                    },
                    sell_offset: LimitOffset {
                        mode: LimitOffsetMode::from_str(&req_str(sell, "mode")?)?,
                        direction: LimitOffsetDirection::from_str(&req_str(sell, "direction")?)?,
                        value: req_decimal(sell, "value")?,
                    },
                    ttl_seconds: req_i64(lobj, "ttl_seconds")?,
                    max_quote_age_seconds: req_i64(lobj, "max_quote_age_seconds")?,
                    post_only: req_bool(lobj, "post_only")?,
                    cancel_on_expiry: req_bool(lobj, "cancel_on_expiry")?,
                    fallback: LimitFallbackPolicy::from_str(&req_str(lobj, "fallback")?)?,
                }
            }
        };

        let sizing_mode_col = req_str(row, "sizing_mode")?;
        let parsed_sizing_col = TaskSizingMode::from_str(&sizing_mode_col)?;
        let sizing = match cfg.get("sizing") {
            None | Some(Value::Null) => TaskSizingPolicy {
                mode: parsed_sizing_col,
                ..TaskSizingPolicy::default()
            },
            Some(sv) => {
                let sobj = as_obj(sv, "configuration.sizing")?;
                let sp = TaskSizingPolicy {
                    enabled: req_bool(sobj, "enabled")?,
                    mode: TaskSizingMode::from_str(&req_str(sobj, "mode")?)?,
                    percentage: req_decimal(sobj, "percentage")?,
                    fixed_amount: req_decimal(sobj, "fixed_amount")?,
                    trade_multiplier: req_decimal(sobj, "trade_multiplier")?,
                    weighted_multiplier: req_decimal(sobj, "weighted_multiplier")?,
                    buy_min_amount: req_decimal(sobj, "buy_min_amount")?,
                    buy_max_amount: req_decimal(sobj, "buy_max_amount")?,
                    copyable_balance_percent: req_decimal(sobj, "copyable_balance_percent")?,
                    proportional_balance_cap_enabled: req_bool(
                        sobj,
                        "proportional_balance_cap_enabled",
                    )?,
                    require_leader_balance: req_bool(sobj, "require_leader_balance")?,
                    strict_fixed_amount: req_bool(sobj, "strict_fixed_amount")?,
                    strict_exact_mirror: req_bool(sobj, "strict_exact_mirror")?,
                };
                sp.validate()?;
                sp
            }
        };

        let empty_map = Map::new();
        let prot_obj = match cfg.get("protective_risk") {
            None | Some(Value::Null) => &empty_map,
            Some(pv) => as_obj(pv, "configuration.protective_risk")?,
        };
        let protective_risk = RiskLotCodec.decode_policy(prot_obj, 2)?;

        let conditional = match cfg.get("conditional") {
            None | Some(Value::Null) => ConditionalStrategyPolicy::default(),
            Some(cv) => decode_conditional(as_obj(cv, "configuration.conditional")?)?,
        };
        let normalized_sizing_mode = sizing.mode.as_str().to_owned();
        let task = CopyTask {
            task_id: req_str(row, "task_id")?,
            name: req_str(row, "name")?,
            leader_wallet: req_str(row, "leader_wallet")?,
            follower_account: req_str(row, "follower_account")?,
            status: CopyTaskStatus::from_str(&req_str(row, "status")?)?,
            monitoring_mode: MonitoringMode::from_str(&req_str(row, "monitoring_mode")?)?,
            trade,
            trigger: TaskTriggerPolicy {
                enabled: req_bool(trig, "enabled")?,
                min_notional: req_decimal(trig, "min_notional")?,
                max_notional: req_decimal(trig, "max_notional")?,
            },
            spend: TaskSpendPolicy {
                enabled: req_bool(spend, "enabled")?,
                max_total: req_decimal(spend, "max_total")?,
                max_daily: req_decimal(spend, "max_daily")?,
                max_per_market: req_decimal(spend, "max_per_market")?,
                one_entry_per_market: req_bool(spend, "one_entry_per_market")?,
                global_one_entry_per_market: req_bool(spend, "global_one_entry_per_market")?,
                one_entry_per_sports_type: opt_bool(spend, "one_entry_per_sports_type", false)?,
            },
            price: TaskPricePolicy {
                enabled: req_bool(price, "enabled")?,
                min_price: req_decimal(price, "min_price")?,
                max_price: req_decimal(price, "max_price")?,
                offset_mode: PriceOffsetMode::from_str(&req_str(price, "offset_mode")?)?,
                offset_direction: PriceOffsetDirection::from_str(&req_str(
                    price,
                    "offset_direction",
                )?)?,
                offset: req_decimal(price, "offset")?,
                max_slippage_percent: req_decimal(price, "max_slippage_percent")?,
            },
            reaction: ReactionPolicy {
                enabled: req_bool(reaction, "enabled")?,
                follow_buys: req_bool(reaction, "follow_buys")?,
                copy_sells: req_bool(reaction, "copy_sells")?,
                buy_on_sells: req_bool(reaction, "buy_on_sells")?,
                counter_trade: req_bool(reaction, "counter_trade")?,
                copy_side: CopySideFilter::from_str(&req_str(reaction, "copy_side")?)?,
                copy_merges: req_bool(reaction, "copy_merges")?,
                copy_splits: req_bool(reaction, "copy_splits")?,
                copy_conversions: req_bool(reaction, "copy_conversions")?,
            },
            market_filter: TaskMarketFilter {
                enabled: req_bool(mf, "enabled")?,
                include_keywords: req_str_list(mf, "include_keywords")?,
                exclude_keywords: req_str_list(mf, "exclude_keywords")?,
                categories: req_str_list(mf, "categories")?,
                tokens: opt_str_list(mf, "tokens")?,
                timeframes: opt_str_list(mf, "timeframes")?,
                min_liquidity_usdc: opt_decimal_default(mf, "min_liquidity_usdc", Decimal::ZERO)?,
                min_volume_24h_usdc: opt_decimal_default(mf, "min_volume_24h_usdc", Decimal::ZERO)?,
                max_days_until_close: req_decimal(mf, "max_days_until_close")?,
                allow_expired_unresolved: req_bool(mf, "allow_expired_unresolved")?,
            }
            .normalized(),
            schedule,
            cooldown,
            sizing,
            limit,
            protective_risk,
            conditional,
            sizing_mode: normalized_sizing_mode,
            version: req_i64(row, "version")?,
            notifications_muted: req_bool(row, "notifications_muted")?,
        };
        task.validate()?;
        Ok(task)
    }
}

fn decode_conditional(obj: &Map<String, Value>) -> BotResult<ConditionalStrategyPolicy> {
    let schema_version = req_str(obj, "schema_version")?;
    if schema_version != CONDITIONAL_STRATEGY_SCHEMA {
        return Err(BotError::Policy(
            "unsupported conditional strategy schema version".into(),
        ));
    }
    let condition = match obj.get("condition") {
        None | Some(Value::Null) => None,
        Some(cv) => {
            let cobj = as_obj(cv, "conditional.condition")?;
            Some(ConditionalCondition {
                metric: ConditionalMetric::from_str(&req_str(cobj, "metric")?)?,
                operator: ConditionalOperator::from_str(&req_str(cobj, "operator")?)?,
                threshold: req_decimal(cobj, "threshold")?,
                timeframe_seconds: req_i64(cobj, "timeframe_seconds")?,
                max_evidence_age_seconds: req_i64(cobj, "max_evidence_age_seconds")?,
            })
        }
    };
    let window_expires_at = match obj.get("window_expires_at") {
        None | Some(Value::Null) => None,
        Some(wv) => {
            let s = wv
                .as_str()
                .ok_or_else(|| BotError::Policy("window_expires_at must be ISO string".into()))?;
            let dt = DateTime::parse_from_rfc3339(s)
                .map_err(|e| BotError::Policy(format!("invalid window_expires_at: {e}")))?;
            Some(dt.with_timezone(&chrono::Utc))
        }
    };
    let sport = match obj.get("sport") {
        None | Some(Value::Null) => None,
        Some(sv) => {
            let sobj = as_obj(sv, "conditional.sport")?;
            let sv_ver = req_str(sobj, "schema_version")?;
            if sv_ver != CONDITIONAL_SPORT_SCHEMA {
                return Err(BotError::Policy(
                    "unsupported conditional sport schema version".into(),
                ));
            }
            Some(ConditionalSportRequirement {
                schema_version: sv_ver,
                event_state_source: req_str(sobj, "event_state_source")?,
                sports_market_type: req_str(sobj, "sports_market_type")?.to_lowercase(),
                max_event_state_age_seconds: req_i64(sobj, "max_event_state_age_seconds")?,
                max_scheduled_start_lag_seconds: req_i64(sobj, "max_scheduled_start_lag_seconds")?,
            })
        }
    };
    Ok(ConditionalStrategyPolicy {
        schema_version,
        enabled: req_bool(obj, "enabled")?,
        strategy_id: req_str_allow_empty(obj, "strategy_id")?,
        market_id: req_str_allow_empty(obj, "market_id")?,
        token_id: req_str_allow_empty(obj, "token_id")?,
        outcome_label: req_str(obj, "outcome_label")?,
        condition,
        entry_notional: req_decimal(obj, "entry_notional")?,
        window_expires_at,
        cooldown_seconds: req_i64(obj, "cooldown_seconds")?,
        one_shot: req_bool(obj, "one_shot")?,
        sport,
    })
}

/// Canonical task policy payload (`{"schema": "copy_task_policy_identity.v1", "configuration": ...}`).
#[must_use]
pub fn task_policy_payload(task: &CopyTask) -> Value {
    json!({
        "schema": TASK_POLICY_IDENTITY_SCHEMA,
        "configuration": CopyTaskCodec.encode_configuration_value(task),
    })
}

/// Canonical lowercase SHA-256 hex digest of a `CopyTask`'s policy configuration.
#[must_use]
pub fn task_policy_fingerprint(task: &CopyTask) -> String {
    let encoded = canonical_json(&task_policy_payload(task));
    let mut hasher = Sha256::new();
    hasher.update(encoded.as_bytes());
    hex::encode(hasher.finalize())
}

/// Canonical lowercase SHA-256 hex digest of a `ProtectiveRiskPolicy`.
#[must_use]
pub fn protective_policy_fingerprint(policy: &ProtectiveRiskPolicy) -> String {
    let encoded = canonical_json(&RiskLotCodec.encode_policy(policy));
    let mut hasher = Sha256::new();
    hasher.update(encoded.as_bytes());
    hex::encode(hasher.finalize())
}

/// Upgrade a legacy `policy_schema_version == 1` policy to `2` preserving exact behavior.
pub fn upgrade_legacy_policy(policy: &ProtectiveRiskPolicy) -> BotResult<ProtectiveRiskPolicy> {
    if policy.policy_schema_version == 2 {
        return Ok(policy.clone());
    }
    if policy.policy_schema_version != 1 {
        return Err(BotError::Policy(
            "unsupported protective policy schema version".into(),
        ));
    }
    let mut upgraded = policy.clone();
    upgraded.policy_schema_version = 2;
    upgraded.validate()?;
    Ok(upgraded)
}

fn req_obj<'a>(source: &'a Map<String, Value>, name: &str) -> BotResult<&'a Map<String, Value>> {
    let v = source
        .get(name)
        .ok_or_else(|| BotError::Policy(format!("missing object field: {name}")))?;
    as_obj(v, name)
}

fn req_str(source: &Map<String, Value>, name: &str) -> BotResult<String> {
    let s = source
        .get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| BotError::Policy(format!("field {name} must be non-empty string")))?;
    if s.trim().is_empty() {
        return Err(BotError::Policy(format!(
            "field {name} must be non-empty string"
        )));
    }
    Ok(s.to_owned())
}

fn req_str_allow_empty(source: &Map<String, Value>, name: &str) -> BotResult<String> {
    source
        .get(name)
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .ok_or_else(|| BotError::Policy(format!("field {name} must be string")))
}

fn req_bool(source: &Map<String, Value>, name: &str) -> BotResult<bool> {
    source
        .get(name)
        .and_then(Value::as_bool)
        .ok_or_else(|| BotError::Policy(format!("field {name} must be boolean")))
}

fn opt_bool(source: &Map<String, Value>, name: &str, default: bool) -> BotResult<bool> {
    match source.get(name) {
        None => Ok(default),
        Some(v) => v
            .as_bool()
            .ok_or_else(|| BotError::Policy(format!("field {name} must be boolean"))),
    }
}

fn req_i64(source: &Map<String, Value>, name: &str) -> BotResult<i64> {
    match source.get(name) {
        Some(Value::Number(n)) => n
            .as_i64()
            .ok_or_else(|| BotError::Policy(format!("field {name} must be integer"))),
        Some(Value::String(s)) => s
            .parse::<i64>()
            .map_err(|_| BotError::Policy(format!("field {name} must be integer"))),
        _ => Err(BotError::Policy(format!("field {name} must be integer"))),
    }
}

fn req_decimal(source: &Map<String, Value>, name: &str) -> BotResult<Decimal> {
    let raw = match source.get(name) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => return Err(BotError::Policy(format!("field {name} must be decimal"))),
    };
    Decimal::from_str_exact(&raw)
        .or_else(|_| Decimal::from_str(&raw))
        .map_err(|_| BotError::Policy(format!("invalid decimal in {name}: {raw}")))
}

fn opt_decimal_default(
    source: &Map<String, Value>,
    name: &str,
    default: Decimal,
) -> BotResult<Decimal> {
    if !source.contains_key(name) {
        return Ok(default);
    }
    req_decimal(source, name)
}

fn opt_nonneg_decimal(source: &Map<String, Value>, name: &str) -> BotResult<Option<Decimal>> {
    match source.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => {
            let d = req_decimal(source, name)?;
            if d < Decimal::ZERO {
                return Err(BotError::Policy(format!("{name} must be non-negative")));
            }
            Ok(Some(d))
        }
    }
}

fn req_str_list(source: &Map<String, Value>, name: &str) -> BotResult<Vec<String>> {
    let arr = source
        .get(name)
        .and_then(Value::as_array)
        .ok_or_else(|| BotError::Policy(format!("field {name} must be string list")))?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item
            .as_str()
            .ok_or_else(|| BotError::Policy(format!("field {name} must contain strings")))?;
        out.push(s.to_owned());
    }
    Ok(out)
}

fn opt_str_list(source: &Map<String, Value>, name: &str) -> BotResult<Vec<String>> {
    if !source.contains_key(name) {
        return Ok(Vec::new());
    }
    req_str_list(source, name)
}
