//! Immutable domain models of the copy policy.

use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;

use chrono::{
    DateTime, Datelike, Duration, LocalResult, NaiveDate, NaiveTime, Offset, TimeZone, Timelike,
    Utc,
};
use chrono_tz::Tz;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{BotError, BotResult};
use crate::policy::protective::ProtectiveRiskPolicy;

/// Durable trade schema version.
pub const TRADE_SCHEMA_VERSION: &str = "1.0.0";
/// Decoupled durable trade policy version (preserved across compatible library updates).
pub const TRADE_POLICY_VERSION: &str = "0.3.0";
/// Runtime capability negotiation version.
pub const TRADE_CAPABILITY_VERSION: &str = "1.3.0";
/// Conditional strategy schema version.
pub const CONDITIONAL_STRATEGY_SCHEMA: &str = "conditional_strategy.v1";
/// Conditional sport requirement schema version.
pub const CONDITIONAL_SPORT_SCHEMA: &str = "conditional_sport.v1";

/// Task detection mode (retains historical `"lighting"` wire spelling for hash stability).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TaskDetectionMode {
    #[serde(rename = "standard")]
    Standard,
    #[serde(rename = "lighting", alias = "lightning")]
    Lightning,
}

impl TaskDetectionMode {
    #[must_use]
    pub const fn as_wire_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Lightning => "lighting",
        }
    }
}

impl FromStr for TaskDetectionMode {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "standard" => Ok(Self::Standard),
            "lighting" | "lightning" => Ok(Self::Lightning),
            other => Err(BotError::Policy(format!(
                "unsupported TaskDetectionMode: {other}"
            ))),
        }
    }
}

/// Financial side-effect mode for one task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskRunMode {
    Monitor,
    Paper,
    Live,
}

impl TaskRunMode {
    /// Whether a task of this mode sends orders in an engine that is live or not. Monitoring never
    /// does.
    #[must_use]
    pub const fn sends_orders(self, engine_is_live: bool) -> bool {
        match self {
            Self::Monitor => false,
            Self::Paper => !engine_is_live,
            Self::Live => engine_is_live,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Monitor => "monitor",
            Self::Paper => "paper",
            Self::Live => "live",
        }
    }
}

impl FromStr for TaskRunMode {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "monitor" => Ok(Self::Monitor),
            "paper" => Ok(Self::Paper),
            "live" => Ok(Self::Live),
            other => Err(BotError::Policy(format!(
                "unsupported TaskRunMode: {other}"
            ))),
        }
    }
}

/// Fallback behavior when Lightning detection is unavailable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskFallbackPolicy {
    DegradeToStandard,
    Pause,
}

impl TaskFallbackPolicy {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DegradeToStandard => "degrade_to_standard",
            Self::Pause => "pause",
        }
    }
}

impl FromStr for TaskFallbackPolicy {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "degrade_to_standard" => Ok(Self::DegradeToStandard),
            "pause" => Ok(Self::Pause),
            other => Err(BotError::Policy(format!(
                "unsupported TaskFallbackPolicy: {other}"
            ))),
        }
    }
}

/// Requested execution order strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskOrderType {
    Market,
    Limit,
}

impl TaskOrderType {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Market => "market",
            Self::Limit => "limit",
        }
    }
}

impl FromStr for TaskOrderType {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "market" => Ok(Self::Market),
            "limit" => Ok(Self::Limit),
            other => Err(BotError::Policy(format!(
                "unsupported TaskOrderType: {other}"
            ))),
        }
    }
}

/// Execution strategy sub-object inside `TaskTradePolicy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskExecutionPolicy {
    pub order_type: TaskOrderType,
}

impl Default for TaskExecutionPolicy {
    fn default() -> Self {
        Self {
            order_type: TaskOrderType::Market,
        }
    }
}

/// Versioned independent task axes (`trade` configuration section).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskTradePolicy {
    pub schema_version: String,
    pub policy_version: String,
    pub detection_mode: TaskDetectionMode,
    pub run_mode: TaskRunMode,
    pub fallback_policy: TaskFallbackPolicy,
    pub execution_policy: TaskExecutionPolicy,
}

impl Default for TaskTradePolicy {
    fn default() -> Self {
        Self {
            schema_version: TRADE_SCHEMA_VERSION.to_owned(),
            policy_version: TRADE_POLICY_VERSION.to_owned(),
            detection_mode: TaskDetectionMode::Standard,
            run_mode: TaskRunMode::Paper,
            fallback_policy: TaskFallbackPolicy::DegradeToStandard,
            execution_policy: TaskExecutionPolicy::default(),
        }
    }
}

impl TaskTradePolicy {
    pub fn validate(&self) -> BotResult<()> {
        if self.schema_version != TRADE_SCHEMA_VERSION {
            return Err(BotError::Policy(
                "unsupported Trade task schema version".into(),
            ));
        }
        if self.policy_version != TRADE_POLICY_VERSION {
            return Err(BotError::Policy("unsupported Trade policy version".into()));
        }
        Ok(())
    }
}

/// Runtime capability gate (`TaskRuntimeSupport`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskRuntimeSupport {
    pub run_mode: TaskRunMode,
    pub target_limit_enabled: bool,
    pub standard_detection_available: bool,
    pub lightning_detection_available: bool,
}

impl Default for TaskRuntimeSupport {
    fn default() -> Self {
        Self {
            run_mode: TaskRunMode::Paper,
            target_limit_enabled: false,
            standard_detection_available: true,
            lightning_detection_available: false,
        }
    }
}

impl TaskRuntimeSupport {
    #[must_use]
    pub fn denial(&self, policy: &TaskTradePolicy, target_policy_enabled: bool) -> Option<String> {
        self.evaluate(policy, target_policy_enabled, true)
    }

    #[must_use]
    pub fn activation_denial(
        &self,
        policy: &TaskTradePolicy,
        target_policy_enabled: bool,
    ) -> Option<String> {
        self.evaluate(policy, target_policy_enabled, false)
    }

    fn evaluate(
        &self,
        policy: &TaskTradePolicy,
        target_policy_enabled: bool,
        execution: bool,
    ) -> Option<String> {
        if policy.run_mode == TaskRunMode::Monitor {
            if execution {
                return Some("task_monitor_execution_disabled".into());
            }
        } else if policy.run_mode != self.run_mode {
            return Some("task_run_mode_mismatch".into());
        }
        if (policy.execution_policy.order_type == TaskOrderType::Limit || target_policy_enabled)
            && !self.target_limit_enabled
        {
            return Some("target_limit_runtime_disabled".into());
        }
        match policy.detection_mode {
            TaskDetectionMode::Standard if !self.standard_detection_available => {
                return Some("standard_detection_unavailable".into());
            }
            TaskDetectionMode::Lightning
                if !self.lightning_detection_available
                    && (policy.fallback_policy == TaskFallbackPolicy::Pause
                        || !self.standard_detection_available) =>
            {
                return Some("lightning_detection_unavailable".into());
            }
            _ => {}
        }
        None
    }
}

/// Copy-task lifecycle status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CopyTaskStatus {
    Active,
    Paused,
    Deleted,
}

impl CopyTaskStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Deleted => "deleted",
        }
    }
}

impl FromStr for CopyTaskStatus {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "active" => Ok(Self::Active),
            "paused" => Ok(Self::Paused),
            "deleted" => Ok(Self::Deleted),
            other => Err(BotError::Policy(format!(
                "unsupported CopyTaskStatus: {other}"
            ))),
        }
    }
}

/// Source finality policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MonitoringMode {
    Normal,
    Priority,
}

impl MonitoringMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Priority => "priority",
        }
    }
}

impl FromStr for MonitoringMode {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "normal" => Ok(Self::Normal),
            "priority" => Ok(Self::Priority),
            other => Err(BotError::Policy(format!(
                "unsupported MonitoringMode: {other}"
            ))),
        }
    }
}

/// Outcome side filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CopySideFilter {
    Both,
    YesOnly,
    NoOnly,
}

impl CopySideFilter {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Both => "both",
            Self::YesOnly => "yes_only",
            Self::NoOnly => "no_only",
        }
    }
}

impl FromStr for CopySideFilter {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "both" => Ok(Self::Both),
            "yes_only" => Ok(Self::YesOnly),
            "no_only" => Ok(Self::NoOnly),
            other => Err(BotError::Policy(format!(
                "unsupported CopySideFilter: {other}"
            ))),
        }
    }
}

/// Price offset mode for marketable copy protection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriceOffsetMode {
    Disabled,
    Fixed,
    Percentage,
}

impl PriceOffsetMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Fixed => "fixed",
            Self::Percentage => "percentage",
        }
    }
}

impl FromStr for PriceOffsetMode {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "disabled" => Ok(Self::Disabled),
            "fixed" => Ok(Self::Fixed),
            "percentage" => Ok(Self::Percentage),
            other => Err(BotError::Policy(format!(
                "unsupported PriceOffsetMode: {other}"
            ))),
        }
    }
}

/// Price offset direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriceOffsetDirection {
    Above,
    Below,
}

impl PriceOffsetDirection {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Above => "above",
            Self::Below => "below",
        }
    }
}

impl FromStr for PriceOffsetDirection {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "above" => Ok(Self::Above),
            "below" => Ok(Self::Below),
            other => Err(BotError::Policy(format!(
                "unsupported PriceOffsetDirection: {other}"
            ))),
        }
    }
}

/// Canonical per-task BUY sizing mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TaskSizingMode {
    Fixed,
    ExactMirror,
    Proportional,
    BalanceWeighted,
    PortfolioWeighted,
    Adaptive,
    Tiered,
}

impl Serialize for TaskSizingMode {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for TaskSizingMode {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::from_str(&raw).map_err(serde::de::Error::custom)
    }
}

impl TaskSizingMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fixed => "fixed",
            Self::ExactMirror => "exact_mirror",
            Self::Proportional => "proportional",
            Self::BalanceWeighted => "balance_weighted",
            Self::PortfolioWeighted => "portfolio_weighted",
            Self::Adaptive => "adaptive",
            Self::Tiered => "tiered",
        }
    }

    pub fn parse_alias(raw: &str) -> BotResult<(Self, Option<String>)> {
        let normalized = raw.trim().to_ascii_lowercase().replace('-', "_");
        let mode = match normalized.as_str() {
            "" | "proportional" => Self::Proportional,
            "percentage" | "percentage_based" => Self::Proportional,
            "fixed" | "fixed_amount" | "fixed_buy_amount" => Self::Fixed,
            "exact_mirror" | "exact" | "mirror" | "exact_copy" => Self::ExactMirror,
            "balance_weighted" | "balance" => Self::BalanceWeighted,
            "portfolio_weighted" | "portfolio" => Self::PortfolioWeighted,
            "adaptive" => Self::Adaptive,
            "tiered" => Self::Tiered,
            _ => {
                return Err(BotError::Policy(format!(
                    "unsupported task sizing mode: {raw}"
                )));
            }
        };
        let alias = if normalized.is_empty() || normalized == mode.as_str() {
            None
        } else {
            Some(normalized)
        };
        Ok((mode, alias))
    }
}

impl FromStr for TaskSizingMode {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse_alias(s).map(|(m, _)| m)
    }
}

/// Per-task BUY sizing configuration (`sizing` section).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskSizingPolicy {
    pub enabled: bool,
    pub mode: TaskSizingMode,
    pub percentage: Decimal,
    pub fixed_amount: Decimal,
    pub trade_multiplier: Decimal,
    pub weighted_multiplier: Decimal,
    pub buy_min_amount: Decimal,
    pub buy_max_amount: Decimal,
    pub copyable_balance_percent: Decimal,
    pub proportional_balance_cap_enabled: bool,
    pub require_leader_balance: bool,
    pub strict_fixed_amount: bool,
    pub strict_exact_mirror: bool,
}

impl Default for TaskSizingPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            mode: TaskSizingMode::Proportional,
            percentage: Decimal::from(4),
            fixed_amount: Decimal::from(3),
            trade_multiplier: Decimal::ONE,
            weighted_multiplier: Decimal::ONE,
            buy_min_amount: Decimal::from(5),
            buy_max_amount: Decimal::from(8),
            copyable_balance_percent: Decimal::from(75),
            proportional_balance_cap_enabled: true,
            require_leader_balance: true,
            strict_fixed_amount: true,
            strict_exact_mirror: true,
        }
    }
}

impl TaskSizingPolicy {
    pub fn validate(&self) -> BotResult<()> {
        if self.trade_multiplier <= Decimal::ZERO || self.weighted_multiplier <= Decimal::ZERO {
            return Err(BotError::Policy(
                "sizing multipliers must be positive".into(),
            ));
        }
        if self.copyable_balance_percent <= Decimal::ZERO
            || self.copyable_balance_percent > Decimal::from(100)
        {
            return Err(BotError::Policy(
                "copyable_balance_percent must be in (0, 100]".into(),
            ));
        }
        if self.buy_max_amount > Decimal::ZERO && self.buy_max_amount < self.buy_min_amount {
            return Err(BotError::Policy(
                "buy_max_amount must be zero/disabled or >= buy_min_amount".into(),
            ));
        }
        if self.mode == TaskSizingMode::Fixed && self.fixed_amount <= Decimal::ZERO {
            return Err(BotError::Policy(
                "fixed sizing requires a positive fixed_amount".into(),
            ));
        }
        if matches!(
            self.mode,
            TaskSizingMode::Proportional | TaskSizingMode::Adaptive | TaskSizingMode::Tiered
        ) && self.percentage <= Decimal::ZERO
        {
            return Err(BotError::Policy(
                "percentage-based sizing requires a positive percentage".into(),
            ));
        }
        Ok(())
    }
}

/// Leader trade notional trigger filter (`trigger` section).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskTriggerPolicy {
    pub enabled: bool,
    pub min_notional: Decimal,
    pub max_notional: Decimal,
}

impl Default for TaskTriggerPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            min_notional: Decimal::ZERO,
            max_notional: Decimal::ZERO,
        }
    }
}

/// Per-task spend and one-entry caps (`spend` section).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskSpendPolicy {
    pub enabled: bool,
    pub max_total: Decimal,
    pub max_daily: Decimal,
    pub max_per_market: Decimal,
    pub one_entry_per_market: bool,
    pub global_one_entry_per_market: bool,
    pub one_entry_per_sports_type: bool,
}

impl Default for TaskSpendPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            max_total: Decimal::ZERO,
            max_daily: Decimal::ZERO,
            max_per_market: Decimal::ZERO,
            one_entry_per_market: false,
            global_one_entry_per_market: false,
            one_entry_per_sports_type: false,
        }
    }
}

/// Price band and slippage cap (`price` section).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskPricePolicy {
    pub enabled: bool,
    pub min_price: Decimal,
    pub max_price: Decimal,
    pub offset_mode: PriceOffsetMode,
    pub offset_direction: PriceOffsetDirection,
    pub offset: Decimal,
    pub max_slippage_percent: Decimal,
}

impl Default for TaskPricePolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            min_price: Decimal::new(20, 2),
            max_price: Decimal::new(80, 2),
            offset_mode: PriceOffsetMode::Disabled,
            offset_direction: PriceOffsetDirection::Above,
            offset: Decimal::ZERO,
            max_slippage_percent: Decimal::new(2, 0),
        }
    }
}

/// Follower reaction rules (`reaction` section).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReactionPolicy {
    pub enabled: bool,
    pub follow_buys: bool,
    pub copy_sells: bool,
    pub buy_on_sells: bool,
    pub counter_trade: bool,
    pub copy_side: CopySideFilter,
    pub copy_merges: bool,
    pub copy_splits: bool,
    pub copy_conversions: bool,
}

impl Default for ReactionPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            follow_buys: true,
            copy_sells: true,
            buy_on_sells: false,
            counter_trade: false,
            copy_side: CopySideFilter::Both,
            copy_merges: false,
            copy_splits: false,
            copy_conversions: false,
        }
    }
}

/// Market metadata/keyword filter (`market_filter` section).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskMarketFilter {
    pub enabled: bool,
    pub include_keywords: Vec<String>,
    pub exclude_keywords: Vec<String>,
    pub categories: Vec<String>,
    pub tokens: Vec<String>,
    pub timeframes: Vec<String>,
    pub min_liquidity_usdc: Decimal,
    pub min_volume_24h_usdc: Decimal,
    pub max_days_until_close: Decimal,
    pub allow_expired_unresolved: bool,
}

impl Default for TaskMarketFilter {
    fn default() -> Self {
        Self {
            enabled: true,
            include_keywords: Vec::new(),
            exclude_keywords: Vec::new(),
            categories: Vec::new(),
            tokens: Vec::new(),
            timeframes: Vec::new(),
            min_liquidity_usdc: Decimal::ZERO,
            min_volume_24h_usdc: Decimal::ZERO,
            max_days_until_close: Decimal::ZERO,
            allow_expired_unresolved: false,
        }
    }
}

impl TaskMarketFilter {
    #[must_use]
    pub fn normalized(mut self) -> Self {
        fn norm(items: Vec<String>) -> Vec<String> {
            let set: BTreeSet<String> = items
                .into_iter()
                .map(|s| s.trim().to_lowercase())
                .filter(|s| !s.is_empty())
                .collect();
            set.into_iter().collect()
        }
        self.include_keywords = norm(self.include_keywords);
        self.exclude_keywords = norm(self.exclude_keywords);
        self.categories = norm(self.categories);
        self.tokens = norm(self.tokens);
        self.timeframes = norm(self.timeframes);
        self
    }
}

/// Schedule window evaluation evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskScheduleDecision {
    pub admitted: bool,
    pub reason: String,
    pub local_date: NaiveDate,
    pub local_time: NaiveTime,
    pub window_start_date: Option<NaiveDate>,
    pub window_identity: Option<String>,
    pub window_closes_at: Option<DateTime<Utc>>,
}

/// Idempotent cancellation request emitted when an open schedule window closes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleCloseRequest {
    pub request_id: String,
    pub window_start_date: NaiveDate,
    pub closed_at: DateTime<Utc>,
    pub reason: String,
}

/// Recurring IANA-timezone entry window (`schedule` section).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskSchedule {
    pub enabled: bool,
    pub timezone_name: String,
    pub start: NaiveTime,
    pub end: NaiveTime,
    pub weekdays: Option<Vec<u8>>,
}

impl Default for TaskSchedule {
    fn default() -> Self {
        Self {
            enabled: false,
            timezone_name: "UTC".to_owned(),
            start: NaiveTime::MIN,
            end: NaiveTime::MIN,
            weekdays: None,
        }
    }
}

impl TaskSchedule {
    pub fn new(
        enabled: bool,
        timezone_name: impl Into<String>,
        start: NaiveTime,
        end: NaiveTime,
        weekdays: Option<Vec<u8>>,
    ) -> BotResult<Self> {
        let timezone_name = timezone_name.into();
        if timezone_name.trim().is_empty() {
            return Err(BotError::Policy("schedule timezone is required".into()));
        }
        timezone_name
            .parse::<Tz>()
            .map_err(|_| BotError::Policy(format!("unknown schedule timezone: {timezone_name}")))?;
        if start.second() != 0
            || start.nanosecond() != 0
            || end.second() != 0
            || end.nanosecond() != 0
        {
            return Err(BotError::Policy(
                "schedule start/end must be HH:MM minute precision".into(),
            ));
        }
        let normalized_weekdays = match weekdays {
            None => None,
            Some(days) => {
                if days.is_empty() {
                    return Err(BotError::Policy(
                        "schedule weekday list must be non-empty or None".into(),
                    ));
                }
                let mut sorted = BTreeSet::new();
                for d in days {
                    if !(1..=7).contains(&d) || !sorted.insert(d) {
                        return Err(BotError::Policy(
                            "schedule weekdays must be unique ISO integers 1-7".into(),
                        ));
                    }
                }
                Some(sorted.into_iter().collect())
            }
        };
        Ok(Self {
            enabled,
            timezone_name,
            start,
            end,
            weekdays: normalized_weekdays,
        })
    }

    pub fn parse_hh_mm(raw: &str, allow_storage_zero_seconds: bool) -> BotResult<NaiveTime> {
        let trimmed = if allow_storage_zero_seconds && raw.len() == 8 && raw.ends_with(":00") {
            &raw[..5]
        } else {
            raw
        };
        if trimmed.len() != 5 || &trimmed[2..3] != ":" {
            return Err(BotError::Policy(format!(
                "schedule time must be HH:MM: {raw}"
            )));
        }
        let hh: u32 = trimmed[..2]
            .parse()
            .map_err(|_| BotError::Policy(format!("invalid schedule hour: {raw}")))?;
        let mm: u32 = trimmed[3..]
            .parse()
            .map_err(|_| BotError::Policy(format!("invalid schedule minute: {raw}")))?;
        NaiveTime::from_hms_opt(hh, mm, 0)
            .ok_or_else(|| BotError::Policy(format!("out-of-range schedule time: {raw}")))
    }

    #[must_use]
    pub fn format_hh_mm(t: NaiveTime) -> String {
        format!("{:02}:{:02}", t.hour(), t.minute())
    }

    pub fn evaluate(&self, instant: DateTime<Utc>) -> BotResult<TaskScheduleDecision> {
        let tz: Tz = self.timezone_name.parse().map_err(|_| {
            BotError::Policy(format!("unknown schedule timezone: {}", self.timezone_name))
        })?;
        let local = instant.with_timezone(&tz);
        let local_date = local.date_naive();
        let local_time = NaiveTime::from_hms_opt(local.hour(), local.minute(), local.second())
            .unwrap_or_default();

        if !self.enabled {
            return Ok(TaskScheduleDecision {
                admitted: true,
                reason: "schedule_disabled".into(),
                local_date,
                local_time,
                window_start_date: None,
                window_identity: None,
                window_closes_at: None,
            });
        }

        let (in_time, owner_date) = if self.start == self.end {
            (true, local_date)
        } else if self.start < self.end {
            (
                local_time >= self.start && local_time < self.end,
                local_date,
            )
        } else if local_time >= self.start {
            (true, local_date)
        } else if local_time < self.end {
            (true, local_date - Duration::days(1))
        } else {
            (false, local_date)
        };

        if !in_time {
            return Ok(TaskScheduleDecision {
                admitted: false,
                reason: "outside_schedule_window".into(),
                local_date,
                local_time,
                window_start_date: Some(owner_date),
                window_identity: None,
                window_closes_at: None,
            });
        }

        let identity = format!(
            "{}:{}:{}-{}",
            self.timezone_name,
            owner_date,
            Self::format_hh_mm(self.start),
            Self::format_hh_mm(self.end)
        );
        let closes_at = self.compute_window_closes_at(instant, owner_date, tz);

        if let Some(days) = &self.weekdays {
            let iso_day = u8::try_from(owner_date.weekday().number_from_monday()).unwrap_or(1);
            if !days.contains(&iso_day) {
                return Ok(TaskScheduleDecision {
                    admitted: false,
                    reason: "outside_schedule_weekday".into(),
                    local_date,
                    local_time,
                    window_start_date: Some(owner_date),
                    window_identity: Some(identity),
                    window_closes_at: closes_at,
                });
            }
        }

        Ok(TaskScheduleDecision {
            admitted: true,
            reason: "inside_schedule_window".into(),
            local_date,
            local_time,
            window_start_date: Some(owner_date),
            window_identity: Some(identity),
            window_closes_at: closes_at,
        })
    }

    pub fn admits_entry(&self, instant: DateTime<Utc>) -> BotResult<bool> {
        Ok(self.evaluate(instant)?.admitted)
    }

    /// Return the exact UTC instant at which the currently admitted entry window closes,
    /// or `None` when the schedule is disabled, full-day (`start == end`), or currently closed.
    pub fn current_window_closes_at(&self, now: DateTime<Utc>) -> BotResult<Option<DateTime<Utc>>> {
        let decision = self.evaluate(now)?;
        if !self.enabled || !decision.admitted || self.start == self.end {
            return Ok(None);
        }
        Ok(decision.window_closes_at)
    }

    /// Turn an observed open-to-closed transition into one deterministic, idempotent cancel request
    /// when `cancel_open_orders_on_window_close` is active.
    #[must_use]
    pub fn close_request(
        &self,
        previous: &TaskScheduleDecision,
        now: DateTime<Utc>,
    ) -> Option<ScheduleCloseRequest> {
        if !previous.admitted {
            return None;
        }
        let window_start_date = previous.window_start_date?;
        let window_identity = previous.window_identity.as_ref()?;
        let closes_at = previous.window_closes_at?;
        if now < closes_at {
            return None;
        }
        Some(ScheduleCloseRequest {
            request_id: format!("{window_identity}|{}", closes_at.to_rfc3339()),
            window_start_date,
            closed_at: closes_at,
            reason: "entry_window_closed".into(),
        })
    }

    /// Gate window-close order cancellation on `cancel_open_orders_on_window_close`.
    #[must_use]
    pub fn window_close_cancellation(
        &self,
        cancel_open_orders_on_window_close: bool,
        previous: &TaskScheduleDecision,
        now: DateTime<Utc>,
    ) -> Option<ScheduleCloseRequest> {
        if !cancel_open_orders_on_window_close {
            return None;
        }
        self.close_request(previous, now)
    }

    fn in_wall_window_at(&self, instant: DateTime<Utc>, tz: Tz) -> bool {
        if self.start == self.end {
            return true;
        }
        let local = instant.with_timezone(&tz);
        let local_time = NaiveTime::from_hms_opt(local.hour(), local.minute(), local.second())
            .unwrap_or_default();
        if self.start < self.end {
            local_time >= self.start && local_time < self.end
        } else {
            local_time >= self.start || local_time < self.end
        }
    }

    fn compute_window_closes_at(
        &self,
        now: DateTime<Utc>,
        window_start_date: NaiveDate,
        tz: Tz,
    ) -> Option<DateTime<Utc>> {
        if !self.enabled || self.start == self.end {
            return None;
        }
        let close_date = if self.start > self.end {
            window_start_date + Duration::days(1)
        } else {
            window_start_date
        };
        let end_naive = close_date.and_hms_opt(self.end.hour(), self.end.minute(), 0)?;
        match tz.from_local_datetime(&end_naive) {
            LocalResult::Single(dt) => {
                let cand = dt.with_timezone(&Utc);
                if cand > now && !self.in_wall_window_at(cand, tz) {
                    Some(cand)
                } else {
                    None
                }
            }
            LocalResult::Ambiguous(a, b) => {
                let mut candidates = [a.with_timezone(&Utc), b.with_timezone(&Utc)];
                candidates.sort();
                candidates
                    .into_iter()
                    .find(|&cand| cand > now && !self.in_wall_window_at(cand, tz))
            }
            LocalResult::None => {
                // Spring-forward DST gap: nonexistent end wall time closes at the exact DST offset transition.
                let approx_utc = Utc.from_utc_datetime(&end_naive);
                let mut cursor = approx_utc - Duration::hours(15);
                let limit = approx_utc + Duration::hours(15);
                let mut prev_offset = cursor.with_timezone(&tz).offset().fix();
                while cursor < limit {
                    cursor += Duration::minutes(1);
                    let cur_offset = cursor.with_timezone(&tz).offset().fix();
                    if cur_offset != prev_offset {
                        return if cursor > now { Some(cursor) } else { None };
                    }
                    prev_offset = cur_offset;
                }
                None
            }
        }
    }

    #[must_use]
    pub fn close_request_id(task_id: &str, window_start_date: NaiveDate) -> String {
        let mut hasher = Sha256::new();
        hasher.update(format!("schedule_close.v1|{task_id}|{window_start_date}").as_bytes());
        hex::encode(hasher.finalize())
    }
}

/// Per-task cooldown settings (`cooldown` section; omitted in JSON when equal to default!).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TaskCooldownPolicy {
    pub enabled: bool,
    pub market_seconds: i64,
    pub task_seconds: i64,
}

impl TaskCooldownPolicy {
    pub fn validate(&self) -> BotResult<()> {
        if self.market_seconds < 0 || self.task_seconds < 0 {
            return Err(BotError::Policy(
                "cooldown seconds must be non-negative".into(),
            ));
        }
        Ok(())
    }
}

/// Target-price limit offset mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitOffsetMode {
    Fixed,
    Percentage,
}

impl LimitOffsetMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fixed => "fixed",
            Self::Percentage => "percentage",
        }
    }
}

impl FromStr for LimitOffsetMode {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "fixed" => Ok(Self::Fixed),
            "percentage" => Ok(Self::Percentage),
            other => Err(BotError::Policy(format!(
                "unsupported LimitOffsetMode: {other}"
            ))),
        }
    }
}

/// Target-price limit offset direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitOffsetDirection {
    Above,
    Below,
}

impl LimitOffsetDirection {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Above => "above",
            Self::Below => "below",
        }
    }
}

impl FromStr for LimitOffsetDirection {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "above" => Ok(Self::Above),
            "below" => Ok(Self::Below),
            other => Err(BotError::Policy(format!(
                "unsupported LimitOffsetDirection: {other}"
            ))),
        }
    }
}

/// Target-price limit fallback behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitFallbackPolicy {
    None,
    BoundedMarketSell,
}

impl LimitFallbackPolicy {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::BoundedMarketSell => "bounded_market_sell",
        }
    }
}

impl FromStr for LimitFallbackPolicy {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "none" => Ok(Self::None),
            "bounded_market_sell" => Ok(Self::BoundedMarketSell),
            other => Err(BotError::Policy(format!(
                "unsupported LimitFallbackPolicy: {other}"
            ))),
        }
    }
}

/// Single buy/sell offset specification in `TaskLimitPolicy`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LimitOffset {
    pub mode: LimitOffsetMode,
    pub direction: LimitOffsetDirection,
    pub value: Decimal,
}

/// Target-price limit entry policy (`limit` section).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskLimitPolicy {
    pub enabled: bool,
    pub buy_offset: LimitOffset,
    pub sell_offset: LimitOffset,
    pub ttl_seconds: i64,
    pub max_quote_age_seconds: i64,
    pub post_only: bool,
    pub cancel_on_expiry: bool,
    pub fallback: LimitFallbackPolicy,
}

impl Default for TaskLimitPolicy {
    fn default() -> Self {
        Self {
            enabled: false,
            buy_offset: LimitOffset {
                mode: LimitOffsetMode::Percentage,
                direction: LimitOffsetDirection::Above,
                value: Decimal::ZERO,
            },
            sell_offset: LimitOffset {
                mode: LimitOffsetMode::Percentage,
                direction: LimitOffsetDirection::Below,
                value: Decimal::ZERO,
            },
            ttl_seconds: 0,
            max_quote_age_seconds: 5,
            post_only: false,
            cancel_on_expiry: true,
            fallback: LimitFallbackPolicy::None,
        }
    }
}

/// Conditional market metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConditionalMetric {
    BestAsk,
    BestBid,
    Midpoint,
    Spread,
    LastPrice,
}

impl ConditionalMetric {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BestAsk => "best_ask",
            Self::BestBid => "best_bid",
            Self::Midpoint => "midpoint",
            Self::Spread => "spread",
            Self::LastPrice => "last_price",
        }
    }
}

impl FromStr for ConditionalMetric {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "best_ask" => Ok(Self::BestAsk),
            "best_bid" => Ok(Self::BestBid),
            "midpoint" => Ok(Self::Midpoint),
            "spread" => Ok(Self::Spread),
            "last_price" => Ok(Self::LastPrice),
            other => Err(BotError::Policy(format!(
                "unsupported ConditionalMetric: {other}"
            ))),
        }
    }
}

/// Conditional comparison operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConditionalOperator {
    Gte,
    Gt,
    Lte,
    Lt,
}

impl ConditionalOperator {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Gte => "gte",
            Self::Gt => "gt",
            Self::Lte => "lte",
            Self::Lt => "lt",
        }
    }
}

impl FromStr for ConditionalOperator {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "gte" => Ok(Self::Gte),
            "gt" => Ok(Self::Gt),
            "lte" => Ok(Self::Lte),
            "lt" => Ok(Self::Lt),
            other => Err(BotError::Policy(format!(
                "unsupported ConditionalOperator: {other}"
            ))),
        }
    }
}

/// Conditional rule comparison.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConditionalCondition {
    pub metric: ConditionalMetric,
    pub operator: ConditionalOperator,
    pub threshold: Decimal,
    pub timeframe_seconds: i64,
    pub max_evidence_age_seconds: i64,
}

impl ConditionalCondition {
    #[must_use]
    pub fn matches(&self, value: Decimal) -> bool {
        match self.operator {
            ConditionalOperator::Gte => value >= self.threshold,
            ConditionalOperator::Gt => value > self.threshold,
            ConditionalOperator::Lte => value <= self.threshold,
            ConditionalOperator::Lt => value < self.threshold,
        }
    }
}

/// Closed authoritative sports event lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SportsEventStatus {
    Scheduled,
    Live,
    Suspended,
    Postponed,
    Ended,
    Cancelled,
}

impl SportsEventStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Scheduled => "scheduled",
            Self::Live => "live",
            Self::Suspended => "suspended",
            Self::Postponed => "postponed",
            Self::Ended => "ended",
            Self::Cancelled => "cancelled",
        }
    }

    #[must_use]
    pub const fn is_tradable(self) -> bool {
        matches!(self, Self::Scheduled | Self::Live)
    }

    #[must_use]
    pub const fn blocking_reason(self) -> Option<&'static str> {
        match self {
            Self::Scheduled | Self::Live => None,
            Self::Suspended => Some("sports_event_suspended"),
            Self::Postponed => Some("sports_event_postponed"),
            Self::Ended => Some("sports_event_ended"),
            Self::Cancelled => Some("sports_event_cancelled"),
        }
    }
}

impl FromStr for SportsEventStatus {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "scheduled" => Ok(Self::Scheduled),
            "live" => Ok(Self::Live),
            "suspended" => Ok(Self::Suspended),
            "postponed" => Ok(Self::Postponed),
            "ended" => Ok(Self::Ended),
            "cancelled" | "canceled" => Ok(Self::Cancelled),
            other => Err(BotError::Policy(format!(
                "unsupported SportsEventStatus: {other}"
            ))),
        }
    }
}

/// Durable explicit sports event, league and execution-target mapping (`SportsEventMapping`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SportsEventMapping {
    pub task_id: String,
    pub strategy_id: String,
    pub event_id: String,
    pub league_id: String,
    pub market_id: String,
    pub token_id: String,
    pub outcome_label: String,
    pub sports_market_type: String,
}

/// Authoritative sports event-state observation (`SportsEventEvidence`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SportsEventEvidence {
    pub event_id: String,
    pub league_id: String,
    pub market_id: String,
    pub sports_market_type: String,
    pub status: SportsEventStatus,
    pub observed_at: DateTime<Utc>,
    pub scheduled_start_at: DateTime<Utc>,
    pub source: String,
    pub home_score: Option<i64>,
    pub away_score: Option<i64>,
    pub valid: bool,
}

impl SportsEventEvidence {
    #[must_use]
    pub fn fingerprint(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(
            format!(
                "{}|{}|{}|{}|{}|{}|{}|{}|{}|{:?}|{:?}|{}",
                CONDITIONAL_SPORT_SCHEMA,
                self.event_id,
                self.league_id,
                self.market_id,
                self.sports_market_type.to_lowercase(),
                self.status.as_str(),
                self.observed_at.to_rfc3339(),
                self.scheduled_start_at.to_rfc3339(),
                self.source,
                self.home_score,
                self.away_score,
                self.valid
            )
            .as_bytes(),
        );
        hex::encode(hasher.finalize())
    }
}

/// Two-sided market observation for conditional strategy evaluation (`ConditionalMarketEvidence`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConditionalMarketEvidence {
    pub market_id: String,
    pub token_id: String,
    pub observed_at: DateTime<Utc>,
    pub source: String,
    pub best_bid: Decimal,
    pub best_ask: Decimal,
    pub last_price: Option<Decimal>,
    pub valid: bool,
}

impl ConditionalMarketEvidence {
    pub fn validate_book(&self) -> Result<(), &'static str> {
        if !self.valid {
            return Err("conditional_evidence_unknown");
        }
        if self.best_bid < Decimal::ZERO
            || self.best_bid > Decimal::ONE
            || self.best_ask <= Decimal::ZERO
            || self.best_ask > Decimal::ONE
        {
            return Err("conditional_evidence_out_of_bounds");
        }
        if self.best_bid > self.best_ask {
            return Err("conditional_evidence_crossed_book");
        }
        if let Some(lp) = self.last_price
            && (lp < Decimal::ZERO || lp > Decimal::ONE)
        {
            return Err("conditional_evidence_out_of_bounds");
        }
        Ok(())
    }

    pub fn metric_value(&self, metric: ConditionalMetric) -> Result<Decimal, &'static str> {
        match metric {
            ConditionalMetric::BestAsk => Ok(self.best_ask),
            ConditionalMetric::BestBid => Ok(self.best_bid),
            ConditionalMetric::Midpoint => Ok((self.best_bid + self.best_ask) / Decimal::from(2)),
            ConditionalMetric::Spread => Ok(self.best_ask - self.best_bid),
            ConditionalMetric::LastPrice => self
                .last_price
                .ok_or("conditional_evidence_last_price_missing"),
        }
    }

    #[must_use]
    pub fn fingerprint(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(
            format!(
                "{}|{}|{}|{}|{}|{}|{}|{:?}|{}",
                CONDITIONAL_STRATEGY_SCHEMA,
                self.market_id,
                self.token_id,
                self.observed_at.to_rfc3339(),
                self.source,
                self.best_bid,
                self.best_ask,
                self.last_price.map(|d| d.to_string()),
                self.valid
            )
            .as_bytes(),
        );
        hex::encode(hasher.finalize())
    }
}

/// Deterministic SHA-256 activation identity (`conditional_activation.v1|task_id|strategy_id|activation_index|condition_true_since`).
#[must_use]
pub fn conditional_activation_id(
    task_id: &str,
    strategy_id: &str,
    activation_index: u64,
    condition_true_since: DateTime<Utc>,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(
        format!(
            "conditional_activation.v1|{task_id}|{strategy_id}|{activation_index}|{}",
            condition_true_since.to_rfc3339()
        )
        .as_bytes(),
    );
    hex::encode(hasher.finalize())
}

/// Sports event requirement for conditional sports strategies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConditionalSportRequirement {
    pub schema_version: String,
    pub event_state_source: String,
    pub sports_market_type: String,
    pub max_event_state_age_seconds: i64,
    pub max_scheduled_start_lag_seconds: i64,
}

/// Conditional strategy policy (`conditional` section; omitted in JSON when `enabled == false`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConditionalStrategyPolicy {
    pub schema_version: String,
    pub enabled: bool,
    pub strategy_id: String,
    pub market_id: String,
    pub token_id: String,
    pub outcome_label: String,
    pub condition: Option<ConditionalCondition>,
    pub entry_notional: Decimal,
    pub window_expires_at: Option<DateTime<Utc>>,
    pub cooldown_seconds: i64,
    pub one_shot: bool,
    pub sport: Option<ConditionalSportRequirement>,
}

impl Default for ConditionalStrategyPolicy {
    fn default() -> Self {
        Self {
            schema_version: CONDITIONAL_STRATEGY_SCHEMA.to_owned(),
            enabled: false,
            strategy_id: String::new(),
            market_id: String::new(),
            token_id: String::new(),
            outcome_label: "YES".to_owned(),
            condition: None,
            entry_notional: Decimal::ONE,
            window_expires_at: None,
            cooldown_seconds: 0,
            one_shot: true,
            sport: None,
        }
    }
}

impl ConditionalStrategyPolicy {
    /// Deterministic activation ID (`conditional_activation.v1|task_id|strategy_id|activation_index|condition_true_since`).
    /// Excludes `policy_hash` and `task_revision` so editing a task never re-triggers a consumed episode.
    #[must_use]
    pub fn activation_id(
        task_id: &str,
        strategy_id: &str,
        activation_index: u64,
        condition_true_since: DateTime<Utc>,
    ) -> String {
        conditional_activation_id(task_id, strategy_id, activation_index, condition_true_since)
    }
}

/// Complete immutable `CopyTask` aggregate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyTask {
    pub task_id: String,
    pub name: String,
    pub leader_wallet: String,
    pub follower_account: String,
    pub status: CopyTaskStatus,
    pub monitoring_mode: MonitoringMode,
    pub trade: TaskTradePolicy,
    pub trigger: TaskTriggerPolicy,
    pub spend: TaskSpendPolicy,
    pub price: TaskPricePolicy,
    pub reaction: ReactionPolicy,
    pub market_filter: TaskMarketFilter,
    pub schedule: TaskSchedule,
    pub cooldown: TaskCooldownPolicy,
    pub sizing: TaskSizingPolicy,
    pub limit: TaskLimitPolicy,
    pub protective_risk: ProtectiveRiskPolicy,
    pub conditional: ConditionalStrategyPolicy,
    pub sizing_mode: String,
    pub version: i64,
    pub notifications_muted: bool,
}

impl CopyTask {
    pub fn new_default(
        task_id: impl Into<String>,
        name: impl Into<String>,
        leader_wallet: impl Into<String>,
        follower_account: impl Into<String>,
    ) -> Self {
        Self {
            task_id: task_id.into(),
            name: name.into(),
            leader_wallet: leader_wallet.into().to_ascii_lowercase(),
            follower_account: follower_account.into(),
            status: CopyTaskStatus::Active,
            monitoring_mode: MonitoringMode::Normal,
            trade: TaskTradePolicy::default(),
            trigger: TaskTriggerPolicy::default(),
            spend: TaskSpendPolicy::default(),
            price: TaskPricePolicy::default(),
            reaction: ReactionPolicy::default(),
            market_filter: TaskMarketFilter::default(),
            schedule: TaskSchedule::default(),
            cooldown: TaskCooldownPolicy::default(),
            sizing: TaskSizingPolicy::default(),
            limit: TaskLimitPolicy::default(),
            protective_risk: ProtectiveRiskPolicy::default(),
            conditional: ConditionalStrategyPolicy::default(),
            sizing_mode: "proportional".to_owned(),
            version: 1,
            notifications_muted: false,
        }
    }

    pub fn validate(&self) -> BotResult<()> {
        if self.task_id.trim().is_empty() || self.name.trim().is_empty() {
            return Err(BotError::Policy("task_id and name are required".into()));
        }
        if self.version < 1 {
            return Err(BotError::Policy("task version must be >= 1".into()));
        }
        self.trade.validate()?;
        self.sizing.validate()?;
        self.cooldown.validate()?;
        self.protective_risk.validate()?;
        Ok(())
    }
}

/// Source trade input to `CopyTaskRuntimeCoordinator`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceTrade {
    pub event_id: String,
    pub leader_wallet: String,
    pub market_id: String,
    pub token_id: String,
    pub outcome_label: String,
    pub side: String,
    pub kind: String,
    pub price: Decimal,
    pub shares: Decimal,
    pub notional_usdc: Decimal,
    pub confirmed: bool,
    pub observed_at: DateTime<Utc>,
}

/// Market & budget snapshot evaluated by `CopyTaskAdmissionEngine`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskAdmissionContext {
    pub now: DateTime<Utc>,
    pub action: String,
    pub outcome_label: String,
    pub leader_trade_notional: Decimal,
    pub leader_price: Decimal,
    pub market_id: String,
    pub market_title: String,
    pub category: String,
    pub token_symbol: String,
    pub timeframe: String,
    pub liquidity_usdc: Decimal,
    pub volume_24h_usdc: Decimal,
    pub days_until_close: Option<Decimal>,
    pub expired_unresolved: bool,
    pub sports_market_type: String,
    pub spent_total_usdc: Decimal,
    pub spent_daily_usdc: Decimal,
    pub spent_market_usdc: Decimal,
    pub has_task_market_entry: bool,
    pub has_global_market_entry: bool,
    pub has_sports_type_entry: bool,
    pub proposed_notional: Decimal,
}

impl fmt::Display for CopyTaskStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
