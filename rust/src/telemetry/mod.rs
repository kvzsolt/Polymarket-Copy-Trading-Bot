//! Readiness tracking (`ReadinessTracker`), `OperationalHealthReporter`, `TelemetryHub` (16 event types
//! with `blake2b` `safe_ref` sanitization), Prometheus metrics exposition (`ops_account_health`),
//! and `:9102` Axum health/metrics HTTP router.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Every Prometheus metric family of `/metrics` with its type.
pub const BOT_METRIC_SCHEMAS: [(&str, &str); 47] = [
    ("signer_signing_total", "counter"),
    ("provider_budget_used_units", "gauge"),
    ("provider_budget_limit_units", "gauge"),
    ("provider_budget_remaining_units", "gauge"),
    ("provider_budget_reserved_units", "gauge"),
    ("provider_budget_utilization_ratio", "gauge"),
    ("provider_budget_evidence_known", "gauge"),
    ("provider_budget_state", "gauge"),
    ("provider_rate_used", "gauge"),
    ("provider_rate_limit_per_second", "gauge"),
    ("provider_rate_remaining_ratio", "gauge"),
    ("provider_rate_evidence_known", "gauge"),
    ("ops_signer_signing_success_ratio", "gauge"),
    ("ops_signer_signing_failure_ratio", "gauge"),
    ("ops_signing_to_order_ratio", "gauge"),
    ("ops_order_to_fill_ratio", "gauge"),
    ("ops_signing_to_fill_ratio", "gauge"),
    ("ops_ratio_evidence_known", "gauge"),
    ("ops_signal_state", "gauge"),
    ("ops_account_health", "gauge"),
    ("ops_global_stop", "gauge"),
    ("ops_global_stop_revision", "gauge"),
    ("ops_global_stop_age_seconds", "gauge"),
    ("ops_reconciliation_age_seconds", "gauge"),
    ("ops_reconciliation_evidence_known", "gauge"),
    ("telemetry_order_outcome_total", "counter"),
    ("telemetry_fill_total", "counter"),
    ("telemetry_filled_order_total", "counter"),
    ("telemetry_filled_order_overflow_total", "counter"),
    ("telemetry_reconciliation_total", "counter"),
    ("telemetry_reconciliation_age_seconds", "gauge"),
    ("reconciliation_negative_delta_total", "counter"),
    ("reconciliation_auto_release_ambiguous_total", "counter"),
    ("telemetry_latency_seconds", "histogram"),
    ("telemetry_queue_depth", "gauge"),
    ("telemetry_queue_utilization_ratio", "gauge"),
    ("telemetry_queue_overflow_total", "counter"),
    ("telemetry_queue_oldest_age_seconds", "gauge"),
    ("telemetry_queue_observed_at_seconds", "gauge"),
    ("telemetry_queue_timeout_total", "counter"),
    ("telemetry_queue_recovery_total", "counter"),
    ("telemetry_emit_failure_total", "counter"),
    ("telemetry_sink_failure_total", "counter"),
    ("telemetry_task_decision_total", "counter"),
    ("telemetry_runtime_state_total", "counter"),
    ("telemetry_wss_age_seconds", "gauge"),
    ("onchain_ws_connected", "gauge"),
];

const LATENCY_BUCKETS: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];
const MAX_FILLED_ORDER_COHORT: usize = 8192;
const OPS_SIGNALS: [&str; 6] = [
    "provider_quota",
    "provider_rate",
    "signer",
    "order_fill",
    "global_stop",
    "reconciliation",
];
const OPS_SIGNAL_STATES: [&str; 5] = ["healthy", "degraded", "stale", "unknown", "stopped"];
const OPS_GLOBAL_STOP_STATES: [&str; 4] = ["active", "entries_paused", "full_stop", "unknown"];
const OPS_PROVIDER_BUDGET_STATES: [&str; 4] = ["healthy", "degraded", "paused", "unknown"];
const BOUNDED_QUEUES: [&str; 4] = ["leader", "worker", "ingress", "subscriber"];
const BOUNDED_STREAMS: [&str; 3] = ["leader", "market", "user"];
const ONCHAIN_STREAMS: [&str; 2] = ["orderfilled", "pendingtx"];

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use blake2::digest::consts::U16;
use blake2::{Blake2b, Digest as _};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use uuid::Uuid;

/// 8 strict required keys for `:9102/health/ready` (`_STRICT_REQUIRED_KEYS`).
pub const STRICT_REQUIRED_READINESS_KEYS: [&str; 8] = [
    "db_ok",
    "api_ok",
    "gateway_ok",
    "wss_market_ok",
    "wss_user_ok",
    "reconciler_ok",
    "market_data_ready",
    "drift_ok",
];

/// All 16 canonical `TelemetryEventType` names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TelemetryEventType {
    LeaderSignal,
    LeaderPromoted,
    LeaderDemoted,
    TaskDecision,
    TradeSubmitted,
    TradeFill,
    TradeSkip,
    TradeFailure,
    AmbiguousOrder,
    ProtectiveExit,
    PositionClosed,
    ReentryLock,
    Reconciliation,
    DiscoveryCycle,
    WssState,
    RuntimeState,
    RiskState,
}

impl TelemetryEventType {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LeaderSignal => "leader_signal",
            Self::LeaderPromoted => "leader_promoted",
            Self::LeaderDemoted => "leader_demoted",
            Self::TaskDecision => "task_decision",
            Self::TradeSubmitted => "trade_submitted",
            Self::TradeFill => "trade_fill",
            Self::TradeSkip => "trade_skip",
            Self::TradeFailure => "trade_failure",
            Self::AmbiguousOrder => "ambiguous_order",
            Self::ProtectiveExit => "protective_exit",
            Self::PositionClosed => "position_closed",
            Self::ReentryLock => "reentry_lock",
            Self::Reconciliation => "reconciliation",
            Self::DiscoveryCycle => "discovery_cycle",
            Self::WssState => "wss_state",
            Self::RuntimeState => "runtime_state",
            Self::RiskState => "risk_state",
        }
    }
}

/// Sanitize an untrusted identifier into a safe telemetry reference (`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`
/// or `"h:<32hex-blake2b>"`).
#[must_use]
pub fn safe_telemetry_ref(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let valid = !bytes.is_empty()
        && bytes.len() <= 128
        && bytes[0].is_ascii_alphanumeric()
        && bytes.iter().all(|&b| {
            b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b':' || b == b'-'
        });
    if valid {
        return raw.to_owned();
    }
    type Blake2b128 = Blake2b<U16>;
    let mut hasher = Blake2b128::new();
    hasher.update(bytes);
    format!("h:{}", hex::encode(hasher.finalize()))
}

/// Map internal component names onto the closed `TelemetryEvent.producer` contract enum.
#[must_use]
pub fn canonical_telemetry_producer(raw: &str) -> &'static str {
    match raw {
        "detection" | "polygon_logs" | "polygon_logs_wss" | "mempool" => "detection",
        "normalization" => "normalization",
        "worker" | "copy_worker" | "copy_workers" => "worker",
        "copy_decision" => "copy_decision",
        "sizing" => "sizing",
        "risk" | "risk_engine" => "risk",
        "execution" | "execution_coordinator" => "execution",
        "reconciliation" | "venue_reconciler" => "reconciliation",
        "protective_exit" | "protective_exits" => "protective_exit",
        "discovery" => "discovery",
        "wss" | "market_wss" | "user_wss" => "wss",
        _ => "runtime",
    }
}

/// Single immutable event emitted by `TelemetryHub`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetryEvent {
    pub event_id: String,
    pub event_type: TelemetryEventType,
    pub producer: String,
    pub severity: String,
    pub correlation_id: Option<String>,
    pub sequence: u64,
    pub timestamp: DateTime<Utc>,
    pub payload: Value,
}

/// In-memory non-blocking telemetry hub (`history_capacity = 2048`) + WebSocket broadcast channel.
pub struct TelemetryHub {
    stream_boot_id: String,
    history_capacity: usize,
    seq: AtomicU64,
    history: Mutex<VecDeque<TelemetryEvent>>,
    tx: broadcast::Sender<TelemetryEvent>,
}

impl Default for TelemetryHub {
    fn default() -> Self {
        Self::new(2048, 256)
    }
}

impl TelemetryHub {
    #[must_use]
    pub fn new(history_capacity: usize, channel_capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(channel_capacity.max(16));
        Self {
            stream_boot_id: format!("boot_{}", Uuid::new_v4().simple()),
            history_capacity: history_capacity.max(16),
            seq: AtomicU64::new(0),
            history: Mutex::new(VecDeque::with_capacity(history_capacity.min(2048))),
            tx,
        }
    }

    #[must_use]
    pub fn stream_boot_id(&self) -> &str {
        &self.stream_boot_id
    }

    pub fn emit(
        &self,
        event_type: TelemetryEventType,
        producer: &str,
        payload: Value,
    ) -> TelemetryEvent {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let severity = match event_type {
            TelemetryEventType::TradeFailure => "error",
            TelemetryEventType::AmbiguousOrder | TelemetryEventType::RiskState => "warning",
            _ => "info",
        };
        let ev = TelemetryEvent {
            event_id: format!("evt_{}", Uuid::new_v4().simple()),
            event_type,
            producer: canonical_telemetry_producer(producer).to_owned(),
            severity: severity.to_owned(),
            correlation_id: None,
            sequence: seq,
            timestamp: Utc::now(),
            payload,
        };
        let (event, detail) = (ev.event_type.as_str(), &ev.payload);
        match ev.severity.as_str() {
            "error" => tracing::error!(event, %detail),
            "warning" => tracing::warn!(event, %detail),
            _ => tracing::info!(event, %detail),
        }
        if let Ok(mut guard) = self.history.lock() {
            if guard.len() >= self.history_capacity {
                guard.pop_front();
            }
            guard.push_back(ev.clone());
        }
        let _ = self.tx.send(ev.clone());
        ev
    }

    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<TelemetryEvent> {
        self.tx.subscribe()
    }

    #[must_use]
    pub fn snapshot(&self, limit: usize) -> Value {
        let cap = limit.min(1000);
        let events: Vec<TelemetryEvent> = if let Ok(guard) = self.history.lock() {
            let skip = guard.len().saturating_sub(cap);
            guard.iter().skip(skip).cloned().collect()
        } else {
            Vec::new()
        };
        json!({
            "generated_at": Utc::now().to_rfc3339(),
            "events": events,
            "metrics": {
                "counters": {},
                "gauges": {},
                "histograms": [],
            },
        })
    }
}

/// Mutable runtime readiness & metrics state.
pub struct ReadinessTracker {
    started_at: Instant,
    started_epoch_secs: f64,
    inner: Mutex<ReadinessInner>,
}

#[derive(Clone, Default)]
struct ProviderBudgetObservation {
    used_units: f64,
    limit_units: f64,
    remaining_units: Option<f64>,
    reserved_units: f64,
    state: String,
    evidence_known: bool,
}

#[derive(Clone, Default)]
struct ProviderRateObservation {
    used: f64,
    limit_per_second: f64,
    remaining_ratio: f64,
    evidence_known: bool,
}

#[derive(Clone, Default)]
struct QueueObservation {
    depth: usize,
    capacity: usize,
    oldest_age_seconds: f64,
    observed_at_seconds: f64,
    overflow_total: u64,
    recovery_total: u64,
    handler_timeout_total: u64,
    drain_timeout_total: u64,
}

#[derive(Clone)]
struct LatencyHistogram {
    buckets: [u64; 11],
    count: u64,
    sum: f64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self {
            buckets: [0; 11],
            count: 0,
            sum: 0.0,
        }
    }
}

#[derive(Clone)]
struct ReadinessInner {
    mode: String,
    flags: BTreeMap<String, bool>,
    circuit_breaker_state: String,
    operational_state: String,
    active_leader_count: i64,
    active_task_count: i64,
    pending_intents: i64,
    reservations: i64,
    stale_locks: i64,
    last_trade_poll_ts: f64,
    last_risk_check_ts: f64,
    signing_success_total: u64,
    signing_denied_total: u64,
    signing_error_total: u64,
    orders_submitted_total: u64,
    order_outcomes: BTreeMap<String, u64>,
    fills_observed_total: u64,
    fills_duplicate_total: u64,
    filled_order_cohort_order: VecDeque<String>,
    filled_order_cohort_set: BTreeSet<String>,
    filled_order_total: u64,
    filled_order_overflow_total: u64,
    reconciliation_outcomes: BTreeMap<String, u64>,
    reconciliation_negative_delta_total: u64,
    reconciliation_auto_release_ambiguous_total: u64,
    last_reconciliation_epoch_secs: Option<f64>,
    last_reconciliation_iso: Option<String>,
    last_source_event_iso: Option<String>,
    global_stop_state: String,
    global_stop_revision: Option<i64>,
    global_stop_observed_epoch_secs: Option<f64>,
    provider_budgets: BTreeMap<String, ProviderBudgetObservation>,
    provider_rates: BTreeMap<String, ProviderRateObservation>,
    queues: BTreeMap<String, QueueObservation>,
    latency_histograms: BTreeMap<String, LatencyHistogram>,
    emit_failures: BTreeMap<String, u64>,
    sink_failures: BTreeMap<String, u64>,
    task_decisions: BTreeMap<String, u64>,
    runtime_states: BTreeMap<String, u64>,
    wss_last_message_epoch: BTreeMap<String, f64>,
    onchain_ws_connected: BTreeMap<String, bool>,
}

impl Default for ReadinessTracker {
    fn default() -> Self {
        Self::new("paper")
    }
}

impl ReadinessTracker {
    #[must_use]
    pub fn new(mode: &str) -> Self {
        Self::with_initial_state(mode, true, "healthy")
    }

    /// Construct a booting `ReadinessTracker` for `pmcopy run` where all runtime subsystem flags
    /// start `false` until their respective database, API, WebSocket, detection, and worker probes succeed.
    #[must_use]
    pub fn new_booting(mode: &str) -> Self {
        Self::with_initial_state(mode, false, "unknown")
    }

    fn with_initial_state(mode: &str, initial_flag: bool, initial_op_state: &str) -> Self {
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        let mut flags = BTreeMap::new();
        for k in STRICT_REQUIRED_READINESS_KEYS {
            flags.insert(k.to_owned(), initial_flag);
        }
        flags.insert("telemetry_ok".into(), true);
        flags.insert("detection_ok".into(), initial_flag);
        flags.insert("copy_workers_ok".into(), initial_flag);
        flags.insert("supervisor_ok".into(), true);

        Self {
            started_at: Instant::now(),
            started_epoch_secs: now_secs,
            inner: Mutex::new(ReadinessInner {
                mode: mode.to_owned(),
                flags,
                circuit_breaker_state: "closed".into(),
                operational_state: initial_op_state.to_owned(),
                active_leader_count: 0,
                active_task_count: 0,
                pending_intents: 0,
                reservations: 0,
                stale_locks: 0,
                last_trade_poll_ts: 0.0,
                last_risk_check_ts: 0.0,
                signing_success_total: 0,
                signing_denied_total: 0,
                signing_error_total: 0,
                orders_submitted_total: 0,
                order_outcomes: BTreeMap::new(),
                fills_observed_total: 0,
                fills_duplicate_total: 0,
                filled_order_cohort_order: VecDeque::new(),
                filled_order_cohort_set: BTreeSet::new(),
                filled_order_total: 0,
                filled_order_overflow_total: 0,
                reconciliation_outcomes: BTreeMap::new(),
                reconciliation_negative_delta_total: 0,
                reconciliation_auto_release_ambiguous_total: 0,
                last_reconciliation_epoch_secs: None,
                last_reconciliation_iso: None,
                last_source_event_iso: None,
                global_stop_state: "unknown".into(),
                global_stop_revision: None,
                global_stop_observed_epoch_secs: None,
                provider_budgets: BTreeMap::new(),
                provider_rates: BTreeMap::new(),
                queues: BTreeMap::new(),
                latency_histograms: BTreeMap::new(),
                emit_failures: BTreeMap::new(),
                sink_failures: BTreeMap::new(),
                task_decisions: BTreeMap::new(),
                runtime_states: BTreeMap::new(),
                wss_last_message_epoch: BTreeMap::new(),
                onchain_ws_connected: BTreeMap::new(),
            }),
        }
    }

    pub fn set_flag(&self, key: &str, ok: bool) {
        if let Ok(mut g) = self.inner.lock() {
            g.flags.insert(key.to_owned(), ok);
            Self::refresh_operational_state_locked(&mut g);
        }
    }

    fn refresh_operational_state_locked(g: &mut ReadinessInner) {
        if g.operational_state == "stopped" {
            return;
        }
        let all_strict = STRICT_REQUIRED_READINESS_KEYS.iter().all(|&k| {
            if k == "wss_user_ok" && g.mode == "paper" {
                true
            } else {
                g.flags.get(k).copied().unwrap_or(false)
            }
        }) && g.circuit_breaker_state == "closed"
            && g.flags.get("supervisor_ok").copied().unwrap_or(true);
        g.operational_state = if all_strict {
            "healthy".into()
        } else {
            "degraded".into()
        };
    }

    pub fn set_entity_counts(
        &self,
        leaders: i64,
        tasks: i64,
        pending_intents: i64,
        reservations: i64,
        stale_locks: i64,
    ) {
        if let Ok(mut g) = self.inner.lock() {
            g.active_leader_count = leaders;
            g.active_task_count = tasks;
            g.pending_intents = pending_intents;
            g.reservations = reservations;
            g.stale_locks = stale_locks;
        }
    }

    pub fn record_trade_poll_now(&self) {
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        if let Ok(mut g) = self.inner.lock() {
            g.last_trade_poll_ts = now_secs;
            g.last_source_event_iso = Some(Utc::now().to_rfc3339());
        }
    }

    pub fn record_risk_check_now(&self) {
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        if let Ok(mut g) = self.inner.lock() {
            g.last_risk_check_ts = now_secs;
        }
    }

    fn now_epoch_secs() -> f64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0)
    }

    pub fn record_reconciliation_now(&self) {
        self.record_reconciliation_outcome("ok", false, 0);
    }

    pub fn record_reconciliation_outcome(
        &self,
        outcome: &str,
        negative_delta: bool,
        auto_released_ambiguous: u64,
    ) {
        let now_secs = Self::now_epoch_secs();
        if let Ok(mut g) = self.inner.lock() {
            g.last_reconciliation_epoch_secs = Some(now_secs);
            g.last_reconciliation_iso = Some(Utc::now().to_rfc3339());
            let bounded = match outcome {
                "ok" | "drift" | "error" => outcome,
                _ => "ok",
            };
            *g.reconciliation_outcomes
                .entry(bounded.to_owned())
                .or_insert(0) += 1;
            if negative_delta {
                g.reconciliation_negative_delta_total += 1;
            }
            g.reconciliation_auto_release_ambiguous_total += auto_released_ambiguous;
        }
    }

    pub fn record_order_submitted(&self) {
        self.record_order_outcome("submitted");
    }

    pub fn record_order_outcome(&self, outcome: &str) {
        let bounded = match outcome {
            "submitted" | "canceled" | "rejected" | "not_fillable" | "ambiguous" => outcome,
            _ => "rejected",
        };
        if let Ok(mut g) = self.inner.lock() {
            if bounded == "submitted" {
                g.orders_submitted_total += 1;
            }
            *g.order_outcomes.entry(bounded.to_owned()).or_insert(0) += 1;
        }
    }

    pub fn record_fill_observed(&self) {
        if let Ok(mut g) = self.inner.lock() {
            g.fills_observed_total += 1;
        }
    }

    /// Track distinct submitted orders that have received their first fill evidence inside a bounded
    /// cohort (`MAX_FILLED_ORDER_COHORT`); evictions increment `telemetry_filled_order_overflow_total`.
    pub fn record_distinct_order_fill(&self, order_id: &str) {
        if order_id.trim().is_empty() {
            return;
        }
        if let Ok(mut g) = self.inner.lock() {
            if g.filled_order_cohort_set.contains(order_id) {
                g.fills_duplicate_total += 1;
                return;
            }
            if g.filled_order_cohort_order.len() >= MAX_FILLED_ORDER_COHORT
                && let Some(evicted) = g.filled_order_cohort_order.pop_front()
            {
                g.filled_order_cohort_set.remove(&evicted);
                g.filled_order_overflow_total += 1;
            }
            g.filled_order_cohort_order.push_back(order_id.to_owned());
            g.filled_order_cohort_set.insert(order_id.to_owned());
            g.filled_order_total += 1;
            g.fills_observed_total += 1;
        }
    }

    pub fn set_global_stop(&self, state: &str, revision: i64) {
        let bounded = if OPS_GLOBAL_STOP_STATES.contains(&state) {
            state
        } else {
            "unknown"
        };
        if let Ok(mut g) = self.inner.lock() {
            g.global_stop_state = bounded.to_owned();
            g.global_stop_revision = Some(revision);
            g.global_stop_observed_epoch_secs = Some(Self::now_epoch_secs());
            if bounded == "full_stop" {
                g.operational_state = "stopped".into();
            }
        }
    }

    pub fn set_provider_budget(
        &self,
        provider: &str,
        used_units: f64,
        limit_units: f64,
        remaining_units: Option<f64>,
        reserved_units: f64,
        state: &str,
    ) {
        let bounded_state = if OPS_PROVIDER_BUDGET_STATES.contains(&state) {
            state
        } else {
            "unknown"
        };
        let known = limit_units.is_finite()
            && limit_units > 0.0
            && used_units.is_finite()
            && remaining_units.is_some_and(f64::is_finite)
            && bounded_state != "unknown";
        if let Ok(mut g) = self.inner.lock() {
            g.provider_budgets.insert(
                safe_telemetry_ref(provider),
                ProviderBudgetObservation {
                    used_units,
                    limit_units,
                    remaining_units,
                    reserved_units,
                    state: bounded_state.to_owned(),
                    evidence_known: known,
                },
            );
        }
    }

    pub fn set_provider_rate(&self, provider: &str, used: f64, limit_per_second: f64) {
        let known = used.is_finite() && limit_per_second.is_finite() && limit_per_second > 0.0;
        let rem = if known {
            ((limit_per_second - used) / limit_per_second).clamp(0.0, 1.0)
        } else {
            0.0
        };
        if let Ok(mut g) = self.inner.lock() {
            g.provider_rates.insert(
                safe_telemetry_ref(provider),
                ProviderRateObservation {
                    used,
                    limit_per_second,
                    remaining_ratio: rem,
                    evidence_known: known,
                },
            );
        }
    }

    pub fn observe_queue(&self, queue: &str, depth: usize, capacity: usize, oldest_age_secs: f64) {
        if !BOUNDED_QUEUES.contains(&queue) {
            return;
        }
        let now_secs = Self::now_epoch_secs();
        if let Ok(mut g) = self.inner.lock() {
            let entry = g.queues.entry(queue.to_owned()).or_default();
            entry.depth = depth;
            entry.capacity = capacity;
            entry.oldest_age_seconds = if oldest_age_secs.is_finite() && oldest_age_secs >= 0.0 {
                oldest_age_secs
            } else {
                0.0
            };
            entry.observed_at_seconds = now_secs;
        }
    }

    pub fn record_queue_overflow(&self, queue: &str) {
        if !BOUNDED_QUEUES.contains(&queue) {
            return;
        }
        if let Ok(mut g) = self.inner.lock() {
            g.queues.entry(queue.to_owned()).or_default().overflow_total += 1;
        }
    }

    pub fn record_queue_timeout(&self, queue: &str, operation: &str) {
        if !matches!(queue, "leader" | "worker") {
            return;
        }
        if let Ok(mut g) = self.inner.lock() {
            let entry = g.queues.entry(queue.to_owned()).or_default();
            if operation == "drain" {
                entry.drain_timeout_total += 1;
            } else {
                entry.handler_timeout_total += 1;
            }
        }
    }

    pub fn record_queue_recovery(&self, queue: &str) {
        if !BOUNDED_QUEUES.contains(&queue) {
            return;
        }
        if let Ok(mut g) = self.inner.lock() {
            g.queues.entry(queue.to_owned()).or_default().recovery_total += 1;
        }
    }

    pub fn observe_latency(&self, phase: &str, seconds: f64) {
        if !seconds.is_finite() || seconds < 0.0 {
            return;
        }
        if let Ok(mut g) = self.inner.lock() {
            let hist = g
                .latency_histograms
                .entry(safe_telemetry_ref(phase))
                .or_default();
            for (idx, bound) in LATENCY_BUCKETS.iter().enumerate() {
                if seconds <= *bound {
                    hist.buckets[idx] += 1;
                }
            }
            hist.count += 1;
            hist.sum += seconds;
        }
    }

    pub fn record_emit_failure(&self, producer: &str) {
        if let Ok(mut g) = self.inner.lock() {
            *g.emit_failures
                .entry(safe_telemetry_ref(producer))
                .or_insert(0) += 1;
        }
    }

    pub fn record_sink_failure(&self, sink: &str) {
        if let Ok(mut g) = self.inner.lock() {
            *g.sink_failures.entry(safe_telemetry_ref(sink)).or_insert(0) += 1;
        }
    }

    pub fn record_task_decision(&self, outcome: &str) {
        let bounded = match outcome {
            "copy" | "skip" | "blocked" | "error" => outcome,
            _ => "skip",
        };
        if let Ok(mut g) = self.inner.lock() {
            *g.task_decisions.entry(bounded.to_owned()).or_insert(0) += 1;
        }
    }

    pub fn record_runtime_state(&self, state: &str) {
        let bounded = match state {
            "starting" | "running" | "degraded" | "stopping" | "stopped" => state,
            _ => "running",
        };
        if let Ok(mut g) = self.inner.lock() {
            *g.runtime_states.entry(bounded.to_owned()).or_insert(0) += 1;
        }
    }

    pub fn record_wss_message(&self, stream: &str) {
        if !BOUNDED_STREAMS.contains(&stream) {
            return;
        }
        if let Ok(mut g) = self.inner.lock() {
            g.wss_last_message_epoch
                .insert(stream.to_owned(), Self::now_epoch_secs());
        }
    }

    pub fn set_onchain_ws_connected(&self, stream: &str, connected: bool) {
        if !ONCHAIN_STREAMS.contains(&stream) {
            return;
        }
        if let Ok(mut g) = self.inner.lock() {
            g.onchain_ws_connected.insert(stream.to_owned(), connected);
        }
    }

    pub fn set_circuit_breaker_state(&self, state: &str) {
        if let Ok(mut g) = self.inner.lock() {
            g.circuit_breaker_state = state.to_owned();
        }
    }

    pub fn set_operational_state(&self, state: &str) {
        if let Ok(mut g) = self.inner.lock() {
            g.operational_state = state.to_owned();
        }
    }

    pub fn record_signing(&self, outcome: &str) {
        if let Ok(mut g) = self.inner.lock() {
            match outcome {
                "success" => g.signing_success_total += 1,
                "denied" => g.signing_denied_total += 1,
                _ => g.signing_error_total += 1,
            }
        }
    }

    #[must_use]
    pub fn uptime_seconds(&self) -> f64 {
        self.started_at.elapsed().as_secs_f64()
    }

    /// Evaluate strict readiness (`:9102/health/ready`).
    #[must_use]
    pub fn evaluate_strict(&self) -> (bool, Vec<String>, Value, Value) {
        let Ok(g) = self.inner.lock() else {
            return (false, vec!["tracker_poisoned".into()], json!({}), json!({}));
        };
        let mut failed = Vec::new();
        for key in STRICT_REQUIRED_READINESS_KEYS {
            if key == "wss_user_ok" && g.mode == "paper" {
                continue;
            }
            if !g.flags.get(key).copied().unwrap_or(false) {
                failed.push(key.to_owned());
            }
        }
        if g.circuit_breaker_state != "closed" {
            failed.push("circuit_breaker_open".into());
        }

        let snapshot = json!({
            "db_ok": g.flags.get("db_ok").copied().unwrap_or(false),
            "api_ok": g.flags.get("api_ok").copied().unwrap_or(false),
            "gateway_ok": g.flags.get("gateway_ok").copied().unwrap_or(false),
            "wss_market_ok": g.flags.get("wss_market_ok").copied().unwrap_or(false),
            "wss_user_ok": g.flags.get("wss_user_ok").copied().unwrap_or(false),
            "market_data_ready": g.flags.get("market_data_ready").copied().unwrap_or(false),
            "reconciler_ok": g.flags.get("reconciler_ok").copied().unwrap_or(false),
            "drift_ok": g.flags.get("drift_ok").copied().unwrap_or(false),
            "mode": g.mode,
            "circuit_breaker_state": g.circuit_breaker_state,
            "monitored_leader_count": g.active_leader_count,
            "pending_intents_count": g.pending_intents,
            "active_reservations_count": g.reservations,
            "stale_locks_count": g.stale_locks,
            "last_trade_poll_ts": g.last_trade_poll_ts,
            "last_risk_check_ts": g.last_risk_check_ts,
            "started_ts": self.started_epoch_secs,
        });

        let operational = json!({
            "schema_version": 1,
            "generated_at": Utc::now().to_rfc3339(),
            "state": g.operational_state,
            "reasons": failed,
            "signals": {
                "provider_quota": "healthy",
                "provider_rate": "healthy",
                "signer": "healthy",
                "order_fill": "healthy",
                "global_stop": "healthy",
                "reconciliation": "healthy"
            }
        });

        (failed.is_empty(), failed, snapshot, operational)
    }

    /// Render Prometheus text exposition (`text/plain; version=0.0.4`) covering all 47
    /// Bot metric families while obeying strict unknown-evidence semantics (an absent
    /// series is never fabricated as a healthy zero).
    #[must_use]
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(8192);
        let Ok(g) = self.inner.lock() else {
            return out;
        };
        let now_secs = Self::now_epoch_secs();

        // 1. Account health (one-hot)
        out.push_str("# HELP ops_account_health One-hot overall operational account health.\n");
        out.push_str("# TYPE ops_account_health gauge\n");
        for st in ["healthy", "degraded", "unknown", "stopped"] {
            let v = u8::from(g.operational_state == st);
            let _ = writeln!(out, "ops_account_health{{state=\"{st}\"}} {v}");
        }

        // 2. Global stop state, revision, age
        out.push_str("# HELP ops_global_stop One-hot latched global control mode.\n");
        out.push_str("# TYPE ops_global_stop gauge\n");
        for st in OPS_GLOBAL_STOP_STATES {
            let v = u8::from(g.global_stop_state == st);
            let _ = writeln!(out, "ops_global_stop{{state=\"{st}\"}} {v}");
        }
        if let Some(rev) = g.global_stop_revision {
            out.push_str("# TYPE ops_global_stop_revision gauge\n");
            let _ = writeln!(out, "ops_global_stop_revision {rev}");
        }
        if let Some(obs_ts) = g.global_stop_observed_epoch_secs {
            out.push_str("# TYPE ops_global_stop_age_seconds gauge\n");
            let _ = writeln!(
                out,
                "ops_global_stop_age_seconds {:.3}",
                (now_secs - obs_ts).max(0.0)
            );
        }

        // 3. Signing counters & ratios
        let signing_total =
            g.signing_success_total + g.signing_denied_total + g.signing_error_total;
        out.push_str("# HELP signer_signing_total Order signing attempts by outcome.\n");
        out.push_str("# TYPE signer_signing_total counter\n");
        let _ = writeln!(
            out,
            "signer_signing_total{{outcome=\"success\"}} {}",
            g.signing_success_total
        );
        let _ = writeln!(
            out,
            "signer_signing_total{{outcome=\"denied\"}} {}",
            g.signing_denied_total
        );
        let _ = writeln!(
            out,
            "signer_signing_total{{outcome=\"error\"}} {}",
            g.signing_error_total
        );

        let signing_ratio_known = signing_total > 0;
        let signing_to_order_known = g.signing_success_total > 0 && g.orders_submitted_total > 0;
        let order_to_fill_known =
            g.orders_submitted_total >= 5 && g.filled_order_overflow_total == 0;
        let signing_to_fill_known =
            g.signing_success_total > 0 && g.filled_order_overflow_total == 0;

        out.push_str("# TYPE ops_ratio_evidence_known gauge\n");
        let _ = writeln!(
            out,
            "ops_ratio_evidence_known{{ratio=\"signing_success\"}} {}",
            u8::from(signing_ratio_known)
        );
        let _ = writeln!(
            out,
            "ops_ratio_evidence_known{{ratio=\"signing_failure\"}} {}",
            u8::from(signing_ratio_known)
        );
        let _ = writeln!(
            out,
            "ops_ratio_evidence_known{{ratio=\"signing_to_order\"}} {}",
            u8::from(signing_to_order_known)
        );
        let _ = writeln!(
            out,
            "ops_ratio_evidence_known{{ratio=\"order_to_fill\"}} {}",
            u8::from(order_to_fill_known)
        );
        let _ = writeln!(
            out,
            "ops_ratio_evidence_known{{ratio=\"signing_to_fill\"}} {}",
            u8::from(signing_to_fill_known)
        );

        if signing_ratio_known {
            out.push_str("# TYPE ops_signer_signing_success_ratio gauge\n");
            let _ = writeln!(
                out,
                "ops_signer_signing_success_ratio {:.6}",
                g.signing_success_total as f64 / signing_total as f64
            );
            out.push_str("# TYPE ops_signer_signing_failure_ratio gauge\n");
            let _ = writeln!(
                out,
                "ops_signer_signing_failure_ratio {:.6}",
                (g.signing_denied_total + g.signing_error_total) as f64 / signing_total as f64
            );
        }
        if signing_to_order_known {
            out.push_str("# TYPE ops_signing_to_order_ratio gauge\n");
            let _ = writeln!(
                out,
                "ops_signing_to_order_ratio {:.6}",
                g.orders_submitted_total as f64 / g.signing_success_total as f64
            );
        }
        if order_to_fill_known {
            out.push_str("# TYPE ops_order_to_fill_ratio gauge\n");
            let _ = writeln!(
                out,
                "ops_order_to_fill_ratio {:.6}",
                g.filled_order_total as f64 / g.orders_submitted_total as f64
            );
        }
        if signing_to_fill_known {
            out.push_str("# TYPE ops_signing_to_fill_ratio gauge\n");
            let _ = writeln!(
                out,
                "ops_signing_to_fill_ratio {:.6}",
                g.filled_order_total as f64 / g.signing_success_total as f64
            );
        }

        // 4. Operational signal states (one-hot across all 6 signals x 5 states)
        let signer_sig = if !signing_ratio_known {
            "unknown"
        } else if (g.signing_denied_total + g.signing_error_total) * 10 > signing_total {
            "degraded"
        } else {
            "healthy"
        };
        let order_fill_sig = if g.filled_order_overflow_total > 0 {
            "unknown"
        } else if !order_to_fill_known {
            "healthy"
        } else if (g.filled_order_total as f64 / g.orders_submitted_total as f64) < 0.5 {
            "degraded"
        } else {
            "healthy"
        };
        let global_stop_sig = match g.global_stop_state.as_str() {
            "active" => "healthy",
            "entries_paused" => "degraded",
            "full_stop" => "stopped",
            _ => "unknown",
        };
        let recon_sig = match g.last_reconciliation_epoch_secs {
            None => "unknown",
            Some(ts) if (now_secs - ts) > 300.0 => "stale",
            Some(_) => "healthy",
        };
        let quota_sig = if g.provider_budgets.is_empty()
            || g.provider_budgets.values().any(|b| !b.evidence_known)
        {
            "unknown"
        } else if g
            .provider_budgets
            .values()
            .any(|b| b.state == "degraded" || b.state == "paused")
        {
            "degraded"
        } else {
            "healthy"
        };
        let rate_sig = if g.provider_rates.is_empty()
            || g.provider_rates.values().any(|r| !r.evidence_known)
        {
            "unknown"
        } else if g.provider_rates.values().any(|r| r.remaining_ratio < 0.1) {
            "degraded"
        } else {
            "healthy"
        };

        out.push_str("# TYPE ops_signal_state gauge\n");
        for (sig, active_state) in [
            (OPS_SIGNALS[0], quota_sig),
            (OPS_SIGNALS[1], rate_sig),
            (OPS_SIGNALS[2], signer_sig),
            (OPS_SIGNALS[3], order_fill_sig),
            (OPS_SIGNALS[4], global_stop_sig),
            (OPS_SIGNALS[5], recon_sig),
        ] {
            for st in OPS_SIGNAL_STATES {
                let _ = writeln!(
                    out,
                    "ops_signal_state{{signal=\"{sig}\",state=\"{st}\"}} {}",
                    u8::from(active_state == st)
                );
            }
        }

        // 5. Reconciliation freshness & drift counters
        let recon_known = g.last_reconciliation_epoch_secs.is_some();
        out.push_str("# TYPE ops_reconciliation_evidence_known gauge\n");
        let _ = writeln!(
            out,
            "ops_reconciliation_evidence_known {}",
            u8::from(recon_known)
        );
        if let Some(ts) = g.last_reconciliation_epoch_secs {
            let age = (now_secs - ts).max(0.0);
            out.push_str("# TYPE ops_reconciliation_age_seconds gauge\n");
            let _ = writeln!(out, "ops_reconciliation_age_seconds {age:.3}");
            out.push_str("# TYPE telemetry_reconciliation_age_seconds gauge\n");
            let _ = writeln!(out, "telemetry_reconciliation_age_seconds {age:.3}");
        }
        if !g.reconciliation_outcomes.is_empty() {
            out.push_str("# TYPE telemetry_reconciliation_total counter\n");
            for (outcome, count) in &g.reconciliation_outcomes {
                let _ = writeln!(
                    out,
                    "telemetry_reconciliation_total{{outcome=\"{outcome}\"}} {count}"
                );
            }
        }
        out.push_str("# TYPE reconciliation_negative_delta_total counter\n");
        let _ = writeln!(
            out,
            "reconciliation_negative_delta_total {}",
            g.reconciliation_negative_delta_total
        );
        out.push_str("# TYPE reconciliation_auto_release_ambiguous_total counter\n");
        let _ = writeln!(
            out,
            "reconciliation_auto_release_ambiguous_total {}",
            g.reconciliation_auto_release_ambiguous_total
        );

        // 6. Provider budget & rate gauges
        if !g.provider_budgets.is_empty() {
            out.push_str("# TYPE provider_budget_used_units gauge\n");
            out.push_str("# TYPE provider_budget_limit_units gauge\n");
            out.push_str("# TYPE provider_budget_remaining_units gauge\n");
            out.push_str("# TYPE provider_budget_reserved_units gauge\n");
            out.push_str("# TYPE provider_budget_utilization_ratio gauge\n");
            out.push_str("# TYPE provider_budget_evidence_known gauge\n");
            out.push_str("# TYPE provider_budget_state gauge\n");
            for (prov, b) in &g.provider_budgets {
                let _ = writeln!(
                    out,
                    "provider_budget_used_units{{provider=\"{prov}\"}} {:.6}",
                    b.used_units
                );
                if b.limit_units > 0.0 {
                    let _ = writeln!(
                        out,
                        "provider_budget_limit_units{{provider=\"{prov}\"}} {:.6}",
                        b.limit_units
                    );
                    let _ = writeln!(
                        out,
                        "provider_budget_utilization_ratio{{provider=\"{prov}\"}} {:.6}",
                        (b.used_units / b.limit_units).clamp(0.0, 10.0)
                    );
                }
                if let Some(rem) = b.remaining_units {
                    let _ = writeln!(
                        out,
                        "provider_budget_remaining_units{{provider=\"{prov}\"}} {:.6}",
                        rem
                    );
                }
                let _ = writeln!(
                    out,
                    "provider_budget_reserved_units{{provider=\"{prov}\"}} {:.6}",
                    b.reserved_units
                );
                let _ = writeln!(
                    out,
                    "provider_budget_evidence_known{{provider=\"{prov}\"}} {}",
                    u8::from(b.evidence_known)
                );
                for st in OPS_PROVIDER_BUDGET_STATES {
                    let _ = writeln!(
                        out,
                        "provider_budget_state{{provider=\"{prov}\",state=\"{st}\"}} {}",
                        u8::from(b.state == st)
                    );
                }
            }
        }
        if !g.provider_rates.is_empty() {
            out.push_str("# TYPE provider_rate_used gauge\n");
            out.push_str("# TYPE provider_rate_limit_per_second gauge\n");
            out.push_str("# TYPE provider_rate_remaining_ratio gauge\n");
            out.push_str("# TYPE provider_rate_evidence_known gauge\n");
            for (prov, r) in &g.provider_rates {
                let _ = writeln!(
                    out,
                    "provider_rate_used{{provider=\"{prov}\"}} {:.6}",
                    r.used
                );
                let _ = writeln!(
                    out,
                    "provider_rate_limit_per_second{{provider=\"{prov}\"}} {:.6}",
                    r.limit_per_second
                );
                if r.evidence_known {
                    let _ = writeln!(
                        out,
                        "provider_rate_remaining_ratio{{provider=\"{prov}\"}} {:.6}",
                        r.remaining_ratio
                    );
                }
                let _ = writeln!(
                    out,
                    "provider_rate_evidence_known{{provider=\"{prov}\"}} {}",
                    u8::from(r.evidence_known)
                );
            }
        }

        // 7. Order, fill, distinct filled-order cohort & overflow counters
        out.push_str("# TYPE orders_submitted_total counter\n");
        let _ = writeln!(out, "orders_submitted_total {}", g.orders_submitted_total);
        out.push_str("# TYPE telemetry_order_outcome_total counter\n");
        for outcome in [
            "submitted",
            "canceled",
            "rejected",
            "not_fillable",
            "ambiguous",
        ] {
            let count = g.order_outcomes.get(outcome).copied().unwrap_or(0);
            let _ = writeln!(
                out,
                "telemetry_order_outcome_total{{outcome=\"{outcome}\"}} {count}"
            );
        }
        out.push_str("# TYPE telemetry_fill_total counter\n");
        let _ = writeln!(
            out,
            "telemetry_fill_total{{outcome=\"observed\"}} {}",
            g.fills_observed_total
        );
        let _ = writeln!(
            out,
            "telemetry_fill_total{{outcome=\"duplicate\"}} {}",
            g.fills_duplicate_total
        );
        out.push_str("# TYPE telemetry_filled_order_total counter\n");
        let _ = writeln!(out, "telemetry_filled_order_total {}", g.filled_order_total);
        out.push_str("# TYPE telemetry_filled_order_overflow_total counter\n");
        let _ = writeln!(
            out,
            "telemetry_filled_order_overflow_total {}",
            g.filled_order_overflow_total
        );

        // 8. Active entities gauge
        out.push_str("# HELP telemetry_active_entities Active runtime entity counts.\n");
        out.push_str("# TYPE telemetry_active_entities gauge\n");
        let _ = writeln!(
            out,
            "telemetry_active_entities{{entity=\"leaders\"}} {}",
            g.active_leader_count
        );
        let _ = writeln!(
            out,
            "telemetry_active_entities{{entity=\"tasks\"}} {}",
            g.active_task_count
        );
        let _ = writeln!(
            out,
            "telemetry_active_entities{{entity=\"intents\"}} {}",
            g.pending_intents
        );
        let _ = writeln!(
            out,
            "telemetry_active_entities{{entity=\"reservations\"}} {}",
            g.reservations
        );
        let _ = writeln!(
            out,
            "telemetry_active_entities{{entity=\"locks\"}} {}",
            g.stale_locks
        );

        // 9. Bounded queues
        if !g.queues.is_empty() {
            out.push_str("# TYPE telemetry_queue_depth gauge\n");
            out.push_str("# TYPE telemetry_queue_utilization_ratio gauge\n");
            out.push_str("# TYPE telemetry_queue_overflow_total counter\n");
            out.push_str("# TYPE telemetry_queue_oldest_age_seconds gauge\n");
            out.push_str("# TYPE telemetry_queue_observed_at_seconds gauge\n");
            out.push_str("# TYPE telemetry_queue_timeout_total counter\n");
            out.push_str("# TYPE telemetry_queue_recovery_total counter\n");
            for (q, obs) in &g.queues {
                let _ = writeln!(out, "telemetry_queue_depth{{queue=\"{q}\"}} {}", obs.depth);
                if obs.capacity > 0 {
                    let _ = writeln!(
                        out,
                        "telemetry_queue_utilization_ratio{{queue=\"{q}\"}} {:.6}",
                        obs.depth as f64 / obs.capacity as f64
                    );
                }
                let _ = writeln!(
                    out,
                    "telemetry_queue_overflow_total{{queue=\"{q}\"}} {}",
                    obs.overflow_total
                );
                let _ = writeln!(
                    out,
                    "telemetry_queue_oldest_age_seconds{{queue=\"{q}\"}} {:.3}",
                    obs.oldest_age_seconds
                );
                if obs.observed_at_seconds > 0.0 {
                    let _ = writeln!(
                        out,
                        "telemetry_queue_observed_at_seconds{{queue=\"{q}\"}} {:.3}",
                        obs.observed_at_seconds
                    );
                }
                if matches!(q.as_str(), "leader" | "worker") {
                    let _ = writeln!(
                        out,
                        "telemetry_queue_timeout_total{{operation=\"handler\",queue=\"{q}\"}} {}",
                        obs.handler_timeout_total
                    );
                    let _ = writeln!(
                        out,
                        "telemetry_queue_timeout_total{{operation=\"drain\",queue=\"{q}\"}} {}",
                        obs.drain_timeout_total
                    );
                }
                let _ = writeln!(
                    out,
                    "telemetry_queue_recovery_total{{queue=\"{q}\"}} {}",
                    obs.recovery_total
                );
            }
        }

        // 10. Latency histograms, failure counters, task/runtime states, WSS age & onchain WS
        if !g.latency_histograms.is_empty() {
            out.push_str("# TYPE telemetry_latency_seconds histogram\n");
            for (phase, hist) in &g.latency_histograms {
                for (idx, bound) in LATENCY_BUCKETS.iter().enumerate() {
                    let _ = writeln!(
                        out,
                        "telemetry_latency_seconds_bucket{{le=\"{bound}\",phase=\"{phase}\"}} {}",
                        hist.buckets[idx]
                    );
                }
                let _ = writeln!(
                    out,
                    "telemetry_latency_seconds_bucket{{le=\"+Inf\",phase=\"{phase}\"}} {}",
                    hist.count
                );
                let _ = writeln!(
                    out,
                    "telemetry_latency_seconds_sum{{phase=\"{phase}\"}} {:.6}",
                    hist.sum
                );
                let _ = writeln!(
                    out,
                    "telemetry_latency_seconds_count{{phase=\"{phase}\"}} {}",
                    hist.count
                );
            }
        }
        if !g.emit_failures.is_empty() {
            out.push_str("# TYPE telemetry_emit_failure_total counter\n");
            for (prod, c) in &g.emit_failures {
                let _ = writeln!(
                    out,
                    "telemetry_emit_failure_total{{producer=\"{prod}\"}} {c}"
                );
            }
        }
        if !g.sink_failures.is_empty() {
            out.push_str("# TYPE telemetry_sink_failure_total counter\n");
            for (sink, c) in &g.sink_failures {
                let _ = writeln!(out, "telemetry_sink_failure_total{{sink=\"{sink}\"}} {c}");
            }
        }
        if !g.task_decisions.is_empty() {
            out.push_str("# TYPE telemetry_task_decision_total counter\n");
            for (outcome, c) in &g.task_decisions {
                let _ = writeln!(
                    out,
                    "telemetry_task_decision_total{{outcome=\"{outcome}\"}} {c}"
                );
            }
        }
        if !g.runtime_states.is_empty() {
            out.push_str("# TYPE telemetry_runtime_state_total counter\n");
            for (st, c) in &g.runtime_states {
                let _ = writeln!(out, "telemetry_runtime_state_total{{state=\"{st}\"}} {c}");
            }
        }
        if !g.wss_last_message_epoch.is_empty() {
            out.push_str("# TYPE telemetry_wss_age_seconds gauge\n");
            for (stream, ts) in &g.wss_last_message_epoch {
                let _ = writeln!(
                    out,
                    "telemetry_wss_age_seconds{{stream=\"{stream}\"}} {:.3}",
                    (now_secs - *ts).max(0.0)
                );
            }
        }
        if !g.onchain_ws_connected.is_empty() {
            out.push_str("# TYPE onchain_ws_connected gauge\n");
            for (stream, up) in &g.onchain_ws_connected {
                let _ = writeln!(
                    out,
                    "onchain_ws_connected{{stream=\"{stream}\"}} {}",
                    u8::from(*up)
                );
            }
        }

        out
    }
}

/// Build `:9102` Axum router (`/health`, `/health/ready`, `/health/live`, `/metrics`).
pub fn build_health_router(tracker: Arc<ReadinessTracker>) -> Router {
    Router::new()
        .route("/health", get(handle_health))
        .route("/health/ready", get(handle_health_ready))
        .route("/health/live", get(handle_health_live))
        .route("/metrics", get(handle_metrics))
        .with_state(tracker)
}

async fn handle_health(State(tracker): State<Arc<ReadinessTracker>>) -> impl IntoResponse {
    let (_, _, snap, _) = tracker.evaluate_strict();
    let ok = snap.get("db_ok").and_then(Value::as_bool).unwrap_or(false)
        && snap.get("api_ok").and_then(Value::as_bool).unwrap_or(false);
    (
        StatusCode::OK,
        axum::Json(json!({ "ok": ok, "readiness": snap })),
    )
}

async fn handle_health_ready(State(tracker): State<Arc<ReadinessTracker>>) -> impl IntoResponse {
    let (ok, failed, snap, op_health) = tracker.evaluate_strict();
    let code = if ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        code,
        axum::Json(json!({
            "ok": ok,
            "failed": failed,
            "readiness": snap,
            "operational_health": op_health,
        })),
    )
}

async fn handle_health_live() -> impl IntoResponse {
    (
        StatusCode::OK,
        axum::Json(json!({ "ok": true, "status": "alive" })),
    )
}

async fn handle_metrics(State(tracker): State<Arc<ReadinessTracker>>) -> impl IntoResponse {
    let body = tracker.render_prometheus();
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )],
        body,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prometheus_respects_unknown_semantics_and_exports_every_metric_family() {
        let tracker = ReadinessTracker::new("paper");

        // Before observations arrive, ratios and reconciliation age MUST be absent (never fabricated as 0)!
        let initial = tracker.render_prometheus();
        assert!(initial.contains("ops_ratio_evidence_known{ratio=\"order_to_fill\"} 0"));
        assert!(initial.contains("ops_reconciliation_evidence_known 0"));
        assert!(!initial.contains("ops_order_to_fill_ratio "));
        assert!(!initial.contains("ops_reconciliation_age_seconds "));

        // Populate every bounded subsystem observation and verify ALL 47 catalogued metric families render!
        tracker.set_global_stop("active", 3);
        for _ in 0..6 {
            tracker.record_signing("success");
            tracker.record_order_submitted();
        }
        tracker.record_signing("denied");
        tracker.record_distinct_order_fill("ord-1");
        tracker.record_distinct_order_fill("ord-1"); // duplicate partial fill counts once in filled_order_total!
        tracker.record_distinct_order_fill("ord-2");
        tracker.record_distinct_order_fill("ord-3");
        tracker.record_reconciliation_outcome("ok", false, 0);
        tracker.set_provider_budget("alchemy", 100.0, 1000.0, Some(900.0), 50.0, "healthy");
        tracker.set_provider_rate("alchemy", 10.0, 100.0);
        tracker.observe_queue("leader", 2, 128, 0.05);
        tracker.record_queue_overflow("leader");
        tracker.record_queue_timeout("leader", "handler");
        tracker.record_queue_recovery("leader");
        tracker.observe_latency("copy_decision", 0.015);
        tracker.record_emit_failure("runtime");
        tracker.record_sink_failure("outbox");
        tracker.record_task_decision("copy");
        tracker.record_runtime_state("running");
        tracker.record_wss_message("market");
        tracker.set_onchain_ws_connected("orderfilled", true);

        let rendered = tracker.render_prometheus();
        assert!(rendered.contains("telemetry_filled_order_total 3"));
        assert!(rendered.contains("telemetry_fill_total{outcome=\"duplicate\"} 1"));
        assert!(rendered.contains("ops_ratio_evidence_known{ratio=\"order_to_fill\"} 1"));
        assert!(rendered.contains("ops_order_to_fill_ratio 0.500000"));
        for (metric_name, kind) in BOT_METRIC_SCHEMAS {
            assert!(
                rendered.contains(&format!("# TYPE {metric_name} {kind}")),
                "missing metric # TYPE header for {metric_name} ({kind})"
            );
        }
    }
}
