//! Complete `pmcopy` CLI implementation with exact exit-code contracts
//! (`0` ok, `1` operational/blocked/config failure, `2` CLI/validation error, `130` SIGINT/SIGTERM).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use clap::{Args, Parser, Subcommand};
use futures_util::StreamExt;
use reqwest::redirect;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::Row;

use crate::adapters::polymarket::clob::PolymarketClobClient;
use crate::adapters::polymarket::data::PolymarketDataClient;
use crate::adapters::polymarket::gamma::PolymarketGammaClient;
use crate::adapters::polymarket::gateway::{ClobGateway, DirectClobGateway, PaperExecutionGateway};
use crate::adapters::polymarket::relayer::{DepositWalletRelayerClient, RelayerApiKeyCredentials};
use crate::adapters::polymarket::settlement::{
    LocalSettlementBatchSigner, PolygonSettlementReader, PolymarketSettlementGateway,
    SettlementBatchSigner,
};
use crate::config::{AppConfig, LoadConfigOptions, settings};
use crate::detection::order_filled::decode_order_filled_log;
use crate::detection::sqlite_state::{MinedActionObservation, SqliteDetectionState};
use crate::discovery::{ProfileClosedPositionRow, ProfileTradeRow, StrategyProfiler};
use crate::domain::secrets::RelayerBuilderCredentials;
use crate::error::BotError;
use crate::execution::IntentRegistry;
use crate::execution::coordinator::VenueReconciler;
use crate::market_data::store::MarketStateStore;
use crate::math::units::{EvmAddress, OrderSide};
use crate::risk::AccountLossPolicy;
use crate::runtime::{
    BotRuntimeEngine, build_execution_signer_mode, build_polymarket_origins,
    build_polymarket_transport, obtain_l2_session, resolve_canonical_account_id, trader_tasks,
};
use crate::signing::eip712::LocalEoaSigner;
use crate::storage::postgres::extended_repos::{LeaderHistoryRepo, StaleLocksRepo};
use crate::storage::postgres::locks_and_repos::{ReservationsRepo, TradingControlRepo};
use crate::storage::postgres::risk_repos::{
    AccountExposureRepo, AccountLossStateRepo, DayStartEquity,
};
use crate::storage::postgres::{PgPoolConfig, PostgresMigrationRunner};

/// Self-hosted Polymarket copy-trading bot CLI (`pmcopy`).
#[derive(Debug, Parser)]
#[command(
    name = "pmcopy",
    version,
    about = "Self-hosted Polymarket copy-trading engine"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Start the main bot runtime loop (no `--live` flag; mode comes strictly from config + DB `trading_control`).
    Run,
    /// Preview or execute read-only historical RPC import plans.
    HistoryImport {
        #[arg(long)]
        plan: PathBuf,
        #[arg(long)]
        journal: Option<PathBuf>,
        #[arg(long)]
        execute_read_only: bool,
    },
    /// Run preflight operational & safety checks (`--live` or `--paper`).
    Doctor {
        #[arg(long, conflicts_with = "paper", required_unless_present = "paper")]
        live: bool,
        #[arg(long, conflicts_with = "live", required_unless_present = "live")]
        paper: bool,
    },
    /// Print non-failing runtime & database status summary JSON.
    Status,
    /// Inspect or reconcile orders.
    Orders {
        #[command(subcommand)]
        action: OrdersAction,
    },
    /// List copy tasks or load them from `config/traders/*.yml`.
    Tasks {
        #[command(subcommand)]
        action: TasksAction,
    },
    /// Query open non-dust positions from PostgreSQL.
    Positions {
        #[arg(long)]
        user_id: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Print, validate, or explain configuration settings.
    Config {
        #[command(subcommand)]
        action: ConfigAction,
    },
    /// Dry-run or execute scoped order reconciliation.
    Reconcile(ReconcileArgs),
    /// List or resolve active/expired order reservations.
    Reservations {
        #[command(subcommand)]
        action: ReservationsAction,
    },
    /// List or resolve stale pre-POST submission locks.
    StaleLocks {
        #[command(subcommand)]
        action: StaleLocksAction,
    },
    /// Compare PostgreSQL positions against live Polymarket positions.
    Drift {
        #[command(subcommand)]
        action: DriftAction,
    },
    /// Profile a leader wallet's 18 strategy features and archetype.
    ProfileLeader {
        #[arg(long)]
        wallet: String,
        #[arg(long, default_value_t = 30)]
        lookback_days: u32,
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Inspect, pause, or resume platform-wide `trading_control` kill switch.
    Trading {
        #[command(subcommand)]
        action: TradingAction,
    },
    /// Inspect or clear the loss stop, which blocks new BUYs until it is cleared.
    Risk {
        #[command(subcommand)]
        action: RiskAction,
    },
    /// Preview or submit gasless Polymarket Relayer redemptions.
    Redeem {
        #[arg(long, conflicts_with = "dry_run")]
        execute: bool,
        #[arg(long, conflicts_with = "execute")]
        dry_run: bool,
        #[arg(long)]
        user_id: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Local financial-client-free source frame collector.
    Capture {
        #[command(subcommand)]
        action: CaptureAction,
    },
    /// HTTP readiness probe for Docker HEALTHCHECK and staging verification.
    HealthCheck {
        /// Optional explicit readiness URL (defaults to `http://127.0.0.1:<metrics_port>/health/ready`).
        #[arg(long)]
        url: Option<String>,
        /// Request timeout in seconds (1..=30).
        #[arg(long, default_value_t = 5)]
        timeout_secs: u64,
    },
}

#[derive(Debug, Subcommand)]
pub enum TasksAction {
    /// List the stored copy tasks.
    List,
    /// Apply every change of the trader files to the stored copy tasks.
    Sync {
        /// Also delete stored copy tasks that have no trader file.
        #[arg(long)]
        prune: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum OrdersAction {
    Pending {
        #[arg(long)]
        user_id: Option<String>,
    },
    Reconcile(ReconcileArgs),
}

#[derive(Debug, Clone, Args)]
pub struct ReconcileArgs {
    /// Wallet whose orders are checked. The configured one by default.
    #[arg(long)]
    pub user_id: Option<String>,
    /// Only report, change nothing.
    #[arg(long)]
    pub dry_run: bool,
}

#[derive(Debug, Subcommand)]
pub enum ConfigAction {
    Print {
        #[arg(long, default_value_t = true)]
        redacted: bool,
    },
    Validate,
    /// Explain one setting, or list all of them.
    Explain {
        #[arg(default_value = "")]
        key: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum ReservationsAction {
    List {
        #[arg(long)]
        user_id: Option<String>,
        #[arg(long)]
        include_expired: bool,
    },
    Resolve {
        #[arg(long)]
        user_id: Option<String>,
        #[arg(long, conflicts_with = "apply")]
        dry_run: bool,
        #[arg(long, conflicts_with = "dry_run")]
        apply: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum StaleLocksAction {
    List {
        #[arg(long)]
        ttl_seconds: Option<i64>,
        #[arg(long)]
        user_id: Option<String>,
    },
    Resolve {
        #[arg(long)]
        ttl_seconds: Option<i64>,
        #[arg(long)]
        user_id: Option<String>,
        #[arg(long, conflicts_with = "apply")]
        dry_run: bool,
        #[arg(long, conflicts_with = "dry_run")]
        apply: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum DriftAction {
    Check {
        #[arg(long)]
        user_id: Option<String>,
        #[arg(long, default_value = "0.000001")]
        epsilon: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum TradingAction {
    Status,
    Pause {
        #[arg(long)]
        reason: String,
        #[arg(long)]
        operator: Option<String>,
    },
    Resume {
        /// Must be LIVE in live mode. Not needed in paper mode.
        #[arg(long)]
        confirm: Option<String>,
        #[arg(long)]
        reason: String,
        #[arg(long)]
        operator: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum RiskAction {
    /// Show whether the loss stop is tripped, and by what.
    Status,
    /// Clear a tripped loss stop. Refused while the loss of today is still over its cap.
    Reset {
        #[arg(long)]
        reason: String,
        /// Accept the current equity as the new peak. Needed after a withdrawal or a drawdown.
        #[arg(long)]
        rebase: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum CaptureAction {
    Start {
        #[arg(long)]
        journal: PathBuf,
        #[arg(long, num_args = 1..)]
        wallet: Vec<String>,
        #[arg(long, default_value = "alchemy")]
        provider: String,
        #[arg(long)]
        frames: PathBuf,
    },
    Run {
        #[arg(long)]
        journal: PathBuf,
        #[arg(long, num_args = 1..)]
        wallet: Vec<String>,
        #[arg(long, default_value = "alchemy")]
        provider: String,
        #[arg(long)]
        frames: PathBuf,
    },
    Status {
        #[arg(long)]
        journal: PathBuf,
        #[arg(long, num_args = 1..)]
        wallet: Vec<String>,
    },
    Stop {
        #[arg(long)]
        journal: PathBuf,
    },
}

/// Parse arguments and execute the requested `pmcopy` command, returning exact POSIX exit code.
///
/// NOTE: Never calls `chdir()` and never mutates `/proc/self/environ` .
pub async fn run_cli_from_iter<I, T>(args: I, config_opts: LoadConfigOptions) -> i32
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let cli = match Cli::try_parse_from(args) {
        Ok(c) => c,
        Err(e) => {
            let code = if e.use_stderr() { 2 } else { 0 };
            let _ = e.print();
            return code;
        }
    };

    match execute_command(cli.command, config_opts).await {
        Ok((code, Some(out))) => {
            println!("{out}");
            code
        }
        Ok((code, None)) => code,
        Err((code, msg)) => {
            eprintln!("{msg}");
            code
        }
    }
}

async fn execute_command(
    cmd: Commands,
    config_opts: LoadConfigOptions,
) -> Result<(i32, Option<Value>), (i32, String)> {
    match cmd {
        Commands::Config { action } => match action {
            ConfigAction::Explain { key } => Ok((0, Some(settings::explain(&key)))),
            ConfigAction::Validate => match AppConfig::load(config_opts) {
                Ok(_) => Ok((0, Some(json!({ "valid": true, "errors": [] })))),
                Err(e) => Ok((
                    1,
                    Some(json!({ "valid": false, "errors": [e.to_string()] })),
                )),
            },
            ConfigAction::Print { redacted: _ } => {
                let cfg = AppConfig::load(config_opts)
                    .map_err(|e| (1, format!("config_validation_failed: {e}")))?;
                Ok((0, Some(cfg.to_redacted_json())))
            }
        },

        Commands::Status => {
            // `status` ALWAYS exits 0, embedding `config_error` or `db_error` inside JSON!
            let cfg = match AppConfig::load(config_opts) {
                Ok(c) => c,
                Err(e) => {
                    return Ok((
                        0,
                        Some(json!({
                            "ok": false,
                            "config_error": e.to_string(),
                        })),
                    ));
                }
            };
            let dsn = cfg.database_dsn();
            if dsn.is_empty() {
                return Ok((
                    0,
                    Some(json!({
                        "ok": false,
                        "environment": cfg.environment,
                        "mode": cfg.trading_mode(),
                        "db_error": "database_dsn_missing",
                    })),
                ));
            }
            match PgPoolConfig::from_dsn(&dsn) {
                Ok(pcfg) => match pcfg.connect().await {
                    Ok(pool) => {
                        let now_epoch = Utc::now().timestamp();
                        let pos_cnt: i64 = sqlx::query_scalar(
                            "SELECT COUNT(*) FROM positions WHERE ABS(size_tokens::numeric) > 0.000000000001",
                        )
                        .fetch_one(&pool)
                        .await
                        .unwrap_or(0);
                        let res_cnt: i64 = sqlx::query_scalar(
                            "SELECT COUNT(*) FROM order_reservations WHERE status = 'active' AND expires_at > $1",
                        )
                        .bind(now_epoch)
                        .fetch_one(&pool)
                        .await
                        .unwrap_or(0);
                        let pending_orders_cnt: i64 = sqlx::query_scalar(
                            "SELECT COUNT(*) FROM orders WHERE status NOT IN ('filled','filled_reconciled','trade_confirmed','confirmed','cancelled','canceled','expired','rejected','confirmed_absent','auto_released_ambiguous','terminal_failed','submission_failed')",
                        )
                        .fetch_one(&pool)
                        .await
                        .unwrap_or(0);
                        let active_tasks_cnt: i64 = sqlx::query_scalar(
                            "SELECT COUNT(*) FROM copy_tasks WHERE status = 'active' AND deleted_at IS NULL",
                        )
                        .fetch_one(&pool)
                        .await
                        .unwrap_or(0);
                        let (trading_enabled, trading_gen, trading_reason) =
                            TradingControlRepo::get_platform_state(&pool)
                                .await
                                .unwrap_or((true, 0, String::new()));

                        Ok((
                            0,
                            Some(json!({
                                "ok": true,
                                "environment": cfg.environment,
                                "mode": cfg.trading_mode(),
                                "positions_count": pos_cnt,
                                "active_reservations_count": res_cnt,
                                "pending_orders_count": pending_orders_cnt,
                                "active_tasks_count": active_tasks_cnt,
                                "trading_control": {
                                    "enabled": trading_enabled,
                                    "generation": trading_gen,
                                    "reason": trading_reason,
                                },
                            })),
                        ))
                    }
                    Err(_) => Ok((
                        0,
                        Some(json!({ "ok": false, "db_error": "postgres_connection_failed" })),
                    )),
                },
                Err(e) => Ok((0, Some(json!({ "ok": false, "db_error": e.to_string() })))),
            }
        }

        Commands::Doctor { live, paper: _ } => {
            let mut checks = Vec::new();
            let mut blocked = false;

            let cfg = match AppConfig::load(config_opts) {
                Ok(c) => {
                    checks.push(json!({"check": "config_load", "status": "ok"}));
                    c
                }
                Err(e) => {
                    return Ok((
                        1,
                        Some(json!({
                            "status": "blocked",
                            "checks": [{"check": "config_load", "status": "blocked", "detail": e.to_string()}],
                        })),
                    ));
                }
            };

            if live && cfg.dry_run {
                blocked = true;
                checks.push(json!({
                    "check": "live_mode_mismatch",
                    "status": "blocked",
                    "detail": "doctor --live run while execution.trading_mode == 'paper'"
                }));
            }

            for (name, path) in [
                ("app_kill_switch", ["app", "kill_switch"]),
                ("execution_kill_switch", ["execution", "kill_switch"]),
            ] {
                if cfg.bool_at(&path, false) {
                    blocked = true;
                    checks.push(json!({"check": name, "status": "blocked"}));
                } else {
                    checks.push(json!({"check": name, "status": "ok"}));
                }
            }

            if live {
                let funder = cfg.str_at(&["wallet", "funder_address"]);
                if EvmAddress::from_str(&funder).is_err() {
                    blocked = true;
                    checks.push(json!({
                        "check": "wallet_funder_address",
                        "status": "blocked",
                        "detail": "valid 0x funder_address required in live mode"
                    }));
                } else {
                    checks.push(json!({"check": "wallet_funder_address", "status": "ok"}));
                }
            }

            let data_dir = {
                let raw = cfg.str_at(&["app", "data_dir"]);
                if raw.is_empty() {
                    cfg.deployment_root.join("data")
                } else {
                    let p = PathBuf::from(&raw);
                    if p.is_absolute() {
                        p
                    } else {
                        cfg.deployment_root.join(p)
                    }
                }
            };
            let probe = data_dir.join(".write-test");
            if std::fs::create_dir_all(&data_dir).is_ok() && std::fs::write(&probe, b"ok").is_ok() {
                let _ = std::fs::remove_file(&probe);
                checks.push(json!({"check": "data_dir_writable", "status": "ok"}));
            } else {
                blocked = true;
                checks.push(json!({
                    "check": "data_dir_writable",
                    "status": "blocked",
                    "detail": data_dir.display().to_string(),
                }));
            }

            // PostgreSQL + schema table count + stale locks inspection
            let dsn = cfg.database_dsn();
            if dsn.is_empty() {
                blocked = true;
                checks.push(
                    json!({"check": "postgres", "status": "blocked", "detail": "dsn_missing"}),
                );
            } else if let Ok(pcfg) = PgPoolConfig::from_dsn(&dsn) {
                match pcfg.connect().await {
                    Ok(pool) => {
                        let ok_q: Result<i32, _> =
                            sqlx::query_scalar("SELECT 1").fetch_one(&pool).await;
                        if ok_q.is_ok() {
                            let tbl_cnt: i64 = sqlx::query_scalar(
                                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'public'",
                            )
                            .fetch_one(&pool)
                            .await
                            .unwrap_or(0);
                            let stale_cnt =
                                StaleLocksRepo::list_stale_submission_locks(&pool, 120, None)
                                    .await
                                    .map(|v| v.len())
                                    .unwrap_or(0);
                            // Both are read as missing while the schema does not exist yet.
                            let tasks: i64 = sqlx::query_scalar(
                                "SELECT COUNT(*) FROM copy_tasks WHERE status = 'active'",
                            )
                            .fetch_one(&pool)
                            .await
                            .unwrap_or(0);
                            let trading = TradingControlRepo::get_platform_state(&pool)
                                .await
                                .is_ok_and(|(enabled, _, _)| enabled);
                            for (name, fine, detail) in [
                                (
                                    "copy_tasks",
                                    tasks > 0,
                                    "no active copy task; add config/traders/<name>.yml and run `pmcopy tasks sync`",
                                ),
                                (
                                    "trading_switch",
                                    trading,
                                    "trading is paused; run `pmcopy trading resume`",
                                ),
                            ] {
                                if fine {
                                    checks.push(json!({"check": name, "status": "ok"}));
                                } else {
                                    blocked = true;
                                    checks.push(json!({
                                        "check": name, "status": "blocked", "detail": detail,
                                    }));
                                }
                            }
                            checks.push(json!({
                                "check": "postgres",
                                "status": "ok",
                                "public_tables": tbl_cnt,
                                "stale_submission_locks": stale_cnt,
                            }));
                        } else {
                            blocked = true;
                            checks.push(json!({"check": "postgres", "status": "blocked"}));
                        }
                    }
                    Err(_) => {
                        blocked = true;
                        checks.push(json!({"check": "postgres", "status": "blocked"}));
                    }
                }
            } else {
                blocked = true;
                checks.push(
                    json!({"check": "postgres", "status": "blocked", "detail": "invalid_dsn"}),
                );
            }

            match cfg.polymarket_rpc_ws_url() {
                Some(_) => checks.push(json!({"check": "trade_source", "status": "ok"})),
                None => {
                    blocked = true;
                    checks.push(json!({
                        "check": "trade_source",
                        "status": "blocked",
                        "detail": "set PMCOPY__DETECTION__RPC_WS_URL, or the bot sees no trades",
                    }));
                }
            }

            let origins = build_polymarket_origins(&cfg);
            checks.push(json!({
                "check": "polymarket_origins",
                "status": "ok",
                "clob": origins.clob,
                "gamma": origins.gamma,
                "data": origins.data,
            }));

            let mut asked = vec![("polygon_node", ask_polygon_node(&cfg).await)];
            if live {
                asked.push(("polymarket_account", ask_polymarket_account(&cfg).await));
            }
            for (check, answer) in asked {
                blocked |= answer.is_err();
                checks.push(match answer {
                    Ok(detail) => json!({"check": check, "status": "ok", "detail": detail}),
                    Err(detail) => json!({"check": check, "status": "blocked", "detail": detail}),
                });
            }

            let overall = if blocked { "blocked" } else { "ok" };
            Ok((
                if blocked { 1 } else { 0 },
                Some(json!({
                    "status": overall,
                    "mode": if live { "live" } else { "paper" },
                    "checks": checks,
                })),
            ))
        }

        Commands::Trading { action } => {
            let cfg = AppConfig::load(config_opts)
                .map_err(|e| (1, format!("config_validation_failed: {e}")))?;
            if let TradingAction::Resume { confirm, .. } = &action {
                let confirmed = match confirm.as_deref() {
                    Some(word) => word == "LIVE",
                    None => cfg.trading_mode() != "live",
                };
                if !confirmed {
                    return Err((2, "live trading resumes only with `--confirm LIVE`".into()));
                }
            }
            let pool = connect_and_migrate(&cfg).await.map_err(|e| (1, e))?;
            let default_operator = || {
                std::env::var("USER")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "cli".into())
            };

            match action {
                TradingAction::Status => {
                    let (enabled, generation, reason) =
                        TradingControlRepo::get_platform_state(&pool)
                            .await
                            .map_err(|e| (1, e.to_string()))?;
                    Ok((
                        0,
                        Some(json!({
                            "enabled": enabled,
                            "generation": generation,
                            "reason": reason,
                        })),
                    ))
                }
                TradingAction::Pause { reason, operator } => {
                    let op = operator.unwrap_or_else(default_operator);
                    let generation =
                        TradingControlRepo::set_platform_state(&pool, false, &reason, &op)
                            .await
                            .map_err(|e| (1, e.to_string()))?;
                    Ok((
                        0,
                        Some(json!({
                            "enabled": false,
                            "generation": generation,
                            "reason": reason,
                            "operator": op,
                        })),
                    ))
                }
                TradingAction::Resume {
                    confirm: _,
                    reason,
                    operator,
                } => {
                    let op = operator.unwrap_or_else(default_operator);
                    let generation =
                        TradingControlRepo::set_platform_state(&pool, true, &reason, &op)
                            .await
                            .map_err(|e| (1, e.to_string()))?;
                    Ok((
                        0,
                        Some(json!({
                            "enabled": true,
                            "generation": generation,
                            "reason": reason,
                            "operator": op,
                        })),
                    ))
                }
            }
        }

        Commands::HistoryImport {
            plan,
            journal,
            execute_read_only,
        } => {
            let meta = std::fs::metadata(&plan).map_err(|_| {
                (
                    2,
                    "{\"complete\":false,\"reason\":\"history_import_unavailable\"}".into(),
                )
            })?;
            if meta.len() > 256 * 1024 {
                return Err((
                    2,
                    "{\"complete\":false,\"reason\":\"plan_too_large\"}".into(),
                ));
            }
            let raw = std::fs::read_to_string(&plan).map_err(|_| {
                (
                    2,
                    "{\"complete\":false,\"reason\":\"history_import_unavailable\"}".into(),
                )
            })?;
            let plan_val: Value = serde_json::from_str(&raw).map_err(|_| {
                (
                    2,
                    "{\"complete\":false,\"reason\":\"invalid_plan_json\"}".into(),
                )
            })?;
            let Some(plan_obj) = plan_val.as_object() else {
                return Err((
                    2,
                    "{\"complete\":false,\"reason\":\"plan_must_be_json_object\"}".into(),
                ));
            };
            if let (Some(from_b), Some(to_b)) = (
                plan_obj.get("from_block").and_then(Value::as_u64),
                plan_obj.get("to_block").and_then(Value::as_u64),
            ) && from_b > to_b
            {
                return Err((
                    2,
                    "{\"complete\":false,\"reason\":\"invalid_block_range\"}".into(),
                ));
            }

            if !execute_read_only {
                return Ok((
                    0,
                    Some(json!({
                        "complete": true,
                        "preview": true,
                        "plan": plan_val,
                    })),
                ));
            }

            let Some(journal_path) = journal else {
                return Err((
                    2,
                    "{\"complete\":false,\"reason\":\"journal_required\"}".into(),
                ));
            };
            let mut sqlite = SqliteDetectionState::open(&journal_path, 50_000).map_err(|e| {
                (
                    1,
                    format!("{{\"complete\":false,\"reason\":\"journal_open_failed:{e}\"}}"),
                )
            })?;

            let mut imported = 0_usize;
            if let Some(logs_arr) = plan_obj.get("logs").and_then(Value::as_array) {
                for raw_log in logs_arr {
                    if ingest_raw_log_into_sqlite(&mut sqlite, raw_log, true) {
                        imported += 1;
                    }
                }
            }

            let liveness_path = PathBuf::from(format!("{}.liveness.json", journal_path.display()));
            let _ = std::fs::write(
                &liveness_path,
                format!(
                    "{}\n",
                    json!({
                        "updated_at": Utc::now().to_rfc3339(),
                        "imported_actions": imported,
                    })
                ),
            );

            Ok((
                0,
                Some(json!({
                    "complete": true,
                    "preview": false,
                    "imported_actions": imported,
                    "plan": plan_val,
                })),
            ))
        }

        Commands::Orders { action } => match action {
            OrdersAction::Pending { user_id } => {
                let cfg = AppConfig::load(config_opts)
                    .map_err(|e| (1, format!("config_validation_failed: {e}")))?;
                let pool = connect_only(&cfg).await.map_err(|e| (1, e))?;
                let sql_with_user = "SELECT idempotency_key, user_id, leader_id, order_id, status, attempt_count, last_error, created_at, updated_at
                     FROM orders
                     WHERE user_id = $1
                       AND status IN ('submitted_unconfirmed','delayed','pending','pending_lock','submitting','submitted','partially_filled','reconciliation_required','unknown_unconfirmed','cancelling','ambiguous_pending_recovery','open')
                     ORDER BY created_at ASC, idempotency_key ASC";
                let sql_all = "SELECT idempotency_key, user_id, leader_id, order_id, status, attempt_count, last_error, created_at, updated_at
                     FROM orders
                     WHERE status IN ('submitted_unconfirmed','delayed','pending','pending_lock','submitting','submitted','partially_filled','reconciliation_required','unknown_unconfirmed','cancelling','ambiguous_pending_recovery','open')
                     ORDER BY created_at ASC, idempotency_key ASC";

                let rows = if let Some(uid) = user_id {
                    sqlx::query(sql_with_user).bind(uid).fetch_all(&pool).await
                } else {
                    sqlx::query(sql_all).fetch_all(&pool).await
                }
                .map_err(|e| (1, e.to_string()))?;

                let list: Vec<Value> = rows
                    .into_iter()
                    .map(|r| {
                        let created: Option<chrono::DateTime<Utc>> = r.try_get("created_at").ok();
                        let updated: Option<chrono::DateTime<Utc>> = r.try_get("updated_at").ok();
                        json!({
                            "idempotency_key": r.get::<String, _>("idempotency_key"),
                            "user_id": r.get::<String, _>("user_id"),
                            "leader_id": r.get::<Option<String>, _>("leader_id"),
                            "order_id": r.get::<Option<String>, _>("order_id"),
                            "status": r.get::<String, _>("status"),
                            "attempt_count": r.try_get::<i32, _>("attempt_count").unwrap_or(0),
                            "last_error": r.try_get::<Option<String>, _>("last_error").unwrap_or(None),
                            "created_at": created.map(|t| t.to_rfc3339()),
                            "updated_at": updated.map(|t| t.to_rfc3339()),
                        })
                    })
                    .collect();
                Ok((0, Some(json!({ "count": list.len(), "orders": list }))))
            }
            OrdersAction::Reconcile(r) => run_reconcile_cmd(r, config_opts).await,
        },

        Commands::Reconcile(r) => run_reconcile_cmd(r, config_opts).await,

        Commands::Tasks { action } => {
            let cfg = AppConfig::load(config_opts)
                .map_err(|e| (1, format!("config_validation_failed: {e}")))?;
            let failed = |e: BotError| (1, format!("tasks_failed: {e}"));
            let pool = connect_and_migrate(&cfg).await.map_err(|e| (1, e))?;
            match action {
                TasksAction::List => {
                    let tasks: Vec<Value> = trader_tasks::list_stored_tasks(&pool)
                        .await
                        .map_err(failed)?
                        .iter()
                        .map(|task| {
                            json!({
                                "task_id": task.task_id,
                                "status": task.status.as_str(),
                                "version": task.version,
                                "leader_wallet": task.leader_wallet,
                                "follower_account": task.follower_account,
                                "sizing_mode": task.sizing_mode,
                                "run_mode": task.trade.run_mode.as_str(),
                            })
                        })
                        .collect();
                    Ok((0, Some(json!({ "count": tasks.len(), "tasks": tasks }))))
                }
                TasksAction::Sync { prune } => {
                    let wanted = trader_tasks::tasks_from_config(&cfg).map_err(failed)?;
                    let report = trader_tasks::sync_tasks(&pool, &wanted, prune)
                        .await
                        .map_err(failed)?;
                    Ok((0, Some(json!(report))))
                }
            }
        }

        Commands::Positions { user_id, json: _ } => {
            let cfg = AppConfig::load(config_opts)
                .map_err(|e| (1, format!("config_validation_failed: {e}")))?;
            let pool = connect_only(&cfg).await.map_err(|e| (1, e))?;
            let rows = match user_id {
                Some(uid) => {
                    sqlx::query(
                        "SELECT user_id, condition_id, token_id, leader_id, size_tokens::text AS size_s,
                                avg_entry_price::text AS avg_s, lifecycle, settlement_price, updated_at
                         FROM positions
                         WHERE user_id = $1
                         ORDER BY updated_at DESC, condition_id ASC, token_id ASC",
                    )
                    .bind(uid)
                    .fetch_all(&pool)
                    .await
                }
                None => {
                    sqlx::query(
                        "SELECT user_id, condition_id, token_id, leader_id, size_tokens::text AS size_s,
                                avg_entry_price::text AS avg_s, lifecycle, settlement_price, updated_at
                         FROM positions
                         ORDER BY updated_at DESC, user_id ASC, condition_id ASC, token_id ASC",
                    )
                    .fetch_all(&pool)
                    .await
                }
            }
            .map_err(|e| (1, e.to_string()))?;

            let dust = Decimal::new(1, 12);
            let mut positions = Vec::new();
            for r in rows {
                let sz_s: String = r.get("size_s");
                let sz = Decimal::from_str(&sz_s).unwrap_or(Decimal::ZERO);
                if sz.abs() > dust {
                    let updated: Option<chrono::DateTime<Utc>> = r.try_get("updated_at").ok();
                    positions.push(json!({
                        "user_id": r.get::<String, _>("user_id"),
                        "condition_id": r.get::<String, _>("condition_id"),
                        "token_id": r.get::<String, _>("token_id"),
                        "leader_id": r.try_get::<Option<String>, _>("leader_id").unwrap_or(None),
                        "size_tokens": sz_s,
                        "avg_entry_price": r.get::<String, _>("avg_s"),
                        "lifecycle": r.try_get::<String, _>("lifecycle").unwrap_or_else(|_| "unknown".into()),
                        "settlement_price": r.try_get::<Option<String>, _>("settlement_price").unwrap_or(None),
                        "updated_at": updated.map(|t| t.to_rfc3339()),
                    }));
                }
            }
            Ok((
                0,
                Some(json!({ "count": positions.len(), "positions": positions })),
            ))
        }

        Commands::Reservations { action } => {
            let cfg = AppConfig::load(config_opts)
                .map_err(|e| (1, format!("config_validation_failed: {e}")))?;
            let pool = connect_only(&cfg).await.map_err(|e| (1, e))?;
            let now_epoch = Utc::now().timestamp();
            let active = ReservationsRepo::list_active(&pool)
                .await
                .map_err(|e| (1, e.to_string()))?;

            match action {
                ReservationsAction::List {
                    user_id,
                    include_expired,
                } => {
                    let filtered: Vec<_> = active
                        .into_iter()
                        .filter(|r| user_id.as_ref().is_none_or(|u| &r.user_id == u))
                        .filter(|r| include_expired || r.expires_at > now_epoch)
                        .collect();

                    let mut buy_usdc_total = Decimal::ZERO;
                    let mut sell_shares_total = Decimal::ZERO;
                    let mut per_user: BTreeMap<String, (Decimal, Decimal)> = BTreeMap::new();
                    for r in &filtered {
                        let entry = per_user
                            .entry(r.user_id.clone())
                            .or_insert((Decimal::ZERO, Decimal::ZERO));
                        if r.side.eq_ignore_ascii_case("BUY") {
                            buy_usdc_total += r.reserved_usdc;
                            entry.0 += r.reserved_usdc;
                        } else {
                            sell_shares_total += r.reserved_size;
                            entry.1 += r.reserved_size;
                        }
                    }
                    let summary_by_user: BTreeMap<String, Value> = per_user
                        .into_iter()
                        .map(|(uid, (b, s))| {
                            (
                                uid,
                                json!({
                                    "buy_reserved_usdc": b.to_string(),
                                    "sell_reserved_shares": s.to_string(),
                                }),
                            )
                        })
                        .collect();

                    Ok((
                        0,
                        Some(json!({
                            "count": filtered.len(),
                            "buy_reserved_usdc_total": buy_usdc_total.to_string(),
                            "sell_reserved_shares_total": sell_shares_total.to_string(),
                            "summary_by_user": summary_by_user,
                            "reservations": filtered,
                        })),
                    ))
                }
                ReservationsAction::Resolve {
                    user_id,
                    dry_run: _,
                    apply,
                } => {
                    let mut safe_released = Vec::new();
                    let mut deferred = Vec::new();
                    for r in active {
                        if user_id.as_ref().is_some_and(|u| &r.user_id != u)
                            || r.expires_at > now_epoch
                        {
                            continue;
                        }
                        if r.order_id.is_some() || r.venue_order_id.is_some() {
                            deferred.push(r.id);
                            continue;
                        }
                        // Cross-table safety fence: verify zero linked `orders` or unresolved `trade_owner_dispatches`!
                        let has_linked = ReservationsRepo::has_linked_order_or_dispatch(
                            &pool,
                            &r.id,
                            &r.order_intent_key,
                        )
                        .await
                        .map_err(|e| (1, e.to_string()))?;
                        if has_linked {
                            deferred.push(r.id);
                            continue;
                        }
                        if apply {
                            match ReservationsRepo::mark_released(
                                &pool, &r.user_id, &r.id, now_epoch,
                            )
                            .await
                            {
                                Ok(()) => safe_released.push(r.id),
                                Err(_) => deferred.push(r.id),
                            }
                        } else {
                            safe_released.push(r.id);
                        }
                    }
                    Ok((
                        0,
                        Some(json!({
                            "applied": apply,
                            "safe_to_release": safe_released,
                            "deferred_reconciliation_required": deferred,
                        })),
                    ))
                }
            }
        }

        Commands::StaleLocks { action } => {
            let cfg = AppConfig::load(config_opts)
                .map_err(|e| (1, format!("config_validation_failed: {e}")))?;
            let pool = connect_only(&cfg).await.map_err(|e| (1, e))?;

            match action {
                StaleLocksAction::List {
                    ttl_seconds,
                    user_id,
                } => {
                    let ttl = ttl_seconds.unwrap_or(120).max(1);
                    let locks =
                        StaleLocksRepo::list_stale_submission_locks(&pool, ttl, user_id.as_deref())
                            .await
                            .map_err(|e| (1, e.to_string()))?;
                    Ok((
                        0,
                        Some(json!({
                            "ttl_seconds": ttl,
                            "count": locks.len(),
                            "stale_locks": locks,
                        })),
                    ))
                }
                StaleLocksAction::Resolve {
                    ttl_seconds,
                    user_id,
                    dry_run: _,
                    apply,
                } => {
                    let ttl = ttl_seconds.unwrap_or(120).max(1);
                    let report = StaleLocksRepo::resolve_stale_submission_locks(
                        &pool,
                        ttl,
                        user_id.as_deref(),
                        apply,
                    )
                    .await
                    .map_err(|e| (1, e.to_string()))?;
                    Ok((
                        0,
                        Some(json!({
                            "ttl_seconds": report.ttl_seconds,
                            "applied": report.applied,
                            "count": report.expired_keys.len() + report.deferred_reconciliation_keys.len(),
                            "expired_keys": report.expired_keys,
                            "deferred_reconciliation_keys": report.deferred_reconciliation_keys,
                        })),
                    ))
                }
            }
        }

        Commands::Drift { action } => {
            let DriftAction::Check { user_id, epsilon } = action;
            let eps = Decimal::from_str(epsilon.trim())
                .ok()
                .filter(|d| *d >= Decimal::ZERO)
                .ok_or_else(|| (2, "invalid --epsilon decimal".to_owned()))?;

            let cfg = AppConfig::load(config_opts)
                .map_err(|e| (1, format!("config_validation_failed: {e}")))?;
            let funder = cfg.str_at(&["wallet", "funder_address"]);
            let dsn = cfg.database_dsn();

            if user_id.is_none() && funder.is_empty() && dsn.is_empty() {
                return Ok((
                    0,
                    Some(json!({
                        "status": "no_runtime_users_resolved",
                        "epsilon": eps.to_string(),
                        "drift_count": 0,
                        "drifts": [],
                    })),
                ));
            }

            let pool = connect_only(&cfg).await.map_err(|e| (1, e))?;
            let mut target_users = Vec::new();
            if let Some(uid) = user_id {
                target_users.push(uid.trim().to_ascii_lowercase());
            } else if !funder.is_empty() {
                target_users.push(funder.trim().to_ascii_lowercase());
            } else {
                let rows = sqlx::query(
                    "SELECT DISTINCT LOWER(user_id) AS uid FROM positions WHERE ABS(size_tokens::numeric) > 0.000000000001",
                )
                .fetch_all(&pool)
                .await
                .map_err(|e| (1, e.to_string()))?;
                for r in rows {
                    let uid: String = r.get("uid");
                    if EvmAddress::from_str(&uid).is_ok() {
                        target_users.push(uid);
                    }
                }
            }

            if target_users.is_empty() {
                return Ok((
                    0,
                    Some(json!({
                        "status": "no_runtime_users_resolved",
                        "epsilon": eps.to_string(),
                        "drift_count": 0,
                        "drifts": [],
                    })),
                ));
            }

            let transport = build_polymarket_transport(&cfg).map_err(|e| (1, e.to_string()))?;
            let data_client = PolymarketDataClient::new(transport);

            let mut drifts = Vec::new();
            for uid in &target_users {
                let db_rows = sqlx::query(
                    "SELECT token_id, condition_id, size_tokens::text AS size_s
                     FROM positions
                     WHERE LOWER(user_id) = LOWER($1)",
                )
                .bind(uid)
                .fetch_all(&pool)
                .await
                .map_err(|e| (1, e.to_string()))?;

                let mut db_by_token: BTreeMap<String, (Decimal, String)> = BTreeMap::new();
                for r in db_rows {
                    let tid: String = r.get("token_id");
                    let cid: String = r.get("condition_id");
                    let sz =
                        Decimal::from_str(&r.get::<String, _>("size_s")).unwrap_or(Decimal::ZERO);
                    let entry = db_by_token.entry(tid).or_insert((Decimal::ZERO, cid));
                    entry.0 += sz;
                }

                let live_positions = data_client
                    .list_positions(uid, "OPEN", 500, 10)
                    .await
                    .map_err(|e| (1, format!("data_api_positions_failed: {e}")))?;

                let mut live_by_token: BTreeMap<String, (Decimal, String)> = BTreeMap::new();
                for lp in live_positions {
                    let entry = live_by_token
                        .entry(lp.token_id)
                        .or_insert((Decimal::ZERO, lp.condition_id));
                    entry.0 += lp.current_size;
                }

                let all_tokens: BTreeSet<String> = db_by_token
                    .keys()
                    .chain(live_by_token.keys())
                    .cloned()
                    .collect();

                for tid in all_tokens {
                    let (db_sz, db_cid) = db_by_token
                        .get(&tid)
                        .cloned()
                        .unwrap_or((Decimal::ZERO, String::new()));
                    let (live_sz, live_cid) = live_by_token
                        .get(&tid)
                        .cloned()
                        .unwrap_or((Decimal::ZERO, String::new()));
                    let delta = (live_sz - db_sz).abs();
                    if delta > eps {
                        let classification = if db_sz > eps && live_sz <= eps {
                            "should_close"
                        } else if db_sz <= eps && live_sz > eps {
                            "untracked_live"
                        } else if db_sz > live_sz {
                            "shrink"
                        } else {
                            "phantom_grow"
                        };
                        let cid = if !live_cid.is_empty() {
                            live_cid
                        } else {
                            db_cid
                        };
                        drifts.push(json!({
                            "user_id": uid,
                            "token_id": tid,
                            "condition_id": cid,
                            "db_size": db_sz.to_string(),
                            "live_size": live_sz.to_string(),
                            "delta": (live_sz - db_sz).to_string(),
                            "classification": classification,
                        }));
                    }
                }
            }

            Ok((
                0,
                Some(json!({
                    "status": if drifts.is_empty() { "ok" } else { "drift_detected" },
                    "epsilon": eps.to_string(),
                    "checked_users": target_users,
                    "drift_count": drifts.len(),
                    "drifts": drifts,
                })),
            ))
        }

        Commands::ProfileLeader {
            wallet,
            lookback_days,
            output,
        } => {
            let trimmed = wallet.trim();
            if EvmAddress::from_str(trimmed).is_err() {
                return Err((2, "invalid leader wallet address".into()));
            }
            if lookback_days == 0 || lookback_days > 3650 {
                return Err((2, "lookback_days must be in 1..=3650".into()));
            }
            if let Some(out_path) = &output {
                validate_safe_output_path(out_path)?;
            }

            let now_ms = Utc::now().timestamp_millis();
            let since_ms = now_ms.saturating_sub(i64::from(lookback_days) * 86_400_000);
            let since_secs = u64::try_from((since_ms / 1000).max(0)).unwrap_or(0);

            let mut trades: Vec<ProfileTradeRow> = Vec::new();
            let mut closed: Vec<ProfileClosedPositionRow> = Vec::new();

            if let Ok(cfg) = AppConfig::load(config_opts) {
                // 1. Load historical trades & closed positions from PostgreSQL when configured
                if !cfg.database_dsn().is_empty()
                    && let Ok(pool) = connect_only(&cfg).await
                    && let Ok((db_trades, db_closed)) =
                        LeaderHistoryRepo::query_wallet_trades_and_closed_positions(
                            &pool, trimmed, since_ms,
                        )
                        .await
                {
                    trades.extend(db_trades);
                    closed.extend(db_closed);
                }

                // 2. Hydrate from Polymarket Data API v2 (`/v2/activity` & `/v2/closed-positions`) when data_url is set or DB had no trades
                let has_custom_data_url = !cfg.str_at(&["polymarket", "data_url"]).is_empty();
                if (has_custom_data_url || trades.is_empty())
                    && let Ok(transport) = build_polymarket_transport(&cfg)
                {
                    let data_client = PolymarketDataClient::new(transport);
                    if let Ok(acts) = data_client
                        .list_activity(trimmed, Some("TRADE"), Some(since_secs), None, 250, 4)
                        .await
                    {
                        for act in acts {
                            if let (Some(side), Some(px)) = (act.side, act.price) {
                                let notional = act
                                    .usdc_size
                                    .unwrap_or_else(|| act.size.unwrap_or(Decimal::ZERO) * px);
                                let ts_ms = if act.timestamp > 10_000_000_000 {
                                    i64::try_from(act.timestamp).unwrap_or(now_ms)
                                } else {
                                    i64::try_from(act.timestamp)
                                        .unwrap_or(0)
                                        .saturating_mul(1000)
                                };
                                if ts_ms >= since_ms && notional > Decimal::ZERO {
                                    trades.push(ProfileTradeRow {
                                        timestamp_ms: ts_ms,
                                        side: match side {
                                            OrderSide::Buy => "BUY".into(),
                                            OrderSide::Sell => "SELL".into(),
                                        },
                                        price: px,
                                        notional_usdc: notional,
                                        condition_id: act.condition_id.unwrap_or_default(),
                                        is_maker: None,
                                    });
                                }
                            }
                        }
                    }

                    if let Ok(closed_rows) = data_client
                        .list_closed_positions(trimmed, Some(since_secs), None, 250, 4)
                        .await
                    {
                        for cp in closed_rows {
                            let ts_raw = cp.timestamp.unwrap_or(0);
                            let closed_ms = if ts_raw > 10_000_000_000 {
                                i64::try_from(ts_raw).unwrap_or(now_ms)
                            } else if ts_raw > 0 {
                                i64::try_from(ts_raw).unwrap_or(0).saturating_mul(1000)
                            } else {
                                now_ms
                            };
                            let cost = match (cp.total_size, cp.average_price) {
                                (Some(sz), Some(avg))
                                    if sz > Decimal::ZERO && avg > Decimal::ZERO =>
                                {
                                    Some(sz * avg)
                                }
                                _ => None,
                            };
                            closed.push(ProfileClosedPositionRow {
                                opened_at_ms: None,
                                closed_at_ms: closed_ms,
                                realized_pnl_usdc: cp.realized_pnl,
                                cost_basis_usdc: cost,
                                exit_avg_price: cp.average_price,
                            });
                        }
                    }
                }
            }

            let profile = StrategyProfiler.evaluate_with_lookback(
                trimmed,
                now_ms,
                lookback_days,
                &trades,
                &closed,
            );
            let serialized = serde_json::to_value(&profile).map_err(|e| (1, e.to_string()))?;
            if let Some(out_path) = output {
                let pretty =
                    serde_json::to_string_pretty(&serialized).map_err(|e| (1, e.to_string()))?;
                std::fs::write(&out_path, format!("{pretty}\n"))
                    .map_err(|e| (1, format!("write profile output failed: {e}")))?;
            }
            Ok((0, Some(serialized)))
        }

        Commands::Risk { action } => {
            let cfg = AppConfig::load(config_opts)
                .map_err(|e| (1, format!("config_validation_failed: {e}")))?;
            let funder = cfg
                .str_at(&["wallet", "funder_address"])
                .to_ascii_lowercase();
            if EvmAddress::from_str(&funder).is_err() {
                return Err((1, "risk requires wallet.funder_address".into()));
            }
            let failed = |e: BotError| (1, format!("risk_failed: {e}"));
            let pool = connect_and_migrate(&cfg).await.map_err(|e| (1, e))?;
            let account = resolve_canonical_account_id(&cfg, &funder);
            let Some(stored) = AccountLossStateRepo::get(&pool, account)
                .await
                .map_err(failed)?
            else {
                return Ok((0, Some(json!({ "tripped": false, "evaluated": false }))));
            };
            match action {
                RiskAction::Status => Ok((
                    0,
                    Some(json!({
                        "tripped": stored.state.latched,
                        "reason": stored.state.latch_reason,
                        "evaluated": true,
                        "observed_at": stored.observed_at.to_rfc3339(),
                        "equity_usdc": stored.equity,
                        "drawdown_usdc": stored.drawdown,
                        "peak_equity_usdc": stored.state.high_water_neutral_equity,
                    })),
                )),
                RiskAction::Reset { reason, rebase } => {
                    if rebase {
                        DayStartEquity::forget_today(&pool, &funder, Utc::now())
                            .await
                            .map_err(failed)?;
                    }
                    if !stored.state.latched {
                        if rebase {
                            return Ok((
                                0,
                                Some(json!({
                                    "tripped": false,
                                    "reason": reason,
                                    "daily_drawdown_restarted": true,
                                })),
                            ));
                        }
                        return Err((1, "the loss stop is not tripped".into()));
                    }
                    let today =
                        AccountExposureRepo::snapshot(&pool, &funder, Some(account), "", "")
                            .await
                            .map_err(failed)?;
                    let next = AccountLossStateRepo::reset_and_persist(
                        &pool,
                        account,
                        stored.state.revision,
                        &reason,
                        rebase,
                        &AccountLossPolicy::from_config(&cfg),
                        stored.equity.unwrap_or_default(),
                        stored.contributions.unwrap_or_default(),
                        today.daily_realized_loss_usdc,
                        Utc::now(),
                    )
                    .await
                    .map_err(failed)?;
                    Ok((
                        0,
                        Some(json!({
                            "tripped": false,
                            "reason": reason,
                            "peak_equity_usdc": next.high_water_neutral_equity,
                        })),
                    ))
                }
            }
        }

        Commands::Redeem {
            execute,
            dry_run: _,
            user_id,
            json: _,
        } => {
            let cfg = AppConfig::load(config_opts)
                .map_err(|e| (1, format!("config_validation_failed: {e}")))?;
            let relayer_api_key = cfg.str_at(&["redemption", "relayer_api_key"]);
            let relayer_api_addr = cfg.str_at(&["redemption", "relayer_api_key_address"]);

            if execute {
                if cfg.trading_mode() != "live" {
                    return Err((
                        1,
                        "redeem --execute requires execution.trading_mode == 'live'".into(),
                    ));
                }
                let has_relayer_key = !relayer_api_key.is_empty() && !relayer_api_addr.is_empty();
                if !has_relayer_key && build_relayer_builder_credentials(&cfg).is_none() {
                    return Err((
                        1,
                        "redeem --execute needs the relayer key or the builder key of redemption.*"
                            .into(),
                    ));
                }
            }

            let target_wallet_str =
                user_id.unwrap_or_else(|| cfg.str_at(&["wallet", "funder_address"]));
            if target_wallet_str.trim().is_empty() {
                if execute {
                    return Err((
                        1,
                        "redeem --execute requires --user-id or wallet.funder_address".into(),
                    ));
                }
                return Ok((
                    0,
                    Some(json!({
                        "success": true,
                        "executed": false,
                        "redeemed_positions": [],
                    })),
                ));
            }
            let wallet_addr = EvmAddress::from_str(target_wallet_str.trim())
                .map_err(|_| (2, "invalid Deposit Wallet address for redeem".to_owned()))?;

            let rpc_url = cfg.polymarket_rpc_url();
            let transport = build_polymarket_transport(&cfg).map_err(|e| (1, e.to_string()))?;
            let data_client = PolymarketDataClient::new(transport.clone());

            if rpc_url.is_empty() {
                if execute {
                    return Err((1, "redeem --execute requires polymarket.rpc_url".into()));
                }
                // Dry-run preview via Data API v2 when no Polygon RPC endpoint is configured
                let preview = match data_client
                    .list_positions(&wallet_addr.to_lower_hex(), "REDEEMABLE", 250, 4)
                    .await
                {
                    Ok(rows) => rows
                        .into_iter()
                        .map(|p| {
                            json!({
                                "condition_id": p.condition_id,
                                "token_id": p.token_id,
                                "size": p.current_size.to_string(),
                                "redeemable": p.redeemable,
                            })
                        })
                        .collect::<Vec<Value>>(),
                    Err(_) => Vec::new(),
                };
                return Ok((
                    0,
                    Some(json!({
                        "success": true,
                        "executed": false,
                        "wallet": wallet_addr.to_lower_hex(),
                        "redeemed_positions": preview,
                    })),
                ));
            }

            let gamma_client = PolymarketGammaClient::new(transport.clone());
            let mut relayer_client =
                DepositWalletRelayerClient::new(transport, build_relayer_builder_credentials(&cfg));
            if !relayer_api_key.is_empty()
                && let Ok(ak_owner) = EvmAddress::from_str(&relayer_api_addr)
                && let Ok(ak_creds) = RelayerApiKeyCredentials::new(relayer_api_key, ak_owner)
            {
                relayer_client = relayer_client.set_relayer_api_key(ak_creds);
            }

            let fallback_rpc = {
                let fb = cfg.str_at(&["polymarket", "fallback_rpc_url"]);
                if fb.is_empty() { None } else { Some(fb) }
            };
            let chain_reader =
                PolygonSettlementReader::new(rpc_url, fallback_rpc, Duration::from_secs(10))
                    .map_err(|e| (1, e.to_string()))?;
            let batch_signer =
                build_settlement_batch_signer(&cfg, execute).map_err(|e| (1, e.to_string()))?;
            let gateway = PolymarketSettlementGateway::new(
                data_client,
                gamma_client,
                relayer_client,
                chain_reader,
                batch_signer,
            );

            let markets = gateway
                .inventory(wallet_addr)
                .await
                .map_err(|e| (1, format!("redemption_inventory_failed: {e}")))?;

            let now_secs = Utc::now().timestamp();
            let mut redeemed_positions = Vec::new();
            for mkt in &markets {
                if let Ok(snap) = gateway.inspect(wallet_addr, mkt).await
                    && snap.eligible()
                {
                    let expected_usdc = snap
                        .expected_payout_decimal()
                        .unwrap_or(Decimal::ZERO)
                        .to_string();
                    if execute {
                        let tx = gateway
                            .redeem_market(wallet_addr, mkt, now_secs)
                            .await
                            .map_err(|e| (1, format!("redemption_submit_failed: {e}")))?;
                        redeemed_positions.push(json!({
                            "condition_id": mkt.condition_id.to_lower_hex(),
                            "expected_payout_usdc": expected_usdc,
                            "transaction_id": tx.transaction_id.to_string(),
                            "state": tx.state,
                        }));
                    } else {
                        redeemed_positions.push(json!({
                            "condition_id": mkt.condition_id.to_lower_hex(),
                            "expected_payout_usdc": expected_usdc,
                            "eligible": true,
                        }));
                    }
                }
            }

            Ok((
                0,
                Some(json!({
                    "success": true,
                    "executed": execute,
                    "wallet": wallet_addr.to_lower_hex(),
                    "redeemed_positions": redeemed_positions,
                })),
            ))
        }

        Commands::Capture { action } => match action {
            CaptureAction::Stop { journal } => {
                let stop_path = PathBuf::from(format!("{}.capture-stop.json", journal.display()));
                std::fs::write(&stop_path, "{\"stop\":true}\n")
                    .map_err(|e| (1, format!("write capture stop failed: {e}")))?;
                Ok((0, Some(json!({ "stopped": true }))))
            }
            CaptureAction::Status { journal, wallet } => {
                let status_path =
                    PathBuf::from(format!("{}.capture-status.json", journal.display()));
                let active = status_path.exists();
                let detail = std::fs::read_to_string(&status_path)
                    .ok()
                    .and_then(|s| serde_json::from_str::<Value>(&s).ok());
                Ok((
                    0,
                    Some(json!({
                        "active": active,
                        "wallets": wallet,
                        "status_detail": detail,
                    })),
                ))
            }
            CaptureAction::Run {
                journal,
                wallet,
                provider,
                frames,
            }
            | CaptureAction::Start {
                journal,
                wallet,
                provider,
                frames,
            } => {
                for w in &wallet {
                    if EvmAddress::from_str(w.trim()).is_err() {
                        return Err((2, format!("invalid --wallet address: {w}")));
                    }
                }
                if !frames.exists() {
                    return Err((2, format!("frames file not found: {}", frames.display())));
                }
                let file = std::fs::File::open(&frames)
                    .map_err(|e| (1, format!("open frames failed: {e}")))?;
                let mut sqlite = SqliteDetectionState::open(&journal, 50_000)
                    .map_err(|e| (1, format!("open capture sqlite journal failed: {e}")))?;

                let mut frames_processed = 0_usize;
                let mut decoded_events = 0_usize;
                for line_res in BufReader::new(file).lines() {
                    let line = line_res.map_err(|e| (1, format!("read frame line failed: {e}")))?;
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    frames_processed += 1;
                    if let Ok(frame_val) = serde_json::from_str::<Value>(trimmed) {
                        let log_candidate =
                            frame_val.pointer("/params/result").unwrap_or(&frame_val);
                        if ingest_raw_log_into_sqlite(&mut sqlite, log_candidate, false) {
                            decoded_events += 1;
                        }
                    }
                }

                let status_payload = json!({
                    "provider": provider,
                    "wallets": wallet,
                    "frames_processed": frames_processed,
                    "decoded_events": decoded_events,
                    "updated_at": Utc::now().to_rfc3339(),
                });
                let status_path =
                    PathBuf::from(format!("{}.capture-status.json", journal.display()));
                let pretty = serde_json::to_string(&status_payload)
                    .map_err(|e| (1, format!("serialize capture status failed: {e}")))?;
                std::fs::write(&status_path, format!("{pretty}\n"))
                    .map_err(|e| (1, format!("write capture status failed: {e}")))?;

                Ok((
                    0,
                    Some(json!({
                        "status": "completed",
                        "provider": provider,
                        "wallets": wallet,
                        "frames_processed": frames_processed,
                        "decoded_events": decoded_events,
                    })),
                ))
            }
        },

        Commands::HealthCheck { url, timeout_secs } => {
            let metrics_port: u16 = std::env::var("PMCOPY__APP__METRICS_PORT")
                .ok()
                .and_then(|s| s.trim().parse().ok())
                .unwrap_or(9102);
            let probe_url =
                url.unwrap_or_else(|| format!("http://127.0.0.1:{metrics_port}/health/ready"));
            let client = reqwest::Client::builder()
                .no_proxy()
                .redirect(redirect::Policy::none())
                .timeout(Duration::from_secs(timeout_secs.clamp(1, 30)))
                .build()
                .map_err(|e| (1, format!("health_check_client_failed: {e}")))?;
            let resp = client
                .get(&probe_url)
                .send()
                .await
                .map_err(|e| (1, format!("health_check_failed: {}", e.without_url())))?;
            if resp.status() != reqwest::StatusCode::OK {
                return Err((
                    1,
                    format!("health_check_unhealthy: HTTP {}", resp.status().as_u16()),
                ));
            }
            let val = read_bounded_json_response(resp, 262_144)
                .await
                .map_err(|e| (1, format!("health_check_invalid_json: {e}")))?;
            if val.get("ok").and_then(Value::as_bool) != Some(true) {
                return Err((1, "health_check_not_ok".to_owned()));
            }
            Ok((0, Some(json!({ "ok": true, "url": probe_url }))))
        }

        Commands::Run => {
            let cfg = AppConfig::load(config_opts)
                .map_err(|e| (1, format!("startup_config_failed: {e}")))?;
            let pool = connect_and_migrate(&cfg).await.map_err(|e| (1, e))?;
            let tasks = trader_tasks::tasks_from_config(&cfg)
                .map_err(|e| (1, format!("startup_config_failed: {e}")))?;
            trader_tasks::seed_missing_tasks(&pool, &tasks)
                .await
                .map_err(|e| (1, format!("copy_task_seed_failed: {e}")))?;
            BotRuntimeEngine::run_until_signal(cfg, pool)
                .await
                .map_err(|e| (1, format!("runtime_failed: {e}")))?;
            Ok((0, None))
        }
    }
}

async fn run_reconcile_cmd(
    args: ReconcileArgs,
    config_opts: LoadConfigOptions,
) -> Result<(i32, Option<Value>), (i32, String)> {
    let cfg =
        AppConfig::load(config_opts).map_err(|e| (1, format!("config_validation_failed: {e}")))?;
    let pool = Arc::new(connect_only(&cfg).await.map_err(|e| (1, e))?);

    let transport = build_polymarket_transport(&cfg).map_err(|e| (1, e.to_string()))?;
    let failed = |error: BotError| (1, error.to_string());
    let (signer, _, _) = build_execution_signer_mode(&cfg, &cfg.trading_mode()).map_err(failed)?;
    let l2 = obtain_l2_session(&cfg, &transport, &signer)
        .await
        .map_err(failed)?;
    let user_id = match args.user_id {
        Some(wallet) => wallet.to_ascii_lowercase(),
        None => cfg
            .str_at(&["wallet", "funder_address"])
            .to_ascii_lowercase(),
    };
    if user_id.is_empty() {
        return Err((2, "set wallet.funder_address or pass --user-id".into()));
    }
    let clob = PolymarketClobClient::new(transport.clone(), l2);
    let data_client = Arc::new(PolymarketDataClient::new(transport));
    let market_store = Arc::new(MarketStateStore::new(512, None));

    let has_custom_clob_url = !cfg.str_at(&["polymarket", "clob_url"]).is_empty();
    let gateway: Arc<dyn ClobGateway> = if cfg.trading_mode() == "live" || has_custom_clob_url {
        Arc::new(DirectClobGateway::new(clob))
    } else {
        Arc::new(PaperExecutionGateway::with_market_store(market_store))
    };

    let intent_registry = Arc::new(IntentRegistry::new());
    let _ = intent_registry
        .restore_from_postgres(&pool)
        .await
        .map_err(|e| (1, e.to_string()))?;

    let has_custom_data_url = !cfg.str_at(&["polymarket", "data_url"]).is_empty();
    let reconciler = VenueReconciler::new(
        pool,
        gateway,
        if cfg.trading_mode() == "live" || has_custom_data_url {
            Some(data_client)
        } else {
            None
        },
        intent_registry,
    );

    let mut report = reconciler
        .reconcile_pending_orders_for_user(&user_id, args.dry_run)
        .await
        .map_err(|e| (1, e.to_string()))?;

    if let Some(obj) = report.as_object_mut() {
        obj.insert("status".into(), json!("completed"));
    }

    Ok((0, Some(report)))
}

/// Latest block of the configured Polygon endpoint.
async fn ask_polygon_node(cfg: &AppConfig) -> Result<String, String> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|error| error.to_string())?;
    let request = json!({"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []});
    let response = client
        .post(cfg.polymarket_rpc_url())
        .json(&request)
        .send()
        .await
        .map_err(|error| format!("polymarket.rpc_url: {}", error.without_url()))?;
    let status = response.status();
    let answer = read_bounded_json_response(response, 65_536)
        .await
        .unwrap_or_default();
    match answer.get("result").and_then(Value::as_str) {
        Some(block) => Ok(format!("latest block {block}")),
        None => Err(format!("polymarket.rpc_url answers HTTP {status}")),
    }
}

/// Cash of the wallet, read the way the live bot reads it: with its key and API credentials.
async fn ask_polymarket_account(cfg: &AppConfig) -> Result<String, String> {
    let text = |error: BotError| error.to_string();
    let transport = build_polymarket_transport(cfg).map_err(text)?;
    let (signer, _, _) = build_execution_signer_mode(cfg, "live").map_err(text)?;
    let session = obtain_l2_session(cfg, &transport, &signer)
        .await
        .map_err(text)?;
    let clob = PolymarketClobClient::new(transport, session);
    if cfg.enforce_geoblock() && clob.is_geoblocked().await.map_err(text)? {
        return Err("Polymarket does not allow trading from this place".into());
    }
    let cash = DirectClobGateway::new(clob)
        .get_collateral_balance_usdc(3, Utc::now().timestamp())
        .await
        .map_err(text)?
        .unwrap_or_default();
    if cash.is_zero() {
        return Err("the wallet has no cash; is wallet.funder_address the deposit wallet?".into());
    }
    Ok(format!("{cash} USDC to trade"))
}

async fn connect_only(cfg: &AppConfig) -> Result<sqlx::PgPool, String> {
    let dsn = cfg.database_dsn();
    if dsn.is_empty() {
        return Err("database.dsn is required".into());
    }
    let pcfg = PgPoolConfig::from_dsn(&dsn).map_err(|e| e.to_string())?;
    pcfg.connect().await.map_err(|e| e.to_string())
}

async fn connect_and_migrate(cfg: &AppConfig) -> Result<sqlx::PgPool, String> {
    let pool = connect_only(cfg).await?;
    let mig_dir = cfg.deployment_root.join("migrations");
    PostgresMigrationRunner::apply_all(&pool, &mig_dir)
        .await
        .map_err(|e| e.to_string())?;
    Ok(pool)
}

fn validate_safe_output_path(out_path: &Path) -> Result<(), (i32, String)> {
    if out_path
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err((2, "path traversal ('..') forbidden in --output".into()));
    }
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let tmp = std::env::temp_dir();
    let abs = if out_path.is_absolute() {
        out_path.to_path_buf()
    } else {
        cwd.join(out_path)
    };
    if !abs.starts_with(&cwd) && !abs.starts_with(&tmp) {
        return Err((
            2,
            "--output must reside inside repository root or system temp directory".into(),
        ));
    }
    Ok(())
}

async fn read_bounded_json_response(
    resp: reqwest::Response,
    max_bytes: usize,
) -> Result<Value, String> {
    let mut stream = resp.bytes_stream();
    let mut buf = Vec::new();
    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res.map_err(|e| format!("response stream read failed: {e}"))?;
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err("response body exceeded maximum allowed byte cap".into());
        }
        buf.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&buf).map_err(|e| format!("invalid response JSON: {e}"))
}

fn ingest_raw_log_into_sqlite(
    sqlite: &mut SqliteDetectionState,
    raw_log: &Value,
    recovered: bool,
) -> bool {
    let removed = raw_log
        .get("removed")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !removed && decode_order_filled_log(raw_log).is_none() {
        return false;
    }
    let Some(tx_hash) = raw_log
        .get("transactionHash")
        .or_else(|| raw_log.get("transaction_hash"))
        .and_then(Value::as_str)
    else {
        return false;
    };
    let log_idx = raw_log
        .get("logIndex")
        .or_else(|| raw_log.get("log_index"))
        .and_then(|v| match v {
            Value::String(s) => {
                let st = s
                    .strip_prefix("0x")
                    .or_else(|| s.strip_prefix("0X"))
                    .unwrap_or(s);
                u64::from_str_radix(st, 16)
                    .or_else(|_| s.parse::<u64>())
                    .ok()
            }
            Value::Number(n) => n.as_u64(),
            _ => None,
        })
        .unwrap_or(0);
    let block_num = raw_log
        .get("blockNumber")
        .or_else(|| raw_log.get("block_number"))
        .and_then(|v| match v {
            Value::String(s) => {
                let st = s
                    .strip_prefix("0x")
                    .or_else(|| s.strip_prefix("0X"))
                    .unwrap_or(s);
                u64::from_str_radix(st, 16)
                    .or_else(|_| s.parse::<u64>())
                    .ok()
            }
            Value::Number(n) => n.as_u64(),
            _ => None,
        })
        .unwrap_or(1);
    let block_hash = raw_log
        .get("blockHash")
        .or_else(|| raw_log.get("block_hash"))
        .and_then(Value::as_str)
        .unwrap_or("0x0000000000000000000000000000000000000000000000000000000000000001");

    let action_id = format!("{}:{log_idx}", tx_hash.to_ascii_lowercase());
    let data_str = raw_log.get("data").and_then(Value::as_str).unwrap_or("");
    let fp = hex::encode(Sha256::digest(format!("{action_id}:{data_str}").as_bytes()));

    sqlite
        .observe(MinedActionObservation {
            action_id: &action_id,
            fingerprint: &fp,
            tx_hash,
            block_number: block_num,
            block_hash,
            removed,
            recovered,
        })
        .is_ok()
}

fn build_relayer_builder_credentials(cfg: &AppConfig) -> Option<RelayerBuilderCredentials> {
    cfg.relayer_builder_credentials()
}

fn build_settlement_batch_signer(
    cfg: &AppConfig,
    require_for_execute: bool,
) -> Result<Option<Arc<dyn SettlementBatchSigner>>, BotError> {
    let pk = cfg.str_at(&["wallet", "private_key"]);
    if !pk.is_empty() {
        let signer = LocalEoaSigner::from_hex_private_key(&pk)?;
        return Ok(Some(Arc::new(LocalSettlementBatchSigner::new(signer))));
    }

    if require_for_execute {
        return Err(BotError::Unauthorized(
            "redemption_execution_credentials_required".into(),
        ));
    }
    Ok(None)
}
