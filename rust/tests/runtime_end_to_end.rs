//! The complete runtime on a real PostgreSQL and a loopback exchange: paper and live copying,
//! pending and mined fills, and every CLI command that needs a database.

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::str::FromStr;
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::Path as AxumPath;
use axum::http::StatusCode as AxumStatusCode;
use axum::routing::get;
use chrono::{Duration as ChronoDuration, Utc};
use pmcopy_engine::adapters::polymarket::clob::{BookLevel, ClobOrderBook};
use pmcopy_engine::adapters::polymarket::gamma::PolymarketGammaClient;
use pmcopy_engine::cli::run_cli_from_iter;
use pmcopy_engine::config::{AppConfig, LoadConfigOptions};
use pmcopy_engine::detection::order_filled::{
    DetectionConfidence, OrderFilledSignal as OnchainTradeSignal, WatchedRole,
};
use pmcopy_engine::detection::sqlite_state::{MinedActionObservation, SqliteDetectionState};
use pmcopy_engine::domain::contracts::{
    CTF_EXCHANGE_V2_ADDRESS, EXCHANGE_V3_ADDRESS, POLYGON_CHAIN_ID,
};
use pmcopy_engine::domain::orders::{
    CanonicalOrderPayload, IntentReason, OrderIntentKey, VenueOrderType,
};
use pmcopy_engine::math::units::{Bytes32, EvmAddress, OrderSide, TokenId};
use pmcopy_engine::policy::domain::{CopyTask, TaskDetectionMode, TaskRunMode, TaskSizingMode};
use pmcopy_engine::risk::{AccountLossPolicy, SubmissionPurpose};
use pmcopy_engine::runtime::settlement::settle_resolved_positions;
use pmcopy_engine::runtime::{BotRuntimeEngine, build_polymarket_transport};
use pmcopy_engine::signing::create2::derive_deposit_wallet_addresses;
use pmcopy_engine::signing::eip712::{LocalEoaSigner, PrecomputedExchangeDomain};
use pmcopy_engine::signing::erc7739::recover_inner_owner;
use pmcopy_engine::storage::postgres::locks_and_repos::{
    AccountOwnershipRepo, CopyTaskRepo, OrdersAndFillsRepo, TradingControlRepo,
};
use pmcopy_engine::storage::postgres::position_ledger::PositionLedger;
use pmcopy_engine::storage::postgres::risk_repos::{
    AccountExposureRepo, AccountLossStateRepo, DayStartEquity,
};
use pmcopy_engine::storage::postgres::{PgPoolConfig, PostgresMigrationRunner};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::Row;
use sqlx::postgres::{PgConnectOptions, PgPool};
use tempfile::TempDir;
use tokio::net::TcpListener;
use uuid::Uuid;

struct EphemeralPostgres {
    _dir: TempDir,
    pgdata: PathBuf,
    sock_dir: PathBuf,
    pg_ctl: PathBuf,
}

impl EphemeralPostgres {
    fn start() -> Self {
        let bin_dir = resolve_postgres_bin_dir();
        let initdb = bin_dir.join("initdb");
        let pg_ctl = bin_dir.join("pg_ctl");

        let dir = TempDir::new().expect("create temp dir for postgres");
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0700 temp dir");

        let pgdata = dir.path().join("pgdata");
        let sock_dir = dir.path().join("sock");
        std::fs::create_dir_all(&sock_dir).expect("create sock_dir");
        std::fs::set_permissions(&sock_dir, std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0700 sock_dir");

        let init_status = Command::new(&initdb)
            .arg("-D")
            .arg(&pgdata)
            .arg("-U")
            .arg("postgres")
            .arg("-A")
            .arg("trust")
            .arg("--encoding=UTF8")
            .arg("--no-locale")
            .output()
            .expect("run initdb");
        assert!(
            init_status.status.success(),
            "initdb failed: {}",
            String::from_utf8_lossy(&init_status.stderr)
        );

        let conf_append = format!(
            "\nlisten_addresses = ''\nunix_socket_directories = '{}'\nfsync = on\nsynchronous_commit = on\nfull_page_writes = on\nmax_connections = 50\n",
            sock_dir.display()
        );
        let conf_path = pgdata.join("postgresql.conf");
        let mut existing = std::fs::read_to_string(&conf_path).expect("read postgresql.conf");
        existing.push_str(&conf_append);
        std::fs::write(&conf_path, existing).expect("write postgresql.conf");

        let log_file = dir.path().join("postgres.log");
        let start_out = Command::new(&pg_ctl)
            .arg("-D")
            .arg(&pgdata)
            .arg("-l")
            .arg(&log_file)
            .arg("-w")
            .arg("start")
            .output()
            .expect("run pg_ctl start");
        assert!(
            start_out.status.success(),
            "pg_ctl start failed: {}",
            String::from_utf8_lossy(&start_out.stderr)
        );

        Self {
            _dir: dir,
            pgdata,
            sock_dir,
            pg_ctl,
        }
    }

    fn dsn(&self) -> String {
        format!(
            "postgresql://postgres@localhost:5432/postgres?host={}",
            self.sock_dir.display()
        )
    }

    async fn connect_pool(&self) -> PgPool {
        let opts = PgConnectOptions::new()
            .socket(&self.sock_dir)
            .port(5432)
            .username("postgres")
            .database("postgres");
        let mut cfg = PgPoolConfig::from_connect_options(opts);
        cfg.max_connections = 16;
        cfg.connect().await.expect("connect PgPool")
    }
}

impl Drop for EphemeralPostgres {
    fn drop(&mut self) {
        let _ = Command::new(&self.pg_ctl)
            .arg("-D")
            .arg(&self.pgdata)
            .arg("-m")
            .arg("immediate")
            .arg("-w")
            .arg("stop")
            .output();
    }
}

fn resolve_postgres_bin_dir() -> PathBuf {
    if let Ok(env_bin) = std::env::var("POSTGRES_BIN") {
        let p = PathBuf::from(env_bin);
        if p.join("initdb").exists() {
            return p;
        }
    }
    let candidates = [
        "/usr/lib/postgresql/16/bin",
        "/usr/lib/postgresql/17/bin",
        "/usr/lib/postgresql/15/bin",
        "/usr/bin",
    ];
    for c in candidates {
        let p = PathBuf::from(c);
        if p.join("initdb").exists() && p.join("pg_ctl").exists() {
            return p;
        }
    }
    panic!("PostgreSQL binaries (initdb, pg_ctl) not found; set POSTGRES_BIN");
}

#[tokio::test]
async fn a_paper_task_copies_a_leader_fill_until_the_full_stop() {
    let pg = EphemeralPostgres::start();
    let pool = pg.connect_pool().await;
    PostgresMigrationRunner::apply_all(&pool, Path::new("migrations"))
        .await
        .expect("apply migrations");

    let owner_signer = LocalEoaSigner::from_hex_private_key(
        "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318",
    )
    .expect("local eoa");
    let (deposit_wallet, _) =
        derive_deposit_wallet_addresses(owner_signer.address()).expect("derive deposit wallet");
    let follower_hex = deposit_wallet.to_lower_hex();
    let leader_addr =
        EvmAddress::from_str("0x7777777777777777777777777777777777777777").expect("leader addr");

    let tmp_data = TempDir::new().expect("temp data dir");
    let mut env_map = BTreeMap::new();
    env_map.insert("PMCOPY__DATABASE__DSN".into(), pg.dsn());
    env_map.insert(
        "PMCOPY__WALLET__FUNDER_ADDRESS".into(),
        follower_hex.clone(),
    );
    env_map.insert(
        "PMCOPY__APP__DATA_DIR".into(),
        tmp_data.path().display().to_string(),
    );
    env_map.insert("PMCOPY__APP__ENABLE_METRICS_SERVER".into(), "true".into());
    env_map.insert("PMCOPY__APP__METRICS_PORT".into(), "0".into());
    let venue = std::sync::Arc::new(FakeVenue::for_owner(owner_signer.address()));
    venue.point_config_at(&mut env_map).await;
    let cfg = AppConfig::load(LoadConfigOptions {
        deployment_root: Some(Path::new(".").to_path_buf()),
        secrets_path: Some(tmp_data.path().join("none.env")),
        env_vars: Some(env_map),
        ..LoadConfigOptions::default()
    })
    .expect("load AppConfig");

    TradingControlRepo::set_platform_state(&pool, true, "test_resume", "operator")
        .await
        .expect("enable platform trading");

    let engine = BotRuntimeEngine::build(cfg, pool.clone())
        .await
        .expect("build BotRuntimeEngine");
    let handle = engine.start().await.expect("start BotRuntimeEngine");

    let metrics_addr = handle.metrics_local_addr.expect("metrics listener addr");
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("http client");

    // 1. `:9102/health/ready` reports 200 OK (`healthy`) after startup subsystems initialize!
    let ready_resp = http
        .get(format!("http://{metrics_addr}/health/ready"))
        .send()
        .await
        .expect("GET /health/ready");
    assert_eq!(ready_resp.status(), reqwest::StatusCode::OK);
    let ready_json: Value = ready_resp.json().await.expect("ready json");
    assert_eq!(ready_json["ok"], true);

    // 2. Seed an active CopyTask directly in PG and let the runtime pick it up.
    let mut task = CopyTask::new_default(
        "task-e2e-runtime-1",
        "Runtime Paper Copy Task",
        leader_addr.to_lower_hex(),
        &follower_hex,
    );
    task.sizing.mode = TaskSizingMode::Fixed;
    task.sizing.fixed_amount = Decimal::from(6);
    task.sizing_mode = "fixed".to_owned();
    CopyTaskRepo::create_task(&pool, &task)
        .await
        .expect("create active copy task");

    // 3. Emit a mined trade of the leader. The simulator reads the book from the exchange.
    let token_id = "98765432109876543210";
    let condition_id = FakeVenue::condition_of(token_id);

    let signal = OnchainTradeSignal {
        leader_wallet: leader_addr,
        token_id: token_id.to_owned(),
        side: OrderSide::Buy,
        size: Decimal::from(100),
        price: Decimal::new(50, 2),
        usdc_size: Decimal::from(50),
        tx_hash: format!("0x{}", "cd".repeat(32)),
        confidence: DetectionConfidence::MinedAuthoritative,
        maker_side: 0,
        watched_role: WatchedRole::Taker,
        event_ts: Some(u64::try_from(Utc::now().timestamp()).expect("now")),
        observed_at: Some(Utc::now()),
        log_index: Some(1),
        condition_id: condition_id.clone(),
        provisional: false,
        exchange: EvmAddress::from_str(CTF_EXCHANGE_V2_ADDRESS).expect("ctf exchange"),
        order_hash: None,
        block_number: Some(65_000_000),
        block_hash: format!("0x{}", "ef".repeat(32)),
        leader_sell_fraction: None,
        sell_fraction_resolution: "not_applicable".into(),
        origin_tx: None,
        occurrence: 0,
    };

    handle
        .signal_tx
        .send(signal)
        .await
        .expect("send OrderFilledSignal");

    // Wait up to 4s for copy worker + paper execution + venue reconciler to settle fill & position in PG!
    let mut settled = false;
    for _ in 0..40 {
        let pos_cnt: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM positions WHERE LOWER(user_id) = LOWER($1) AND token_id = $2 AND size_tokens::numeric > 0",
        )
        .bind(&follower_hex)
        .bind(token_id)
        .fetch_one(&pool)
        .await
        .unwrap_or(0);
        if pos_cnt > 0 {
            settled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        settled,
        "BotRuntimeEngine must execute copy BUY order and reconcile paper fill into `positions`! telemetry={}",
        handle.telemetry.snapshot(50)
    );

    // 4. A full stop in the database also blocks protective exits.
    TradingControlRepo::set_platform_state(&pool, false, "runtime.full_stop", "operator")
        .await
        .expect("full stop");
    for _ in 0..50 {
        if !handle
            .permissions
            .allows_dispatch(SubmissionPurpose::ProtectiveExit)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        !handle
            .permissions
            .allows_dispatch(SubmissionPurpose::ProtectiveExit),
        "a full stop must also block protective exits"
    );

    // 5. Clean shutdown must release the held owner lease in `trade_account_owners`!
    handle.shutdown().await.expect("clean runtime shutdown");
    let owner_phase: String = sqlx::query_scalar(
        "SELECT o.phase
         FROM trade_account_owners o
         JOIN trade_accounts a ON a.canonical_account_id = o.canonical_account_id
         WHERE LOWER(a.funding_address) = LOWER($1)",
    )
    .bind(&follower_hex)
    .fetch_one(&pool)
    .await
    .expect("query released owner phase");
    assert_eq!(owner_phase, "released");
}

/// Nothing listens here, so every lookup of a market or balance is refused at once.
const OFFLINE: &str = "http://127.0.0.1:9";

/// Start the paper engine with an executable 0.49 / 0.50 book for `token_id`.
async fn start_paper_engine(
    dsn: &str,
    pool: &PgPool,
    follower_hex: &str,
    data_dir: &Path,
    condition_id: &str,
    token_id: &str,
) -> pmcopy_engine::runtime::BotRuntimeHandle {
    let mut env_map = BTreeMap::from([
        ("PMCOPY__DATABASE__DSN".to_owned(), dsn.to_owned()),
        (
            "PMCOPY__WALLET__FUNDER_ADDRESS".to_owned(),
            follower_hex.to_owned(),
        ),
        (
            "PMCOPY__APP__DATA_DIR".to_owned(),
            data_dir.display().to_string(),
        ),
        (
            "PMCOPY__APP__ENABLE_METRICS_SERVER".to_owned(),
            "false".to_owned(),
        ),
    ]);
    // Real provider lookups would let a slow answer decide whether a copy arrives in time.
    for name in ["GAMMA_URL", "DATA_URL", "CLOB_URL", "RPC_URL"] {
        env_map.insert(format!("PMCOPY__POLYMARKET__{name}"), OFFLINE.to_owned());
    }
    env_map.insert(
        "PMCOPY__POLYMARKET__MARKET_WS_URL".to_owned(),
        OFFLINE.replace("http", "ws"),
    );
    let cfg = AppConfig::load(LoadConfigOptions {
        deployment_root: Some(Path::new(".").to_path_buf()),
        secrets_path: Some(data_dir.join("none.env")),
        env_vars: Some(env_map),
        ..LoadConfigOptions::default()
    })
    .expect("load AppConfig");
    let handle = BotRuntimeEngine::build(cfg, pool.clone())
        .await
        .expect("build engine")
        .start()
        .await
        .expect("start engine");
    let level = |price| BookLevel {
        price: Decimal::new(price, 2),
        size: Decimal::from(500),
    };
    handle
        .paper_gateway
        .as_ref()
        .expect("paper gateway")
        .set_book(ClobOrderBook {
            token_id: token_id.to_owned(),
            condition_id: condition_id.to_owned(),
            timestamp: "1765000100".to_owned(),
            hash: "flash".to_owned(),
            bids: vec![level(49)],
            asks: vec![level(50)],
            minimum_order_size: Decimal::from(5),
            tick_size: Decimal::new(1, 2),
            negative_risk: false,
        });
    handle
}

async fn order_count(pool: &PgPool, leader: EvmAddress) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM orders WHERE request_json->>'intent_key' LIKE '%' || $1 || '%'",
    )
    .bind(leader.to_lower_hex())
    .fetch_one(pool)
    .await
    .expect("count orders")
}

/// Wait until `leader` has `expected` orders, then make sure no further order follows.
async fn assert_settles_at(pool: &PgPool, leader: EvmAddress, expected: i64, context: &str) {
    for _ in 0..40 {
        if order_count(pool, leader).await >= expected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(order_count(pool, leader).await, expected, "{context}");
}

/// One leader fill reaches the bot twice: pending from the mempool, then mined from the block.
/// Flash buys on the pending one, Standard on the mined one, and neither ever buys twice, also
/// when the bot restarts between the two.
#[tokio::test]
async fn flash_copies_a_pending_fill_once_and_standard_waits_for_the_mined_fill() {
    let pg = EphemeralPostgres::start();
    let pool = pg.connect_pool().await;
    PostgresMigrationRunner::apply_all(&pool, Path::new("migrations"))
        .await
        .expect("apply migrations");
    TradingControlRepo::set_platform_state(&pool, true, "test_resume", "operator")
        .await
        .expect("enable platform trading");
    let owner = LocalEoaSigner::from_hex_private_key(
        "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318",
    )
    .expect("local eoa");
    let (follower, _) = derive_deposit_wallet_addresses(owner.address()).expect("deposit wallet");
    let follower_hex = follower.to_lower_hex();

    let flash_leader = EvmAddress::from_str(&format!("0x{}", "71".repeat(20))).expect("leader");
    let standard_leader = EvmAddress::from_str(&format!("0x{}", "72".repeat(20))).expect("leader");
    for (id, leader, mode) in [
        ("task-flash", flash_leader, TaskDetectionMode::Lightning),
        (
            "task-standard",
            standard_leader,
            TaskDetectionMode::Standard,
        ),
    ] {
        let mut task = CopyTask::new_default(id, id, leader.to_lower_hex(), &follower_hex);
        task.sizing.mode = TaskSizingMode::Fixed;
        task.sizing.fixed_amount = Decimal::from(6);
        task.sizing_mode = "fixed".to_owned();
        task.trade.detection_mode = mode;
        CopyTaskRepo::create_task(&pool, &task)
            .await
            .expect("create task");
    }

    let condition_id = format!("0x{}", "ab".repeat(32));
    let token_id = "98765432109876543210";
    let fill = |leader: EvmAddress, tx: &str, mined: bool| OnchainTradeSignal {
        leader_wallet: leader,
        token_id: token_id.to_owned(),
        side: OrderSide::Buy,
        size: Decimal::from(100),
        price: Decimal::new(50, 2),
        usdc_size: Decimal::from(50),
        tx_hash: format!("0x{}", tx.repeat(32)),
        confidence: if mined {
            DetectionConfidence::MinedAuthoritative
        } else {
            DetectionConfidence::PendingProbable
        },
        maker_side: 0,
        watched_role: WatchedRole::Maker,
        event_ts: Some(u64::try_from(Utc::now().timestamp()).expect("now")),
        observed_at: Some(Utc::now()),
        log_index: mined.then_some(162),
        condition_id: condition_id.clone(),
        provisional: !mined,
        exchange: EvmAddress::from_str(CTF_EXCHANGE_V2_ADDRESS).expect("exchange"),
        order_hash: Some(Bytes32::from_bytes([0x5a; 32])),
        block_number: mined.then_some(65_000_000),
        block_hash: if mined {
            format!("0x{}", "ef".repeat(32))
        } else {
            String::new()
        },
        leader_sell_fraction: None,
        sell_fraction_resolution: String::new(),
        origin_tx: None,
        occurrence: 0,
    };

    let data = TempDir::new().expect("data dir");
    let dsn = pg.dsn();
    let start = || {
        start_paper_engine(
            &dsn,
            &pool,
            &follower_hex,
            data.path(),
            &condition_id,
            token_id,
        )
    };
    let engine = start().await;
    let send = |signal| engine.signal_tx.send(signal);

    // The feed is down: a Flash task must not treat an unproven pending fill as actionable.
    send(fill(flash_leader, "c1", false)).await.expect("send");
    assert_settles_at(&pool, flash_leader, 0, "feed down, pending fill").await;

    engine.flash_feed.mark_live();
    send(fill(standard_leader, "c2", false))
        .await
        .expect("send");
    assert_settles_at(&pool, standard_leader, 0, "Standard ignores pending").await;
    send(fill(standard_leader, "c2", true)).await.expect("send");
    assert_settles_at(&pool, standard_leader, 1, "Standard copies mined").await;

    send(fill(flash_leader, "c3", false)).await.expect("send");
    assert_settles_at(&pool, flash_leader, 1, "Flash copies pending").await;
    send(fill(flash_leader, "c3", true)).await.expect("send");
    assert_settles_at(&pool, flash_leader, 1, "mined twin in the same run").await;

    let reverted = fill(flash_leader, "c4", false);
    engine.positions.settlement_failed(&reverted.tx_hash);
    send(reverted).await.expect("send");
    assert_settles_at(&pool, flash_leader, 1, "failed while it was queued").await;
    engine.shutdown().await.expect("shutdown");

    let engine = start().await;
    engine.flash_feed.mark_live();
    engine
        .signal_tx
        .send(fill(flash_leader, "c3", true))
        .await
        .expect("send");
    assert_settles_at(&pool, flash_leader, 1, "mined twin after a restart").await;
    let recorded: Vec<String> =
        sqlx::query_scalar("SELECT DISTINCT tx_hash FROM leader_signals ORDER BY 1")
            .fetch_all(&pool)
            .await
            .expect("leader signals");
    assert!(!recorded.is_empty(), "mined fills are recorded");
    assert!(
        !recorded.contains(&format!("0x{}", "c4".repeat(32))),
        "a fill that never settled is not"
    );
    engine.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn every_cli_command_works_on_postgres_and_a_loopback_venue() {
    let pg = EphemeralPostgres::start();
    let pool = pg.connect_pool().await;
    PostgresMigrationRunner::apply_all(&pool, Path::new("migrations"))
        .await
        .expect("apply migrations");

    let owner_pk = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
    let owner_signer = LocalEoaSigner::from_hex_private_key(owner_pk).expect("local signer");
    let owner_addr = owner_signer.address();
    let (deposit_wallet, _) =
        derive_deposit_wallet_addresses(owner_addr).expect("derive deposit wallet");
    let follower_hex = deposit_wallet.to_lower_hex();
    let leader_hex = "0x7777777777777777777777777777777777777777";
    let cid_hex = format!("0x{}", "11".repeat(32));
    let tok_1 = "11111111111111111111";
    let tok_2 = "22222222222222222222";

    // Loopback Polymarket Data API v2 and CLOB API
    let follower_for_mock = follower_hex.clone();
    let leader_for_mock = leader_hex.to_owned();
    let cid_for_mock = cid_hex.clone();

    let venue_oid_hex = format!("0x{}", "55".repeat(32));
    let venue_oid_for_mock = venue_oid_hex.clone();

    let mock_router = Router::new()
        .route(
            "/v2/positions",
            get({
                let f = follower_for_mock.clone();
                let c = cid_for_mock.clone();
                move || {
                    let f = f.clone();
                    let c = c.clone();
                    async move {
                        axum::Json(json!({
                            "data": [
                                {
                                    "proxy_wallet": f,
                                    "token_id": tok_1,
                                    "condition_id": c,
                                    "current_size": "15",
                                    "avg_price": "0.50",
                                    "entry_cost_usdc": "7.5",
                                    "entry_fees_usdc": "0",
                                    "total_cost_usdc": "7.5",
                                    "status": "OPEN",
                                    "redeemable": false,
                                    "mergeable": false
                                },
                                {
                                    "proxy_wallet": f,
                                    "token_id": tok_2,
                                    "condition_id": c,
                                    "current_size": "10",
                                    "avg_price": "0.40",
                                    "entry_cost_usdc": "4.0",
                                    "entry_fees_usdc": "0",
                                    "total_cost_usdc": "4.0",
                                    "status": "OPEN",
                                    "redeemable": false,
                                    "mergeable": false
                                }
                            ],
                            "pagination": {
                                "has_more": false,
                                "next_cursor": null
                            }
                        }))
                    }
                }
            }),
        )
        .route(
            "/v2/activity",
            get({
                let l = leader_for_mock.clone();
                let c = cid_for_mock.clone();
                move || {
                    let l = l.clone();
                    let c = c.clone();
                    let ts = Utc::now().timestamp() - 3600;
                    async move {
                        axum::Json(json!({
                            "data": [
                                {
                                    "type": "TRADE",
                                    "proxy_wallet": l,
                                    "token_id": tok_1,
                                    "condition_id": c,
                                    "side": "BUY",
                                    "size": "100",
                                    "usdc_size": "50",
                                    "price": "0.50",
                                    "timestamp": ts
                                }
                            ],
                            "pagination": {
                                "has_more": false,
                                "next_cursor": null
                            }
                        }))
                    }
                }
            }),
        )
        .route(
            "/v2/closed-positions",
            get({
                let l = leader_for_mock.clone();
                let c = cid_for_mock.clone();
                move || {
                    let l = l.clone();
                    let c = c.clone();
                    let ts = Utc::now().timestamp() - 1800;
                    async move {
                        axum::Json(json!({
                            "data": [
                                {
                                    "proxy_wallet": l,
                                    "token_id": tok_1,
                                    "condition_id": c,
                                    "current_size": "0",
                                    "total_size": "100",
                                    "avg_price": "0.50",
                                    "realized_pnl": "25.0",
                                    "last_event_at": ts
                                }
                            ],
                            "pagination": {
                                "has_more": false,
                                "next_cursor": null
                            }
                        }))
                    }
                }
            }),
        )
        .route(
            "/data/order/{order_id}",
            get({
                let c = cid_for_mock.clone();
                move |AxumPath(oid): AxumPath<String>| {
                    let c = c.clone();
                    async move {
                        axum::Json(json!({
                            "id": oid,
                            "status": "MATCHED",
                            "market": c,
                            "asset_id": tok_1,
                            "side": "BUY",
                            "original_size": "20",
                            "size_matched": "20",
                            "price": "0.50"
                        }))
                    }
                }
            }),
        )
        .route(
            "/data/orders",
            get(|| async { axum::Json(json!({ "data": [], "next_cursor": "LTE=" })) }),
        )
        .route(
            "/v2/trades",
            get(|| async {
                axum::Json(json!({
                    "data": [],
                    "pagination": { "has_more": false, "next_cursor": null }
                }))
            }),
        )
        .route(
            "/data/trades",
            get({
                let c = cid_for_mock.clone();
                let f = follower_for_mock.clone();
                let void = venue_oid_for_mock.clone();
                move || {
                    let c = c.clone();
                    let f = f.clone();
                    let void = void.clone();
                    async move {
                        axum::Json(json!({
                            "data": [
                                {
                                    "id": "fill-reconcile-15",
                                    "taker_order_id": void,
                                    "market": c,
                                    "asset_id": tok_1,
                                    "side": "BUY",
                                    "size": "20",
                                    "price": "0.50",
                                    "fee_rate_bps": "0",
                                    "fee": "0",
                                    "status": "CONFIRMED",
                                    "match_time": "1765000200",
                                    "trader_side": "TAKER",
                                    "owner": f
                                }
                            ],
                            "next_cursor": "LTE="
                        }))
                    }
                }
            }),
        );

    let mock_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let mock_addr = mock_listener.local_addr().expect("mock local_addr");
    let mock_srv = tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_router).await;
    });
    let mock_base = format!("http://{mock_addr}");

    let cli_tmp = TempDir::new().expect("cli tmp");
    let mut cli_env = BTreeMap::new();
    cli_env.insert("PMCOPY__DATABASE__DSN".into(), pg.dsn());
    cli_env.insert(
        "PMCOPY__WALLET__FUNDER_ADDRESS".into(),
        follower_hex.clone(),
    );
    cli_env.insert(
        "PMCOPY__WALLET__OWNER_ADDRESS".into(),
        owner_addr.to_lower_hex(),
    );
    cli_env.insert(
        "PMCOPY__WALLET__CLOB_API_KEY".into(),
        "test-clob-api-key-15".into(),
    );
    cli_env.insert(
        "PMCOPY__WALLET__CLOB_API_SECRET".into(),
        "dGVzdC1obWFjLXNlY3JldC1rZXktMzItYnl0ZXM=".into(),
    );
    cli_env.insert(
        "PMCOPY__WALLET__CLOB_API_PASSPHRASE".into(),
        "test-clob-passphrase-15".into(),
    );
    cli_env.insert(
        "PMCOPY__APP__DATA_DIR".into(),
        cli_tmp.path().display().to_string(),
    );
    cli_env.insert("PMCOPY__POLYMARKET__DATA_URL".into(), mock_base.clone());
    cli_env.insert("PMCOPY__POLYMARKET__CLOB_URL".into(), mock_base.clone());

    let cli_opts = LoadConfigOptions {
        deployment_root: Some(Path::new(".").to_path_buf()),
        secrets_path: Some(cli_tmp.path().join("none.env")),
        env_vars: Some(cli_env),
        ..LoadConfigOptions::default()
    };

    // 1. `pmcopy doctor` finds everything that would make the bot run and do nothing: here the
    //    trade source, the copy tasks and the trading switch are missing one after the other.
    let doctor = async |opts: &LoadConfigOptions| {
        run_cli_from_iter(["pmcopy", "doctor", "--paper"], opts.clone()).await
    };
    let mut ready = cli_opts.clone();
    assert_eq!(doctor(&ready).await, 1, "no trade source");
    ready.env_vars.as_mut().expect("env").insert(
        "PMCOPY__DETECTION__RPC_WS_URL".into(),
        "wss://polygon.example/ws".into(),
    );
    assert_eq!(doctor(&ready).await, 1, "no copy task");
    let task = CopyTask::new_default("task-doctor", "Doctor", leader_hex, &follower_hex);
    CopyTaskRepo::create_task(&pool, &task).await.expect("task");
    assert_eq!(doctor(&ready).await, 1, "trading is paused");
    let resume = ["pmcopy", "trading", "resume", "--reason", "start"];
    assert_eq!(
        run_cli_from_iter(resume, ready.clone()).await,
        0,
        "paper trading needs no confirmation"
    );
    assert_eq!(doctor(&ready).await, 0);

    // 2. `pmcopy stale-locks`: insert an aged `pending_lock` order (aged 300s) -> resolve `--apply` expires it!
    sqlx::query(
        "INSERT INTO orders (idempotency_key, user_id, status, request_json, created_at, updated_at)
         VALUES ('stale-idem-15', $1, 'pending_lock', '{}'::jsonb, NOW() - interval '300 seconds', NOW() - interval '300 seconds')",
    )
    .bind(&follower_hex)
    .execute(&pool)
    .await
    .expect("insert stale pending_lock order");

    assert_eq!(
        run_cli_from_iter(
            ["pmcopy", "stale-locks", "list", "--ttl-seconds", "120"],
            cli_opts.clone()
        )
        .await,
        0
    );
    assert_eq!(
        run_cli_from_iter(
            [
                "pmcopy",
                "stale-locks",
                "resolve",
                "--ttl-seconds",
                "120",
                "--apply"
            ],
            cli_opts.clone()
        )
        .await,
        0
    );
    let resolved_stale_status: String =
        sqlx::query_scalar("SELECT status FROM orders WHERE idempotency_key = 'stale-idem-15'")
            .fetch_one(&pool)
            .await
            .expect("query stale order status");
    assert_eq!(resolved_stale_status, "submission_failed");

    // 3. `pmcopy reservations resolve --apply`:
    //    - `res-unlinked-expired` has NO `orders` row -> MUST be released!
    //    - `res-linked-expired` has `order_id = NULL` on `order_reservations` BUT a linked row in `orders` -> MUST be deferred!
    let past_exp = Utc::now().timestamp() - 60;
    sqlx::query(
        "INSERT INTO order_reservations (
             id, user_id, order_intent_key, condition_id, token_id, side, reason,
             reserved_usdc, reserved_size, status, created_at, updated_at, expires_at
         ) VALUES
         ('res-unlinked-expired', $1, 'intent-unlinked-15', $2, $3, 'BUY', 'COPY_BUY', 10, 20, 'active', $4, $4, $4),
         ('res-linked-expired',   $1, 'intent-linked-15',   $2, $3, 'BUY', 'COPY_BUY', 10, 20, 'active', $4, $4, $4)",
    )
    .bind(&follower_hex)
    .bind(&cid_hex)
    .bind(tok_1)
    .bind(past_exp)
    .execute(&pool)
    .await
    .expect("insert expired reservations");

    sqlx::query(
        "INSERT INTO orders (idempotency_key, user_id, status, request_json)
         VALUES ('intent-linked-15', $1, 'submitted_unconfirmed', '{\"reservation_id\":\"res-linked-expired\"}'::jsonb)",
    )
    .bind(&follower_hex)
    .execute(&pool)
    .await
    .expect("insert linked order");

    assert_eq!(
        run_cli_from_iter(
            ["pmcopy", "reservations", "resolve", "--apply"],
            cli_opts.clone()
        )
        .await,
        0
    );
    let unlinked_st: String = sqlx::query_scalar(
        "SELECT status FROM order_reservations WHERE id = 'res-unlinked-expired'",
    )
    .fetch_one(&pool)
    .await
    .expect("unlinked status");
    let linked_st: String =
        sqlx::query_scalar("SELECT status FROM order_reservations WHERE id = 'res-linked-expired'")
            .fetch_one(&pool)
            .await
            .expect("linked status");
    assert_eq!(unlinked_st, "released");
    assert_eq!(
        linked_st, "active",
        "reservation with linked `orders` row MUST NOT be prematurely released!"
    );

    // 4. `pmcopy drift check`: seed PG position `size_tokens = 25` on `tok_1` (live mock has `15` on `tok_1` and `10` on `tok_2`)!
    sqlx::query(
        "INSERT INTO positions (user_id, condition_id, token_id, size_tokens, avg_entry_price)
         VALUES ($1, $2, $3, '25', '0.50')",
    )
    .bind(&follower_hex)
    .bind(&cid_hex)
    .bind(tok_1)
    .execute(&pool)
    .await
    .expect("seed position for drift");

    assert_eq!(
        run_cli_from_iter(["pmcopy", "drift", "check"], cli_opts.clone()).await,
        0
    );

    // 5. `pmcopy profile-leader`: hydrates from PG + loopback `/v2/activity` & `/v2/closed-positions` and writes JSON file!
    let profile_out = cli_tmp.path().join("leader_profile.json");
    assert_eq!(
        run_cli_from_iter(
            [
                "pmcopy",
                "profile-leader",
                "--wallet",
                leader_hex,
                "--lookback-days",
                "30",
                "--output",
                &profile_out.display().to_string(),
            ],
            cli_opts.clone(),
        )
        .await,
        0
    );
    let profile_json: Value =
        serde_json::from_str(&std::fs::read_to_string(&profile_out).expect("read profile output"))
            .expect("parse profile output");
    assert_eq!(profile_json["wallet"], leader_hex);
    assert_eq!(profile_json["lookback_days"], 30);

    // 6. `pmcopy reconcile --user-id ...`: live reconciliation against loopback CLOB `/data/order/{id}`!
    let canon_id = Uuid::new_v4();
    let rev = AccountOwnershipRepo::ensure_ready_account(
        &pool,
        canon_id,
        "polymarket",
        137,
        &follower_hex,
        &follower_hex,
    )
    .await
    .expect("ensure_ready_account");
    let _ = rev;

    let future_exp = Utc::now().timestamp() + 300;
    sqlx::query(
        "INSERT INTO order_reservations (
             id, user_id, order_intent_key, condition_id, token_id, side, reason,
             reserved_usdc, reserved_size, status, order_id, venue_order_id, created_at, updated_at, expires_at
         ) VALUES (
             'res-live-rec-15', $1, 'idem-live-rec-15', $2, $3, 'BUY', 'COPY_BUY',
             10, 20, 'active', 'idem-live-rec-15', $4, $5, $5, $5
         )",
    )
    .bind(&follower_hex)
    .bind(&cid_hex)
    .bind(tok_1)
    .bind(&venue_oid_hex)
    .bind(future_exp)
    .execute(&pool)
    .await
    .expect("seed active reservation for live reconcile");

    sqlx::query(
        "INSERT INTO orders (idempotency_key, user_id, leader_id, order_id, status, request_json)
         VALUES ('idem-live-rec-15', $1, $2, $3, 'submitted_unconfirmed', $4)",
    )
    .bind(&follower_hex)
    .bind(leader_hex)
    .bind(&venue_oid_hex)
    .bind(json!({
        "reservation_id": "res-live-rec-15",
        "condition_id": cid_hex,
        "token_id": tok_1,
        "side": "BUY",
        "price": "0.50"
    }))
    .execute(&pool)
    .await
    .expect("seed submitted_unconfirmed order");

    assert_eq!(
        run_cli_from_iter(
            ["pmcopy", "reconcile", "--user-id", &follower_hex,],
            cli_opts.clone(),
        )
        .await,
        0
    );
    let reconciled_row =
        sqlx::query("SELECT status FROM orders WHERE idempotency_key = 'idem-live-rec-15'")
            .fetch_one(&pool)
            .await
            .expect("query reconciled order");
    let rec_status: String = reconciled_row.get("status");
    assert!(
        rec_status == "filled" || rec_status == "filled_reconciled",
        "expected filled order status after live reconcile, got {rec_status}"
    );

    // 7. `pmcopy risk`: a drawdown trips the loss stop. It stays until the user accepts the new
    //    equity as the peak, and other commands do not clear it.
    let policy = AccountLossPolicy::default();
    for (equity, trips) in [(1_000, false), (700, true)] {
        let (allowed, _) = AccountLossStateRepo::evaluate_and_persist(
            &pool,
            canon_id,
            &policy,
            Decimal::from(equity),
            Decimal::ZERO,
            Decimal::ZERO,
            Decimal::from(equity),
            0,
            1,
            Utc::now(),
        )
        .await
        .expect("evaluate the loss stop");
        assert_eq!(!allowed, trips, "equity {equity}");
    }
    let mut risk_opts = cli_opts.clone();
    risk_opts.env_vars.as_mut().expect("env").insert(
        "PMCOPY__WALLET__CANONICAL_ACCOUNT_ID".into(),
        canon_id.to_string(),
    );
    for (args, code) in [
        (vec!["pmcopy", "risk", "status"], 0),
        (vec!["pmcopy", "risk", "reset", "--reason", "too early"], 1),
        (
            vec![
                "pmcopy", "risk", "reset", "--reason", "withdrew", "--rebase",
            ],
            0,
        ),
        (vec!["pmcopy", "risk", "reset", "--reason", "again"], 1),
        // The daily limit may stand in the way without a tripped loss stop.
        (
            vec!["pmcopy", "risk", "reset", "--reason", "again", "--rebase"],
            0,
        ),
    ] {
        assert_eq!(
            run_cli_from_iter(args.clone(), risk_opts.clone()).await,
            code,
            "{args:?}"
        );
    }
    let state = AccountLossStateRepo::get(&pool, canon_id)
        .await
        .expect("loss state")
        .expect("evaluated")
        .state;
    assert!(!state.latched);
    assert_eq!(state.high_water_neutral_equity, Decimal::from(700));

    // 8. `pmcopy history-import` & `pmcopy capture run` with real SQLite journal!
    let plan_path = cli_tmp.path().join("plan.json");
    let journal_path = cli_tmp.path().join("import_journal.sqlite3");
    std::fs::write(
        &plan_path,
        serde_json::to_string(&json!({
            "from_block": 60_000_000,
            "to_block": 60_000_100,
            "wallets": [leader_hex],
            "logs": []
        }))
        .expect("plan json"),
    )
    .expect("write plan.json");

    assert_eq!(
        run_cli_from_iter(
            [
                "pmcopy",
                "history-import",
                "--plan",
                &plan_path.display().to_string(),
                "--journal",
                &journal_path.display().to_string(),
                "--execute-read-only",
            ],
            cli_opts.clone(),
        )
        .await,
        0
    );
    assert!(journal_path.exists());

    let frames_path = cli_tmp.path().join("frames.jsonl");
    let cap_journal = cli_tmp.path().join("capture_journal.sqlite3");
    std::fs::write(
        &frames_path,
        "{\"jsonrpc\":\"2.0\",\"method\":\"eth_subscription\"}\n",
    )
    .expect("write frames.jsonl");
    assert_eq!(
        run_cli_from_iter(
            [
                "pmcopy",
                "capture",
                "run",
                "--journal",
                &cap_journal.display().to_string(),
                "--wallet",
                leader_hex,
                "--frames",
                &frames_path.display().to_string(),
            ],
            cli_opts,
        )
        .await,
        0
    );
    assert!(cap_journal.exists());

    mock_srv.abort();
}

/// One loopback stand-in for the exchange and its market catalogue.
///
/// It answers every read the live path makes and keeps the bodies of submitted orders.
struct FakeVenue {
    /// Submitted orders with the price they were filled at, and when.
    orders: std::sync::Mutex<Vec<(Value, Decimal, i64)>>,
    /// Trades that the user made on the website.
    by_hand: std::sync::Mutex<Vec<Value>>,
    /// Outcomes that nobody offers for sale.
    without_asks: std::sync::Mutex<std::collections::BTreeSet<String>>,
    /// Shares wanted at the best bid.
    bid_size: std::sync::Mutex<i64>,
    /// Bid and ask of outcomes that are not at 0.49 / 0.50. `None` stands for an ended market.
    prices: std::sync::Mutex<BTreeMap<String, Option<(Decimal, Decimal)>>>,
    /// Outcomes of resolved markets with their payout.
    payouts: std::sync::Mutex<BTreeMap<String, Decimal>>,
    /// Orders and trades are not listed yet, as in the first moments after a match.
    unlisted: std::sync::Mutex<bool>,
    /// Trades fail on the chain.
    failing: std::sync::Mutex<bool>,
    /// Orders get no answer that says whether they arrived.
    outage: std::sync::Mutex<bool>,
    /// Orders are matched, but the answer does not come through.
    lost_answers: std::sync::Mutex<bool>,
    /// How many of the next orders find no match.
    refusals: std::sync::Mutex<u32>,
    /// The price stream is cut and stays away, and every book takes this long.
    slow_books: std::sync::Mutex<Option<Duration>>,
    /// Outcomes whose price just changed, for the open price streams.
    changed: tokio::sync::broadcast::Sender<String>,
    /// Allowances the venue was told to read again, by asset type and token. It rejects a BUY
    /// without the one of the collateral and a SELL without the one of the position.
    refreshed: std::sync::Mutex<std::collections::BTreeSet<(String, String)>>,
    /// Fee schedules cannot be read before this moment; the first order starts the outage.
    fee_outage: std::sync::Mutex<Option<std::time::Instant>>,
    /// The market catalogue does not answer.
    catalogue_outage: std::sync::Mutex<bool>,
    /// Key that must have signed every order.
    owner: EvmAddress,
    /// Collateral of the wallet in micro units.
    collateral_micro: u64,
}

impl FakeVenue {
    fn for_owner(owner: EvmAddress) -> Self {
        Self {
            orders: std::sync::Mutex::default(),
            by_hand: std::sync::Mutex::default(),
            without_asks: std::sync::Mutex::default(),
            bid_size: std::sync::Mutex::new(500),
            lost_answers: std::sync::Mutex::default(),
            prices: std::sync::Mutex::default(),
            payouts: std::sync::Mutex::default(),
            unlisted: std::sync::Mutex::default(),
            failing: std::sync::Mutex::default(),
            outage: std::sync::Mutex::default(),
            refusals: std::sync::Mutex::default(),
            slow_books: std::sync::Mutex::default(),
            changed: tokio::sync::broadcast::channel(64).0,
            refreshed: std::sync::Mutex::default(),
            fee_outage: std::sync::Mutex::default(),
            catalogue_outage: std::sync::Mutex::default(),
            owner,
            collateral_micro: 200_000_000,
        }
    }

    /// Serve the exchange and make the configuration use it instead of the real one.
    async fn point_config_at(self: &std::sync::Arc<Self>, env: &mut BTreeMap<String, String>) {
        let url = std::sync::Arc::clone(self).serve().await;
        let stream = format!("{}/stream", url.replace("http", "ws"));
        for (name, value) in [
            ("GEOBLOCK_URL", format!("{url}/geoblock")),
            ("MARKET_WS_URL", stream.clone()),
            ("USER_WS_URL", stream),
            ("GAMMA_URL", url.clone()),
            ("DATA_URL", format!("{url}/data-api")),
            ("CLOB_URL", url),
            ("RPC_URL", OFFLINE.to_owned()),
        ] {
            env.insert(format!("PMCOPY__POLYMARKET__{name}"), value);
        }
    }

    async fn serve(self: std::sync::Arc<Self>) -> String {
        let streaming = std::sync::Arc::clone(&self);
        let stream = move |upgrade: axum::extract::ws::WebSocketUpgrade| {
            let venue = std::sync::Arc::clone(&streaming);
            async move { upgrade.on_upgrade(|socket| async move { venue.stream(socket).await }) }
        };
        let app = Router::new().route("/stream", get(stream)).fallback(
            move |method: axum::http::Method, uri: axum::http::Uri, body: String| {
                let venue = std::sync::Arc::clone(&self);
                async move {
                    let slow = venue.slow_books();
                    if let Some(delay) = slow.filter(|_| uri.path() == "/book") {
                        tokio::time::sleep(delay).await;
                    }
                    venue.answer(&method, &uri, &body)
                }
            },
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind venue");
        let addr = listener.local_addr().expect("venue addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    /// Price stream: every subscribed token gets a book, again when it changes, and every ping
    /// its answer.
    async fn stream(&self, mut socket: axum::extract::ws::WebSocket) {
        use axum::extract::ws::Message;
        let mut changed = self.changed.subscribe();
        let mut subscribed = std::collections::BTreeSet::new();
        while self.slow_books().is_none() {
            let answer = tokio::select! {
                token = changed.recv() => match token {
                    _ if self.slow_books().is_some() => return,
                    Ok(token) if subscribed.contains(&token) => json!([self.stream_book(&token)]),
                    _ => continue,
                },
                received = socket.recv() => {
                    let Some(Ok(Message::Text(text))) = received else { return };
                    if text.as_str() == "PING" {
                        if socket.send(Message::Text("PONG".into())).await.is_err() {
                            return;
                        }
                        continue;
                    }
                    let request: Value = serde_json::from_str(&text).unwrap_or_default();
                    let tokens: Vec<String> = request["assets_ids"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(|token| token.as_str().expect("token").to_owned())
                        .collect();
                    if request["operation"] == "unsubscribe" {
                        subscribed.retain(|token| !tokens.contains(token));
                        continue;
                    }
                    let books = tokens.iter().map(|token| self.stream_book(token)).collect();
                    subscribed.extend(tokens);
                    books
                }
            };
            if socket
                .send(Message::Text(answer.to_string().into()))
                .await
                .is_err()
            {
                return;
            }
        }
    }

    fn slow_books(&self) -> Option<Duration> {
        *self.slow_books.lock().expect("slow books")
    }

    fn stream_book(&self, token: &str) -> Value {
        let (bids, asks) = self.levels(token);
        json!({
            "event_type": "book",
            "asset_id": token,
            "market": Self::condition_of(token),
            "bids": bids,
            "asks": asks,
            "timestamp": "1765000100000",
            "hash": "stream",
        })
    }

    fn price(&self, token: &str) -> Option<(Decimal, Decimal)> {
        let usual = Some((Decimal::new(49, 2), Decimal::new(50, 2)));
        let prices = self.prices.lock().expect("prices");
        prices.get(token).copied().unwrap_or(usual)
    }

    fn levels(&self, token: &str) -> (Value, Value) {
        let size = self.bid_size.lock().expect("bid size").to_string();
        let without_asks = self.without_asks.lock().expect("asks").contains(token);
        match self.price(token) {
            Some((bid, _)) if without_asks => {
                (json!([{"price": bid.to_string(), "size": size}]), json!([]))
            }
            Some((bid, ask)) => (
                json!([{"price": bid.to_string(), "size": size}]),
                json!([{"price": ask.to_string(), "size": "500"}]),
            ),
            None => (json!([]), json!([])),
        }
    }

    /// Move the market; the ask is always one cent above the bid.
    fn set_bid(&self, token: &str, cents: i64) {
        let price = (Decimal::new(cents, 2), Decimal::new(cents + 1, 2));
        let mut prices = self.prices.lock().expect("prices");
        prices.insert(token.to_owned(), Some(price));
        drop(prices);
        let _ = self.changed.send(token.to_owned());
    }

    /// End the market: nobody quotes any more.
    fn end_market(&self, token: &str) {
        self.prices
            .lock()
            .expect("prices")
            .insert(token.to_owned(), None);
        let _ = self.changed.send(token.to_owned());
    }

    /// Announce the result: what one share pays.
    fn resolve(&self, token: &str, payout: i64) {
        self.end_market(token);
        let mut payouts = self.payouts.lock().expect("payouts");
        payouts.insert(token.to_owned(), Decimal::from(payout));
    }

    /// The market of a token, so any token can be looked up.
    ///
    /// A Protocol V2 position id is its condition id with the outcome in the last byte.
    fn condition_of(token_id: &str) -> String {
        if token_id == V2_TOKEN {
            return V2_CONDITION.to_owned();
        }
        format!("0x{:0>64}", &token_id[token_id.len() - 4..])
    }

    fn answer(
        &self,
        method: &axum::http::Method,
        uri: &axum::http::Uri,
        body: &str,
    ) -> (AxumStatusCode, axum::Json<Value>) {
        let query: BTreeMap<String, String> =
            url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .into_owned()
                .collect();
        let token = query.get("token_id").cloned().unwrap_or_default();
        let value = match (method.as_str(), uri.path()) {
            ("GET", "/geoblock") => json!({"blocked": false}),
            ("GET", "/time") => json!(Utc::now().timestamp()),
            ("GET", "/book") if self.price(&token).is_none() => {
                return (
                    AxumStatusCode::NOT_FOUND,
                    axum::Json(json!({"error": "no book"})),
                );
            }
            ("GET", "/book") => json!({
                "asset_id": token,
                "market": Self::condition_of(&token),
                "timestamp": "1765000100",
                "hash": "live",
                "bids": self.levels(&token).0,
                "asks": self.levels(&token).1,
                "min_order_size": "5",
                "tick_size": "0.01",
                "neg_risk": false,
            }),
            ("GET", "/last-trade-price") => json!({"price": "0.5", "side": "BUY"}),
            // The real catalogue leaves closed markets out unless they are asked for.
            ("GET", "/markets") if query.get("closed").is_some_and(|closed| closed == "true") => {
                let asked: Vec<String> =
                    url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                        .filter(|(name, _)| name == "condition_ids")
                        .map(|(_, condition)| condition.into_owned())
                        .collect();
                let payouts = self.payouts.lock().expect("payouts");
                payouts
                    .iter()
                    .filter(|(token, _)| asked.contains(&Self::condition_of(token)))
                    .map(|(token, payout)| {
                        json!({
                            "id": "1",
                            "version": "v1",
                            "conditionId": Self::condition_of(token),
                            "outcomes": "[\"Yes\", \"No\"]",
                            "clobTokenIds": format!("[\"{token}\", \"1{token}\"]"),
                            "outcomePrices": format!("[\"{payout}\", \"{}\"]", Decimal::ONE - payout),
                            "umaResolutionStatus": "resolved",
                            "closed": true,
                        })
                    })
                    .collect()
            }
            ("GET", "/markets") => json!([]),
            ("GET", "/markets/keyset") if *self.catalogue_outage.lock().expect("outage") => {
                return (AxumStatusCode::SERVICE_UNAVAILABLE, axum::Json(json!({})));
            }
            // A flag, not a rate: 1000 only says that the market charges fees.
            ("GET", "/fee-rate") => json!({"base_fee": 1000}),
            ("GET", path)
                if path.starts_with("/clob-markets/")
                    && self
                        .fee_outage
                        .lock()
                        .expect("outage")
                        .is_some_and(|end| std::time::Instant::now() < end) =>
            {
                return (AxumStatusCode::SERVICE_UNAVAILABLE, axum::Json(json!({})));
            }
            ("GET", path) if path.starts_with("/clob-markets/") => json!({
                "c": path.trim_start_matches("/clob-markets/"),
                "t": [{"t": Self::token_of(path.trim_start_matches("/clob-markets/")), "o": "Yes"}],
                "mos": 5,
                "mts": 0.01,
                "tbf": 1000,
                "fd": {"r": 0.05, "e": 1, "to": true},
            }),
            ("GET", path) if path.starts_with("/markets/0x") => json!({
                "minimum_tick_size": 0.01,
                "minimum_order_size": 5,
                "maker_base_fee": 1000,
                "taker_base_fee": 1000,
                "neg_risk": false,
                "tokens": [
                    {"token_id": Self::token_of(path.trim_start_matches("/markets/"))},
                ],
            }),
            ("GET", "/balance-allowance/update") => {
                let asset = query.get("asset_type").cloned().unwrap_or_default();
                self.refreshed
                    .lock()
                    .expect("refreshed")
                    .insert((asset, token));
                json!({})
            }
            ("GET", "/neg-risk") => json!({"neg_risk": false}),
            ("GET", "/tick-size") => json!({"minimum_tick_size": "0.01"}),
            ("GET", "/balance-allowance") => {
                json!({"balance": self.collateral_micro.to_string(), "allowances": {}})
            }
            ("GET", "/markets/keyset") => {
                let (condition, token) = match query.get("clob_token_ids") {
                    Some(token) => (Self::condition_of(token), token.clone()),
                    None => {
                        let condition = query.get("condition_ids").cloned().unwrap_or_default();
                        let token = Self::token_of(&condition);
                        (condition, token)
                    }
                };
                let v2 = token == V2_TOKEN;
                json!({"markets": [{
                    "id": "1",
                    "version": if v2 { "v2" } else { "v1" },
                    "conditionId": condition,
                    "outcomes": "[\"Yes\", \"No\"]",
                    "clobTokenIds": format!("[\"{token}\", \"1{token}\"]"),
                    "positionIds": [token, V2_OTHER_TOKEN],
                    "closed": false,
                    "question": "Live copy test",
                    "slug": "live-copy-test",
                    "category": "politics",
                    "events": [{"id": &condition[condition.len() - 4..]}],
                }]})
            }
            ("POST", "/order") if *self.outage.lock().expect("outage") => {
                return (AxumStatusCode::BAD_GATEWAY, axum::Json(json!({})));
            }
            ("POST", "/order") => {
                let order: Value = serde_json::from_str(body).expect("order json");
                let token = order["order"]["tokenId"].as_str().expect("token");
                let expected = if token == V2_TOKEN {
                    (EXCHANGE_V3_ADDRESS, "3")
                } else {
                    (CTF_EXCHANGE_V2_ADDRESS, "2")
                };
                if Self::signer_of(&order["order"], expected.0, expected.1) != Some(self.owner) {
                    return Self::refuse("invalid signature");
                }
                let needed = match (order["order"]["side"].as_str(), token == V2_TOKEN) {
                    (Some("BUY"), _) => ("COLLATERAL", ""),
                    (_, true) => ("CONDITIONAL-V2", token),
                    (_, false) => ("CONDITIONAL", token),
                };
                if !self
                    .refreshed
                    .lock()
                    .expect("refreshed")
                    .contains(&(needed.0.to_owned(), needed.1.to_owned()))
                {
                    return Self::refuse("not enough balance / allowance");
                }
                self.fee_outage
                    .lock()
                    .expect("outage")
                    .get_or_insert_with(|| std::time::Instant::now() + Duration::from_secs(3));
                let mut refusals = self.refusals.lock().expect("refusals");
                let refused = *refusals > 0;
                *refusals = refusals.saturating_sub(1);
                let price = self.fill_price(&order["order"]);
                let Some(price) = price.filter(|_| !refused) else {
                    return Self::refuse(
                        "no orders found to match with FAK order. FAK orders are partially filled \
                         or killed if no match is found.",
                    );
                };
                let mut orders = self.orders.lock().expect("orders");
                orders.push((order, price, Utc::now().timestamp()));
                if *self.lost_answers.lock().expect("answers") {
                    return (AxumStatusCode::BAD_GATEWAY, axum::Json(json!({})));
                }
                json!({
                    "success": true,
                    "orderID": format!("0x{:064x}", orders.len()),
                    "status": "matched",
                    "errorMsg": "",
                })
            }
            ("GET", "/auth/derive-api-key") => json!({
                "apiKey": "ak-live",
                "secret": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                "passphrase": "pp-live",
            }),
            // Everything the leader owns is in one market.
            ("GET", "/data-api/v2/positions")
                if query.get("user").is_some_and(|user| user == LIVE_LEADER) =>
            {
                json!({"data": [{
                    "proxy_wallet": LIVE_LEADER,
                    "token_id": MARKET,
                    "condition_id": Self::condition_of(MARKET),
                    "current_size": "1000",
                    "current_price": "0.5",
                    "current_value": "500",
                }], "pagination": {"has_more": false, "next_cursor": null}})
            }
            // The wallet holds nothing that the orders of the bot do not explain.
            ("GET", "/data-api/v2/positions") => {
                json!({"data": [], "pagination": {"has_more": false, "next_cursor": null}})
            }
            ("GET", path) if path.starts_with("/data-api/") => {
                return (AxumStatusCode::NOT_FOUND, axum::Json(json!({})));
            }
            ("GET", path)
                if path.starts_with("/data/order/") && *self.unlisted.lock().expect("unlisted") =>
            {
                return (AxumStatusCode::NOT_FOUND, axum::Json(json!({})));
            }
            ("GET", "/data/trades") if *self.unlisted.lock().expect("unlisted") => {
                json!({"data": [], "next_cursor": "LTE="})
            }
            ("GET", "/data/orders") => json!({"data": [], "next_cursor": "LTE="}),
            ("GET", "/data/trades") => {
                let market = query.get("market").cloned().unwrap_or_default();
                let fills: Vec<Value> = self
                    .fills()
                    .into_iter()
                    .filter(|fill| fill["market"] == market)
                    .collect();
                json!({"data": fills, "next_cursor": "LTE="})
            }
            ("GET", path) if path.starts_with("/data/order/") => {
                let id = path.trim_start_matches("/data/order/");
                let Some(fill) = self
                    .fills()
                    .into_iter()
                    .find(|fill| fill["taker_order_id"] == id)
                else {
                    return (AxumStatusCode::NOT_FOUND, axum::Json(json!({})));
                };
                json!({
                    "id": id,
                    "status": "MATCHED",
                    "market": fill["market"],
                    "asset_id": fill["asset_id"],
                    "side": fill["side"],
                    "original_size": fill["size"],
                    "size_matched": fill["size"],
                    "price": fill["price"],
                    "associate_trades": [fill["id"]],
                })
            }
            _ => return (AxumStatusCode::NOT_FOUND, axum::Json(json!({}))),
        };
        (AxumStatusCode::OK, axum::Json(value))
    }

    fn refuse(reason: &str) -> (AxumStatusCode, axum::Json<Value>) {
        (
            AxumStatusCode::BAD_REQUEST,
            axum::Json(json!({"error": reason})),
        )
    }

    fn token_of(condition: &str) -> String {
        if condition == V2_CONDITION {
            return V2_TOKEN.to_owned();
        }
        format!("9876543210987654{}", &condition[condition.len() - 4..])
    }

    /// The key that signed `order` for `exchange`, or nothing when it was signed for another one.
    fn signer_of(order: &Value, exchange: &str, version: &str) -> Option<EvmAddress> {
        let text = |key: &str| order[key].as_str().expect(key).to_owned();
        let number = |key: &str| {
            order[key]
                .as_u64()
                .or_else(|| order[key].as_str().and_then(|raw| raw.parse().ok()))
                .expect(key)
        };
        let exchange = EvmAddress::from_str(exchange).expect("exchange");
        let payload = CanonicalOrderPayload {
            venue_id: "polymarket".to_owned(),
            chain_id: POLYGON_CHAIN_ID,
            exchange_address: exchange,
            domain_version: version.to_owned(),
            token_id: TokenId::parse(&text("tokenId")).expect("token"),
            side: if order["side"] == "BUY" {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            },
            maker: EvmAddress::from_str(&text("maker")).expect("maker"),
            signer: EvmAddress::from_str(&text("signer")).expect("signer"),
            maker_amount_micro: text("makerAmount").parse().expect("maker amount"),
            taker_amount_micro: text("takerAmount").parse().expect("taker amount"),
            signature_type: 3,
            salt: number("salt"),
            timestamp_ms: number("timestamp"),
            expiration_unix: 0,
            order_type: VenueOrderType::FAK,
            post_only: false,
            metadata_bytes32: Bytes32::from_str(&text("metadata")).expect("metadata"),
            builder_bytes32: Bytes32::from_str(&text("builder")).expect("builder"),
            price_limit: Decimal::new(50, 2),
            order_expires_at: Utc::now() + ChronoDuration::seconds(60),
        };
        let signature = text("signature");
        // `0x`, 65 bytes of the key, then the domain separator of the exchange.
        let domain = PrecomputedExchangeDomain::new(POLYGON_CHAIN_ID, exchange, version);
        if signature.get(132..196)? != hex::encode(domain.app_domain_separator) {
            return None;
        }
        recover_inner_owner(&payload, &signature[..132]).ok()
    }

    /// What an order trades at, or nothing when its limit does not reach the book.
    fn fill_price(&self, order: &Value) -> Option<Decimal> {
        let amount =
            |name: &str| Decimal::from_str(order[name].as_str().expect("amount")).expect("decimal");
        let (maker, taker) = (amount("makerAmount"), amount("takerAmount"));
        let (bid, ask) = self.price(order["tokenId"].as_str().expect("token"))?;
        if order["side"] == "BUY" {
            (maker / taker >= ask).then_some(ask)
        } else {
            (taker / maker <= bid).then_some(bid)
        }
    }

    /// Every submitted order, filled completely at the price of the book.
    fn fills(&self) -> Vec<Value> {
        let failing = *self.failing.lock().expect("failing");
        let units = |value: &Value| {
            Decimal::from_str(value.as_str().expect("amount")).expect("decimal")
                / Decimal::from(1_000_000)
        };
        self.orders
            .lock()
            .expect("orders")
            .iter()
            .enumerate()
            .map(|(index, (submitted, price, at))| {
                let order = &submitted["order"];
                let token = order["tokenId"].as_str().expect("token");
                let size = if order["side"] == "BUY" {
                    (units(&order["makerAmount"]) / price).round_dp(6)
                } else {
                    units(&order["makerAmount"])
                };
                json!({
                    "id": format!("trade-{index}"),
                    "taker_order_id": format!("0x{:064x}", index + 1),
                    "market": Self::condition_of(token),
                    "asset_id": token,
                    "side": order["side"],
                    // A fill without a stated role must not pass as one that costs nothing.
                    "trader_side": (index != 1).then_some("TAKER"),
                    "size": size.normalize().to_string(),
                    "price": price.to_string(),
                    "fee_rate_bps": "",
                    "status": if failing { "FAILED" } else { "CONFIRMED" },
                    "match_time": at.to_string(),
                    "transaction_hash": format!("0x{:064x}", index + 1),
                })
            })
            .chain(self.by_hand.lock().expect("by hand").iter().cloned())
            .collect()
    }

    fn submitted(&self) -> Vec<Value> {
        let orders = self.orders.lock().expect("orders");
        orders.iter().map(|(order, ..)| order.clone()).collect()
    }
}

const V2_CONDITION: &str = "0x010147a0f34c1ea2fa5859978cdffe7f37000000000000000000000000000000";
const V2_TOKEN: &str =
    "454574058852334340052935066107764742693849366728788880957325247845201084416";
const V2_OTHER_TOKEN: &str =
    "454574058852334340052935066107764742693849366728788880957325247845201084417";
const LIVE_LEADER: &str = "0x7373737373737373737373737373737373737373";

/// A mined trade of the leader in the market of `token_id`; a sell closes the whole position.
fn live_trade(token_id: &str, tx: &str, side: OrderSide) -> OnchainTradeSignal {
    OnchainTradeSignal {
        leader_wallet: EvmAddress::from_str(LIVE_LEADER).expect("leader"),
        token_id: token_id.to_owned(),
        side,
        size: Decimal::from(100),
        price: Decimal::new(50, 2),
        usdc_size: Decimal::from(50),
        tx_hash: format!("0x{}", tx.repeat(32)),
        confidence: DetectionConfidence::MinedAuthoritative,
        maker_side: 0,
        watched_role: WatchedRole::Maker,
        event_ts: Some(u64::try_from(Utc::now().timestamp()).expect("now")),
        observed_at: Some(Utc::now()),
        log_index: Some(1),
        condition_id: FakeVenue::condition_of(token_id),
        provisional: false,
        exchange: EvmAddress::from_str(CTF_EXCHANGE_V2_ADDRESS).expect("exchange"),
        order_hash: Some(Bytes32::from_bytes([0x5a; 32])),
        block_number: Some(65_000_000),
        block_hash: format!("0x{}", "ef".repeat(32)),
        leader_sell_fraction: (side == OrderSide::Sell).then_some(Decimal::ONE),
        sell_fraction_resolution: String::new(),
        origin_tx: None,
        occurrence: 0,
    }
}

/// Copy the shipped configuration and add one trader file, as a user does.
fn config_with_trader(target: &Path, trader: &str) {
    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).expect("config dir");
        for entry in std::fs::read_dir(from).expect("shipped config") {
            let entry = entry.expect("config entry");
            let to = to.join(entry.file_name());
            if entry.path().is_dir() {
                copy(&entry.path(), &to);
            } else {
                std::fs::copy(entry.path(), to).expect("copy config");
            }
        }
    }
    copy(Path::new("config"), target);
    let traders = target.join("traders");
    if traders.exists() {
        std::fs::remove_dir_all(&traders).expect("shipped traders");
    }
    std::fs::create_dir_all(&traders).expect("traders dir");
    std::fs::write(traders.join("whale.yml"), trader).expect("trader file");
}

/// The whole path of a self-hosted user: a trader file, `pmcopy tasks sync`, then a live engine
/// that signs with the user's own key. `pmcopy trading pause` and `resume` hold and release it
/// without a restart, and a task of another account never trades through this wallet.
#[tokio::test]
async fn a_trader_file_places_live_orders_signed_with_the_users_own_key() {
    let pg = EphemeralPostgres::start();
    let pool = pg.connect_pool().await;
    let key = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
    let owner = LocalEoaSigner::from_hex_private_key(key)
        .expect("local eoa")
        .address();
    let (deposit, _) = derive_deposit_wallet_addresses(owner).expect("deposit wallet");
    let venue = std::sync::Arc::new(FakeVenue::for_owner(owner));

    let data = TempDir::new().expect("data dir");
    let config_dir = data.path().join("config");
    // The shipped example, so that it always is a file the bot can load.
    let example = std::fs::read_to_string("config/traders/trader.yml.example")
        .expect("shipped example")
        .replace(&format!("0x{}", "00".repeat(20)), LIVE_LEADER);
    config_with_trader(&config_dir, &example);
    let mut env = BTreeMap::from(
        [
            ("DATABASE__DSN", pg.dsn()),
            ("APP__DATA_DIR", data.path().display().to_string()),
            ("APP__ENABLE_METRICS_SERVER", "false".into()),
            ("EXECUTION__TRADING_MODE", "live".into()),
            ("WALLET__PRIVATE_KEY", key.into()),
            ("WALLET__FUNDER_ADDRESS", deposit.to_lower_hex()),
        ]
        .map(|(name, value)| (format!("PMCOPY__{name}"), value)),
    );
    venue.point_config_at(&mut env).await;
    let options = LoadConfigOptions {
        deployment_root: Some(Path::new(".").to_path_buf()),
        config_dir: Some(config_dir),
        secrets_path: Some(data.path().join("none.env")),
        env_vars: Some(env),
        ..LoadConfigOptions::default()
    };
    let cli = async |args: &[&str]| {
        let args = std::iter::once("pmcopy").chain(args.iter().copied());
        assert_eq!(run_cli_from_iter(args, options.clone()).await, 0);
    };

    // The first command also creates the schema.
    cli(&["tasks", "sync"]).await;
    cli(&["tasks", "list"]).await;
    let task = CopyTaskRepo::get_task(&pool, "whale")
        .await
        .expect("read task")
        .expect("task of the trader file");
    assert_eq!(task.trade.run_mode, TaskRunMode::Live, "mode of the engine");
    assert_eq!(task.follower_account, deposit.to_lower_hex());
    let mut stranger = task.clone();
    stranger.task_id = "task-stranger".to_owned();
    stranger.follower_account = format!("0x{}", "99".repeat(20));
    CopyTaskRepo::create_task(&pool, &stranger)
        .await
        .expect("task of another account");
    cli(&[
        "trading",
        "resume",
        "--confirm",
        "LIVE",
        "--reason",
        "go_live",
    ])
    .await;

    let engine = BotRuntimeEngine::build(
        AppConfig::load(options.clone()).expect("load AppConfig"),
        pool.clone(),
    )
    .await
    .expect("build engine")
    .start()
    .await
    .expect("start engine");
    let switched = async |on: bool| {
        for _ in 0..60 {
            if engine
                .permissions
                .allows_dispatch(SubmissionPurpose::Standard)
                == on
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("the switch did not reach the engine");
    };
    let copies = async |side: OrderSide, token: &str, tx: &str, expected: usize, context: &str| {
        engine
            .signal_tx
            .send(live_trade(token, tx, side))
            .await
            .expect("send");
        for _ in 0..50 {
            if venue.submitted().len() >= expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            venue.submitted().len(),
            expected,
            "{context}: {}",
            engine.telemetry.snapshot(20)
        );
    };

    // The balance is read by a worker; without it no buy may leave.
    for _ in 0..80 {
        let seen: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trade_account_cash_observations")
            .fetch_one(&pool)
            .await
            .expect("cash observations");
        if seen > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let first = "98765432109876540001";
    let held = async |token: &str, expected: &str| {
        let mut shares = String::new();
        for _ in 0..150 {
            shares = sqlx::query_scalar(
                "SELECT COALESCE(SUM(size_tokens::numeric), 0)::numeric(20, 2)::text
                 FROM positions WHERE token_id = $1",
            )
            .bind(token)
            .fetch_one(&pool)
            .await
            .expect("position");
            if shares == expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(shares, expected, "{}", engine.telemetry.snapshot(20));
    };
    use OrderSide::{Buy, Sell};

    copies(Buy, first, "a1", 1, "Live is on").await;
    let order = venue.submitted()[0]["order"].clone();
    assert_eq!(order["maker"], deposit.to_lower_hex(), "{order}");
    assert_eq!(order["side"], "BUY", "{order}");
    assert_eq!(order["makerAmount"], "5000000", "a $5 copy: {order}");
    let events = engine.telemetry.snapshot(50)["events"].clone();
    let stranger_events: Vec<&Value> = events
        .as_array()
        .expect("events")
        .iter()
        .filter(|event| event["payload"]["task_id"] == "task-stranger")
        .collect();
    assert_eq!(
        stranger_events
            .last()
            .unwrap_or_else(|| panic!("no outcome: {events}"))["payload"]["reason"],
        "account_owner_unavailable",
        "never through another wallet: {stranger_events:?}"
    );

    held(first, "10.00").await;
    copies(Sell, first, "b1", 2, "the leader's exit is copied").await;
    let order = venue.submitted()[1]["order"].clone();
    assert_eq!(order["side"], "SELL", "{order}");
    assert_eq!(order["makerAmount"], "10000000", "all ten shares: {order}");
    held(first, "0.00").await;
    let fees: Vec<String> =
        sqlx::query_scalar("SELECT fee::numeric(20, 6)::text FROM fills ORDER BY id")
            .fetch_all(&pool)
            .await
            .expect("fees");
    assert_eq!(
        fees,
        ["0.125000", "0.124950"],
        "10 shares at 5 % x p x (1 - p)"
    );

    cli(&["trading", "pause", "--reason", "holiday"]).await;
    switched(false).await;
    copies(Buy, "98765432109876540002", "a2", 2, "switched off").await;
    cli(&["trading", "resume", "--confirm", "LIVE", "--reason", "back"]).await;
    switched(true).await;
    copies(Buy, "98765432109876540003", "a3", 3, "switched on again").await;
    copies(Buy, V2_TOKEN, "a4", 4, "a market of Protocol V2").await;
    held(V2_TOKEN, "10.00").await;
    copies(Sell, V2_TOKEN, "b4", 5, "and its exit").await;
    engine.shutdown().await.expect("shutdown");
}

/// A running bot with one trader file, its database and the exchange it trades on.
struct Bot {
    pool: PgPool,
    venue: std::sync::Arc<FakeVenue>,
    engine: pmcopy_engine::runtime::BotRuntimeHandle,
    config: AppConfig,
    gamma: PolymarketGammaClient,
    wallet: String,
    _data: TempDir,
    _pg: EphemeralPostgres,
}

impl Bot {
    /// Start in `mode` with the shipped example trader, changed by `edit`.
    async fn start(mode: &str, edit: impl Fn(String) -> String) -> Self {
        let pg = EphemeralPostgres::start();
        let pool = pg.connect_pool().await;
        let key = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        let owner = LocalEoaSigner::from_hex_private_key(key)
            .expect("local eoa")
            .address();
        let (deposit, _) = derive_deposit_wallet_addresses(owner).expect("deposit wallet");
        let venue = std::sync::Arc::new(FakeVenue::for_owner(owner));
        let data = TempDir::new().expect("data dir");
        let config_dir = data.path().join("config");
        let example = std::fs::read_to_string("config/traders/trader.yml.example")
            .expect("shipped example")
            .replace(&format!("0x{}", "00".repeat(20)), LIVE_LEADER);
        config_with_trader(&config_dir, &edit(example));
        let mut env = BTreeMap::from(
            [
                ("DATABASE__DSN", pg.dsn()),
                ("APP__DATA_DIR", data.path().display().to_string()),
                ("APP__ENABLE_METRICS_SERVER", "false".into()),
                ("EXECUTION__TRADING_MODE", mode.into()),
                ("WALLET__PRIVATE_KEY", key.into()),
                ("WALLET__FUNDER_ADDRESS", deposit.to_lower_hex()),
            ]
            .map(|(name, value)| (format!("PMCOPY__{name}"), value)),
        );
        venue.point_config_at(&mut env).await;
        let options = LoadConfigOptions {
            deployment_root: Some(Path::new(".").to_path_buf()),
            config_dir: Some(config_dir),
            secrets_path: Some(data.path().join("none.env")),
            env_vars: Some(env),
            ..LoadConfigOptions::default()
        };
        for command in [
            &["pmcopy", "tasks", "sync"][..],
            &[
                "pmcopy",
                "trading",
                "resume",
                "--confirm",
                "LIVE",
                "--reason",
                "test",
            ],
        ] {
            assert_eq!(run_cli_from_iter(command, options.clone()).await, 0);
        }
        let config = AppConfig::load(options).expect("load AppConfig");
        let transport = build_polymarket_transport(&config).expect("transport");
        let engine = Self::run(&config, &pool).await;
        let bot = Self {
            pool,
            venue,
            engine,
            config,
            gamma: PolymarketGammaClient::new(transport),
            wallet: deposit.to_lower_hex(),
            _data: data,
            _pg: pg,
        };
        if mode == "live" {
            // The balance is read by a worker; without it no buy may leave.
            let read = "SELECT COUNT(*)::text FROM trade_account_cash_observations";
            bot.wait_for(read, "1", "cash is read").await;
        }
        bot
    }

    async fn run(config: &AppConfig, pool: &PgPool) -> pmcopy_engine::runtime::BotRuntimeHandle {
        BotRuntimeEngine::build(config.clone(), pool.clone())
            .await
            .expect("build engine")
            .start()
            .await
            .expect("start engine")
    }

    async fn leader(&self, side: OrderSide, token: &str, tx: &str) {
        self.send(live_trade(token, tx, side)).await;
    }

    async fn send(&self, trade: OnchainTradeSignal) {
        self.engine.signal_tx.send(trade).await.expect("send");
    }

    async fn value(&self, query: &'static str) -> String {
        sqlx::query_scalar(query)
            .fetch_one(&self.pool)
            .await
            .expect(query)
    }

    async fn wait_for(&self, query: &'static str, expected: &str, context: &str) {
        let mut value = String::new();
        // Three attempts of an exit take up to 14 seconds.
        for _ in 0..250 {
            value = self.value(query).await;
            if value == expected {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let events = self.engine.telemetry.snapshot(20);
        panic!("{context}: {value} instead of {expected}\n{events:#}");
    }

    /// Wait until the engine gave `reason` for not trading.
    async fn wait_for_reason(&self, reason: &str) {
        for _ in 0..80 {
            if self
                .engine
                .telemetry
                .snapshot(100)
                .to_string()
                .contains(reason)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!(
            "{reason} is missing\n{:#}",
            self.engine.telemetry.snapshot(20)
        );
    }

    /// Read the wallet now instead of within 20 seconds.
    async fn read_cash(&self, usdc: i64) {
        let account = sqlx::query_scalar("SELECT canonical_account_id FROM trade_accounts")
            .fetch_one(&self.pool)
            .await
            .expect("account");
        AccountExposureRepo::record_cash_observation(
            &self.pool,
            account,
            uuid::Uuid::from_u128(1),
            1,
            Decimal::from(usdc),
            "pUSD",
            "test",
            Utc::now(),
        )
        .await
        .expect("read cash");
    }

    async fn settle(&self, credited: bool) -> usize {
        settle_resolved_positions(
            &self.pool,
            &self.gamma,
            &self.engine.telemetry,
            &self.wallet,
            credited,
        )
        .await
        .expect("settle")
    }
}

const SHARES: &str = "SELECT COALESCE(SUM(size_tokens::numeric), 0)::numeric(20, 2)::text
                      FROM positions WHERE lifecycle <> 'settled'";
const OPEN_LOTS: &str =
    "SELECT COALESCE(SUM(remaining_shares), 0)::numeric(20, 2)::text FROM copy_task_risk_lots";
const FILLS: &str = "SELECT COUNT(*)::text FROM fills WHERE side <> 'SETTLEMENT'";
/// A price read over REST counts as current for 1.5 seconds.
const A_PRICE_EXPIRES: Duration = Duration::from_millis(1_700);
const MARKET: &str = "98765432109876540001";
const OTHER_MARKET: &str = "98765432109876540002";

/// The shipped stop-loss of 40 percent: a copy bought at 0.50 is sold once somebody pays no more
/// than 0.30, the leader's next buy in that market is refused, and the loss counts today.
#[tokio::test]
async fn a_stop_loss_sells_the_copy_and_keeps_the_bot_out_of_the_market() {
    for mode in ["live", "paper"] {
        let bot = Bot::start(mode, |trader| trader).await;
        bot.leader(OrderSide::Buy, MARKET, "a1").await;
        bot.wait_for(SHARES, "10.00", "copied").await;

        bot.venue.set_bid(MARKET, 31);
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        assert_eq!(
            bot.value(SHARES).await,
            "10.00",
            "{mode}: 38 % is not yet 40"
        );
        bot.venue.set_bid(MARKET, 30);
        bot.wait_for(SHARES, "0.00", "stopped out").await;
        bot.wait_for(OPEN_LOTS, "0.00", "lot closed").await;
        let loss = "SELECT (realized_net < -1.9)::text FROM trade_account_loss_days";
        assert_eq!(bot.value(loss).await, "true", "{mode}: 10 x 0.20 and fees");

        bot.venue.set_bid(MARKET, 49);
        tokio::time::sleep(Duration::from_millis(300)).await;
        bot.leader(OrderSide::Buy, MARKET, "a2").await;
        bot.wait_for_reason("market_reentry_locked").await;
        assert_eq!(bot.value(FILLS).await, "2", "{mode}: one buy, one exit");
        bot.engine.shutdown().await.expect("shutdown");
    }
}

/// A trader that only monitors sends no orders, not even to protect what it bought before.
#[tokio::test]
async fn a_monitoring_trader_does_not_sell_its_open_position() {
    let bot = Bot::start("live", |trader| trader).await;
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    bot.wait_for(SHARES, "10.00", "copied").await;
    let change_mode = async |mode: &str| {
        sqlx::query(
            "UPDATE copy_tasks
             SET configuration = jsonb_set(configuration, '{trade,run_mode}', to_jsonb($1::text))",
        )
        .bind(mode)
        .execute(&bot.pool)
        .await
        .expect("change the mode");
    };
    change_mode("monitor").await;
    bot.venue.set_bid(MARKET, 20);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(bot.value(SHARES).await, "10.00", "only monitored");
    change_mode("live").await;
    bot.wait_for(SHARES, "0.00", "protected again").await;
    bot.engine.shutdown().await.expect("shutdown");
}

/// The exchange refuses the first attempts to leave, as with a book that is empty for a moment.
#[tokio::test]
async fn a_failed_protective_exit_is_tried_again() {
    let bot = Bot::start("live", |trader| trader).await;
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    bot.wait_for(SHARES, "10.00", "copied").await;
    *bot.venue.refusals.lock().expect("refusals") = 2;
    bot.venue.set_bid(MARKET, 20);
    bot.wait_for(SHARES, "0.00", "third attempt").await;
    assert_eq!(*bot.venue.refusals.lock().expect("refusals"), 0);
    bot.engine.shutdown().await.expect("shutdown");
}

/// The price stream is gone and the exchange answers slowly. A price from there expires after
/// 1.5 seconds, and still every position is sold.
#[tokio::test]
async fn a_stop_loss_works_without_the_price_stream() {
    let bot = Bot::start("live", |trader| {
        trader.replace("max_daily: 50", "max_daily: 100")
    })
    .await;
    // No fee outage after the first order.
    *bot.venue.fee_outage.lock().expect("outage") = Some(std::time::Instant::now());
    let markets: Vec<String> = (1..=10)
        .map(|n| format!("987654321098765400{n:02}"))
        .collect();
    for (index, market) in markets.iter().enumerate() {
        bot.leader(OrderSide::Buy, market, &format!("a{index}"))
            .await;
    }
    bot.wait_for(SHARES, "100.00", "copied").await;
    *bot.venue.slow_books.lock().expect("slow books") = Some(Duration::from_millis(1_600));
    for market in &markets {
        bot.venue.set_bid(market, 20);
    }
    bot.wait_for(SHARES, "0.00", "all stopped out").await;
    bot.engine.shutdown().await.expect("shutdown");
}

/// A market ends without a result for a while, then the copy lost everything. Neither may stop
/// the bot, and the loss has to be counted. A winner is worth its payout until it is redeemed.
#[tokio::test]
async fn an_ended_market_neither_blocks_the_bot_nor_hides_its_loss() {
    for (mode, payout) in [("live", 0), ("live", 1), ("paper", 1)] {
        let bot = Bot::start(mode, |trader| trader).await;
        bot.leader(OrderSide::Buy, MARKET, "a1").await;
        bot.wait_for(SHARES, "10.00", "copied").await;

        bot.venue.end_market(MARKET);
        bot.leader(OrderSide::Buy, OTHER_MARKET, "a2").await;
        bot.wait_for(SHARES, "20.00", "no price for the first one")
            .await;

        bot.venue.resolve(MARKET, payout);
        assert_eq!(bot.settle(mode == "paper").await, 1);
        assert_eq!(bot.settle(mode == "paper").await, 0, "only once");
        assert_eq!(
            bot.value(SHARES).await,
            "10.00",
            "the other one is still open"
        );
        assert_eq!(bot.value(OPEN_LOTS).await, "10.00");
        // Five dollars less or more, and 0.25 of fees for both buys.
        let day = bot
            .value("SELECT realized_net::numeric(20, 2)::text FROM trade_account_loss_days")
            .await;
        assert_eq!(day, if payout == 0 { "-5.25" } else { "4.75" }, "{mode}");
        if mode == "paper" {
            let bankroll = Decimal::from(1_000);
            let cash = PositionLedger::paper_cash(&bot.pool, &bot.wallet, bankroll).await;
            // Two copies of 5 dollars, 10 paid out, 0.25 of fees.
            assert_eq!(cash.expect("cash"), Decimal::new(99_975, 2));
        }
        bot.engine.shutdown().await.expect("shutdown");
    }
}

/// The exchange lists a filled order only after a moment. Booking it as cancelled meanwhile would
/// leave shares in the wallet that no stop-loss watches.
#[tokio::test]
async fn an_order_that_is_not_listed_yet_is_not_taken_for_cancelled() {
    let bot = Bot::start("live", |trader| trader).await;
    *bot.venue.unlisted.lock().expect("unlisted") = true;
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    let open = "SELECT COUNT(*)::text FROM orders WHERE status = 'submitted_unconfirmed'";
    bot.wait_for(open, "1", "sent").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(bot.value(open).await, "1", "still open");
    *bot.venue.unlisted.lock().expect("unlisted") = false;
    bot.wait_for(OPEN_LOTS, "10.00", "watched by the stop-loss")
        .await;
    bot.engine.shutdown().await.expect("shutdown");
}

/// A matched trade can fail on the chain. Then nothing was bought, and the market stays usable.
#[tokio::test]
async fn a_trade_that_fails_on_the_chain_blocks_nothing() {
    let bot = Bot::start("live", |trader| trader).await;
    *bot.venue.failing.lock().expect("failing") = true;
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    let ended = "SELECT COUNT(*)::text FROM orders WHERE status = 'cancelled'";
    bot.wait_for(ended, "1", "final").await;
    let reserved = "SELECT COUNT(*)::text FROM order_reservations WHERE status = 'active'";
    bot.wait_for(reserved, "0", "money released").await;
    *bot.venue.failing.lock().expect("failing") = false;
    bot.leader(OrderSide::Buy, MARKET, "a2").await;
    let lots = "SELECT COUNT(*)::text FROM copy_task_risk_lots";
    bot.wait_for(lots, "1", "the next copy works").await;
    bot.engine.shutdown().await.expect("shutdown");
}

/// The bot dies while an order is on its way and starts again within the minute. The old lease is
/// still there and nobody knows whether the order arrived. It has to find out and go on trading.
#[tokio::test]
async fn a_bot_that_crashed_during_an_order_starts_again() {
    let mut bot = Bot::start("live", |trader| trader).await;
    *bot.venue.outage.lock().expect("outage") = true;
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    let unknown =
        "SELECT COUNT(*)::text FROM trade_owner_dispatches WHERE resolution = 'unresolved'";
    bot.wait_for(unknown, "1", "nobody knows").await;
    bot.engine.shutdown().await.expect("shutdown");
    *bot.venue.outage.lock().expect("outage") = false;
    // Two minutes later, with the lease of a process that never gave it back.
    for change in [
        "UPDATE order_reservations SET created_at = created_at - 200",
        "UPDATE trade_account_owners SET phase = 'active', owner_id = gen_random_uuid(),
                expires_at = clock_timestamp() + interval '3 seconds'",
    ] {
        sqlx::query(change).execute(&bot.pool).await.expect(change);
    }

    bot.engine = Bot::run(&bot.config, &bot.pool).await;
    assert_eq!(bot.value(unknown).await, "0", "the order never arrived");
    bot.leader(OrderSide::Buy, MARKET, "a2").await;
    bot.wait_for(SHARES, "10.00", "trading again").await;
    assert_eq!(bot.venue.submitted().len(), 1);
    bot.engine.shutdown().await.expect("shutdown");
}

/// `max_per_market: 10` of the shipped file allows two copies of 5 dollars.
#[tokio::test]
async fn the_spending_limits_of_a_trader_hold() {
    let bot = Bot::start("live", |trader| {
        trader.replace("max_daily: 50", "max_daily: 18")
    })
    .await;
    for (tx, shares) in [("a1", "10.00"), ("a2", "20.00")] {
        bot.leader(OrderSide::Buy, MARKET, tx).await;
        bot.wait_for(SHARES, shares, "within the limit").await;
    }
    bot.leader(OrderSide::Buy, MARKET, "a3").await;
    bot.wait_for_reason("exceeds_task_max_per_market_spend")
        .await;
    bot.leader(OrderSide::Buy, OTHER_MARKET, "a4").await;
    bot.wait_for(SHARES, "30.00", "another market").await;
    bot.leader(OrderSide::Buy, OTHER_MARKET, "a5").await;
    bot.wait_for_reason("exceeds_task_max_daily_spend").await;
    assert_eq!(bot.value(FILLS).await, "3");
    bot.engine.shutdown().await.expect("shutdown");
}

/// A leader buys twice and leaves in two halves within one second. Nothing of it may get lost
/// because an earlier order has no result yet.
#[tokio::test]
async fn trades_in_quick_succession_are_all_copied() {
    let bot = Bot::start("live", |trader| trader).await;
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    bot.leader(OrderSide::Buy, MARKET, "a2").await;
    bot.wait_for(SHARES, "20.00", "both buys").await;
    let mut half = live_trade(MARKET, "b1", OrderSide::Sell);
    half.leader_sell_fraction = Some(Decimal::new(5, 1));
    bot.send(half).await;
    bot.leader(OrderSide::Sell, MARKET, "b2").await;
    bot.wait_for(SHARES, "0.00", "both sells").await;
    assert_eq!(bot.value(FILLS).await, "4");
    bot.engine.shutdown().await.expect("shutdown");
}

/// The leader leaves while nobody bids. The copy follows as soon as somebody does.
#[tokio::test]
async fn an_exit_without_a_buyer_is_made_up_for() {
    let bot = Bot::start("live", |trader| trader).await;
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    bot.wait_for(SHARES, "10.00", "copied").await;
    bot.venue.end_market(MARKET);
    tokio::time::sleep(A_PRICE_EXPIRES).await;
    bot.leader(OrderSide::Sell, MARKET, "b1").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(bot.value(FILLS).await, "1", "no buyer yet");
    bot.venue.set_bid(MARKET, 45);
    bot.wait_for(SHARES, "0.00", "sold to the first one").await;
    bot.engine.shutdown().await.expect("shutdown");
}

/// Somebody buys and nobody sells: enough to leave, at the price of now and not of the leader.
#[tokio::test]
async fn an_exit_needs_a_buyer_and_no_seller() {
    let bot = Bot::start("live", |trader| trader).await;
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    bot.wait_for(SHARES, "10.00", "copied").await;
    bot.venue
        .without_asks
        .lock()
        .expect("asks")
        .insert(MARKET.to_owned());
    // Below what the leader got, less 8 percent.
    bot.venue.set_bid(MARKET, 42);
    tokio::time::sleep(A_PRICE_EXPIRES).await;
    bot.leader(OrderSide::Sell, MARKET, "b1").await;
    bot.wait_for(SHARES, "0.00", "sold").await;
    bot.engine.shutdown().await.expect("shutdown");
}

/// A copy waits for a price and its trader is stopped meanwhile. It must not leave any more.
#[tokio::test]
async fn a_stopped_trader_is_not_copied_from_the_waiting_list() {
    let bot = Bot::start("live", |trader| trader).await;
    bot.venue.end_market(MARKET);
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    bot.wait_for_reason("execution_envelope_ready").await;
    sqlx::query("UPDATE copy_tasks SET status = 'paused'")
        .execute(&bot.pool)
        .await
        .expect("stop the trader");
    bot.venue.set_bid(MARKET, 49);
    bot.wait_for_reason("task_not_active").await;
    let orders = "SELECT COUNT(*)::text FROM orders";
    assert_eq!(bot.value(orders).await, "0");
    bot.engine.shutdown().await.expect("shutdown");
}

/// Two traders of the user follow one leader. The first is done at once, the second waits for a
/// price: until it is done too, a restart has to bring the trade back.
#[tokio::test]
async fn a_trade_is_acknowledged_after_its_last_copy() {
    let bot = Bot::start("live", |trader| trader).await;
    let task = CopyTaskRepo::get_task(&bot.pool, "whale")
        .await
        .expect("read")
        .expect("task");
    let mut done_at_once = task.clone();
    done_at_once.task_id = "a-first".to_owned();
    done_at_once.reaction.follow_buys = false;
    CopyTaskRepo::create_task(&bot.pool, &done_at_once)
        .await
        .expect("second task");

    let store = bot._data.path().join("native_detection.sqlite3");
    let mut store = SqliteDetectionState::open(&store, 1_000).expect("signal store");
    let mut trade = live_trade(MARKET, "a1", OrderSide::Buy);
    let (tx_hash, block_hash) = (trade.tx_hash.clone(), trade.block_hash.clone());
    let seen = MinedActionObservation {
        action_id: &format!("{tx_hash}:1"),
        fingerprint: "a1",
        tx_hash: &tx_hash,
        block_number: 65_000_000,
        block_hash: &block_hash,
        removed: false,
        recovered: false,
    };
    store
        .journal_signal(seen, &mut trade, Utc::now().timestamp_millis())
        .expect("journal");
    let waiting = |store: &mut SqliteDetectionState| store.undelivered(0).expect("read").len();
    assert_eq!(waiting(&mut store), 1);

    bot.venue.end_market(MARKET);
    bot.send(trade).await;
    bot.wait_for_reason("execution_envelope_ready").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(waiting(&mut store), 1, "one copy is still to be made");

    bot.venue.set_bid(MARKET, 49);
    bot.wait_for(SHARES, "10.00", "copied").await;
    assert_eq!(waiting(&mut store), 0);
    bot.engine.shutdown().await.expect("shutdown");
}

const LAYERS: &str = "    stop_loss_percent: 40
    layered_stop_loss:
      - { trigger_percent: 20, exit_fraction: 0.5 }
";

/// Half of the copy is to be sold at 20 percent below. Too few buyers take only a part of it.
/// The rest follows, and no more than that.
#[tokio::test]
async fn a_layer_sells_its_share_in_several_steps() {
    let bot = Bot::start("paper", |trader| {
        trader
            .replace("fixed_amount: 5", "fixed_amount: 15")
            .replace("buy_max_amount: 12.5", "buy_max_amount: 15")
            .replace("max_per_market: 10", "max_per_market: 0")
            .replace("    stop_loss_percent: 40\n", LAYERS)
    })
    .await;
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    bot.wait_for(SHARES, "30.00", "copied").await;

    *bot.venue.bid_size.lock().expect("bid size") = 8;
    bot.venue.set_bid(MARKET, 39);
    let claim = "SELECT COALESCE(layer_claims->>'sl:0', '-') FROM copy_task_risk_lots";
    bot.wait_for(claim, "7", "8 of 15 are sold").await;
    *bot.venue.bid_size.lock().expect("bid size") = 500;
    // The price recovers. The layer was reached, so it is still sold to the end.
    bot.venue.set_bid(MARKET, 45);
    bot.wait_for(SHARES, "15.00", "the layer is complete").await;
    bot.wait_for(claim, "-", "nothing is owed").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(bot.value(SHARES).await, "15.00", "half stays");
    bot.engine.shutdown().await.expect("shutdown");
}

/// Three of ten shares are less than the exchange accepts. The layer sells five, and the full
/// stop-loss behind it still works.
#[tokio::test]
async fn a_layer_below_the_smallest_order_does_not_block_the_stop_loss() {
    let layers = LAYERS.replace("0.5", "0.3");
    let bot = Bot::start("live", |trader| {
        trader.replace("    stop_loss_percent: 40\n", &layers)
    })
    .await;
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    bot.wait_for(SHARES, "10.00", "copied").await;
    bot.venue.set_bid(MARKET, 39);
    bot.wait_for(SHARES, "5.00", "rounded up").await;
    bot.venue.set_bid(MARKET, 29);
    bot.wait_for(SHARES, "0.00", "stopped out").await;
    bot.engine.shutdown().await.expect("shutdown");
}

/// Open positions lose more than 10 percent of the account and nothing is sold. That stops new
/// buys for the day, until the user says that the money was taken out.
#[tokio::test]
async fn losses_of_open_positions_count_for_the_daily_limit() {
    let bot = Bot::start("live", |trader| {
        trader
            .replace("fixed_amount: 5", "fixed_amount: 8")
            .replace("max_per_market: 10", "max_per_market: 0")
            .replace("    stop_loss_percent: 40\n", "")
    })
    .await;
    *bot.venue.fee_outage.lock().expect("outage") = Some(std::time::Instant::now());
    let markets: Vec<String> = (1..=4).map(|n| format!("9876543210987654000{n}")).collect();
    for (index, market) in markets.iter().enumerate() {
        bot.leader(OrderSide::Buy, market, &format!("a{index}"))
            .await;
    }
    bot.wait_for(SHARES, "64.00", "copied").await;
    // 64 shares lose 0.40 each: 26 of 200 dollars.
    for market in &markets {
        bot.venue.set_bid(market, 10);
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    bot.leader(OrderSide::Buy, "98765432109876540009", "b1")
        .await;
    bot.wait_for_reason("account_cap:max_daily_drawdown_reached")
        .await;
    assert_eq!(bot.value(FILLS).await, "4");

    DayStartEquity::forget_today(&bot.pool, &bot.wallet, Utc::now())
        .await
        .expect("start the day again");
    bot.leader(OrderSide::Buy, "98765432109876540009", "b2")
        .await;
    bot.wait_for(FILLS, "5", "copied again").await;
    bot.engine.shutdown().await.expect("shutdown");
}

/// A sell is open that may have brought up to 25 dollars. The wallet holds as much as before, so
/// that much could have been withdrawn, which is more than the daily limit of 20. A copy waits
/// until this is known, and is neither made nor lost.
#[tokio::test]
async fn a_buy_waits_while_open_orders_could_hide_a_withdrawal() {
    for ends_with in ["the sell", "a profit"] {
        let bot = Bot::start("live", |trader| trader).await;
        bot.leader(OrderSide::Buy, MARKET, "a1").await;
        bot.wait_for(SHARES, "10.00", "copied").await;
        sqlx::query(
            "INSERT INTO order_reservations (id, user_id, order_intent_key, condition_id, token_id,
             side, reason, reserved_size, status, created_at, updated_at, expires_at)
         VALUES ('sell', $1, 'sell', '0xc', '98765432109876540008', 'SELL', 'test', '25', 'active', 0, 0, 9999999999)",
        )
        .bind(&bot.wallet)
        .execute(&bot.pool)
        .await
        .expect("open sell");
        bot.read_cash(200).await;
        bot.leader(OrderSide::Buy, OTHER_MARKET, "a2").await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let orders = "SELECT COUNT(*)::text FROM orders";
        assert_eq!(bot.value(orders).await, "1", "waits");
        let change = match ends_with {
            "the sell" => "UPDATE order_reservations SET status = 'released' WHERE id = 'sell'",
            // After a gain today, 25 dollars less are no loss at all.
            _ => "UPDATE account_day_start_equity SET equity = 150",
        };
        sqlx::query(change).execute(&bot.pool).await.expect(change);
        bot.read_cash(200).await;
        bot.wait_for(SHARES, "20.00", ends_with).await;
        bot.engine.shutdown().await.expect("shutdown");
    }
}

/// The weight of the leader in a market is a target: 16 percent of the 50 dollars that may be
/// copied. The next buy of the leader changes nothing, because the target is reached.
#[tokio::test]
async fn a_weighted_copy_buys_only_what_is_missing() {
    let bot = Bot::start("live", |trader| {
        trader
            .replace("mode: fixed", "mode: portfolio_weighted")
            .replace("weighted_multiplier: 1", "weighted_multiplier: 0.16")
            .replace("max_per_market: 10", "max_per_market: 0")
            .replace("    stop_loss_percent: 40\n", "")
    })
    .await;
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    bot.wait_for(SHARES, "16.00", "eight dollars").await;
    bot.leader(OrderSide::Buy, MARKET, "a2").await;
    let decisions = "SELECT COUNT(*)::text FROM copy_task_decisions";
    bot.wait_for(decisions, "2", "decided").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let orders = "SELECT COUNT(*)::text FROM orders";
    assert_eq!(bot.value(orders).await, "1");

    // The shares are worth half as much now, so four dollars are missing.
    bot.venue.set_bid(MARKET, 25);
    tokio::time::sleep(Duration::from_millis(500)).await;
    bot.leader(OrderSide::Buy, MARKET, "a3").await;
    bot.wait_for(orders, "2", "bought again").await;
    let amount = "SELECT (SUM(size_tokens::numeric * price::numeric) FILTER (WHERE price = '0.26')
                          BETWEEN 3 AND 4)::text FROM fills";
    bot.wait_for(amount, "true", "about half").await;
    bot.engine.shutdown().await.expect("shutdown");
}

/// The bot stops after the last fill of an order is booked and before its money is released. The
/// next start releases it, or the market would stay blocked for good.
#[tokio::test]
async fn a_finished_order_gives_its_money_back_after_a_restart() {
    let mut bot = Bot::start("live", |trader| trader).await;
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    bot.wait_for(SHARES, "10.00", "copied").await;
    let open = "SELECT COUNT(*)::text FROM order_reservations WHERE status = 'active'";
    bot.wait_for(open, "0", "released").await;
    bot.engine.shutdown().await.expect("shutdown");
    for change in [
        "UPDATE order_reservations SET status = 'active'",
        "ALTER TABLE orders DISABLE TRIGGER USER",
        "UPDATE orders SET updated_at = now() - interval '1 minute'",
        "ALTER TABLE orders ENABLE TRIGGER USER",
    ] {
        sqlx::query(change).execute(&bot.pool).await.expect(change);
    }
    bot.engine = Bot::run(&bot.config, &bot.pool).await;
    bot.wait_for(open, "0", "released after the restart").await;
    bot.leader(OrderSide::Sell, MARKET, "b1").await;
    bot.wait_for(SHARES, "0.00", "the market is free").await;
    bot.engine.shutdown().await.expect("shutdown");
}

/// Two traders of the user follow the same leader, as after renaming a trader file. Both copy.
#[tokio::test]
async fn every_trader_makes_its_own_copy_of_a_trade() {
    let bot = Bot::start("live", |trader| trader).await;
    let mut second = CopyTaskRepo::get_task(&bot.pool, "whale")
        .await
        .expect("read")
        .expect("task");
    second.task_id = "whale-renamed".to_owned();
    CopyTaskRepo::create_task(&bot.pool, &second)
        .await
        .expect("second trader");
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    bot.wait_for(SHARES, "20.00", "copied twice").await;
    let owners = "SELECT string_agg(task_id, ',' ORDER BY task_id) FROM copy_task_risk_lots";
    assert_eq!(bot.value(owners).await, "whale,whale-renamed");
    bot.engine.shutdown().await.expect("shutdown");
}

/// The bot stops after a simulated order and before it is booked. The simulation only lives in
/// the bot, so the next start has to bring it back.
#[tokio::test]
async fn a_simulated_order_survives_a_restart() {
    let mut bot = Bot::start("paper", |trader| trader).await;
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    bot.wait_for(SHARES, "10.00", "copied").await;
    bot.wait_for(
        "SELECT COUNT(*)::text FROM order_reservations WHERE status = 'active'",
        "0",
        "booked",
    )
    .await;
    bot.engine.shutdown().await.expect("shutdown");
    // Back to the moment before the booking, more than two minutes ago.
    for change in [
        "DELETE FROM copy_task_risk_lots",
        "DELETE FROM positions",
        "DELETE FROM fills",
        "UPDATE orders SET status = 'submitted_unconfirmed', matched_total = '0',
                created_at = created_at - interval '5 minutes'",
        "UPDATE order_reservations SET status = 'active'",
    ] {
        sqlx::query(change).execute(&bot.pool).await.expect(change);
    }
    bot.engine = Bot::run(&bot.config, &bot.pool).await;
    bot.wait_for(OPEN_LOTS, "10.00", "booked after the restart")
        .await;
    assert_eq!(bot.value(SHARES).await, "10.00");
    bot.engine.shutdown().await.expect("shutdown");
}

/// The market resolves while a second buy in it waits for its result. The payout is counted once,
/// so it has to wait for both.
#[tokio::test]
async fn a_market_is_settled_after_its_last_fill() {
    for mode in ["live", "paper"] {
        let bot = Bot::start(mode, |trader| trader).await;
        bot.leader(OrderSide::Buy, MARKET, "a1").await;
        bot.wait_for(SHARES, "10.00", "copied").await;
        open_order_in(&bot, MARKET).await;
        bot.venue.resolve(MARKET, 1);
        assert_eq!(bot.settle(mode == "paper").await, 0, "{mode}: one is open");
        sqlx::query("UPDATE orders SET status = 'cancelled' WHERE idempotency_key = 'open'")
            .execute(&bot.pool)
            .await
            .expect("final");
        assert_eq!(bot.settle(mode == "paper").await, 1, "{mode}");
        bot.engine.shutdown().await.expect("shutdown");
    }
}

async fn open_order_in(bot: &Bot, token: &str) {
    sqlx::query(
        "INSERT INTO orders (idempotency_key, user_id, status, matched_total, request_json)
         VALUES ('open', $1, 'partially_filled', '0', jsonb_build_object('token_id', $2::text))",
    )
    .bind(&bot.wallet)
    .bind(token)
    .execute(&bot.pool)
    .await
    .expect("open order");
}

/// The answer to an order gets lost. If the order arrived, it is found and booked. If it did not,
/// an old purchase by hand in the same outcome must not be taken for it.
#[tokio::test]
async fn a_lost_order_is_not_mixed_up_with_a_trade_by_hand() {
    for arrived in [true, false] {
        let bot = Bot::start("live", |trader| trader).await;
        bot.venue.by_hand.lock().expect("by hand").push(json!({
            "id": "by-hand",
            "taker_order_id": format!("0x{}", "ee".repeat(32)),
            "market": FakeVenue::condition_of(MARKET),
            "asset_id": MARKET,
            "side": "BUY",
            "trader_side": "TAKER",
            "size": "7",
            "price": "0.45",
            "fee_rate_bps": "",
            "status": "CONFIRMED",
            "match_time": (Utc::now().timestamp() - 86_400).to_string(),
            "transaction_hash": format!("0x{}", "ee".repeat(32)),
        }));
        let failure = if arrived {
            &bot.venue.lost_answers
        } else {
            &bot.venue.outage
        };
        *failure.lock().expect("failure") = true;
        bot.leader(OrderSide::Buy, MARKET, "a1").await;
        let unknown =
            "SELECT COUNT(*)::text FROM orders WHERE order_id IS NULL AND status LIKE 'submitted%'";
        bot.wait_for(unknown, "1", "nobody knows").await;
        *failure.lock().expect("failure") = false;
        // Two minutes later.
        sqlx::query("UPDATE order_reservations SET created_at = created_at - 200")
            .execute(&bot.pool)
            .await
            .expect("time passes");
        bot.wait_for(unknown, "0", "found out").await;
        if arrived {
            bot.wait_for(SHARES, "10.00", "booked").await;
        } else {
            let ended = "SELECT status || ':' || COALESCE(order_id, '') FROM orders";
            assert_eq!(bot.value(ended).await, "confirmed_absent:");
        }
        bot.engine.shutdown().await.expect("shutdown");
    }
}

/// Copies that wait for a seller ask for a price less and less often, and hold up a trade in
/// another market for one of these questions at most.
#[tokio::test]
async fn copies_without_a_seller_do_not_delay_the_others() {
    let bot = Bot::start("live", |trader| trader).await;
    for number in 1..=6 {
        let market = format!("9876543210987654100{number}");
        bot.venue.end_market(&market);
        bot.leader(OrderSide::Buy, &market, &format!("a{number}"))
            .await;
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    let events = bot.engine.telemetry.snapshot(500).to_string();
    let tries = events.matches("execution_envelope_ready").count();
    assert!((6..=24).contains(&tries), "{tries} tries for six copies");

    *bot.venue.slow_books.lock().expect("slow books") = Some(Duration::from_millis(300));
    let sent = Instant::now();
    bot.leader(OrderSide::Buy, OTHER_MARKET, "b1").await;
    let orders = "SELECT COUNT(*)::text FROM orders";
    bot.wait_for(orders, "1", "the other market").await;
    let waited = sent.elapsed();
    assert!(waited < Duration::from_secs(3), "copied after {waited:?}");
    bot.engine.shutdown().await.expect("shutdown");
}

/// The chain does not name the market of a trade. While the catalogue is away, the copy waits
/// for it instead of getting lost or being booked under a made-up market.
#[tokio::test]
async fn a_trade_waits_until_its_market_is_known() {
    for mode in ["paper", "live"] {
        let bot = Bot::start(mode, |trader| trader).await;
        let unnamed = |token, tx| OnchainTradeSignal {
            condition_id: String::new(),
            ..live_trade(token, tx, OrderSide::Buy)
        };
        *bot.venue.catalogue_outage.lock().expect("outage") = true;
        bot.send(unnamed(MARKET, "a1")).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        let orders = bot.value("SELECT COUNT(*)::text FROM orders").await;
        assert_eq!(orders, "0", "{mode}: market unknown");
        *bot.venue.catalogue_outage.lock().expect("outage") = false;
        bot.wait_for(FILLS, "1", mode).await;
        bot.send(unnamed(OTHER_MARKET, "a2")).await;
        bot.wait_for(FILLS, "2", mode).await;
        bot.engine.shutdown().await.expect("shutdown");
    }
}

/// Shares the user bought by hand are not the bot's to sell, and neither an old trade nor one
/// whose price ran away is copied.
#[tokio::test]
async fn only_own_copies_are_sold_and_only_fresh_fair_trades_are_copied() {
    let bot = Bot::start("live", |trader| trader).await;
    let mut old = live_trade(OTHER_MARKET, "a0", OrderSide::Buy);
    old.event_ts = old.event_ts.map(|at| at - 3_600);
    bot.send(old).await;
    bot.wait_for_reason("leader_trade_too_old").await;
    bot.venue.set_bid(MARKET, 60);
    tokio::time::sleep(A_PRICE_EXPIRES).await;
    bot.leader(OrderSide::Buy, MARKET, "a1").await;
    bot.wait_for_reason("price_above_task_limit").await;
    assert_eq!(bot.value(FILLS).await, "0");

    bot.venue.set_bid(MARKET, 49);
    tokio::time::sleep(A_PRICE_EXPIRES).await;
    bot.leader(OrderSide::Buy, MARKET, "a2").await;
    bot.wait_for(SHARES, "10.00", "copied").await;
    sqlx::query("UPDATE positions SET size_tokens = '110'")
        .execute(&bot.pool)
        .await
        .expect("a purchase by hand");
    bot.leader(OrderSide::Sell, MARKET, "b1").await;
    bot.wait_for(SHARES, "100.00", "the copy is sold, the rest stays")
        .await;
    bot.engine.shutdown().await.expect("shutdown");
}

/// Orders written before the fixed-length key carry the full identity as their key. A replay of
/// their signal after the upgrade must find them.
#[tokio::test]
async fn an_order_stored_under_its_full_identity_is_not_sent_again() {
    let pg = EphemeralPostgres::start();
    let pool = pg.connect_pool().await;
    PostgresMigrationRunner::apply_all(&pool, Path::new("migrations"))
        .await
        .expect("apply migrations");
    let identity = "account|leader|condition|token|BUY|COPY_BUY|event";
    let claim = async |key: &str, attempt: &str| {
        OrdersAndFillsRepo::try_acquire_submission_lock(
            &pool,
            key,
            "account",
            None,
            "",
            attempt,
            json!({"intent_key": identity}),
        )
        .await
        .expect("claim")
    };
    assert!(claim(identity, "before the upgrade").await);
    assert!(!claim("fixed-length key", "after the upgrade").await);

    // The key that did not name the trader yet. The other trader of the user may still copy.
    let order = |task: &str, event: &str| OrderIntentKey {
        user_id: "account".into(),
        leader_wallet: "leader".into(),
        condition_id: "condition".into(),
        token_id: "token".into(),
        side: OrderSide::Buy,
        reason: IntentReason::CopyBuy,
        source_event_id: event.into(),
        task_id: task.into(),
    };
    let claim = async |key: &str, task: &str, event: &str| {
        OrdersAndFillsRepo::try_acquire_submission_lock(
            &pool,
            key,
            "account",
            None,
            "",
            "attempt",
            json!({"intent_key": order(task, event).stable_key(), "task_id": task}),
        )
        .await
        .expect("claim")
    };
    for (event, kind) in [("hashed", 0), ("written out", 1)] {
        let stored = OrderIntentKey::keys_without_task(&order("a", event).stable_key(), "a");
        assert!(claim(&stored[kind], "a", event).await, "before the upgrade");
        let now = |task| order(task, event).submission_key();
        assert!(!claim(&now("a"), "a", event).await, "{event}: sent already");
        assert!(
            claim(&now("b"), "b", event).await,
            "{event}: another trader"
        );
        assert!(!claim(&now("b"), "b", event).await, "{event}: once each");
    }
}
