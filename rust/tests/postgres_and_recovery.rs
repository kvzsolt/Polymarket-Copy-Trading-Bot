//! Schema migration, account locks, dispatch fencing and crash recovery on a real PostgreSQL.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use chrono::{Duration, TimeZone, Utc};
use pmcopy_engine::domain::orders::IntentState;
use pmcopy_engine::error::BotError;
use pmcopy_engine::execution::{
    AmbiguousRecoveryStep, AmbiguousScanObservation, AmbiguousSubmissionRecoveryService,
    FakBuyContinuationDecision, FakBuyRecoveryTerms, FakSellRecoveryTerms, FourProbeOrderEvidence,
    IntentRegistry, ReconciliationService,
};
use pmcopy_engine::policy::domain::CopyTask;
use pmcopy_engine::storage::postgres::locks_and_repos::{
    AccountOwnershipRepo, CopyTaskRepo, OrdersAndFillsRepo, PostgresAccountFinancialLock,
    ReservationsRepo, TradingControlRepo,
};
use pmcopy_engine::storage::postgres::{
    AccountExposureRepo, PgPoolConfig, PostgresMigrationRunner, SettledCash, claim_trading_mode,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::postgres::{PgConnectOptions, PgPool};
use tempfile::TempDir;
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

    async fn connect_pool(&self) -> PgPool {
        let opts = PgConnectOptions::new()
            .socket(&self.sock_dir)
            .port(5432)
            .username("postgres")
            .database("postgres");
        let mut cfg = PgPoolConfig::from_connect_options(opts);
        cfg.max_connections = 16;
        assert!(format!("{cfg:?}").contains("***REDACTED***"));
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

#[test]
fn golden_financial_lock_keys() {
    let raw = std::fs::read_to_string("tests/fixtures/golden_vectors.json")
        .expect("read golden_vectors.json");
    let root: Value = serde_json::from_str(&raw).expect("parse golden_vectors.json");
    let lock_vecs = root["financial_locks"].as_array().unwrap();
    assert_eq!(lock_vecs.len(), 4);

    for item in lock_vecs {
        let scope = item["scope"].as_str().unwrap();
        let expected_i64 = item["key_i64"].as_i64().unwrap();
        assert_eq!(
            PostgresAccountFinancialLock::key(scope).unwrap(),
            expected_i64,
            "lock key mismatch for scope {scope}"
        );
    }
}

#[tokio::test]
async fn postgres_schema_contention_dispatch_fence_ambiguous_scans_and_reconciliation() {
    let pg = EphemeralPostgres::start();
    let pool = pg.connect_pool().await;

    // 1. Run the migrations twice: the second run changes nothing.
    let report1 = PostgresMigrationRunner::apply_all(&pool, Path::new("migrations"))
        .await
        .expect("apply_all #1");
    assert_eq!(report1.applied, 2);
    assert_eq!(report1.skipped, 0);

    let table_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM pg_tables WHERE schemaname = 'public'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(table_count, 30, "29 tables and the migration ledger");

    let report2 = PostgresMigrationRunner::apply_all(&pool, Path::new("migrations"))
        .await
        .expect("apply_all #2 idempotent");
    assert_eq!(report2.applied, 0);
    assert_eq!(report2.skipped, 2);

    // The database belongs to the mode that used it first.
    claim_trading_mode(&pool, "paper").await.unwrap();
    claim_trading_mode(&pool, "paper").await.unwrap();
    let refused = claim_trading_mode(&pool, "live").await.unwrap_err();
    assert!(
        refused.to_string().contains("holds paper trades"),
        "{refused}"
    );

    // 2. Platform & account control + CopyTask persistence (exercises PG triggers!)
    let (enabled0, gen0, _) = TradingControlRepo::get_platform_state(&pool).await.unwrap();
    assert!(!enabled0);
    assert_eq!(gen0, 1);
    let gen1 = TradingControlRepo::set_platform_state(&pool, true, "operator.enable", "test")
        .await
        .unwrap();
    assert_eq!(gen1, 2);

    let user_scope = "0xdf8b9e8f9ab23f261f6e1b171b7454ae6e46ba76";
    let acct_gen = TradingControlRepo::upsert_account_control(
        &pool,
        user_scope,
        true,
        true,
        "account.start",
        "test",
    )
    .await
    .unwrap();
    assert_eq!(acct_gen, 1);

    let sample_task = CopyTask::new_default(
        "task-pg-1",
        "PG Verified Task",
        "0x7777777777777777777777777777777777777777",
        user_scope,
    );
    CopyTaskRepo::create_task(&pool, &sample_task)
        .await
        .unwrap();
    let loaded_task = CopyTaskRepo::get_task(&pool, "task-pg-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded_task.name, "PG Verified Task");

    // 3. Concurrent BUY reservation contention: 8 tasks try to reserve $40 each against $100 balance!
    let mut handles = Vec::new();
    for idx in 0..8 {
        let p = pool.clone();
        handles.push(tokio::spawn(async move {
            ReservationsRepo::create_buy_reservation_checked(
                &p,
                &format!("res-race-{idx}"),
                "race-follower-scope",
                &format!("intent-race-{idx}"),
                "cond-race",
                "tok-race",
                "LEADER_SIGNAL",
                Decimal::from(40),
                Decimal::from(80),
                Decimal::from(100),
                1_765_000_000,
                120,
                json!({}),
            )
            .await
        }));
    }
    let mut successes = 0;
    for h in handles {
        if h.await.unwrap().is_ok() {
            successes += 1;
        }
    }
    assert_eq!(
        successes, 2,
        "strictly 2 x $40 = $80 <= $100 may succeed under concurrent contention"
    );

    // 4. Canonical account + Owner Lease Fencing + Durable Pre-POST `trade_owner_dispatches` Crash Simulation!
    let acct_id = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
    let owner1 = Uuid::parse_str("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa").unwrap();
    let owner2 = Uuid::parse_str("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb").unwrap();

    let acct_rev = AccountOwnershipRepo::ensure_ready_account(
        &pool,
        acct_id,
        "polymarket",
        137,
        user_scope,
        user_scope,
    )
    .await
    .unwrap();
    assert_eq!(acct_rev, 1);

    let lease1_rec = AccountOwnershipRepo::acquire_lease(&pool, acct_id, acct_rev, owner1, 1)
        .await
        .unwrap();
    assert_eq!(lease1_rec.epoch, 1);
    let lease1 = AccountOwnershipRepo::activate_lease_after_recovery(&pool, &lease1_rec)
        .await
        .unwrap();
    assert_eq!(lease1.phase, "active");

    let res_crash = ReservationsRepo::create_buy_reservation_checked(
        &pool,
        "res-crash-1",
        user_scope,
        "intent-crash-1",
        "cond-1",
        "tok-1",
        "LEADER_SIGNAL",
        Decimal::from(25),
        Decimal::from(50),
        Decimal::from(500),
        1_765_000_000,
        120,
        json!({}),
    )
    .await
    .unwrap();

    assert!(
        OrdersAndFillsRepo::try_acquire_submission_lock(
            &pool,
            "idem-crash-1",
            user_scope,
            Some("0x7777777777777777777777777777777777777777"),
            "promo-crash-1",
            "attempt-crash-1",
            json!({"side": "BUY"}),
        )
        .await
        .unwrap()
    );

    let admission_crash = Uuid::new_v4();
    AccountOwnershipRepo::admit_dispatch(
        &pool,
        user_scope,
        &lease1,
        admission_crash,
        "dispatch-crash-1",
        &res_crash.id,
        "idem-crash-1",
        "attempt-crash-1",
        &"ab".repeat(32),
    )
    .await
    .unwrap();

    // Simulate HTTP timeout/503 on `POST /order` (`order_id = None`, `status = 'submitted_unconfirmed'`).
    OrdersAndFillsRepo::save_attempt_outcome(
        &pool,
        user_scope,
        "idem-crash-1",
        "attempt-crash-1",
        None,
        "submitted_unconfirmed",
        json!({"ambiguous_post_failure": true}),
        Some("http_503_timeout"),
    )
    .await
    .unwrap();
    AccountOwnershipRepo::mark_dispatch_unknown(&pool, admission_crash)
        .await
        .unwrap();

    // Unproven reservation release MUST be refused!
    let release_err =
        ReservationsRepo::mark_released(&pool, user_scope, &res_crash.id, 1_765_000_050)
            .await
            .unwrap_err();
    assert!(matches!(release_err, BotError::ReconciliationRequired(_)));

    // Wait for 1s lease expiry so `owner2` acquires `epoch = 2`, and verify activation is BLOCKED!
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let lease2_rec = AccountOwnershipRepo::acquire_lease(&pool, acct_id, acct_rev, owner2, 60)
        .await
        .unwrap();
    assert_eq!(lease2_rec.epoch, 2);
    let act_err = AccountOwnershipRepo::activate_lease_after_recovery(&pool, &lease2_rec)
        .await
        .unwrap_err();
    assert!(matches!(act_err, BotError::ReconciliationRequired(_)));

    // Run `AmbiguousSubmissionRecoveryService` (grace -> scan 1 -> inconclusive reset -> scans 1..3 -> release!)
    let amb_svc = AmbiguousSubmissionRecoveryService::default();
    let complete_absent = AmbiguousScanObservation {
        matched_venue_order_id: None,
        private_orders_complete: true,
        private_fills_complete: true,
        position_consistent_with_absence: true,
        balance_consistent_with_absence: true,
    };
    let incomplete_scan = AmbiguousScanObservation {
        private_fills_complete: false,
        ..complete_absent.clone()
    };

    assert_eq!(
        amb_svc
            .evaluate_submission(
                &pool,
                user_scope,
                "idem-crash-1",
                &res_crash,
                admission_crash,
                1_765_000_050,
                &complete_absent
            )
            .await
            .unwrap(),
        AmbiguousRecoveryStep::WaitingForGrace
    );
    assert_eq!(
        amb_svc
            .evaluate_submission(
                &pool,
                user_scope,
                "idem-crash-1",
                &res_crash,
                admission_crash,
                1_765_000_130,
                &complete_absent
            )
            .await
            .unwrap(),
        AmbiguousRecoveryStep::PendingMoreScans {
            consecutive_scans: 1
        }
    );
    assert_eq!(
        amb_svc
            .evaluate_submission(
                &pool,
                user_scope,
                "idem-crash-1",
                &res_crash,
                admission_crash,
                1_765_000_160,
                &incomplete_scan
            )
            .await
            .unwrap(),
        AmbiguousRecoveryStep::Inconclusive {
            consecutive_scans: 0
        }
    );
    for expected in 1..=2 {
        assert_eq!(
            amb_svc
                .evaluate_submission(
                    &pool,
                    user_scope,
                    "idem-crash-1",
                    &res_crash,
                    admission_crash,
                    1_765_000_200,
                    &complete_absent
                )
                .await
                .unwrap(),
            AmbiguousRecoveryStep::PendingMoreScans {
                consecutive_scans: expected
            }
        );
    }
    assert_eq!(
        amb_svc
            .evaluate_submission(
                &pool,
                user_scope,
                "idem-crash-1",
                &res_crash,
                admission_crash,
                1_765_000_230,
                &complete_absent
            )
            .await
            .unwrap(),
        AmbiguousRecoveryStep::ConfirmedAbsentAndReleased
    );

    // Now `owner2` (`epoch = 2`) can safely activate!
    let lease2 = AccountOwnershipRepo::activate_lease_after_recovery(&pool, &lease2_rec)
        .await
        .unwrap();
    assert_eq!(lease2.phase, "active");

    // 5. Live Order Submission -> Startup `IntentRegistry` Restore -> 4-Probe REST Reconciliation -> Position & Financial Clock!
    let res_live = ReservationsRepo::create_buy_reservation_checked(
        &pool,
        "res-live-1",
        user_scope,
        "intent-live-1",
        "cond-live",
        "tok-live",
        "LEADER_SIGNAL",
        Decimal::from(26),
        Decimal::from(50),
        Decimal::from(500),
        1_765_000_300,
        120,
        json!({}),
    )
    .await
    .unwrap();
    OrdersAndFillsRepo::try_acquire_submission_lock(
        &pool,
        "idem-live-1",
        user_scope,
        Some("0x7777777777777777777777777777777777777777"),
        "promo-live-1",
        "attempt-live-1",
        json!({"side": "BUY"}),
    )
    .await
    .unwrap();
    let adm_live = Uuid::new_v4();
    AccountOwnershipRepo::admit_dispatch(
        &pool,
        user_scope,
        &lease2,
        adm_live,
        "dispatch-live-1",
        &res_live.id,
        "idem-live-1",
        "attempt-live-1",
        &"cd".repeat(32),
    )
    .await
    .unwrap();
    OrdersAndFillsRepo::save_attempt_outcome(
        &pool,
        user_scope,
        "idem-live-1",
        "attempt-live-1",
        Some("venue-ord-1"),
        "submitted_unconfirmed",
        json!({"orderID": "venue-ord-1"}),
        None,
    )
    .await
    .unwrap();
    ReservationsRepo::bind_venue_order_id(
        &pool,
        user_scope,
        &res_live.id,
        "idem-live-1",
        "venue-ord-1",
        1_765_000_301,
    )
    .await
    .unwrap();

    // Startup `IntentRegistry` restore rehydrates `intent-live-1` to `Confirming`!
    let registry = IntentRegistry::new();
    let restored = registry.restore_from_postgres(&pool).await.unwrap();
    assert!(restored >= 1);
    assert_eq!(registry.get("intent-live-1"), Some(IntentState::Confirming));

    let fin_rev_before: i64 = sqlx::query_scalar(
        "SELECT revision FROM trade_account_financial_state WHERE canonical_account_id = $1",
    )
    .bind(acct_id)
    .fetch_one(&pool)
    .await
    .unwrap();

    let rec_svc = ReconciliationService;
    // Partial fill (`20` shares) -> reservation stays active!
    let out_partial = rec_svc
        .reconcile_order(
            &pool,
            user_scope,
            Some("0x7777777777777777777777777777777777777777"),
            "idem-live-1",
            "venue-ord-1",
            &res_live.id,
            adm_live,
            "cond-live",
            "tok-live",
            "BUY",
            Some(&FourProbeOrderEvidence {
                direct_order_terminal: false,
                direct_matched_shares: Decimal::from(20),
                is_open_in_book: true,
                has_pending_trades: false,
                confirmed_fills_total_shares: Decimal::from(20),
                weighted_avg_fill_price: Decimal::new(50, 2),
                total_known_fee_usdc: Some(Decimal::new(5, 2)),
            }),
            1_765_000_305,
        )
        .await
        .unwrap();
    assert_eq!(out_partial.booked_delta_shares, Decimal::from(20));
    assert!(!out_partial.reservation_released);

    // Terminal fill (`50` shares total -> books `30` suffix delta, releases reservation!)
    let out_final = rec_svc
        .reconcile_order(
            &pool,
            user_scope,
            Some("0x7777777777777777777777777777777777777777"),
            "idem-live-1",
            "venue-ord-1",
            &res_live.id,
            adm_live,
            "cond-live",
            "tok-live",
            "BUY",
            Some(&FourProbeOrderEvidence {
                direct_order_terminal: true,
                direct_matched_shares: Decimal::from(50),
                is_open_in_book: false,
                has_pending_trades: false,
                confirmed_fills_total_shares: Decimal::from(50),
                weighted_avg_fill_price: Decimal::new(50, 2),
                total_known_fee_usdc: Some(Decimal::new(12, 2)),
            }),
            1_765_000_310,
        )
        .await
        .unwrap();
    assert_eq!(out_final.booked_delta_shares, Decimal::from(30));
    assert!(out_final.terminal_closed);
    assert!(out_final.reservation_released);

    assert_eq!(
        OrdersAndFillsRepo::get_position_shares(&pool, user_scope, "cond-live", "tok-live")
            .await
            .unwrap(),
        Decimal::from(50)
    );
    let fin_rev_after: i64 = sqlx::query_scalar(
        "SELECT revision FROM trade_account_financial_state WHERE canonical_account_id = $1",
    )
    .bind(acct_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        fin_rev_after > fin_rev_before,
        "PostgreSQL financial clock trigger must advance monotonically on orders/fills/positions"
    );
}

const WALLET: &str = "0xdf8b9e8f9ab23f261f6e1b171b7454ae6e46ba76";
const LEADER: &str = "0x7777777777777777777777777777777777777777";

/// A database with one account and its owner.
async fn account() -> (EphemeralPostgres, PgPool, Uuid) {
    let pg = EphemeralPostgres::start();
    let pool = pg.connect_pool().await;
    PostgresMigrationRunner::apply_all(&pool, Path::new("migrations"))
        .await
        .expect("migrations");
    let account = Uuid::from_u128(1);
    AccountOwnershipRepo::ensure_ready_account(&pool, account, "polymarket", 137, WALLET, WALLET)
        .await
        .expect("account");
    (pg, pool, account)
}

/// An order that the exchange accepted and that has no result yet.
async fn open_order(pool: &PgPool, key: &str, request: Value) {
    sqlx::query(
        "INSERT INTO orders (idempotency_key, user_id, leader_id, order_id, status,
                             matched_total, request_json)
         VALUES ($1, $2, $3, $1, 'submitted_unconfirmed', '0', $4)",
    )
    .bind(key)
    .bind(WALLET)
    .bind(LEADER)
    .bind(request)
    .execute(pool)
    .await
    .expect("open order");
}

async fn text(pool: &PgPool, query: &'static str) -> String {
    sqlx::query_scalar(query)
        .fetch_one(pool)
        .await
        .expect(query)
}

/// The running bot and `pmcopy reconcile` look at the same order at the same moment and see
/// different amounts of it. Together they may book what was filled, not the sum of both views.
#[tokio::test]
async fn two_reconciliations_of_one_order_book_its_fills_once() {
    let (_pg, pool, _) = account().await;
    let seen = |shares: i64| FourProbeOrderEvidence {
        direct_order_terminal: false,
        direct_matched_shares: Decimal::from(shares),
        is_open_in_book: true,
        has_pending_trades: false,
        confirmed_fills_total_shares: Decimal::from(shares),
        weighted_avg_fill_price: Decimal::new(50, 2),
        total_known_fee_usdc: Some(Decimal::ZERO),
    };
    for number in 0..20 {
        let key = format!("order-{number}");
        open_order(&pool, &key, json!({})).await;
        let book = async |shares: i64| {
            let probe = seen(shares);
            ReconciliationService
                .reconcile_order(
                    &pool,
                    WALLET,
                    Some(LEADER),
                    &key,
                    &key,
                    "none",
                    Uuid::nil(),
                    "0xc",
                    "1",
                    "BUY",
                    Some(&probe),
                    1_765_000_000,
                )
                .await
                .expect("reconcile")
        };
        tokio::join!(book(10), book(15), book(12));
    }
    assert_eq!(
        text(
            &pool,
            "SELECT string_agg(DISTINCT matched_total, ',') FROM orders"
        )
        .await,
        "15"
    );
    assert_eq!(
        text(&pool, "SELECT size_tokens FROM positions").await,
        "300"
    );
}

/// Two traders of the user follow the same leader into one market. What one of them sells comes
/// from its own copies, although the other one bought first.
#[tokio::test]
async fn a_copied_sell_closes_the_lots_of_its_own_trader() {
    let (_pg, pool, _) = account().await;
    for task in ["older", "newer"] {
        CopyTaskRepo::create_task(&pool, &CopyTask::new_default(task, task, LEADER, WALLET))
            .await
            .expect("task");
    }
    let book = async |key: &str, task: &str, side: &str, shares: i64| {
        open_order(&pool, key, json!({"task_id": task, "token_id": "1"})).await;
        let booked = OrdersAndFillsRepo::book_reconciled_fill_and_position(
            &pool,
            WALLET,
            Some(LEADER),
            key,
            key,
            "0xc",
            "1",
            side,
            Decimal::ZERO,
            Decimal::from(shares),
            Decimal::new(50, 2),
            Some(Decimal::ZERO),
            1_765_000_000,
            "all",
            Some("filled_reconciled"),
        )
        .await
        .expect("book");
        assert!(booked, "{key}");
    };
    book("buy-older", "older", "BUY", 10).await;
    book("buy-newer", "newer", "BUY", 10).await;
    book("sell-newer", "newer", "SELL", 10).await;
    let lots = "SELECT string_agg(task_id || ':' || remaining_shares::int, ',' ORDER BY task_id)
                FROM copy_task_risk_lots";
    assert_eq!(text(&pool, lots).await, "newer:0,older:10");
}

/// The wallet is read while orders are on their way: the exchange moved the money already, the bot
/// has not booked it. Booking it later must not count it again, and what the open orders cannot
/// explain counts at once.
#[tokio::test]
async fn cash_read_during_an_order_counts_every_dollar_once() {
    let (_pg, pool, account) = account().await;
    let clock = std::cell::Cell::new(Utc::now());
    let cash_after_reading = async |usdc: i64| {
        clock.set(clock.get() + Duration::seconds(20));
        AccountExposureRepo::record_cash_observation(
            &pool,
            account,
            Uuid::from_u128(2),
            1,
            Decimal::from(usdc),
            "pUSD",
            "test",
            clock.get(),
        )
        .await
        .expect("read cash");
        cash(&pool, account).await
    };
    let open = async |key: &str, side: &str, usdc: i64, shares: i64| {
        open_order(&pool, key, json!({"token_id": "1"})).await;
        sqlx::query(
            "INSERT INTO order_reservations (id, user_id, order_intent_key, condition_id, token_id,
                 side, reason, reserved_usdc, reserved_size, status, created_at, updated_at,
                 expires_at)
             VALUES ($1, $2, $1, '0xc', '1', $3, 'test', $4, $5, 'active', 0, 0, 0)",
        )
        .bind(key)
        .bind(WALLET)
        .bind(side)
        .bind(usdc.to_string())
        .bind(shares.to_string())
        .execute(&pool)
        .await
        .expect("reservation");
    };
    let book = async |key: &str, side: &str, shares: i64| {
        let booked = OrdersAndFillsRepo::book_reconciled_fill_and_position(
            &pool,
            WALLET,
            Some(LEADER),
            key,
            key,
            "0xc",
            "1",
            side,
            Decimal::ZERO,
            Decimal::from(shares),
            Decimal::new(50, 2),
            Some(Decimal::ZERO),
            1_765_000_000,
            "all",
            Some("filled_reconciled"),
        )
        .await
        .expect("book");
        assert!(booked, "{key}");
        sqlx::query("UPDATE order_reservations SET status = 'released' WHERE id = $1")
            .bind(key)
            .execute(&pool)
            .await
            .expect("release");
        cash(&pool, account).await
    };

    assert_eq!(cash_after_reading(100).await, 100);
    // The exchange took the ten dollars before the bot booked the buy.
    open("buy", "BUY", 10, 20).await;
    assert_eq!(cash_after_reading(100).await, 100, "not executed yet");
    assert_eq!(cash_after_reading(90).await, 100, "maybe executed");
    assert_eq!(book("buy", "BUY", 20).await, 90);
    assert_eq!(cash_after_reading(90).await, 90, "nothing is open");

    // Thirty dollars are withdrawn while the next buy is open.
    open("second", "BUY", 10, 20).await;
    assert_eq!(cash_after_reading(50).await, 60, "seen at once");
    assert_eq!(book("second", "BUY", 20).await, 50);

    // A sell brings ten dollars, and forty are paid in.
    open("sell", "SELL", 0, 20).await;
    assert_eq!(cash_after_reading(60).await, 50, "maybe executed");
    let uncertain = "SELECT uncertain_usdc::int::text FROM trade_account_cash_observations
                     ORDER BY financial_revision DESC LIMIT 1";
    assert_eq!(text(&pool, uncertain).await, "10", "40 if the sell is done");
    assert_eq!(
        cash_after_reading(100).await,
        80,
        "20 shares bring less than 20"
    );
    assert_eq!(book("sell", "SELL", 20).await, 90);
    assert_eq!(cash_after_reading(100).await, 100, "nothing is open");
    assert_eq!(text(&pool, uncertain).await, "0");
}

async fn cash(pool: &PgPool, account: Uuid) -> i64 {
    let mut conn = pool.acquire().await.expect("conn");
    let cash = SettledCash::read(&mut conn, account)
        .await
        .expect("cash")
        .expect("was read");
    i64::try_from(cash.current_usdc()).expect("whole dollars")
}

#[test]
fn fak_buy_and_sell_recovery_terms() {
    let now = Utc.with_ymd_and_hms(2026, 12, 7, 16, 0, 0).unwrap();
    let buy_terms = FakBuyRecoveryTerms {
        original_principal_usdc: Decimal::from(100),
        original_reserved_cash_usdc: Decimal::from(105),
        hard_price: Decimal::new(50, 2),
        deadline: now + Duration::seconds(30),
        max_attempts: 3,
    };
    assert_eq!(
        buy_terms.plan_continuation(
            1,
            Decimal::from(40),
            Decimal::from(41),
            true,
            false,
            Decimal::from(5),
            now
        ),
        FakBuyContinuationDecision::Continue {
            remaining_principal_usdc: Decimal::from(60),
            remaining_cash_usdc: Decimal::from(64),
        }
    );
    assert_eq!(
        buy_terms.plan_continuation(
            1,
            Decimal::from(40),
            Decimal::from(41),
            true,
            true,
            Decimal::from(5),
            now
        ),
        FakBuyContinuationDecision::HoldForReconciliation("fill_ledger_adjustment_present")
    );

    let sell_terms = FakSellRecoveryTerms {
        target_shares: Decimal::from(80),
        hard_price: Decimal::new(45, 2),
        deadline: now + Duration::seconds(30),
        max_attempts: 3,
    };
    // Path A residual is exact `80 - 30 = 50` (never reapplies `leader_sell_fraction`)!
    assert_eq!(
        sell_terms.plan_path_a_residual(
            1,
            Decimal::from(30),
            true,
            false,
            false,
            Decimal::from(5),
            now
        ),
        Ok(Decimal::from(50))
    );
    // Path B redrives only when `current_target_generation > released_generation`!
    assert_eq!(
        FakSellRecoveryTerms::plan_path_b_redrive(
            2,
            3,
            Decimal::from(100),
            Decimal::from(60),
            Decimal::new(50, 2),
            Decimal::from(40),
            Decimal::from(5)
        ),
        Some(Decimal::from(30))
    );
}
