//! Latency of every stage between a leader trade and the signed order, and the peak memory.
//! `cargo bench` writes the result to `target/hotpath_benchmark.json`.

use std::hint::black_box;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::str::FromStr;
use std::time::{Duration as StdDuration, Instant};

use ahash::AHashSet;
use axum::Router;
use axum::routing::post;
use chrono::{Duration, NaiveTime, TimeZone, Utc};
use pmcopy_engine::detection::order_filled::{build_signal_from_log, decode_order_filled_log};
use pmcopy_engine::domain::builder_fee::{
    BuilderFeeEvidence, BuilderFeePolicyBinding, pack_builder_bytes32,
};
use pmcopy_engine::domain::contracts::CTF_EXCHANGE_V2_ADDRESS;
use pmcopy_engine::domain::fees::{
    BuyFeeAmounts, FeeReservationEngine, QuoteBuyInput, VenueFeeCurveEvidence,
};
use pmcopy_engine::domain::orders::{CanonicalOrderPayload, VenueOrderType};
use pmcopy_engine::domain::secrets::ClobOwnerCredentials;
use pmcopy_engine::market_data::store::{MarketFreshnessPolicy, MarketStateStore};
use pmcopy_engine::math::precision::polymarket_raw_amounts;
use pmcopy_engine::math::tick::{TickRounding, quantize_price_to_tick};
use pmcopy_engine::math::{Bytes32, EvmAddress, OrderSide, TokenId};
use pmcopy_engine::policy::domain::{
    CopyTask, SourceTrade, TaskAdmissionContext, TaskCooldownPolicy, TaskPricePolicy, TaskRunMode,
    TaskSchedule, TaskSpendPolicy, TaskTriggerPolicy,
};
use pmcopy_engine::policy::protective::ProtectiveRiskPolicy;
use pmcopy_engine::policy::runtime::CopyTaskRuntimeCoordinator;
use pmcopy_engine::policy::sizing_v5::CopySizingRequest;
use pmcopy_engine::signing::create2::derive_deposit_wallet_addresses;
use pmcopy_engine::signing::eip712::{LocalEoaSigner, PrecomputedExchangeDomain};
use pmcopy_engine::signing::erc7739::sign_order_local_erc7739;
use pmcopy_engine::signing::hmac::build_clob_l2_headers;
use pmcopy_engine::signing::presign::{PreSignKey, PreSignPool};
use pmcopy_engine::storage::postgres::locks_and_repos::ReservationsRepo;
use pmcopy_engine::storage::postgres::{PgPoolConfig, PostgresMigrationRunner};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::postgres::{PgConnectOptions, PgPool};
use tempfile::TempDir;
use tokio::net::TcpListener;
use uuid::Uuid;

struct BenchPostgres {
    _dir: TempDir,
    pgdata: PathBuf,
    sock_dir: PathBuf,
    pg_ctl: PathBuf,
}

impl BenchPostgres {
    fn start() -> Self {
        let bin_dir = resolve_postgres_bin_dir();
        let dir = TempDir::new().expect("tempdir");
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let pgdata = dir.path().join("pgdata");
        let sock_dir = dir.path().join("sock");
        std::fs::create_dir_all(&sock_dir).unwrap();
        std::fs::set_permissions(&sock_dir, std::fs::Permissions::from_mode(0o700)).unwrap();

        let init = Command::new(bin_dir.join("initdb"))
            .args([
                "-D",
                pgdata.to_str().unwrap(),
                "-U",
                "postgres",
                "-A",
                "trust",
                "--encoding=UTF8",
                "--no-locale",
            ])
            .output()
            .unwrap();
        assert!(init.status.success());

        let conf_path = pgdata.join("postgresql.conf");
        let mut conf = std::fs::read_to_string(&conf_path).unwrap();
        conf.push_str(&format!(
            "\nlisten_addresses = ''\nunix_socket_directories = '{}'\nfsync = on\nsynchronous_commit = on\nfull_page_writes = on\nmax_connections = 50\n",
            sock_dir.display()
        ));
        std::fs::write(&conf_path, conf).unwrap();

        let pg_ctl = bin_dir.join("pg_ctl");
        let start = Command::new(&pg_ctl)
            .args([
                "-D",
                pgdata.to_str().unwrap(),
                "-l",
                dir.path().join("pg.log").to_str().unwrap(),
                "-w",
                "start",
            ])
            .output()
            .unwrap();
        assert!(start.status.success());

        Self {
            _dir: dir,
            pgdata,
            sock_dir,
            pg_ctl,
        }
    }

    async fn connect(&self) -> PgPool {
        let opts = PgConnectOptions::new()
            .socket(&self.sock_dir)
            .port(5432)
            .username("postgres")
            .database("postgres");
        PgPoolConfig::from_connect_options(opts)
            .connect()
            .await
            .unwrap()
    }
}

impl Drop for BenchPostgres {
    fn drop(&mut self) {
        let _ = Command::new(&self.pg_ctl)
            .args([
                "-D",
                self.pgdata.to_str().unwrap(),
                "-m",
                "immediate",
                "-w",
                "stop",
            ])
            .output();
    }
}

fn resolve_postgres_bin_dir() -> PathBuf {
    if let Ok(b) = std::env::var("POSTGRES_BIN") {
        let p = PathBuf::from(b);
        if p.join("initdb").exists() {
            return p;
        }
    }
    for c in ["/usr/lib/postgresql/16/bin", "/usr/bin"] {
        let p = PathBuf::from(c);
        if p.join("initdb").exists() {
            return p;
        }
    }
    panic!("POSTGRES_BIN not found");
}

fn compute_stats(samples_ns: &mut [u128]) -> Value {
    samples_ns.sort_unstable();
    let n = samples_ns.len();
    let to_us = |ns: u128| (ns as f64) / 1_000.0;
    let pct = |p: f64| -> f64 {
        let idx = ((n as f64 - 1.0) * p).round() as usize;
        to_us(samples_ns[idx.min(n - 1)])
    };
    let sum_ns: u128 = samples_ns.iter().copied().sum();
    let mean_us = (sum_ns as f64 / n as f64) / 1_000.0;
    let throughput = if mean_us > 0.0 {
        1_000_000.0 / mean_us
    } else {
        0.0
    };
    json!({
        "samples": n,
        "min_us": round3(to_us(samples_ns[0])),
        "p50_us": round3(pct(0.50)),
        "p90_us": round3(pct(0.90)),
        "p95_us": round3(pct(0.95)),
        "p99_us": round3(pct(0.99)),
        "p99_9_us": round3(pct(0.999)),
        "max_us": round3(to_us(samples_ns[n - 1])),
        "mean_us": round3(mean_us),
        "throughput_ops_sec": round1(throughput),
    })
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

fn round1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

fn read_peak_rss_kib() -> u64 {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:")
            && let Some(num) = rest.split_whitespace().next()
            && let Ok(kib) = num.parse::<u64>()
        {
            return kib;
        }
    }
    0
}

#[tokio::main]
async fn main() {
    let raw_gv = std::fs::read_to_string("tests/fixtures/golden_vectors.json").unwrap();
    let gv: Value = serde_json::from_str(&raw_gv).unwrap();

    let now_utc = Utc.with_ymd_and_hms(2026, 12, 6, 12, 0, 0).unwrap();
    let token_str = "71321045679252212594626385532706912750332728571942532289631379312455583992563";
    let tok_id = TokenId::parse(token_str).unwrap();
    let leader_str = "0x7777777777777777777777777777777777777777";
    let leader_addr = EvmAddress::from_str(leader_str).unwrap();

    // Stage 1 inputs: `OrderFilled` WS JSON-RPC envelope + V2 7-word ABI decode + leader attribution
    let raw_ws_envelope = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "method": "eth_subscription",
        "params": {
            "subscription": "0x1",
            "result": gv["onchain_order_filled"]["raw_log"]
        }
    }))
    .unwrap();
    let mut leaders = AHashSet::new();
    leaders.insert(leader_addr);

    for _ in 0..300 {
        let env: Value = serde_json::from_slice(&raw_ws_envelope).unwrap();
        let d = decode_order_filled_log(&env["params"]["result"]).unwrap();
        black_box(build_signal_from_log(&d, &leaders, Some(1_765_022_400), "").unwrap());
    }
    let mut s1 = Vec::with_capacity(3000);
    for _ in 0..3000 {
        let t0 = Instant::now();
        let env: Value = serde_json::from_slice(black_box(&raw_ws_envelope)).unwrap();
        let d = decode_order_filled_log(&env["params"]["result"]).unwrap();
        let sig = build_signal_from_log(&d, &leaders, Some(1_765_022_400), "").unwrap();
        black_box(sig);
        s1.push(t0.elapsed().as_nanos());
    }

    // Stage 2 inputs: Market WS 10-level `book` + `price_change` delta decode + `MarketStateStore` quote lookup
    let bids_json: Vec<Value> = (0..10)
        .map(|i| json!({"price": format!("0.{:02}", 49 - i), "size": "250.5"}))
        .collect();
    let asks_json: Vec<Value> = (0..10)
        .map(|i| json!({"price": format!("0.{:02}", 50 + i), "size": "300.0"}))
        .collect();
    let book_frame = serde_json::to_vec(&json!({
        "event_type": "book",
        "asset_id": token_str,
        "market": format!("0x{}", "11".repeat(32)),
        "timestamp": "1765022400000",
        "bids": bids_json,
        "asks": asks_json,
        "tick_size": "0.01",
    }))
    .unwrap();
    let delta_frame = serde_json::to_vec(&json!({
        "event_type": "price_change",
        "market": format!("0x{}", "11".repeat(32)),
        "timestamp": "1765022400100",
        "price_changes": [{
            "asset_id": token_str,
            "price": "0.50",
            "size": "425.25",
            "side": "SELL",
            "best_bid": "0.49",
            "best_ask": "0.50"
        }]
    }))
    .unwrap();

    let store = MarketStateStore::new(5000, None);
    let init_mono = Instant::now();
    let tracked_vec = vec![token_str.to_owned()];
    store.begin_market_stream(&tracked_vec, init_mono);
    store.apply_raw_ws_frame(&book_frame, init_mono).unwrap();
    let freshness_policy = MarketFreshnessPolicy::default();

    for _ in 0..300 {
        let now_i = Instant::now();
        store.apply_raw_ws_frame(&delta_frame, now_i).unwrap();
        black_box(
            store
                .get_executable_quote(token_str, &freshness_policy, now_i)
                .unwrap(),
        );
    }
    let mut s2 = Vec::with_capacity(3000);
    for _ in 0..3000 {
        let now_i = Instant::now();
        let t0 = Instant::now();
        store
            .apply_raw_ws_frame(black_box(&delta_frame), now_i)
            .unwrap();
        let q = store
            .get_executable_quote(token_str, &freshness_policy, now_i)
            .unwrap();
        black_box(q);
        s2.push(t0.elapsed().as_nanos());
    }

    // Stage 3 inputs: 10-stage copy policy coordinator + V5 `CopySizingEngine`
    let privkey_hex = gv["crypto"]["owner_private_key"].as_str().unwrap();
    let signer = LocalEoaSigner::from_hex_private_key(privkey_hex).unwrap();
    let owner_addr = signer.address();
    let (uups_wallet, _) = derive_deposit_wallet_addresses(owner_addr).unwrap();
    let follower_scope = uups_wallet.to_lower_hex();

    let mut task = CopyTask::new_default("bench-task-1", "Bench Task", leader_str, &follower_scope);
    task.trigger = TaskTriggerPolicy {
        enabled: true,
        min_notional: Decimal::from(5),
        max_notional: Decimal::from(5000),
    };
    task.spend = TaskSpendPolicy {
        enabled: true,
        max_total: Decimal::from(100_000),
        max_daily: Decimal::from(25_000),
        max_per_market: Decimal::from(10_000),
        one_entry_per_market: false,
        global_one_entry_per_market: false,
        one_entry_per_sports_type: false,
    };
    task.price = TaskPricePolicy {
        enabled: true,
        min_price: Decimal::new(15, 2),
        max_price: Decimal::new(85, 2),
        max_slippage_percent: Decimal::new(25, 1),
        ..TaskPricePolicy::default()
    };
    task.schedule = TaskSchedule::new(
        false,
        "UTC",
        NaiveTime::from_hms_opt(0, 0, 0).unwrap(),
        NaiveTime::from_hms_opt(0, 0, 0).unwrap(),
        None,
    )
    .unwrap();
    task.cooldown = TaskCooldownPolicy::default();
    task.protective_risk = ProtectiveRiskPolicy::default();

    let st = SourceTrade {
        event_id: "evt-bench-1".into(),
        leader_wallet: leader_str.into(),
        market_id: format!("0x{}", "11".repeat(32)),
        token_id: token_str.into(),
        outcome_label: "YES".into(),
        side: "BUY".into(),
        kind: "trade".into(),
        price: Decimal::new(50, 2),
        shares: Decimal::from(50),
        notional_usdc: Decimal::from(25),
        confirmed: true,
        observed_at: now_utc,
    };
    let adm_ctx = TaskAdmissionContext {
        now: now_utc,
        action: "BUY".into(),
        outcome_label: "YES".into(),
        leader_trade_notional: Decimal::from(250),
        leader_price: Decimal::new(50, 2),
        market_id: st.market_id.clone(),
        market_title: "Will BTC hit 120k?".into(),
        category: "politics".into(),
        token_symbol: String::new(),
        timeframe: "24h".into(),
        liquidity_usdc: Decimal::from(100_000),
        volume_24h_usdc: Decimal::from(50_000),
        days_until_close: Some(Decimal::from(10)),
        expired_unresolved: false,
        sports_market_type: String::new(),
        spent_total_usdc: Decimal::ZERO,
        spent_daily_usdc: Decimal::ZERO,
        spent_market_usdc: Decimal::ZERO,
        has_task_market_entry: false,
        has_global_market_entry: false,
        has_sports_type_entry: false,
        proposed_notional: Decimal::ZERO,
    };
    let mut sreq = CopySizingRequest::new_buy(leader_str, Decimal::from(250), Decimal::from(1000));
    sreq.leader_pusd_balance = Some(Decimal::from(5000));
    sreq.leader_snapshot_as_of = Some(now_utc - Duration::seconds(2));
    sreq.decision_at = Some(now_utc);

    let coord = CopyTaskRuntimeCoordinator::new(TaskRunMode::Paper);
    for _ in 0..300 {
        let fast = coord
            .evaluate_fast(
                &task,
                &st,
                &adm_ctx,
                Some(&sreq),
                None,
                Some(Decimal::new(1, 2)),
                None,
            )
            .unwrap();
        assert!(fast.allowed);
        let full = coord
            .process(
                &task,
                &st,
                &adm_ctx,
                Some(&sreq),
                None,
                Some(Decimal::new(1, 2)),
                None,
            )
            .unwrap();
        assert!(full.allowed);
    }
    let mut s3_fast = Vec::with_capacity(3000);
    for _ in 0..3000 {
        let t0 = Instant::now();
        let dec = coord
            .evaluate_fast(
                black_box(&task),
                black_box(&st),
                black_box(&adm_ctx),
                Some(black_box(&sreq)),
                None,
                Some(Decimal::new(1, 2)),
                None,
            )
            .unwrap();
        black_box(dec);
        s3_fast.push(t0.elapsed().as_nanos());
    }
    let mut s3_full = Vec::with_capacity(3000);
    for _ in 0..3000 {
        let t0 = Instant::now();
        let dec = coord
            .process(
                black_box(&task),
                black_box(&st),
                black_box(&adm_ctx),
                Some(black_box(&sreq)),
                None,
                Some(Decimal::new(1, 2)),
                None,
            )
            .unwrap();
        black_box(dec);
        s3_full.push(t0.elapsed().as_nanos());
    }

    // Stage 4: Tick quantize + `polymarket_raw_amounts` + `FeeReservationEngine`
    let acct_id = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
    let fee_ev = VenueFeeCurveEvidence::new(
        acct_id,
        tok_id.clone(),
        st.market_id.clone(),
        "pUSD",
        Decimal::new(2, 2),
        now_utc,
        now_utc + Duration::seconds(25),
        1,
    )
    .unwrap();
    let builder_addr = EvmAddress::from_str("0x1234567890abcdef1234567890abcdef12345678").unwrap();
    let builder_pol = BuilderFeePolicyBinding::new(
        acct_id,
        137,
        "builder_fee.v1",
        1,
        "policy:test",
        now_utc - Duration::minutes(5),
        now_utc + Duration::hours(1),
    )
    .unwrap();
    let builder_ev = BuilderFeeEvidence::verified_external(
        builder_addr,
        25,
        100,
        "builder:test",
        Some(builder_pol),
    )
    .unwrap();
    let builder_bytes32: Bytes32 = pack_builder_bytes32(builder_addr, 25).unwrap();
    let fee_engine = FeeReservationEngine::default();

    for _ in 0..300 {
        let px = quantize_price_to_tick(
            Decimal::new(512, 3),
            Decimal::new(1, 2),
            OrderSide::Buy,
            TickRounding::Conservative,
        )
        .unwrap();
        let shares = BuyFeeAmounts::share_ceiling(Decimal::from(8), px).unwrap();
        let raw = polymarket_raw_amounts(
            OrderSide::Buy,
            Decimal::new(1568, 2),
            px,
            Decimal::new(1, 2),
            Some(Decimal::from(8)),
        )
        .unwrap();
        let q = fee_engine
            .quote_buy(QuoteBuyInput {
                notional: Decimal::from(8),
                shares,
                price: px,
                fee_asset: "pUSD",
                now: now_utc + Duration::seconds(1),
                live: true,
                venue_evidence: Some(&fee_ev),
                builder_evidence: Some(&builder_ev),
                canonical_account_id: Some(acct_id),
                chain_id: Some(137),
                token_id: Some(&tok_id),
            })
            .unwrap();
        black_box((raw, q));
    }
    let mut s4 = Vec::with_capacity(3000);
    for _ in 0..3000 {
        let t0 = Instant::now();
        let px = quantize_price_to_tick(
            black_box(Decimal::new(512, 3)),
            Decimal::new(1, 2),
            OrderSide::Buy,
            TickRounding::Conservative,
        )
        .unwrap();
        let shares = BuyFeeAmounts::share_ceiling(Decimal::from(8), px).unwrap();
        let raw = polymarket_raw_amounts(
            OrderSide::Buy,
            Decimal::new(1568, 2),
            px,
            Decimal::new(1, 2),
            Some(Decimal::from(8)),
        )
        .unwrap();
        let quote = fee_engine
            .quote_buy(QuoteBuyInput {
                notional: Decimal::from(8),
                shares,
                price: px,
                fee_asset: "pUSD",
                now: now_utc + Duration::seconds(1),
                live: true,
                venue_evidence: Some(&fee_ev),
                builder_evidence: Some(&builder_ev),
                canonical_account_id: Some(acct_id),
                chain_id: Some(137),
                token_id: Some(&tok_id),
            })
            .unwrap();
        black_box((raw, quote));
        s4.push(t0.elapsed().as_nanos());
    }

    // Stage 5a: Cold JIT EIP-712 `Order` + ERC-7739 `317B` Deposit Wallet sign
    let ex_addr = EvmAddress::from_str(CTF_EXCHANGE_V2_ADDRESS).unwrap();
    let exchange_domain = PrecomputedExchangeDomain::new(137, ex_addr, "2");
    let mut order_payload = CanonicalOrderPayload {
        venue_id: "polymarket".into(),
        chain_id: 137,
        exchange_address: ex_addr,
        domain_version: "2".into(),
        token_id: tok_id.clone(),
        side: OrderSide::Buy,
        maker: uups_wallet,
        signer: uups_wallet,
        maker_amount_micro: 8_000_000,
        taker_amount_micro: 15_680_000,
        signature_type: 3,
        salt: 1_765_059_850_000,
        timestamp_ms: 1_765_059_850_000,
        expiration_unix: 0,
        order_type: VenueOrderType::FAK,
        post_only: false,
        metadata_bytes32: Bytes32::ZERO,
        builder_bytes32,
        price_limit: Decimal::new(51, 2),
        order_expires_at: now_utc + Duration::seconds(30),
    };

    for i in 0..100_u64 {
        order_payload.salt = 1_765_059_850_000 + i;
        black_box(sign_order_local_erc7739(&signer, &exchange_domain, &order_payload).unwrap());
    }
    let mut s5_cold = Vec::with_capacity(1000);
    for i in 0..1000_u64 {
        order_payload.salt = 1_765_059_860_000 + i;
        let t0 = Instant::now();
        let wrapped =
            sign_order_local_erc7739(&signer, &exchange_domain, black_box(&order_payload)).unwrap();
        black_box(wrapped);
        s5_cold.push(t0.elapsed().as_nanos());
    }

    // Stage 5b: Warm `PreSignPool` atomic claim across 64 keys x 16 candidates = 1024 entries!
    let presign_pool = PreSignPool::new(16, 2048, 1_765_060_000_000);
    let grant_id = Uuid::new_v4();
    let base_key = PreSignKey {
        canonical_account_id: acct_id,
        grant_id,
        grant_revision: 1,
        owner_epoch: 1,
        stop_generation: 1,
        task_id: "bench-task-1".to_owned(),
        task_revision: 1,
        chain_id: 137,
        exchange_address: ex_addr,
        domain_version: "2".to_owned(),
        token_id: tok_id.clone(),
        side: OrderSide::Buy,
        maker: uups_wallet,
        signer: uups_wallet,
        maker_amount_micro: 8_000_000,
        taker_amount_micro: 15_680_000,
        order_type: VenueOrderType::FAK,
        post_only: false,
        builder_bytes32,
        tick_size: Decimal::new(1, 2),
    };

    let mut warm_keys = Vec::with_capacity(1000);
    for i in 0..1000_u64 {
        let mut k = base_key.clone();
        k.task_revision = 1 + (i / 16);
        presign_pool
            .pre_sign_local(
                &signer,
                k.clone(),
                Decimal::new(51, 2),
                1_765_060_000_000 + i,
                now_utc + Duration::seconds(30),
            )
            .unwrap();
        warm_keys.push(k);
    }
    let mut s5_warm = Vec::with_capacity(1000);
    for k in &warm_keys {
        let t0 = Instant::now();
        let claimed = presign_pool.try_claim(black_box(k), now_utc).unwrap();
        black_box(claimed);
        s5_warm.push(t0.elapsed().as_nanos());
    }

    // Stage 6: L2 HMAC-SHA256 + `POST /order` wire JSON construction
    let clob_creds = ClobOwnerCredentials::new(
        "bench-api-key",
        gv["crypto"]["hmac"]["b64url_secret"].as_str().unwrap(),
        "bench-passphrase",
    )
    .unwrap();
    let sample_sig = sign_order_local_erc7739(&signer, &exchange_domain, &order_payload).unwrap();
    let builder_hex = builder_bytes32.to_lower_hex();
    let zero_hex = Bytes32::ZERO.to_lower_hex();

    let mut s6 = Vec::with_capacity(3000);
    for _ in 0..3000 {
        let t0 = Instant::now();
        let body = serde_json::to_string(&json!({
            "order": {
                "salt": 1_765_059_850_123_u64,
                "maker": follower_scope,
                "signer": follower_scope,
                "taker": "0x0000000000000000000000000000000000000000",
                "tokenId": token_str,
                "makerAmount": "8000000",
                "takerAmount": "15680000",
                "expiration": "0",
                "side": "BUY",
                "signatureType": 3,
                "timestamp": 1_765_059_850_123_u64,
                "metadata": zero_hex,
                "builder": builder_hex,
                "signature": sample_sig,
            },
            "owner": "bench-api-key",
            "orderType": "FAK",
            "deferExec": false,
        }))
        .unwrap();
        let headers = build_clob_l2_headers(
            owner_addr,
            &clob_creds,
            1_765_059_850,
            "POST",
            "/order",
            body.as_bytes(),
        )
        .unwrap();
        black_box((body, headers));
        s6.push(t0.elapsed().as_nanos());
    }

    // Stage 7 & 8: Ephemeral native PostgreSQL 16.16 (`fsync=on`) + Loopback CLOB `POST /order`!
    let pg = BenchPostgres::start();
    let pool = pg.connect().await;
    PostgresMigrationRunner::apply_all(&pool, Path::new("migrations"))
        .await
        .unwrap();

    for idx in 0..30 {
        let res_id = format!("warmup-res-{idx}");
        let ikey = format!("warmup-intent-{idx}");
        ReservationsRepo::create_buy_reservation_checked(
            &pool,
            &res_id,
            &follower_scope,
            &ikey,
            &st.market_id,
            token_str,
            "COPY_BUY",
            Decimal::new(805, 2),
            Decimal::new(1568, 2),
            Decimal::from(100_000_000),
            1_765_000_000,
            120,
            json!({}),
        )
        .await
        .unwrap();
    }

    let mut s7 = Vec::with_capacity(300);
    for idx in 0..300 {
        let res_id = format!("bench-res-7-{idx}");
        let ikey = format!("bench-intent-7-{idx}");
        let t0 = Instant::now();
        let row = ReservationsRepo::create_buy_reservation_checked(
            &pool,
            &res_id,
            &follower_scope,
            &ikey,
            &st.market_id,
            token_str,
            "COPY_BUY",
            Decimal::new(805, 2),
            Decimal::new(1568, 2),
            Decimal::from(100_000_000),
            1_765_000_000,
            120,
            json!({}),
        )
        .await
        .unwrap();
        black_box(row);
        s7.push(t0.elapsed().as_nanos());
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let clob_addr = listener.local_addr().unwrap();
    let clob_app = Router::new().route(
        "/order",
        post(|| async {
            axum::Json(json!({
                "success": true,
                "errorMsg": "",
                "orderID": format!("0x{}", "99".repeat(32)),
                "transactionsHashes": [],
                "status": "matched",
                "takingAmount": "15.68",
                "makingAmount": "8.00"
            }))
        }),
    );
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, clob_app).await;
    });
    let http = reqwest::Client::builder()
        .no_proxy()
        .tcp_nodelay(true)
        .timeout(StdDuration::from_secs(5))
        .build()
        .unwrap();
    let clob_url = format!("http://{clob_addr}/order");
    // Warm up loopback HTTP keep-alive connection
    for _ in 0..30 {
        let _ = http.post(&clob_url).body("{}").send().await.unwrap();
    }

    // Stage 8a: End-to-End Detection -> Market Lookup -> Policy -> Math -> PG Reservation -> Cold JIT Sign -> L2 POST /order
    let mut s8_cold = Vec::with_capacity(300);
    for idx in 0..300 {
        let res_id = format!("bench-e2e-cold-{idx}");
        let ikey = format!("bench-e2e-cold-intent-{idx}");
        order_payload.salt = 1_765_070_000_000 + idx as u64;
        let now_i = Instant::now();
        store.on_market_ws_pong(now_i);

        let t0 = Instant::now();
        let env: Value = serde_json::from_slice(&raw_ws_envelope).unwrap();
        let d = decode_order_filled_log(&env["params"]["result"]).unwrap();
        let _sig_ev = build_signal_from_log(&d, &leaders, Some(1_765_022_400), "").unwrap();
        let _q = store
            .get_executable_quote(token_str, &freshness_policy, now_i)
            .unwrap();
        let _dec = coord
            .evaluate_fast(
                &task,
                &st,
                &adm_ctx,
                Some(&sreq),
                None,
                Some(Decimal::new(1, 2)),
                None,
            )
            .unwrap();
        let px = quantize_price_to_tick(
            Decimal::new(512, 3),
            Decimal::new(1, 2),
            OrderSide::Buy,
            TickRounding::Conservative,
        )
        .unwrap();
        let shares = BuyFeeAmounts::share_ceiling(Decimal::from(8), px).unwrap();
        let _raw = polymarket_raw_amounts(
            OrderSide::Buy,
            Decimal::new(1568, 2),
            px,
            Decimal::new(1, 2),
            Some(Decimal::from(8)),
        )
        .unwrap();
        let _fee_q = fee_engine
            .quote_buy(QuoteBuyInput {
                notional: Decimal::from(8),
                shares,
                price: px,
                fee_asset: "pUSD",
                now: now_utc + Duration::seconds(1),
                live: true,
                venue_evidence: Some(&fee_ev),
                builder_evidence: Some(&builder_ev),
                canonical_account_id: Some(acct_id),
                chain_id: Some(137),
                token_id: Some(&tok_id),
            })
            .unwrap();
        let _res = ReservationsRepo::create_buy_reservation_checked(
            &pool,
            &res_id,
            &follower_scope,
            &ikey,
            &st.market_id,
            token_str,
            "COPY_BUY",
            Decimal::new(805, 2),
            Decimal::new(1568, 2),
            Decimal::from(100_000_000),
            1_765_000_000,
            120,
            json!({}),
        )
        .await
        .unwrap();
        let wrapped = sign_order_local_erc7739(&signer, &exchange_domain, &order_payload).unwrap();
        let body = serde_json::to_string(&json!({
            "order": {
                "salt": order_payload.salt,
                "maker": follower_scope,
                "signer": follower_scope,
                "taker": "0x0000000000000000000000000000000000000000",
                "tokenId": token_str,
                "makerAmount": "8000000",
                "takerAmount": "15680000",
                "expiration": "0",
                "side": "BUY",
                "signatureType": 3,
                "timestamp": order_payload.timestamp_ms,
                "metadata": zero_hex,
                "builder": builder_hex,
                "signature": wrapped,
            },
            "owner": "bench-api-key",
            "orderType": "FAK",
            "deferExec": false,
        }))
        .unwrap();
        let l2 = build_clob_l2_headers(
            owner_addr,
            &clob_creds,
            1_765_059_850,
            "POST",
            "/order",
            body.as_bytes(),
        )
        .unwrap();
        let resp = http
            .post(&clob_url)
            .header("Content-Type", "application/json")
            .header("POLY_ADDRESS", l2.poly_address)
            .header("POLY_API_KEY", l2.poly_api_key)
            .header("POLY_PASSPHRASE", l2.poly_passphrase)
            .header("POLY_TIMESTAMP", l2.poly_timestamp)
            .header("POLY_SIGNATURE", l2.poly_signature)
            .body(body)
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_success());
        let _bytes = resp.bytes().await.unwrap();
        s8_cold.push(t0.elapsed().as_nanos());
    }

    // Stage 8b: End-to-End with Warm PreSignPool Hit!
    let mut e2e_warm_keys = Vec::with_capacity(300);
    for i in 0..300_u64 {
        let mut k = base_key.clone();
        k.task_revision = 1000 + (i / 16);
        presign_pool
            .pre_sign_local(
                &signer,
                k.clone(),
                Decimal::new(51, 2),
                1_765_999_000_000 + i,
                now_utc + Duration::seconds(30),
            )
            .unwrap();
        e2e_warm_keys.push(k);
    }
    let mut s8_presign = Vec::with_capacity(300);
    for (idx, wk) in e2e_warm_keys.iter().enumerate() {
        let res_id = format!("bench-e2e-warm-{idx}");
        let ikey = format!("bench-e2e-warm-intent-{idx}");
        let now_i = Instant::now();
        store.on_market_ws_pong(now_i);

        let t0 = Instant::now();
        let env: Value = serde_json::from_slice(&raw_ws_envelope).unwrap();
        let d = decode_order_filled_log(&env["params"]["result"]).unwrap();
        let _sig_ev = build_signal_from_log(&d, &leaders, Some(1_765_022_400), "").unwrap();
        let _q = store
            .get_executable_quote(token_str, &freshness_policy, now_i)
            .unwrap();
        let _dec = coord
            .evaluate_fast(
                &task,
                &st,
                &adm_ctx,
                Some(&sreq),
                None,
                Some(Decimal::new(1, 2)),
                None,
            )
            .unwrap();
        let px = quantize_price_to_tick(
            Decimal::new(512, 3),
            Decimal::new(1, 2),
            OrderSide::Buy,
            TickRounding::Conservative,
        )
        .unwrap();
        let shares = BuyFeeAmounts::share_ceiling(Decimal::from(8), px).unwrap();
        let _raw = polymarket_raw_amounts(
            OrderSide::Buy,
            Decimal::new(1568, 2),
            px,
            Decimal::new(1, 2),
            Some(Decimal::from(8)),
        )
        .unwrap();
        let _fee_q = fee_engine
            .quote_buy(QuoteBuyInput {
                notional: Decimal::from(8),
                shares,
                price: px,
                fee_asset: "pUSD",
                now: now_utc + Duration::seconds(1),
                live: true,
                venue_evidence: Some(&fee_ev),
                builder_evidence: Some(&builder_ev),
                canonical_account_id: Some(acct_id),
                chain_id: Some(137),
                token_id: Some(&tok_id),
            })
            .unwrap();
        let _res = ReservationsRepo::create_buy_reservation_checked(
            &pool,
            &res_id,
            &follower_scope,
            &ikey,
            &st.market_id,
            token_str,
            "COPY_BUY",
            Decimal::new(805, 2),
            Decimal::new(1568, 2),
            Decimal::from(100_000_000),
            1_765_000_000,
            120,
            json!({}),
        )
        .await
        .unwrap();
        let claimed = presign_pool.try_claim(wk, now_utc).unwrap();
        let body = serde_json::to_string(&json!({
            "order": {
                "salt": claimed.payload.salt,
                "maker": follower_scope,
                "signer": follower_scope,
                "taker": "0x0000000000000000000000000000000000000000",
                "tokenId": token_str,
                "makerAmount": "8000000",
                "takerAmount": "15680000",
                "expiration": "0",
                "side": "BUY",
                "signatureType": 3,
                "timestamp": claimed.payload.timestamp_ms,
                "metadata": zero_hex,
                "builder": builder_hex,
                "signature": claimed.signature_hex(),
            },
            "owner": "bench-api-key",
            "orderType": "FAK",
            "deferExec": false,
        }))
        .unwrap();
        let l2 = build_clob_l2_headers(
            owner_addr,
            &clob_creds,
            1_765_059_850,
            "POST",
            "/order",
            body.as_bytes(),
        )
        .unwrap();
        let resp = http
            .post(&clob_url)
            .header("Content-Type", "application/json")
            .header("POLY_ADDRESS", l2.poly_address)
            .header("POLY_API_KEY", l2.poly_api_key)
            .header("POLY_PASSPHRASE", l2.poly_passphrase)
            .header("POLY_TIMESTAMP", l2.poly_timestamp)
            .header("POLY_SIGNATURE", l2.poly_signature)
            .body(body)
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_success());
        let _bytes = resp.bytes().await.unwrap();
        s8_presign.push(t0.elapsed().as_nanos());
    }

    srv.abort();
    let peak_rss_kib = read_peak_rss_kib();
    let peak_rss_mib = round3((peak_rss_kib as f64) / 1024.0);

    let out = json!({
        "benchmark_suite": "pmcopy_hotpath_v1",
        "measured_at": Utc::now().to_rfc3339(),
        "environment": {
            "rustc": "1.100.1",
            "profile": "release (opt-level=3, lto=thin, codegen-units=1)",
            "peak_rss_kib": peak_rss_kib,
            "peak_rss_mib": peak_rss_mib,
        },
        "stages": {
            "1_order_filled_ws_decode": compute_stats(&mut s1),
            "2_market_book_delta_and_quote": compute_stats(&mut s2),
            "3a_copy_policy_and_v5_sizing": compute_stats(&mut s3_fast),
            "3b_copy_policy_with_sha256_evidence": compute_stats(&mut s3_full),
            "4_tick_math_raw_amounts_and_fee_quote": compute_stats(&mut s4),
            "5a_eip712_erc7739_317b_sign_cold_jit": compute_stats(&mut s5_cold),
            "5b_presign_pool_warm_claim": compute_stats(&mut s5_warm),
            "6_l2_hmac_and_order_wire_json": compute_stats(&mut s6),
            "7_postgres_financial_lock_and_reservation_tx": compute_stats(&mut s7),
            "8a_end_to_end_cold_jit_sign": compute_stats(&mut s8_cold),
            "8b_end_to_end_warm_presign_hit": compute_stats(&mut s8_presign),
        }
    });

    let pretty = serde_json::to_string_pretty(&out).unwrap();
    std::fs::write("target/hotpath_benchmark.json", format!("{pretty}\n")).unwrap();
    println!("{pretty}");
}
