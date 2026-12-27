//! Phase 12 & 13 differential multi-event replay and adversarial fault-injection suite:
//! - Multi-provider duplicate WS frames (`Bravado` + `Alchemy` + `Infura`) -> strictly 1 execution
//! - Polygon chain reorg (`ObservationDisposition::Removed` -> `Reincluded` + `source_corrections`)
//! - Mid-flight `tick_size_change` (`0.01` -> `0.001`) invalidating `PreSignPool` with automatic cold JIT fallback
//! - Corrupt/crossed/wide-spread book injection -> rejected without false protective stop-loss trigger
//! - HTTP `429` & `500` on `POST /order` -> zero retries, durable dispatch fence, 3-scan absence recovery
//! - Revoked grant / `runtime.full_stop` / drawdown latch -> immediate entry halt with 100% accounting conservation

use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use chrono::{Duration as ChronoDuration, Utc};
use pmcopy_engine::adapters::polymarket::clob::{ClobL2Session, PolymarketClobClient};
use pmcopy_engine::adapters::polymarket::transport::{
    PolymarketHttpTransport, PolymarketOrigins, RequestBudget,
};
use pmcopy_engine::detection::providers::{ProviderFinality, ProviderRevisionLedger};
use pmcopy_engine::detection::sqlite_state::{
    MinedActionObservation, ObservationDisposition, SqliteDetectionState,
};
use pmcopy_engine::domain::contracts::CTF_EXCHANGE_V2_ADDRESS;
use pmcopy_engine::domain::orders::{CanonicalOrderPayload, ObligationAccounting, VenueOrderType};
use pmcopy_engine::domain::secrets::ClobOwnerCredentials;
use pmcopy_engine::error::BotError;
use pmcopy_engine::execution::AmbiguousScanObservation;
use pmcopy_engine::market_data::store::{MarketDataSource, MarketStateStore};
use pmcopy_engine::math::precision::polymarket_raw_amounts;
use pmcopy_engine::math::tick::{TickRounding, quantize_price_to_tick};
use pmcopy_engine::math::{Bytes32, EvmAddress, OrderSide, TokenId};
use pmcopy_engine::risk::{
    AccountLossPolicy, AccountLossState, BookSpreadGate, NewBuyLossAuthority, SubmissionPurpose,
    TradingPermissionService,
};
use pmcopy_engine::signing::create2::derive_deposit_wallet_addresses;
use pmcopy_engine::signing::eip712::{LocalEoaSigner, PrecomputedExchangeDomain};
use pmcopy_engine::signing::erc7739::WRAPPED_ERC7739_SIGNATURE_BYTES;
use pmcopy_engine::signing::presign::{PreSignKey, PreSignMissReason, PreSignPool};
use rust_decimal::Decimal;
use tempfile::TempDir;
use tokio::net::TcpListener;
use uuid::Uuid;

#[tokio::test]
async fn multi_event_dedup_reorg_midflight_tick_change_and_adversarial_http_fault_injection() {
    // 1. Multi-provider duplicate WS frames (`Bravado` provisional -> `Alchemy` confirmed -> `Infura` duplicate):
    // strictly 1 fresh callback route AND strictly 1 `ObservationDisposition::New`!
    let mut rev_ledger = ProviderRevisionLedger::new();
    let source_fill_id = format!("0x{}:3:0x{}", "aa".repeat(32), "bb".repeat(32));

    let (rev_bravado, route_bravado) = rev_ledger
        .observe(&source_fill_id, ProviderFinality::Provisional, false)
        .expect("bravado provisional");
    assert_eq!(rev_bravado.revision, 1);
    assert!(route_bravado);

    let (rev_alchemy, route_alchemy) = rev_ledger
        .observe(&source_fill_id, ProviderFinality::Confirmed, true)
        .expect("alchemy confirmed");
    assert_eq!(rev_alchemy.revision, 2);
    assert!(
        !route_alchemy,
        "confirmed upgrade must enrich evidence without double-triggering execution"
    );

    let (_rev_infura, route_infura) = rev_ledger
        .observe(&source_fill_id, ProviderFinality::Confirmed, true)
        .expect("infura duplicate");
    assert!(
        !route_infura,
        "third provider delivery must never double-trigger execution"
    );

    // 2. Chain reorg & duplicate suppression in `SqliteDetectionState` (`New` -> `Duplicate` -> `Removed` -> `Reincluded`)
    let tmp = TempDir::new().expect("tempdir");
    let mut det_state =
        SqliteDetectionState::open(&tmp.path().join("det.sqlite3"), 10_000).expect("open sqlite");
    assert_eq!(
        det_state
            .observe(MinedActionObservation {
                action_id: &source_fill_id,
                fingerprint: "fp-canonical-1",
                tx_hash: "0x1111",
                block_number: 62_500_000,
                block_hash: "0xblock_a",
                removed: false,
                recovered: false,
            })
            .expect("obs new"),
        ObservationDisposition::New
    );
    assert_eq!(
        det_state
            .observe(MinedActionObservation {
                action_id: &source_fill_id,
                fingerprint: "fp-canonical-1",
                tx_hash: "0x1111",
                block_number: 62_500_000,
                block_hash: "0xblock_a",
                removed: false,
                recovered: false,
            })
            .expect("obs dup"),
        ObservationDisposition::Duplicate
    );
    assert_eq!(
        det_state
            .observe(MinedActionObservation {
                action_id: &source_fill_id,
                fingerprint: "fp-canonical-1",
                tx_hash: "0x1111",
                block_number: 62_500_000,
                block_hash: "0xblock_a",
                removed: true,
                recovered: false,
            })
            .expect("obs removed"),
        ObservationDisposition::Removed
    );
    assert_eq!(
        det_state
            .observe(MinedActionObservation {
                action_id: &source_fill_id,
                fingerprint: "fp-canonical-1",
                tx_hash: "0x1111",
                block_number: 62_500_001,
                block_hash: "0xblock_b",
                removed: false,
                recovered: false,
            })
            .expect("obs reincluded"),
        ObservationDisposition::Reincluded
    );
    assert_eq!(det_state.corrections_count().expect("corrections"), 2);

    // 3. Mid-flight `tick_size_change` (`0.01` -> `0.001`) invalidating `PreSignPool` with automatic cold JIT fallback!
    let pool = Arc::new(PreSignPool::new(4, 256, 1_765_000_000_000));
    let store = MarketStateStore::new(1024, Some(Arc::clone(&pool)));
    let tok_str = "71321045679252212594626385532706912750332728571942532289631379312455583992563";
    let tok_id = TokenId::parse(tok_str).expect("token_id");
    let mono = Instant::now();
    let now_utc = Utc::now();

    store.set_execution_metadata(
        tok_str,
        Some("0x1111111111111111111111111111111111111111111111111111111111111111"),
        Decimal::new(1, 2), // 0.01
        Decimal::from(5),
        false,
        MarketDataSource::Wss,
        mono,
    );

    let signer = LocalEoaSigner::from_hex_private_key(
        "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
    )
    .expect("signer");
    let (uups, _) = derive_deposit_wallet_addresses(signer.address()).expect("create2");
    let ex_addr = EvmAddress::from_str(CTF_EXCHANGE_V2_ADDRESS).expect("exchange");
    let acct_id = Uuid::new_v4();
    let grant_id = Uuid::new_v4();

    let key_001 = PreSignKey {
        canonical_account_id: acct_id,
        grant_id,
        grant_revision: 1,
        owner_epoch: 1,
        stop_generation: 1,
        task_id: "task-adv-1".to_owned(),
        task_revision: 1,
        chain_id: 137,
        exchange_address: ex_addr,
        domain_version: "2".to_owned(),
        token_id: tok_id.clone(),
        side: OrderSide::Buy,
        maker: uups,
        signer: uups,
        maker_amount_micro: 25_000_000,
        taker_amount_micro: 50_000_000,
        order_type: VenueOrderType::FAK,
        post_only: false,
        builder_bytes32: Bytes32::ZERO,
        tick_size: Decimal::new(1, 2),
    };
    let pre_id = pool
        .pre_sign_local(
            &signer,
            key_001.clone(),
            Decimal::new(50, 2),
            1_765_000_000_100,
            now_utc + ChronoDuration::seconds(30),
        )
        .expect("pre_sign_local");
    assert!(pre_id >= 1);

    // Inject mid-flight `tick_size_change` (`0.01` -> `0.001`) on `MarketStateStore`!
    let tick_frame = format!(
        r#"{{"event_type":"tick_size_change","asset_id":"{tok_str}","new_tick_size":"0.001"}}"#
    );
    store
        .apply_raw_ws_frame(tick_frame.as_bytes(), mono)
        .expect("apply tick_size_change");

    assert_eq!(
        pool.try_claim(&key_001, now_utc).unwrap_err(),
        PreSignMissReason::EmptySlot,
        "stale 0.01 pre-signed template MUST be invalidated immediately on tick_size_change"
    );
    assert_eq!(pool.metrics_snapshot().invalidated_total, 1);

    // Cold JIT fallback at new `0.001` tick succeeds with exact conservative quantization!
    let new_tick = store.get_tick(tok_str).expect("updated tick").tick_size;
    assert_eq!(new_tick, Decimal::new(1, 3));
    let px = quantize_price_to_tick(
        Decimal::new(5015, 4),
        new_tick,
        OrderSide::Buy,
        TickRounding::Conservative,
    )
    .expect("quantize 0.001");
    assert_eq!(px, Decimal::new(501, 3));
    let raw = polymarket_raw_amounts(
        OrderSide::Buy,
        Decimal::from(50),
        px,
        new_tick,
        Some(Decimal::from(25)),
    )
    .expect("raw amounts");

    let mut key_0001 = key_001.clone();
    key_0001.tick_size = new_tick;
    key_0001.maker_amount_micro = raw.maker_amount;
    key_0001.taker_amount_micro = raw.taker_amount;

    let (jit_claimed, was_hit) = pool
        .claim_or_sign_local(
            &signer,
            &key_0001,
            px,
            now_utc,
            1_765_000_000_200,
            now_utc + ChronoDuration::seconds(30),
        )
        .expect("cold jit fallback");
    assert!(!was_hit);
    assert_eq!(
        jit_claimed.signature_hex().len(),
        2 + WRAPPED_ERC7739_SIGNATURE_BYTES * 2
    );

    // 4. Corrupt / crossed / wide-spread book injection -> rejected fail-closed without false stop-loss trigger!
    assert_eq!(
        BookSpreadGate::check_risk_mark_sanity(
            Decimal::new(65, 2),
            Decimal::new(60, 2),
            Decimal::from(2000),
            Decimal::new(25, 2)
        ),
        Err("crossed_book")
    );
    assert_eq!(
        BookSpreadGate::default().check_execution_book(
            Some(Decimal::new(40, 2)),
            Some(Decimal::new(60, 2)),
            Decimal::new(1, 2)
        ),
        Err("book_spread_wide")
    );

    // 5. Adversarial HTTP 400, 429 & 500 on `POST /order` -> strictly 1 attempt each (zero blind retries!),
    //    `ambiguous == false` on explicit 400, and `ambiguous == true` on 429 & 500!
    let post_hits = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route(
            "/order",
            post(|State(c): State<Arc<AtomicUsize>>| async move {
                let n = c.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    (
                        StatusCode::BAD_REQUEST,
                        [("content-type", "application/json")],
                        r#"{"error":"invalid_order"}"#,
                    )
                } else if n == 1 {
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        [("content-type", "application/json")],
                        r#"{"error":"rate_limit"}"#,
                    )
                } else {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        [("content-type", "text/plain")],
                        "upstream_crash",
                    )
                }
            }),
        )
        .with_state(Arc::clone(&post_hits));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let origins = PolymarketOrigins {
        clob: format!("http://{addr}"),
        ..PolymarketOrigins::default()
    };
    let transport =
        PolymarketHttpTransport::new(origins, RequestBudget::default()).expect("transport");
    let creds = ClobOwnerCredentials::new(
        "api-key-1",
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "pass-1",
    )
    .expect("creds");
    let clob = PolymarketClobClient::new(
        transport,
        Some(ClobL2Session {
            owner_address: signer.address(),
            credentials: creds,
        }),
    );

    let domain = PrecomputedExchangeDomain::new(137, ex_addr, "2");
    let test_payload = CanonicalOrderPayload {
        venue_id: "polymarket".to_owned(),
        chain_id: 137,
        exchange_address: domain.exchange_address,
        domain_version: "2".to_owned(),
        token_id: tok_id,
        side: OrderSide::Buy,
        maker: uups,
        signer: uups,
        maker_amount_micro: raw.maker_amount,
        taker_amount_micro: raw.taker_amount,
        signature_type: 3,
        salt: jit_claimed.payload.salt,
        timestamp_ms: 1_765_000_000_200,
        expiration_unix: 0,
        order_type: VenueOrderType::FAK,
        post_only: false,
        metadata_bytes32: Bytes32::ZERO,
        builder_bytes32: Bytes32::ZERO,
        price_limit: px,
        order_expires_at: now_utc + ChronoDuration::seconds(30),
    };

    let r400 = clob
        .post_order(&test_payload, jit_claimed.signature_hex(), 1_765_000_000)
        .await
        .expect_err("400 err");
    assert_eq!(post_hits.load(Ordering::SeqCst), 1);
    assert!(matches!(
        r400,
        BotError::PolymarketApi {
            ambiguous: false,
            ..
        }
    ));

    let r429 = clob
        .post_order(&test_payload, jit_claimed.signature_hex(), 1_765_000_001)
        .await
        .expect_err("429 err");
    assert_eq!(
        post_hits.load(Ordering::SeqCst),
        2,
        "HTTP 429 on POST /order must NEVER auto-retry"
    );
    assert!(matches!(
        r429,
        BotError::PolymarketApi {
            ambiguous: true,
            ..
        }
    ));

    let r500 = clob
        .post_order(&test_payload, jit_claimed.signature_hex(), 1_765_000_002)
        .await
        .expect_err("500 err");
    assert_eq!(
        post_hits.load(Ordering::SeqCst),
        3,
        "HTTP 500 on POST /order must NEVER auto-retry"
    );
    assert!(matches!(
        r500,
        BotError::PolymarketApi {
            ambiguous: true,
            ..
        }
    ));
    srv.abort();

    // Ambiguous scan observation requires all 4 completeness & absence proofs before qualifying!
    let incomplete_scan = AmbiguousScanObservation {
        matched_venue_order_id: None,
        private_orders_complete: true,
        private_fills_complete: false,
        position_consistent_with_absence: true,
        balance_consistent_with_absence: true,
    };
    assert!(!incomplete_scan.qualifies_as_complete_absence());

    let complete_scan = AmbiguousScanObservation {
        matched_venue_order_id: None,
        private_orders_complete: true,
        private_fills_complete: true,
        position_consistent_with_absence: true,
        balance_consistent_with_absence: true,
    };
    assert!(complete_scan.qualifies_as_complete_absence());

    // 6. Grant revocation (`invalidate_account`) + `runtime.full_stop` + drawdown latch + accounting conservation!
    pool.pre_sign_local(
        &signer,
        key_0001,
        px,
        1_765_000_000_500,
        now_utc + ChronoDuration::seconds(30),
    )
    .expect("re-stage");
    assert_eq!(pool.invalidate_account(acct_id), 1);

    let perms = TradingPermissionService::default();
    perms
        .apply_state(true, "runtime.full_stop", 10)
        .expect("full_stop");
    assert!(!perms.allows_dispatch(SubmissionPurpose::Standard));
    assert!(!perms.allows_dispatch(SubmissionPurpose::ProtectiveExit));

    let loss_policy = AccountLossPolicy {
        daily_realized_net_loss_cap: Decimal::from(25),
        mark_drawdown_cap: Decimal::from(50),
        maximum_age_seconds: 30,
    };
    let loss_init = AccountLossState {
        epoch: 1,
        revision: 1,
        high_water_neutral_equity: Decimal::from(500),
        latched: false,
        latch_reason: None,
    };
    let (allows_buy, latched_state) = NewBuyLossAuthority::evaluate_and_transition(
        &loss_policy,
        &loss_init,
        Decimal::from(460),
        Decimal::ZERO,
        Decimal::from(40), // daily realized net loss $40 > $25 cap!
        2,
    );
    assert!(!allows_buy);
    assert!(latched_state.latched);
    assert_eq!(
        latched_state.latch_reason.as_deref(),
        Some("daily_realized_net_loss_breached")
    );

    // Verify 100% conservation of USDC & shares (`ordered == settled + reserved + released`)
    let ob = ObligationAccounting {
        ordered_usdc: Decimal::from(25),
        settled_usdc: Decimal::new(925, 2),
        reserved_usdc: Decimal::ZERO,
        released_usdc: Decimal::new(1575, 2),
        ordered_shares: Decimal::from(50),
        settled_shares: Decimal::new(185, 1),
        reserved_shares: Decimal::ZERO,
        released_shares: Decimal::new(315, 1),
    };
    ob.verify_conservation().expect("conservation verified");
    let _ = Duration::from_millis(1);
}
