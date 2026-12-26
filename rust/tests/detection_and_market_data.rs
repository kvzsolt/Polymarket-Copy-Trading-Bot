//! Differential & fixture verification for Phase 5 (Multipath Source Detection & `MarketStateStore`).

use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::AHashSet;
use alloy_primitives::{Address, B256, Bytes, U256};
use alloy_sol_types::SolCall;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;

use pmcopy_engine::detection::calldata::{
    MATCH_ORDERS_SELECTOR, SAFE_EXEC_TRANSACTION_SELECTOR, SolOrder,
    SourceTransactionCalldataDecoder, execTransactionCall, find_watched_wallets, matchOrdersCall,
};
use pmcopy_engine::detection::order_filled::{
    LeaderSellScopeGuard, build_signal_from_log, decode_order_filled_log,
    log_subscription_params_for_watched,
};
use pmcopy_engine::detection::providers::{
    ProviderFinality, ProviderRevisionLedger, plan_bounded_log_recovery,
};
use pmcopy_engine::detection::sqlite_state::{
    MinedActionObservation, ObservationDisposition, SourceBarrier, SourceEventToken,
    SqliteDetectionState,
};
use pmcopy_engine::domain::contracts::CTF_EXCHANGE_V2_ADDRESS;
use pmcopy_engine::market_data::decoder::MarketBookDecoder;
use pmcopy_engine::market_data::store::{
    MarketDataSource, MarketFreshnessPolicy, MarketStateStore,
};
use pmcopy_engine::math::EvmAddress;

#[derive(Deserialize)]
struct GoldenDetectionRoot {
    onchain_order_filled: GoldenOrderFilled,
}

#[derive(Deserialize)]
struct GoldenOrderFilled {
    raw_log: Value,
    order_hash: String,
    maker: String,
    taker: String,
    maker_side: u8,
    token_id: String,
    maker_amount_filled: u128,
    taker_amount_filled: u128,
    fee: u128,
    builder: String,
    signal_side: String,
    signal_price: String,
    signal_size_shares: String,
    signal_usdc_notional: String,
}

fn fixture_path(rel: &str) -> PathBuf {
    let mut p = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    p.push("tests/fixtures");
    p.push(rel);
    p
}

/// Polygon tx of 2026-12-23: one market BUY of 1,000 shares filled by four resting orders on
/// the opposite outcome. The chain emits five `OrderFilled` logs, and the four maker logs name
/// the buyer as `taker`.
#[test]
fn one_leader_market_order_against_four_makers_is_one_signal() {
    let raw = std::fs::read_to_string(fixture_path("bravado/receipt_order_filled_logs.json"))
        .expect("read receipt logs");
    let logs: Vec<Value> = serde_json::from_str(&raw).expect("parse receipt logs");
    assert_eq!(logs.len(), 5);
    let leader =
        EvmAddress::from_str("0xcf070b9ed273abd6185a4253713ce8e64c0ec770").expect("leader");
    let watched = AHashSet::from_iter([leader]);
    let signals: Vec<_> = logs
        .iter()
        .map(|log| decode_order_filled_log(log).expect("decode live log"))
        .filter_map(|log| build_signal_from_log(&log, &watched, None, ""))
        .collect();

    let seen: Vec<_> = signals
        .iter()
        .map(|s| (s.side.as_wire_str(), s.size.normalize().to_string()))
        .collect();
    assert_eq!(seen, [("BUY", "1000".to_owned())]);
    assert_eq!(signals[0].usdc_size.normalize().to_string(), "54.52");
}

/// A resting order of the leader is still copied, from the maker log it owns.
#[test]
fn a_leader_maker_fill_is_attributed_to_the_order_it_owns() {
    let raw = std::fs::read_to_string(fixture_path("bravado/receipt_order_filled_logs.json"))
        .expect("read receipt logs");
    let logs: Vec<Value> = serde_json::from_str(&raw).expect("parse receipt logs");
    let first = decode_order_filled_log(&logs[0]).expect("decode live log");
    let watched = AHashSet::from_iter([first.maker]);
    let owned = logs
        .iter()
        .filter_map(decode_order_filled_log)
        .filter_map(|log| build_signal_from_log(&log, &watched, None, ""))
        .collect::<Vec<_>>();
    assert_eq!(owned.len(), 1);
    assert_eq!(owned[0].order_hash, Some(first.order_hash));
    assert_eq!(owned[0].size, Decimal::from(50));
}

#[test]
fn golden_order_filled_v2_and_leader_sell_scope_guard_parity() {
    let raw = std::fs::read_to_string(fixture_path("golden_vectors.json")).expect("read golden");
    let root: GoldenDetectionRoot = serde_json::from_str(&raw).expect("parse golden");
    let g = root.onchain_order_filled;

    let decoded = decode_order_filled_log(&g.raw_log).expect("decode OrderFilled V2");
    assert_eq!(decoded.order_hash.to_lower_hex(), g.order_hash);
    assert_eq!(decoded.maker.to_lower_hex(), g.maker);
    assert_eq!(decoded.taker.to_lower_hex(), g.taker);
    assert_eq!(decoded.maker_side, g.maker_side);
    assert_eq!(decoded.token_id, g.token_id);
    assert_eq!(decoded.maker_amount_filled, g.maker_amount_filled);
    assert_eq!(decoded.taker_amount_filled, g.taker_amount_filled);
    assert_eq!(decoded.fee, g.fee);
    assert_eq!(decoded.builder.to_lower_hex(), g.builder);

    let mut watched = AHashSet::new();
    let leader = EvmAddress::from_str(&g.maker).expect("leader");
    watched.insert(leader);
    let sig = build_signal_from_log(&decoded, &watched, Some(1_765_022_400), "").expect("signal");
    assert_eq!(sig.side.as_wire_str(), g.signal_side);
    assert_eq!(
        sig.price.normalize(),
        Decimal::from_str_exact(&g.signal_price)
            .expect("px")
            .normalize()
    );
    assert_eq!(
        sig.size.normalize(),
        Decimal::from_str_exact(&g.signal_size_shares)
            .expect("sz")
            .normalize()
    );
    assert_eq!(
        sig.usdc_size.normalize(),
        Decimal::from_str_exact(&g.signal_usdc_notional)
            .expect("usdc")
            .normalize()
    );

    // Subscription builder: empty roster -> 0 subs; non-empty -> 2 role subs (maker + taker)
    assert!(log_subscription_params_for_watched(&[]).is_empty());
    assert_eq!(log_subscription_params_for_watched(&[leader]).len(), 2);

    // LeaderSellScopeGuard: missing prefill proof -> 0.15 emergency fraction + BUY scope pause!
    let guard = LeaderSellScopeGuard::new();
    let degraded = guard.resolve_sell_fraction(leader, &g.token_id, Decimal::from(20u32), None);
    assert_eq!(degraded.fraction, Decimal::new(15, 2));
    assert!(degraded.degraded_scope_latched);
    assert!(guard.is_buy_paused(leader, &g.token_id));

    // Subsequent receipt-proven event clears the BUY scope pause!
    let proven = guard.resolve_sell_fraction(
        leader,
        &g.token_id,
        Decimal::from(25u32),
        Some(Decimal::from(100u32)),
    );
    assert_eq!(proven.fraction, Decimal::new(25, 2));
    assert!(!guard.is_buy_paused(leader, &g.token_id));
}

#[test]
fn match_orders_and_safe_exec_transaction_calldata_decoding_and_delegatecall_rejection() {
    assert_eq!(MATCH_ORDERS_SELECTOR, [0x3c, 0x2b, 0x43, 0x99]);
    assert_eq!(SAFE_EXEC_TRANSACTION_SELECTOR, [0x6a, 0x76, 0x12, 0x02]);

    let exchange = EvmAddress::from_str(CTF_EXCHANGE_V2_ADDRESS).expect("ex");
    let safe_addr =
        EvmAddress::from_str("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").expect("safe");
    let leader =
        EvmAddress::from_str("0x7777777777777777777777777777777777777777").expect("leader");
    let other = EvmAddress::from_str("0x8888888888888888888888888888888888888888").expect("other");

    let taker_order = SolOrder {
        salt: U256::from(1u64),
        maker: Address::from_slice(other.as_bytes()),
        signer: Address::from_slice(other.as_bytes()),
        tokenId: U256::from(999u64),
        makerAmount: U256::from(10_000_000u64),
        takerAmount: U256::from(20_000_000u64),
        side: 0,
        signatureType: 3,
        timestamp: U256::from(1_765_000_000_000u64),
        metadata: B256::ZERO,
        builder: B256::ZERO,
        signature: Bytes::from_static(&[0x11, 0x22]),
    };
    let maker_order = SolOrder {
        salt: U256::from(2u64),
        maker: Address::from_slice(leader.as_bytes()),
        signer: Address::from_slice(leader.as_bytes()),
        tokenId: U256::from(999u64),
        makerAmount: U256::from(20_000_000u64),
        takerAmount: U256::from(10_000_000u64),
        side: 1,
        signatureType: 3,
        timestamp: U256::from(1_765_000_000_000u64),
        metadata: B256::ZERO,
        builder: B256::ZERO,
        signature: Bytes::from_static(&[0x33, 0x44]),
    };

    let inner_call = matchOrdersCall {
        conditionId: B256::repeat_byte(0xab),
        takerOrder: taker_order,
        makerOrders: vec![maker_order],
        takerFillAmount: U256::from(10_000_000u64),
        makerFillAmounts: vec![U256::from(20_000_000u64)],
        takerFeeAmount: U256::ZERO,
        makerFeeAmounts: vec![U256::ZERO],
    };
    let inner_bytes = inner_call.abi_encode();

    let decoder = SourceTransactionCalldataDecoder::new([exchange]);

    // 1. Direct matchOrders call
    let direct = decoder.decode(exchange, &inner_bytes).expect("direct");
    assert!(direct.safe_address.is_none());
    let mut watched = AHashSet::new();
    watched.insert(leader);
    let matches = find_watched_wallets(&direct.match_orders, &watched);
    assert_eq!(matches.len(), 1);
    assert!(matches[0].is_maker_order);
    assert_eq!(matches[0].maker_side, 1);

    // 2. Gnosis Safe execTransaction (`operation == 0` Call)
    let safe_call = execTransactionCall {
        to: Address::from_slice(exchange.as_bytes()),
        value: U256::ZERO,
        data: Bytes::from(inner_bytes.clone()),
        operation: 0,
        safeTxGas: U256::ZERO,
        baseGas: U256::ZERO,
        gasPrice: U256::ZERO,
        gasToken: Address::ZERO,
        refundReceiver: Address::ZERO,
        signatures: Bytes::from_static(&[0x55]),
    };
    let wrapped = decoder
        .decode(safe_addr, &safe_call.abi_encode())
        .expect("safe wrapped");
    assert_eq!(wrapped.safe_address, Some(safe_addr));
    assert_eq!(wrapped.exchange_address, exchange);

    // 3. DelegateCall (`operation == 1`) MUST be rejected!
    let mut bad_safe = safe_call;
    bad_safe.operation = 1;
    assert!(decoder.decode(safe_addr, &bad_safe.abi_encode()).is_none());
}

#[test]
fn revision_ledger_sqlite_reorg_dispositions_and_source_barrier() {
    // 1. ProviderRevisionLedger (`revision == 1` routes, `revision > 1` evidence-only, no downgrade)
    let mut ledger = ProviderRevisionLedger::new();
    let (r1, route1) = ledger
        .observe("fill-1", ProviderFinality::Provisional, false)
        .expect("r1");
    assert_eq!(r1.revision, 1);
    assert!(route1);

    let (r2, route2) = ledger
        .observe("fill-1", ProviderFinality::Confirmed, true)
        .expect("r2");
    assert_eq!(r2.revision, 2);
    assert!(!route2); // revision 2 does NOT double-trigger fresh callback!
    assert_eq!(
        r2.correction_reason,
        Some("preconfirmation_estimate_replaced_by_confirmed")
    );
    // Downgrade Confirmed -> Provisional rejected!
    assert!(
        ledger
            .observe("fill-1", ProviderFinality::Provisional, false)
            .is_err()
    );

    // 2. Bounded recovery planner
    let wins = plan_bounded_log_recovery(100, 125, 5, 50, 15).expect("plan");
    assert_eq!(wins.len(), 3);
    assert_eq!(wins[0].from_block, 95);
    assert_eq!(wins[2].to_block, 125);
    assert!(plan_bounded_log_recovery(100, 200, 5, 50, 15).is_err());

    // 3. SqliteDetectionState dispositions (`New`, `Duplicate`, `Removed`, `Reincluded`, `Recovered`)
    let tmp = tempfile::tempdir().expect("tmp");
    let mut state =
        SqliteDetectionState::open(&tmp.path().join("det.sqlite3"), 10_000).expect("open");

    let d1 = state
        .observe(MinedActionObservation {
            action_id: "act-1",
            fingerprint: "fp-1",
            tx_hash: "0xaa",
            block_number: 100,
            block_hash: "0xb1",
            removed: false,
            recovered: false,
        })
        .expect("obs1");
    assert_eq!(d1, ObservationDisposition::New);

    let d2 = state
        .observe(MinedActionObservation {
            action_id: "act-1",
            fingerprint: "fp-1",
            tx_hash: "0xaa",
            block_number: 100,
            block_hash: "0xb1",
            removed: false,
            recovered: false,
        })
        .expect("obs2");
    assert_eq!(d2, ObservationDisposition::Duplicate);

    let d3 = state
        .observe(MinedActionObservation {
            action_id: "act-1",
            fingerprint: "fp-1",
            tx_hash: "0xaa",
            block_number: 100,
            block_hash: "0xb1",
            removed: true,
            recovered: false,
        })
        .expect("obs3");
    assert_eq!(d3, ObservationDisposition::Removed);

    // Reorg reinclusion in new block `0xb2` -> `Reincluded` (suppressed from double-copying!)
    let d4 = state
        .observe(MinedActionObservation {
            action_id: "act-1",
            fingerprint: "fp-1",
            tx_hash: "0xaa",
            block_number: 101,
            block_hash: "0xb2",
            removed: false,
            recovered: false,
        })
        .expect("obs4");
    assert_eq!(d4, ObservationDisposition::Reincluded);
    assert_eq!(state.corrections_count().expect("corr"), 2);

    // Altered fingerprint aborts with conflict!
    assert!(
        state
            .observe(MinedActionObservation {
                action_id: "act-1",
                fingerprint: "TAMPERED",
                tx_hash: "0xaa",
                block_number: 101,
                block_hash: "0xb2",
                removed: false,
                recovered: false,
            })
            .is_err()
    );

    // 4. SourceBarrier post-commit replay fence
    let barrier = SourceBarrier {
        request_id: "req-1".to_owned(),
        generation: 7,
        raw_sequence: 50,
    };
    assert_eq!(
        barrier.verify_event_admissible(
            true,
            true,
            &SourceEventToken {
                generation: 7,
                sequence: 50,
                is_live: true
            }
        ),
        Err("source_pre_activation")
    );
    assert!(
        barrier
            .verify_event_admissible(
                true,
                true,
                &SourceEventToken {
                    generation: 7,
                    sequence: 51,
                    is_live: true
                }
            )
            .is_ok()
    );
}

#[test]
fn market_wss_fixtures_quiet_stream_continuity_and_conflict_dirtying() {
    for fname in [
        "market_wss/book_docs_shape.json",
        "market_wss/book_live_one_sided_asks.json",
        "market_wss/price_change_live_nested.json",
        "market_wss/best_bid_ask_live.json",
        "market_wss/last_trade_price_docs_shape.json",
        "market_wss/tick_size_change_docs_shape.json",
        "market_wss/new_market_docs_shape.json",
        "market_wss/market_resolved_docs_shape.json",
    ] {
        let bytes = std::fs::read(fixture_path(fname)).unwrap_or_else(|_| panic!("read {fname}"));
        let decoded = MarketBookDecoder::decode_frame(&bytes)
            .unwrap_or_else(|e| panic!("decode {fname} failed: {e}"));
        assert!(!decoded.is_empty(), "empty events for {fname}");
    }

    let store = MarketStateStore::new(5000, None);
    let t0 = Instant::now();
    let tok = "token-alpha".to_owned();
    store.begin_market_stream(std::slice::from_ref(&tok), t0);

    let book_frame = br#"{
        "event_type":"book",
        "asset_id":"token-alpha",
        "market":"0x1111111111111111111111111111111111111111111111111111111111111111",
        "bids":[{"price":"0.48","size":"100"},{"price":"0.49","size":"200"}],
        "asks":[{"price":"0.51","size":"150"},{"price":"0.52","size":"300"}],
        "tick_size":"0.01"
    }"#;
    store
        .apply_raw_ws_frame(book_frame, t0)
        .expect("apply book");

    let policy = MarketFreshnessPolicy::default();
    let q_fresh = store
        .get_executable_quote(&tok, &policy, t0 + Duration::from_millis(500))
        .expect("fresh quote");
    assert_eq!(q_fresh.best_bid, Decimal::new(49, 2));
    assert_eq!(q_fresh.best_ask, Decimal::new(51, 2));
    assert_eq!(q_fresh.source, MarketDataSource::Wss);

    // 10s later with fresh inbound PONG (within 20s): quiet_stream keeps unchanged WSS book executable!
    let t_quiet = t0 + Duration::from_secs(10);
    store.on_market_ws_pong(t0 + Duration::from_secs(8));
    let st_snap = store.snapshot_state(&tok).expect("snap");
    let freshness = store.evaluate_freshness(
        &st_snap,
        st_snap.quote_source,
        st_snap.last_quote_at,
        &policy,
        t_quiet,
    );
    assert!(freshness.current && freshness.quiet);
    assert_eq!(freshness.reason, "quiet_stream");

    // 25s silence (> 20s) fails closed with `stream_silent`!
    assert_eq!(
        store
            .get_executable_quote(&tok, &policy, t0 + Duration::from_secs(30))
            .unwrap_err(),
        "stream_silent"
    );

    // Restore liveness, then send conflicting `best_bid_ask` -> marks `dirty = true`!
    let t2 = t0 + Duration::from_secs(31);
    store.on_market_ws_pong(t2);
    let conflict_bba = br#"{"event_type":"best_bid_ask","asset_id":"token-alpha","best_bid":"0.45","best_ask":"0.51"}"#;
    store
        .apply_raw_ws_frame(conflict_bba, t2)
        .expect("conflict bba");
    assert_eq!(
        store.get_executable_quote(&tok, &policy, t2).unwrap_err(),
        "market_dirty"
    );

    // Anti-masquerade: `tick_size_change` on a cold token NEVER sets `book_source` or `quote_source` to `Wss`!
    let tick_chg =
        br#"{"event_type":"tick_size_change","asset_id":"cold-tok","new_tick_size":"0.001"}"#;
    store.apply_raw_ws_frame(tick_chg, t2).expect("tick change");
    let cold_st = store.snapshot_state("cold-tok").expect("cold");
    assert_eq!(cold_st.tick_source, MarketDataSource::Wss);
    assert_eq!(cold_st.book_source, MarketDataSource::Unknown);
    assert_eq!(cold_st.quote_source, MarketDataSource::Unknown);
    assert!(cold_st.dirty);

    let _arc_check: Option<Arc<()>> = None;
}
