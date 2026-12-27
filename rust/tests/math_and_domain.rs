//! Differential golden-vector & property-based verification for Phase 1 & Phase 7
//! (Domain Core & Exact Financial Arithmetic).

use std::path::PathBuf;
use std::str::FromStr;

use chrono::{DateTime, Duration, Utc};
use proptest::prelude::*;
use rust_decimal::Decimal;
use serde::Deserialize;
use uuid::Uuid;

use pmcopy_engine::domain::builder_fee::{
    BuilderFeeEvidence, BuilderFeePolicyBinding, pack_builder_bytes32, unpack_builder_bytes32,
    zero_builder_bytes32,
};
use pmcopy_engine::domain::fees::{
    BuyFeeAmounts, FeeReservationEngine, QuoteBuyInput, VenueFeeCurveEvidence,
};
use pmcopy_engine::domain::orders::{IntentState, ObligationAccounting, OrderLifecycleStatus};
use pmcopy_engine::domain::secrets::{
    ClobOwnerCredentials, REDACTED_MASK, RedactedSecret, redact_json_value,
};
use pmcopy_engine::math::{
    Bytes32, EvmAddress, OrderSide, TickRounding, TokenId, polymarket_raw_amounts,
    quantize_price_to_tick,
};

#[derive(Deserialize)]
struct GoldenVectors {
    tick_quantization: Vec<TickVector>,
    polymarket_raw_amounts: Vec<RawAmountVector>,
    builder_fee: BuilderFeeVector,
    fee_engine: FeeEngineVector,
    crypto: CryptoAddressVector,
}

#[derive(Deserialize)]
struct TickVector {
    price: String,
    tick_size: String,
    side: String,
    rounding: String,
    quantized: Option<String>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct RawAmountVector {
    side: String,
    size: Option<String>,
    cost: Option<String>,
    price: String,
    tick_size: String,
    maker_amount: Option<u64>,
    taker_amount: Option<u64>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct BuilderFeeVector {
    address: String,
    fee_bps_25_bytes32: String,
    fee_free_bytes32: String,
}

#[derive(Deserialize)]
struct FeeEngineVector {
    fee_rate: String,
    max_fee_per_share: String,
    notional: String,
    price: String,
    shares: String,
    venue_fee: String,
    builder_fee: String,
    reserved_cash: String,
    reconcile_known_released: String,
    reconcile_known_retained: String,
    reconcile_unknown_released: String,
    reconcile_unknown_retained: String,
}

#[derive(Deserialize)]
struct CryptoAddressVector {
    owner_address: String,
    create2_uups_wallet: String,
    create2_beacon_wallet: String,
}

fn load_golden() -> GoldenVectors {
    let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    path.push("tests/fixtures/golden_vectors.json");
    let raw = std::fs::read_to_string(&path).expect("read golden_vectors.json");
    serde_json::from_str(&raw).expect("parse golden_vectors.json")
}

#[test]
fn golden_tick_quantization_matches_python_100_percent() {
    let golden = load_golden();
    assert_eq!(golden.tick_quantization.len(), 192);

    for v in &golden.tick_quantization {
        let px = Decimal::from_str_exact(&v.price).expect("price");
        let tick = Decimal::from_str_exact(&v.tick_size).expect("tick");
        let side = OrderSide::from_str(&v.side).expect("side");
        let rounding = match v.rounding.as_str() {
            "conservative" => TickRounding::Conservative,
            "marketable" => TickRounding::Marketable,
            other => panic!("unexpected rounding {other}"),
        };
        let res = quantize_price_to_tick(px, tick, side, rounding);
        match (&v.quantized, &v.error) {
            (Some(expected_str), None) => {
                let actual = res.unwrap_or_else(|e| {
                    panic!(
                        "expected {expected_str} for px={} tick={} side={} mode={:?}, got err {e}",
                        v.price, v.tick_size, v.side, rounding
                    )
                });
                let expected = Decimal::from_str_exact(expected_str).expect("expected dec");
                assert_eq!(
                    actual.normalize(),
                    expected.normalize(),
                    "mismatch for px={} tick={} side={} mode={:?}",
                    v.price,
                    v.tick_size,
                    v.side,
                    rounding
                );
            }
            (None, Some(_)) => {
                assert!(
                    res.is_err(),
                    "expected error for px={} tick={} side={} mode={:?}, got {:?}",
                    v.price,
                    v.tick_size,
                    v.side,
                    rounding,
                    res
                );
            }
            _ => panic!("ambiguous golden vector"),
        }
    }
}

#[test]
fn golden_polymarket_raw_amounts_match_python_100_percent() {
    let golden = load_golden();
    assert_eq!(golden.polymarket_raw_amounts.len(), 270);

    for v in &golden.polymarket_raw_amounts {
        let side = OrderSide::from_str(&v.side).expect("side");
        let size = Decimal::from_str_exact(v.size.as_deref().unwrap_or("10.00")).expect("size");
        let px = Decimal::from_str_exact(&v.price).expect("price");
        let tick = Decimal::from_str_exact(&v.tick_size).expect("tick");
        let cost = v
            .cost
            .as_deref()
            .map(|s| Decimal::from_str_exact(s).expect("cost"));

        let res = polymarket_raw_amounts(side, size, px, tick, cost);
        match (v.maker_amount, v.taker_amount, &v.error) {
            (Some(exp_maker), Some(exp_taker), None) => {
                let actual = res.unwrap_or_else(|e| {
                    panic!(
                        "expected ({exp_maker}, {exp_taker}) for side={} size={:?} cost={:?} px={} tick={}, got {e}",
                        v.side, v.size, v.cost, v.price, v.tick_size
                    )
                });
                assert_eq!(actual.maker_amount, exp_maker);
                assert_eq!(actual.taker_amount, exp_taker);
            }
            (_, _, Some(_)) => {
                assert!(res.is_err());
            }
            _ => panic!("malformed raw_amount vector"),
        }
    }
}

#[test]
fn golden_builder_fee_and_fee_reservation_engine_match_python() {
    let golden = load_golden();
    let addr = EvmAddress::from_str(&golden.builder_fee.address).expect("builder addr");
    let packed = pack_builder_bytes32(addr, 25).expect("pack");
    assert_eq!(packed.to_lower_hex(), golden.builder_fee.fee_bps_25_bytes32);
    assert_eq!(
        zero_builder_bytes32().to_lower_hex(),
        golden.builder_fee.fee_free_bytes32
    );

    let (unpacked_addr, unpacked_bps) = unpack_builder_bytes32(packed);
    assert_eq!(unpacked_addr, addr);
    assert_eq!(unpacked_bps, 25);

    let now: DateTime<Utc> = "2026-12-06T12:00:00Z".parse().expect("now");
    let acct = Uuid::parse_str("11111111-2222-3333-4444-555555555555").expect("uuid");
    let token = TokenId::parse(
        "71321045679252212594626385532706912750332728571942532289631379312455583992563",
    )
    .expect("token");

    let fee_ev = VenueFeeCurveEvidence::new(
        acct,
        token.clone(),
        format!("0x{}", "11".repeat(32)),
        "pUSD",
        Decimal::from_str_exact(&golden.fee_engine.fee_rate).expect("rate"),
        now,
        now + Duration::seconds(25),
        1,
    )
    .expect("venue fee ev");

    assert_eq!(
        fee_ev.maximum_fee_per_share().expect("max fee").normalize(),
        Decimal::from_str_exact(&golden.fee_engine.max_fee_per_share)
            .expect("exp max")
            .normalize()
    );

    let policy = BuilderFeePolicyBinding::new(
        acct,
        137,
        "builder_fee.v1",
        1,
        "policy:test",
        now - Duration::minutes(5),
        now + Duration::hours(1),
    )
    .expect("policy");
    let builder_ev =
        BuilderFeeEvidence::verified_external(addr, 25, 100, "builder:test", Some(policy))
            .expect("builder ev");

    let notional = Decimal::from_str_exact(&golden.fee_engine.notional).expect("notional");
    let price = Decimal::from_str_exact(&golden.fee_engine.price).expect("price");
    let shares = BuyFeeAmounts::share_ceiling(notional, price).expect("ceiling");
    assert_eq!(
        shares.normalize(),
        Decimal::from_str_exact(&golden.fee_engine.shares)
            .expect("exp shares")
            .normalize()
    );

    let quote = FeeReservationEngine::default()
        .quote_buy(QuoteBuyInput {
            notional,
            shares,
            price,
            fee_asset: "pUSD",
            now: now + Duration::seconds(1),
            live: true,
            venue_evidence: Some(&fee_ev),
            builder_evidence: Some(&builder_ev),
            canonical_account_id: Some(acct),
            chain_id: Some(137),
            token_id: Some(&token),
        })
        .expect("quote_buy");

    assert_eq!(
        quote.venue_fee.normalize(),
        Decimal::from_str_exact(&golden.fee_engine.venue_fee)
            .expect("exp venue fee")
            .normalize()
    );
    assert_eq!(
        quote.builder_fee.normalize(),
        Decimal::from_str_exact(&golden.fee_engine.builder_fee)
            .expect("exp builder fee")
            .normalize()
    );
    assert_eq!(
        quote.reserved_cash.normalize(),
        Decimal::from_str_exact(&golden.fee_engine.reserved_cash)
            .expect("exp reserved")
            .normalize()
    );

    let rec_known = quote
        .reconcile(
            Decimal::from(40u32),
            Decimal::from(20u32),
            Some(Decimal::new(12, 2)),
            true,
        )
        .expect("rec known");
    assert!(rec_known.resolved);
    assert_eq!(
        rec_known.released_cash.normalize(),
        Decimal::from_str_exact(&golden.fee_engine.reconcile_known_released)
            .expect("rel")
            .normalize()
    );
    assert_eq!(
        rec_known.retained_cash.normalize(),
        Decimal::from_str_exact(&golden.fee_engine.reconcile_known_retained)
            .expect("ret")
            .normalize()
    );

    // Unknown fee MUST retain full fee buffer rather than treating unknown fee as zero!
    let rec_unknown = quote
        .reconcile(Decimal::from(40u32), Decimal::from(20u32), None, true)
        .expect("rec unknown");
    assert!(!rec_unknown.resolved);
    assert_eq!(
        rec_unknown.released_cash.normalize(),
        Decimal::from_str_exact(&golden.fee_engine.reconcile_unknown_released)
            .expect("unk rel")
            .normalize()
    );
    assert_eq!(
        rec_unknown.retained_cash.normalize(),
        Decimal::from_str_exact(&golden.fee_engine.reconcile_unknown_retained)
            .expect("unk ret")
            .normalize()
    );
}

#[test]
fn evm_eip55_checksum_and_secret_redaction_invariants() {
    let golden = load_golden();
    for expected_checksum in [
        &golden.crypto.owner_address,
        &golden.crypto.create2_uups_wallet,
        &golden.crypto.create2_beacon_wallet,
    ] {
        let parsed = EvmAddress::from_str(&expected_checksum.to_ascii_lowercase()).expect("parse");
        assert_eq!(&parsed.to_checksum_hex(), expected_checksum);
    }

    let secret = RedactedSecret::new("super-secret-value");
    assert_eq!(format!("{secret:?}"), REDACTED_MASK);
    assert_eq!(format!("{secret}"), REDACTED_MASK);
    assert_eq!(
        serde_json::to_string(&secret).expect("ser"),
        format!("\"{REDACTED_MASK}\"")
    );

    // Reject accidental raw EOA private key in CLOB credentials
    let eoa_hex = format!("0x{}", "ab".repeat(32));
    assert!(ClobOwnerCredentials::new("k", eoa_hex.clone(), "p").is_err());

    let mut doc = serde_json::json!({
        "token_id": "12345",
        "order_id": "0xabc",
        "api_key": "sensitive-key",
        "nested": {
            "dsn": "postgresql://user:pass@localhost/db",
            "leak": eoa_hex,
        }
    });
    redact_json_value(&mut doc);
    assert_eq!(doc["token_id"], "12345");
    assert_eq!(doc["order_id"], "0xabc");
    assert_eq!(doc["api_key"], REDACTED_MASK);
    assert_eq!(doc["nested"]["dsn"], REDACTED_MASK);
    assert_eq!(doc["nested"]["leak"], REDACTED_MASK);
}

#[test]
fn order_and_intent_state_machines_enforce_safety_invariants() {
    assert_eq!(
        OrderLifecycleStatus::from_venue_status("unmatched"),
        Some(OrderLifecycleStatus::OrderLive)
    );
    assert!(OrderLifecycleStatus::SubmittedUnconfirmed.requires_reservation_hold());
    assert!(OrderLifecycleStatus::AmbiguousTimeout.requires_reservation_hold());
    assert!(!OrderLifecycleStatus::AutoReleasedAmbiguous.requires_reservation_hold());

    // Terminal states have zero outgoing transitions
    assert!(
        OrderLifecycleStatus::Cancelled
            .transition(OrderLifecycleStatus::OrderLive)
            .is_err()
    );

    let st = IntentState::Idle
        .transition_submitter(IntentState::IntentPending)
        .and_then(|s| s.transition_submitter(IntentState::Submitted))
        .and_then(|s| s.transition_submitter(IntentState::Partial))
        .and_then(|s| s.transition_submitter(IntentState::Partial))
        .and_then(|s| s.transition_submitter(IntentState::Confirming))
        .expect("submitter chain");
    assert!(st.transition_submitter(IntentState::Done).is_err());
    assert_eq!(
        st.finalize_by_reconciler(IntentState::Done)
            .expect("reconciler"),
        IntentState::Done
    );

    let acct = ObligationAccounting {
        ordered_usdc: Decimal::from(25u32),
        settled_usdc: Decimal::from(15u32),
        reserved_usdc: Decimal::ZERO,
        released_usdc: Decimal::from(10u32),
        ordered_shares: Decimal::from(50u32),
        settled_shares: Decimal::from(30u32),
        reserved_shares: Decimal::ZERO,
        released_shares: Decimal::from(20u32),
    };
    acct.verify_conservation().expect("conserved");

    let _zero = Bytes32::ZERO;
}

proptest! {
    #[test]
    fn prop_conservative_tick_never_breaches_price_bound(
        raw_bp in 200u32..9800u32,
        tick_idx in 0usize..6usize,
    ) {
        let ticks = ["0.1", "0.01", "0.005", "0.0025", "0.001", "0.0001"];
        let tick = Decimal::from_str_exact(ticks[tick_idx]).expect("tick");
        let price = Decimal::new(i64::from(raw_bp), 4);

        if let Ok(q_buy) = quantize_price_to_tick(price, tick, OrderSide::Buy, TickRounding::Conservative) {
            prop_assert!(q_buy <= price);
            prop_assert!(q_buy > Decimal::ZERO && q_buy < Decimal::ONE);
            prop_assert_eq!((q_buy % tick).normalize(), Decimal::ZERO);
        }
        if let Ok(q_sell) = quantize_price_to_tick(price, tick, OrderSide::Sell, TickRounding::Conservative) {
            prop_assert!(q_sell >= price);
            prop_assert!(q_sell > Decimal::ZERO && q_sell < Decimal::ONE);
            prop_assert_eq!((q_sell % tick).normalize(), Decimal::ZERO);
        }
    }

    #[test]
    fn prop_polymarket_raw_amounts_preserve_limit_and_floor_prices(
        raw_bp in 1000u32..9000u32,
        tick_idx in 0usize..6usize,
        shares_cents in 500u32..50_000u32,
    ) {
        let ticks = ["0.1", "0.01", "0.005", "0.0025", "0.001", "0.0001"];
        let tick = Decimal::from_str_exact(ticks[tick_idx]).expect("tick");
        let price = Decimal::new(i64::from(raw_bp), 4);
        let size = Decimal::new(i64::from(shares_cents), 2);

        let px_buy = quantize_price_to_tick(price, tick, OrderSide::Buy, TickRounding::Conservative).expect("px_buy");
        let buy = polymarket_raw_amounts(OrderSide::Buy, size, px_buy, tick, None).expect("buy raw");
        // Implied BUY price = maker / taker <= px_buy
        prop_assert!(u128::from(buy.maker_amount) * 10_000u128 <= u128::from(buy.taker_amount) * (px_buy * Decimal::from(10_000u32)).to_string().parse::<u128>().unwrap_or(10_000));

        let px_sell = quantize_price_to_tick(price, tick, OrderSide::Sell, TickRounding::Conservative).expect("px_sell");
        let sell = polymarket_raw_amounts(OrderSide::Sell, size, px_sell, tick, None).expect("sell raw");
        // Implied SELL price = taker / maker >= px_sell
        let implied_sell = Decimal::from(sell.taker_amount) / Decimal::from(sell.maker_amount);
        prop_assert!(implied_sell >= px_sell);
    }
}
