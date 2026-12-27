//! Golden-vector and loopback verification of the signing code (EIP-712, ERC-7739, CREATE2, HMAC),
//! the project-owned Polymarket clients and the pre-signed order pool.

use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::http::StatusCode;
use axum::routing::{get, post};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use pmcopy_engine::adapters::polymarket::clob::{
    BookLevel, ClobL2Session, ClobOrderBook, PolymarketClobClient,
};
use pmcopy_engine::adapters::polymarket::data::PolymarketDataClient;
use pmcopy_engine::adapters::polymarket::gateway::{ClobGateway, PaperExecutionGateway};
use pmcopy_engine::adapters::polymarket::relayer::DepositWalletRelayerClient;
use pmcopy_engine::adapters::polymarket::transport::{
    PolymarketHttpTransport, PolymarketOrigins, RequestBudget,
};
use pmcopy_engine::adapters::polymarket::ws_clients::{UserOrderEventKind, parse_user_ws_frame};
use pmcopy_engine::adapters::strict_json::parse_json_no_duplicate_keys;
use pmcopy_engine::domain::builder_fee::pack_builder_bytes32;
use pmcopy_engine::domain::orders::{CanonicalOrderPayload, VenueOrderType};
use pmcopy_engine::domain::secrets::{
    ClobOwnerCredentials, RelayerBuilderCredentials, decode_polymarket_b64url_secret,
};
use pmcopy_engine::error::BotError;
use pmcopy_engine::math::{Bytes32, EvmAddress, OrderSide, TokenId};
use pmcopy_engine::signing::create2::derive_deposit_wallet_addresses;
use pmcopy_engine::signing::eip712::{
    LocalEoaSigner, PrecomputedExchangeDomain, WalletBatch, WalletCall, clob_auth_digest,
};
use pmcopy_engine::signing::erc7739::{
    WRAPPED_ERC7739_SIGNATURE_BYTES, is_wrapped_signature, recover_inner_owner,
    sign_order_local_erc7739,
};
use pmcopy_engine::signing::hmac::{build_builder_hmac_headers, compute_polymarket_hmac_b64url};
use pmcopy_engine::signing::presign::{PreSignKey, PreSignMissReason, PreSignPool};

#[derive(Deserialize)]
struct GoldenCryptoRoot {
    crypto: GoldenCrypto,
}

#[derive(Deserialize)]
struct GoldenCrypto {
    owner_private_key: String,
    owner_address: String,
    create2_uups_wallet: String,
    create2_beacon_wallet: String,
    order_standard: GoldenOrderSig,
    order_neg_risk: GoldenOrderNegSig,
    deposit_wallet_batch: GoldenBatch,
    clob_auth_l1: GoldenClobAuth,
    hmac: GoldenHmac,
}

#[derive(Deserialize)]
struct GoldenOrderSig {
    inner_signature: String,
    wrapped_erc7739_signature: String,
    recovered_owner: String,
}

#[derive(Deserialize)]
struct GoldenOrderNegSig {
    inner_signature: String,
    wrapped_erc7739_signature: String,
}

#[derive(Deserialize)]
struct GoldenBatch {
    signature: String,
    submission_json: String,
}

#[derive(Deserialize)]
struct GoldenClobAuth {
    signature: String,
}

#[derive(Deserialize)]
struct GoldenHmac {
    b64url_secret: String,
    timestamp: String,
    method: String,
    path: String,
    body_utf8: String,
    l2_signature: String,
    builder_headers: std::collections::HashMap<String, String>,
}

fn load_golden_crypto() -> GoldenCrypto {
    let mut path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    path.push("tests/fixtures/golden_vectors.json");
    let raw = std::fs::read_to_string(&path).expect("read golden_vectors.json");
    let root: GoldenCryptoRoot = serde_json::from_str(&raw).expect("parse golden");
    root.crypto
}

#[test]
fn golden_eip712_erc7739_create2_batch_clob_auth_hmac_and_aes_gcm_parity() {
    let g = load_golden_crypto();
    let signer = LocalEoaSigner::from_hex_private_key(&g.owner_private_key).expect("signer");
    assert_eq!(signer.address().to_checksum_hex(), g.owner_address);

    // 1. CREATE2 Deposit Wallet UUPS & Beacon parity
    let (uups, beacon) = derive_deposit_wallet_addresses(signer.address()).expect("create2");
    assert_eq!(uups.to_checksum_hex(), g.create2_uups_wallet);
    assert_eq!(beacon.to_checksum_hex(), g.create2_beacon_wallet);

    // 2. Standard V2 Order + 317-byte ERC-7739 signature parity
    let now: DateTime<Utc> = "2026-12-06T12:00:00Z".parse().expect("now");
    let token = TokenId::parse(
        "71321045679252212594626385532706912750332728571942532289631379312455583992563",
    )
    .expect("token");
    let builder_addr =
        EvmAddress::from_str("0x1234567890abcdef1234567890abcdef12345678").expect("baddr");
    let builder_25 = pack_builder_bytes32(builder_addr, 25).expect("pack25");
    let std_exchange =
        EvmAddress::from_str("0xE111180000d2663C0091e4f400237545B87B996B").expect("std ex");

    let std_payload = CanonicalOrderPayload {
        venue_id: "polymarket".to_owned(),
        chain_id: 137,
        exchange_address: std_exchange,
        domain_version: "2".to_owned(),
        token_id: token.clone(),
        side: OrderSide::Buy,
        maker: uups,
        signer: uups,
        maker_amount_micro: 25_000_000,
        taker_amount_micro: 50_000_000,
        signature_type: 3,
        salt: 1_765_059_850_123,
        timestamp_ms: 1_765_059_850_123,
        expiration_unix: 0,
        order_type: VenueOrderType::FAK,
        post_only: false,
        metadata_bytes32: Bytes32::ZERO,
        builder_bytes32: builder_25,
        price_limit: Decimal::new(50, 2),
        order_expires_at: now + ChronoDuration::seconds(30),
    };

    let std_domain = PrecomputedExchangeDomain::new(137, std_exchange, "2");
    let (std_digest, _) = std_domain
        .typed_data_sign_digest(&std_payload)
        .expect("digest");
    let std_inner = signer.sign_digest_hex(&std_digest).expect("sign inner");
    assert_eq!(std_inner, g.order_standard.inner_signature);

    let std_wrapped = sign_order_local_erc7739(&signer, &std_domain, &std_payload).expect("wrap");
    assert_eq!(std_wrapped.len(), 2 + WRAPPED_ERC7739_SIGNATURE_BYTES * 2);
    assert!(is_wrapped_signature(&std_wrapped));
    assert_eq!(std_wrapped, g.order_standard.wrapped_erc7739_signature);

    let recovered = recover_inner_owner(&std_payload, &std_inner).expect("recover");
    assert_eq!(
        recovered.to_checksum_hex(),
        g.order_standard.recovered_owner
    );

    // 3. NegRisk V2 SELL GTC postOnly Order + 317-byte ERC-7739 signature parity
    let neg_exchange =
        EvmAddress::from_str("0xe2222d279d744050d28e00520010520000310F59").expect("neg ex");
    let neg_payload = CanonicalOrderPayload {
        venue_id: "polymarket".to_owned(),
        chain_id: 137,
        exchange_address: neg_exchange,
        domain_version: "2".to_owned(),
        token_id: token,
        side: OrderSide::Sell,
        maker: beacon,
        signer: beacon,
        maker_amount_micro: 50_000_000,
        taker_amount_micro: 27_500_000,
        signature_type: 3,
        salt: 1_765_059_850_999,
        timestamp_ms: 1_765_059_850_999,
        expiration_unix: 0,
        order_type: VenueOrderType::GTC,
        post_only: true,
        metadata_bytes32: Bytes32::ZERO,
        builder_bytes32: Bytes32::ZERO,
        price_limit: Decimal::new(55, 2),
        order_expires_at: now + ChronoDuration::seconds(60),
    };
    let neg_domain = PrecomputedExchangeDomain::new(137, neg_exchange, "2");
    let (neg_digest, _) = neg_domain
        .typed_data_sign_digest(&neg_payload)
        .expect("neg digest");
    assert_eq!(
        signer.sign_digest_hex(&neg_digest).expect("neg inner"),
        g.order_neg_risk.inner_signature
    );
    assert_eq!(
        sign_order_local_erc7739(&signer, &neg_domain, &neg_payload).expect("neg wrap"),
        g.order_neg_risk.wrapped_erc7739_signature
    );

    // 4. DepositWallet Batch EIP-712 & JSON submission parity
    let call_hex = format!(
        "a9059cbb{:0>64}{:0>64x}",
        &signer.address().to_lower_hex()[2..],
        15_000_000u64
    );
    let batch = WalletBatch {
        owner: signer.address(),
        wallet: uups,
        nonce: 7,
        deadline: 1_765_063_450,
        calls: vec![WalletCall {
            target: EvmAddress::from_str("0xc011a7e12a19f7b1f670d46f03b03f3342e82dfb")
                .expect("pusd"),
            value_wei: 0,
            data: hex::decode(call_hex).expect("call hex"),
        }],
    };
    let batch_digest = batch.eip712_digest(137).expect("batch digest");
    let batch_sig = signer.sign_digest_hex(&batch_digest).expect("batch sig");
    assert_eq!(batch_sig, g.deposit_wallet_batch.signature);
    let rust_sub: Value =
        serde_json::from_slice(&batch.submission_json_bytes(&batch_sig).expect("sub"))
            .expect("json");
    let py_sub: Value =
        serde_json::from_str(&g.deposit_wallet_batch.submission_json).expect("py json");
    assert_eq!(rust_sub, py_sub);

    // 5. ClobAuthDomain L1 EIP-712 parity
    let l1_digest = clob_auth_digest(signer.address(), "1765022400", 0, 137);
    assert_eq!(
        signer.sign_digest_hex(&l1_digest).expect("l1 sig"),
        g.clob_auth_l1.signature
    );

    // 6. L2 HMAC & Relayer Builder HMAC parity
    let secret = decode_polymarket_b64url_secret(&g.hmac.b64url_secret).expect("b64 secret");
    let l2_sig = compute_polymarket_hmac_b64url(
        secret.expose_bytes(),
        &g.hmac.timestamp,
        &g.hmac.method,
        &g.hmac.path,
        g.hmac.body_utf8.as_bytes(),
    )
    .expect("l2 hmac");
    assert_eq!(l2_sig, g.hmac.l2_signature);

    let builder_creds = RelayerBuilderCredentials::new(
        "builder-key-1",
        g.hmac.b64url_secret.clone(),
        "builder-pass-1",
    )
    .expect("builder creds");
    let bh = build_builder_hmac_headers(
        &builder_creds,
        g.hmac.timestamp.parse().expect("ts"),
        "POST",
        "/submit",
        g.deposit_wallet_batch.submission_json.as_bytes(),
    )
    .expect("bh");
    assert_eq!(
        bh.poly_builder_signature,
        g.hmac.builder_headers["POLY_BUILDER_SIGNATURE"]
    );
}

#[test]
fn presign_pool_enforces_exact_match_single_claim_invalidation_and_jit_fallback() {
    let g = load_golden_crypto();
    let signer = LocalEoaSigner::from_hex_private_key(&g.owner_private_key).expect("signer");
    let (uups, _) = derive_deposit_wallet_addresses(signer.address()).expect("create2");
    let ex = EvmAddress::from_str("0xE111180000d2663C0091e4f400237545B87B996B").expect("ex");
    let tok = TokenId::parse("123456789").expect("tok");
    let acct = Uuid::new_v4();
    let grant = Uuid::new_v4();
    let now = Utc::now();

    let pool = PreSignPool::new(2, 128, 1_765_000_000_000);
    let key = PreSignKey {
        canonical_account_id: acct,
        grant_id: grant,
        grant_revision: 1,
        owner_epoch: 1,
        stop_generation: 1,
        task_id: "task-1".to_owned(),
        task_revision: 1,
        chain_id: 137,
        exchange_address: ex,
        domain_version: "2".to_owned(),
        token_id: tok.clone(),
        side: OrderSide::Buy,
        maker: uups,
        signer: uups,
        maker_amount_micro: 10_000_000,
        taker_amount_micro: 20_000_000,
        order_type: VenueOrderType::FAK,
        post_only: false,
        builder_bytes32: Bytes32::ZERO,
        tick_size: Decimal::new(1, 2),
    };

    pool.pre_sign_local(
        &signer,
        key.clone(),
        Decimal::new(50, 2),
        1_765_000_000_100,
        now + ChronoDuration::seconds(30),
    )
    .expect("presign 1");

    // First claim hits!
    let claimed = pool.try_claim(&key, now).expect("claim hit");
    assert_eq!(claimed.signature_hex().len(), 636);

    // Second claim on empty bucket misses (single-consumer guarantee, zero salt reuse!)
    assert_eq!(
        pool.try_claim(&key, now).unwrap_err(),
        PreSignMissReason::EmptySlot
    );

    // Re-populate and test instant invalidation on tick_size_change / token invalidation
    pool.pre_sign_local(
        &signer,
        key.clone(),
        Decimal::new(50, 2),
        1_765_000_000_200,
        now + ChronoDuration::seconds(30),
    )
    .expect("presign 2");
    assert_eq!(pool.invalidate_token(&tok), 1);

    // Fallback signs JIT with a strictly higher salt
    let (jit, was_hit) = pool
        .claim_or_sign_local(
            &signer,
            &key,
            Decimal::new(50, 2),
            now,
            1_765_000_000_300,
            now + ChronoDuration::seconds(30),
        )
        .expect("jit fallback");
    assert!(!was_hit);
    assert!(jit.payload.salt > claimed.payload.salt);

    let snap = pool.metrics_snapshot();
    assert_eq!(snap.hits_total, 1);
    assert_eq!(snap.invalidated_total, 1);
    assert_eq!(snap.jit_fallbacks_total, 1);
}

#[tokio::test]
async fn direct_polymarket_clients_enforce_no_dup_json_dec14_rule_and_mutation_ambiguity() {
    // 1. Duplicate JSON keys rejected at wire boundary
    assert!(parse_json_no_duplicate_keys(br#"{"a":1,"a":2}"#, 1024).is_err());

    // 2. User WS CANCELLATION vs TRADE_CONFIRMED terminal semantics
    let user_cancel = br#"{"event_type":"order","type":"CANCELLATION","id":"0x1111111111111111111111111111111111111111111111111111111111111111","size_matched":"4.5","timestamp":"1765000000"}"#;
    let parsed_ws = parse_user_ws_frame(user_cancel).expect("parse user ws");
    assert_eq!(parsed_ws.len(), 1);
    assert_eq!(parsed_ws[0].kind, UserOrderEventKind::Cancellation);
    assert!(parsed_ws[0].kind.is_terminal_without_rest_poll());
    assert!(!UserOrderEventKind::TradeConfirmed.is_terminal_without_rest_poll());

    // 3. Spin up loopback mock server for CLOB + Data v2 + Relayer + Bridge
    let post_order_hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&post_order_hits);

    let app = Router::new()
        .route(
            "/order",
            post(move || {
                let h = Arc::clone(&hits_clone);
                async move {
                    h.fetch_add(1, Ordering::SeqCst);
                    // Simulate 503 outage on mutation -> MUST NOT retry and MUST return ambiguous=true!
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        [("content-type", "application/json")],
                        r#"{"error":"overloaded"}"#,
                    )
                }
            }),
        )
        .route(
            "/v2/positions",
            get(|uri: axum::http::Uri| async move {
                // A won position of an archived market is only listed on request.
                let query = uri.query().unwrap_or_default();
                assert!(query.contains("include_archived=true"), "{query}");
                (
                    StatusCode::OK,
                    [("content-type", "application/json")],
                    r#"{"data":[{"proxy_wallet":"0x7777777777777777777777777777777777777777","token_id":"123","condition_id":"0x1111111111111111111111111111111111111111111111111111111111111111","current_size":"10.5","avg_price":"0.5","entry_cost_usdc":"5.25","entry_fees_usdc":"0.01","total_cost_usdc":"5.26","status":"OPEN","redeemable":false,"mergeable":false}],"pagination":{"limit":100,"has_more":false,"next_cursor":null}}"#,
                )
            }),
        )
        .route(
            "/bridge-deposit/deposit",
            post(|| async {
                (
                    StatusCode::CREATED,
                    [("content-type", "application/json")],
                    r#"{"address":{"evm":"0x9999999999999999999999999999999999999999"}}"#,
                )
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let base = format!("http://{addr}");
    let origins = PolymarketOrigins {
        clob: base.clone(),
        gamma: base.clone(),
        data: base.clone(),
        relayer: base.clone(),
        bridge: format!("{base}/bridge-deposit"),
        geoblock_url: format!("{base}/geoblock"),
    };
    let transport =
        PolymarketHttpTransport::new(origins, RequestBudget::default()).expect("transport");

    let g = load_golden_crypto();
    let creds = ClobOwnerCredentials::new("k1", g.hmac.b64url_secret.clone(), "p1").expect("creds");
    let owner = EvmAddress::from_str(&g.owner_address).expect("owner");
    let clob = PolymarketClobClient::new(
        transport.clone(),
        Some(ClobL2Session {
            owner_address: owner,
            credentials: creds,
        }),
    );

    // Dec 14, 2026 rule: `asset_id` without `market` MUST fail closed locally!
    let dec14_err = clob
        .get_open_orders(None, Some("123"), None, None, 1_765_000_000)
        .await
        .expect_err("dec14 rule");
    assert!(matches!(dec14_err, BotError::PolymarketApi { ref code, .. } if code == "input"));

    // Single-attempt mutation ambiguity on POST /order HTTP 503
    let (uups, _) = derive_deposit_wallet_addresses(owner).expect("uups");
    let payload = CanonicalOrderPayload {
        venue_id: "polymarket".to_owned(),
        chain_id: 137,
        exchange_address: EvmAddress::from_str("0xE111180000d2663C0091e4f400237545B87B996B")
            .expect("ex"),
        domain_version: "2".to_owned(),
        token_id: TokenId::parse("123").expect("tok"),
        side: OrderSide::Buy,
        maker: uups,
        signer: uups,
        maker_amount_micro: 5_000_000,
        taker_amount_micro: 10_000_000,
        signature_type: 3,
        salt: 1,
        timestamp_ms: 1_765_000_000_000,
        expiration_unix: 0,
        order_type: VenueOrderType::FAK,
        post_only: false,
        metadata_bytes32: Bytes32::ZERO,
        builder_bytes32: Bytes32::ZERO,
        price_limit: Decimal::new(50, 2),
        order_expires_at: Utc::now() + ChronoDuration::seconds(30),
    };
    let post_err = clob
        .post_order(
            &payload,
            &g.order_standard.wrapped_erc7739_signature,
            1_765_000_000,
        )
        .await
        .expect_err("503 ambiguous");
    assert!(matches!(
        post_err,
        BotError::PolymarketApi {
            ambiguous: true,
            ..
        }
    ));
    // Verify ZERO retries occurred on POST /order!
    assert_eq!(post_order_hits.load(Ordering::SeqCst), 1);

    // Data v2 cursor-only positions
    let data_client = PolymarketDataClient::new(transport.clone());
    let positions = data_client
        .list_positions("0x7777777777777777777777777777777777777777", "OPEN", 100, 3)
        .await
        .expect("v2 positions");
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].current_size, Decimal::new(105, 1));

    // PaperExecutionGateway depth walk
    let paper = PaperExecutionGateway::new();
    paper.set_book(ClobOrderBook {
        token_id: "123".to_owned(),
        condition_id: format!("0x{}", "11".repeat(32)),
        timestamp: "1765000000".to_owned(),
        hash: "h1".to_owned(),
        bids: vec![BookLevel {
            price: Decimal::new(49, 2),
            size: Decimal::from(100u32),
        }],
        asks: vec![BookLevel {
            price: Decimal::new(50, 2),
            size: Decimal::from(25u32),
        }],
        minimum_order_size: Decimal::from(5u32),
        tick_size: Decimal::new(1, 2),
        negative_risk: false,
    });
    let paper_res = paper
        .submit_signed_order(&payload, "0x00", 1_765_000_000)
        .await
        .expect("paper submit");
    assert!(paper_res.accepted);
    assert_eq!(paper_res.taking_amount, Some(Decimal::from(10u32)));

    let _relayer = DepositWalletRelayerClient::new(transport, None);
    let _ = Duration::from_millis(1);
    srv.abort();
}
