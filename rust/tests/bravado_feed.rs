//! Bravado fill feed against local mocks of the grant endpoint, the WebSocket and Polygon RPC.
//!
//! `fixtures/bravado` holds one real market order of 2026-12-23 as its pending frame, its mined
//! frame and the `OrderFilled` logs of its receipt.

use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use ahash::AHashSet;
use axum::extract::ws::{Message, WebSocketUpgrade};
use axum::extract::{Json, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Router, serve};
use chrono::Utc;
use parking_lot::Mutex;
use pmcopy_engine::config::{AppConfig, LoadConfigOptions};
use pmcopy_engine::detection::bravado::{BravadoFeedConfig, FeedFrame};
use pmcopy_engine::detection::order_filled::{LeaderSellScopeGuard, ORDER_FILLED_TOPIC0_HEX};
use pmcopy_engine::detection::sqlite_state::SqliteDetectionState;
use pmcopy_engine::detection::{
    OnchainDetectionConfig, OnchainDetectionSupervisor, OrderFilledSignal,
};
use pmcopy_engine::domain::contracts::CTF_ADDRESS;
use pmcopy_engine::domain::flash_feed::FlashFeedHealth;
use pmcopy_engine::math::units::{EvmAddress, OrderSide};
use pmcopy_engine::telemetry::TelemetryHub;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};

const LEADER: &str = "0xcf070b9ed273abd6185a4253713ce8e64c0ec770";

fn fixture(name: &str) -> Value {
    let path = format!("tests/fixtures/bravado/{name}.json");
    serde_json::from_str(&std::fs::read_to_string(path).expect("read fixture")).expect("json")
}

fn leader() -> EvmAddress {
    EvmAddress::from_str(LEADER).expect("leader")
}

fn frame(value: &Value) -> FeedFrame {
    serde_json::from_value(value.clone()).expect("frame")
}

/// Process a frame the way the session does, one fill after the other.
async fn ingest(
    detection: &OnchainDetectionSupervisor,
    frame: &FeedFrame,
    watched: &AHashSet<EvmAddress>,
) -> Vec<OrderFilledSignal> {
    detection.report_failed_settlement(frame);
    let mut signals = Vec::new();
    for fill in frame.leader_fills(watched) {
        signals.extend(if fill.mined.is_some() {
            detection.accept_mined_fill(fill).await
        } else if fill.side() == OrderSide::Buy {
            detection.accept_pending_buy(fill)
        } else {
            detection.accept_pending_sell(fill).await
        });
    }
    signals
}

fn supervisor(config: OnchainDetectionConfig, dir: &TempDir) -> OnchainDetectionSupervisor {
    let journal = SqliteDetectionState::open(&dir.path().join("detection.sqlite3"), 4096);
    OnchainDetectionSupervisor::new(
        config,
        Arc::new(Mutex::new(journal.expect("journal"))),
        Arc::new(LeaderSellScopeGuard::new()),
        None,
    )
    .expect("supervisor")
}

async fn listen(app: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    tokio::spawn(async move {
        let _ = serve(listener, app).await;
    });
    address.to_string()
}

/// A settlement whose sender spent another nonce than the one of the fixture.
const UNRELATED_SETTLEMENT: &str =
    "0x000000000000000000000000000000000000000000000000000000000000000c";

/// Hash of the latest block. The other fork at its height already contains the trade.
fn proof_block() -> String {
    format!("0x{}", "b1".repeat(32))
}

/// Polygon RPC mock for one leader position. Only reads pinned to the hash of `proof_block`
/// see the state before the trade; by number or as `latest` the trade is already included.
#[derive(Clone, Copy)]
struct Chain {
    balance_shares: u64,
    /// The settlement is already part of `PROOF_BLOCK`.
    settled: bool,
    delay: Duration,
    /// Balances are answered with a JSON-RPC error, as for state the node no longer has.
    stateless: bool,
    /// Only the state of the latest block can be read, as on free public nodes.
    pruned: bool,
    /// Number of the latest block; without one the node does not answer.
    head: Option<u64>,
    /// How many seconds ago every block was made; without it the node does not say.
    block_age: Option<u64>,
    /// Every `OrderFilled` log of the leader in the block of the mined fills.
    logs: fn() -> Vec<Value>,
}

impl Chain {
    const fn holding(balance_shares: u64) -> Self {
        Self {
            balance_shares,
            settled: false,
            delay: Duration::ZERO,
            stateless: false,
            pruned: false,
            head: None,
            block_age: Some(0),
            logs: || vec![log_of(&sell("fill_mined"))],
        }
    }

    fn answer(self, request: &Value) -> Value {
        let before_trade =
            request["params"][1] == json!({"blockHash": proof_block()}) && !self.settled;
        let shares = if before_trade {
            self.balance_shares
        } else {
            self.balance_shares.saturating_sub(1_000)
        };
        let pending = fixture("fill_pending");
        let nonce = pending["nonce"].as_u64().expect("nonce");
        let latest = self.head.map(|head| format!("0x{head:x}"));
        let too_old = self.pruned && request["params"][1].as_str() != latest.as_deref();
        if (self.stateless || too_old) && request["method"] == "eth_call" {
            let error = json!({"code": -32000, "message": "missing trie node"});
            return json!({"jsonrpc": "2.0", "id": request["id"], "error": error});
        }
        let result = match request["method"].as_str() {
            Some("eth_blockNumber") => json!(latest),
            Some("eth_getBlockByNumber") => json!({
                "number": "0x100",
                "hash": proof_block(),
                "timestamp": self.block_age.map(|age| format!("0x{:x}", now() - age)),
            }),
            // Like the public node, which refuses this query by block hash.
            Some("eth_getLogs") if request["params"][0]["fromBlock"].is_string() => {
                json!((self.logs)())
            }
            Some("eth_getTransactionByHash") => {
                let unrelated = request["params"][0] == UNRELATED_SETTLEMENT;
                let nonce = if unrelated { 1 } else { nonce };
                json!({"from": pending["from"], "nonce": format!("0x{nonce:x}")})
            }
            Some("eth_getTransactionCount") => {
                json!(format!("0x{:x}", nonce + u64::from(!before_trade)))
            }
            // Protocol V2 positions sit in the position manager, not in the legacy contract.
            Some("eth_call") if request["params"][0]["to"] == CTF_ADDRESS => {
                json!(format!("0x{:064x}", 0))
            }
            Some("eth_call") => json!(format!("0x{:064x}", shares * 1_000_000)),
            _ => Value::Null,
        };
        json!({"jsonrpc": "2.0", "id": request["id"], "result": result})
    }

    async fn serve(self) -> String {
        let app = Router::new().route(
            "/",
            post(move |Json(request): Json<Value>| async move {
                tokio::time::sleep(self.delay).await;
                Json(match request.as_array() {
                    // Batch answers may come back in any order.
                    Some(batch) => batch.iter().rev().map(|r| self.answer(r)).collect(),
                    None => self.answer(&request),
                })
            }),
        );
        format!("http://{}/", listen(app).await)
    }
}

#[derive(Default)]
struct FeedServer {
    /// Frames sent before the subscription is acknowledged.
    early: Vec<Value>,
    script: Vec<Value>,
    grants: AtomicUsize,
    connections: AtomicUsize,
    subscriptions: Mutex<Vec<Value>>,
}

/// Every connection acknowledges, plays the script, and then drops.
async fn feed_server(state: Arc<FeedServer>) -> String {
    async fn grant(State(state): State<Arc<FeedServer>>, headers: HeaderMap) -> impl IntoResponse {
        for name in ["key", "timestamp", "signature"] {
            let name = if name == "key" { "api-key" } else { name };
            assert!(headers.contains_key(format!("x-bravado-{name}")), "{name}");
        }
        let number = state.grants.fetch_add(1, Ordering::SeqCst) + 1;
        Json(json!({"token": format!("grant-{number}"), "expires_at": 1}))
    }
    async fn console(
        State(state): State<Arc<FeedServer>>,
        Query(query): Query<Vec<(String, String)>>,
        headers: HeaderMap,
        upgrade: WebSocketUpgrade,
    ) -> axum::response::Response {
        let number = state.connections.fetch_add(1, Ordering::SeqCst) + 1;
        let expected = format!("Bearer grant-{number}");
        if headers["authorization"] != expected.as_str()
            || query != [("mode".to_owned(), "full".to_owned())]
        {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        upgrade.on_upgrade(move |mut socket| async move {
            if let Some(Ok(Message::Text(text))) = socket.recv().await {
                let request = serde_json::from_str(&text).expect("subscription");
                state.subscriptions.lock().push(request);
            }
            let acknowledged = json!({"type": "subscribed", "subscription_id": "sub_1"});
            let early = state.early.iter().chain([&acknowledged]);
            for value in early.chain(&state.script) {
                let _ = socket.send(Message::Text(value.to_string().into())).await;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        })
    }
    let app = Router::new()
        .route("/mempool/token", get(grant))
        .route("/ws/console", get(console))
        .with_state(state);
    listen(app).await
}

async fn feed_config(server: &Arc<FeedServer>) -> OnchainDetectionConfig {
    let address = feed_server(Arc::clone(server)).await;
    let mut feed = BravadoFeedConfig::from_credentials("key-id", "secret")
        .expect("credential")
        .expect("configured");
    feed.api_origin = format!("http://{address}");
    feed.ws_url = format!("ws://{address}/ws/console");
    OnchainDetectionConfig {
        bravado: Some(feed),
        initial_backoff: Duration::from_millis(50),
        ..OnchainDetectionConfig::default()
    }
}

#[tokio::test]
async fn session_routes_each_state_once_and_reconnects_with_a_fresh_grant() {
    let (pending, mined) = (fixture("fill_pending"), fixture("fill_mined"));
    let server = Arc::new(FeedServer {
        script: vec![
            pending.clone(),
            pending.clone(),
            mined.clone(),
            mined,
            pending,
        ],
        ..FeedServer::default()
    });
    let config = feed_config(&server).await;
    let dir = TempDir::new().expect("dir");
    let health = Arc::new(FlashFeedHealth::default());
    let detection = Arc::new(supervisor(config, &dir).with_flash_feed(Arc::clone(&health)));
    let (_roster, watched) = watch::channel(vec![leader()]);
    let (signal_tx, mut signals) = mpsc::channel(16);
    let (stop, stopped) = watch::channel(false);
    let run = tokio::spawn(detection.run_until_shutdown(watched, signal_tx, stopped));

    let mut received: Vec<OrderFilledSignal> = Vec::new();
    while server.connections.load(Ordering::SeqCst) < 3 {
        if let Ok(Some(signal)) =
            tokio::time::timeout(Duration::from_millis(50), signals.recv()).await
        {
            received.push(signal);
        }
    }
    assert!(health.is_available(Utc::now().timestamp_millis()));
    stop.send(true).expect("stop");
    run.await.expect("join").expect("clean stop");

    // Repeats on one connection and on later connections add nothing.
    let states: Vec<bool> = received.iter().map(|s| s.provisional).collect();
    assert_eq!(states, [true, false], "one pending, then one mined signal");
    assert_eq!(received[0].copy_event_id(), received[1].copy_event_id());
    assert!(received[0].copy_event_id().len() <= 128, "stored signal id");
    assert_eq!(
        received[0].log_index, None,
        "pending log_index is a placeholder"
    );
    assert_eq!(received[1].log_index, Some(162));
    for signal in &received {
        assert_eq!(signal.leader_wallet, leader());
        assert_eq!(signal.side, OrderSide::Buy);
        assert_eq!(signal.size, Decimal::from(1_000));
        assert_eq!(signal.usdc_size, Decimal::new(5_452, 2));
    }
    let subscription = &server.subscriptions.lock()[0];
    assert_eq!(subscription["filters"]["wallets"], json!([LEADER]));
}

#[tokio::test]
async fn polygon_logs_and_mined_frames_share_one_journal() {
    let watched = AHashSet::from_iter([leader()]);
    let logs = fixture("receipt_order_filled_logs");
    let mined = frame(&fixture("fill_mined"));
    for feed_first in [true, false] {
        let dir = TempDir::new().expect("dir");
        let detection = supervisor(OnchainDetectionConfig::default(), &dir);
        let mut counts = Vec::new();
        for from_feed in [feed_first, !feed_first] {
            let mut count = 0;
            if from_feed {
                count += ingest(&detection, &mined, &watched).await.len();
            } else {
                for log in logs.as_array().expect("logs") {
                    let signal = detection.ingest_eth_log_value(log, &watched, false).await;
                    count += usize::from(signal.expect("journal accepts the log").is_some());
                }
            }
            counts.push(count);
        }
        assert_eq!(counts, [1, 0], "feed first: {feed_first}");
    }
}

/// The fixture as a SELL of 1,000 shares.
fn sell(name: &str) -> Value {
    let mut value = fixture(name);
    for leg in value["legs"].as_array_mut().expect("legs") {
        leg["side"] = json!("SELL");
    }
    value
}

#[tokio::test]
async fn pending_sell_needs_a_proven_balance_from_before_the_trade() {
    let watched = AHashSet::from_iter([leader()]);
    let position = Chain::holding(4_000);
    for (case, chain, expected) in [
        ("a quarter", position, Some(Decimal::new(25, 2))),
        ("everything", Chain::holding(1_000), Some(Decimal::ONE)),
        (
            "already settled",
            Chain {
                settled: true,
                ..position
            },
            None,
        ),
        ("less than sold", Chain::holding(999), None),
        ("nothing held", Chain::holding(0), None),
    ] {
        let config = OnchainDetectionConfig {
            rpc_http_url: Some(chain.serve().await),
            ..OnchainDetectionConfig::default()
        };
        let dir = TempDir::new().expect("dir");
        let detection = supervisor(config, &dir);
        let pending = ingest(&detection, &frame(&sell("fill_pending")), &watched).await;
        let fraction = pending.first().and_then(|s| s.leader_sell_fraction);
        assert_eq!(fraction, expected, "{case}");
        // Without the settlement's nonce nothing ties the balance to before the trade.
        let mut anonymous = sell("fill_pending");
        anonymous["tx_hash"] = json!(format!("0x{:064x}", 7));
        anonymous["nonce"] = Value::Null;
        let unproven = ingest(&detection, &frame(&anonymous), &watched).await;
        assert!(unproven.is_empty(), "{case}");
        // Skipping the pending SELL never costs the exit: the mined one still arrives.
        let mined = ingest(&detection, &frame(&sell("fill_mined")), &watched).await;
        assert_eq!(mined.len(), 1, "{case}");
    }
}

/// The fixture settlement under another transaction hash.
fn settled_as(mut value: Value, number: u64) -> Value {
    value["tx_hash"] = json!(format!("0x{number:064x}"));
    value
}

/// Another order of the leader, settled in another transaction with its own nonce.
fn other_order(value: Value, number: u64) -> Value {
    let mut value = settled_as(value, number);
    if let Some(nonce) = value["nonce"].as_u64() {
        value["nonce"] = json!(nonce + number);
    }
    for leg in value["legs"].as_array_mut().expect("legs") {
        if leg["maker"] == LEADER {
            leg["order_hash"] = json!(format!("0x{number:064x}"));
        }
    }
    value
}

/// The same fills in another market, which has nothing to do with the first position.
fn elsewhere(mut value: Value) -> Value {
    for leg in value["legs"].as_array_mut().expect("legs") {
        leg["token_id"] = json!("7");
    }
    value
}

/// The `OrderFilled` log a node reports for the leader's leg of a mined frame.
fn log_of(mined: &Value) -> Value {
    let legs = mined["legs"].as_array().expect("legs");
    let leg = legs.iter().find(|l| l["maker"] == LEADER).expect("leg");
    let logs = fixture("receipt_order_filled_logs");
    let mut log = logs
        .as_array()
        .expect("logs")
        .iter()
        .find(|log| {
            log["topics"][2]
                .as_str()
                .expect("maker")
                .ends_with(&LEADER[2..])
        })
        .expect("log")
        .clone();
    assert_eq!(log["topics"][0], ORDER_FILLED_TOPIC0_HEX);
    let number = |name: &str| leg[name].as_str().expect(name).parse::<u128>().expect(name);
    let (shares, usdc) = (number("shares"), number("usdc"));
    let selling = leg["side"] == "SELL";
    let (given, taken) = if selling {
        (shares, usdc)
    } else {
        (usdc, shares)
    };
    let data = log["data"].as_str().expect("data");
    // Words: side, token, maker amount, taker amount, then fee, builder and metadata.
    log["data"] = json!(format!(
        "0x{:064x}{}{given:064x}{taken:064x}{}",
        u8::from(selling),
        &data[66..130],
        &data[258..]
    ));
    log["topics"][1] = leg["order_hash"].clone();
    log["transactionHash"] = mined["tx_hash"].clone();
    log["blockHash"] = mined["block"]["hash"].clone();
    log["logIndex"] = json!(format!("0x{:x}", leg["log_index"].as_u64().expect("index")));
    log
}

fn with_chain(url: String) -> OnchainDetectionConfig {
    OnchainDetectionConfig {
        rpc_http_url: Some(url),
        ..OnchainDetectionConfig::default()
    }
}

#[tokio::test]
async fn a_replacement_settlement_keeps_the_identity_of_the_copied_one() {
    let watched = AHashSet::from_iter([leader()]);
    let pending = fixture("fill_pending");
    let replacement = settled_as(fixture("fill_mined"), 0xb);
    for through_logs in [false, true] {
        let dir = TempDir::new().expect("dir");
        let rpc = Chain::holding(4_000).serve().await;
        let first = supervisor(with_chain(rpc.clone()), &dir);
        let copied = ingest(&first, &frame(&pending), &watched).await;
        let mut replaced = pending.clone();
        replaced["status"] = json!("replaced");
        assert!(ingest(&first, &frame(&replaced), &watched).await.is_empty());
        drop(first);

        // The bot restarts before the replacement is mined.
        let second = supervisor(with_chain(rpc), &dir);
        let mined = if through_logs {
            let log = log_of(&replacement);
            let signal = second.ingest_eth_log_value(&log, &watched, false).await;
            signal.expect("journal").expect("signal")
        } else {
            ingest(&second, &frame(&replacement), &watched)
                .await
                .remove(0)
        };
        assert_ne!(mined.tx_hash, copied[0].tx_hash);
        assert_eq!(
            mined.copy_event_id(),
            copied[0].copy_event_id(),
            "logs: {through_logs}"
        );
        // Another settlement of the same resting order is a trade of its own.
        let unrelated = settled_as(fixture("fill_mined"), 0xc);
        assert_eq!(unrelated["tx_hash"], UNRELATED_SETTLEMENT);
        let separate = ingest(&second, &frame(&unrelated), &watched).await;
        assert_ne!(separate[0].copy_event_id(), copied[0].copy_event_id());
    }
}

#[tokio::test]
async fn repeated_fills_of_one_order_are_counted_alike_by_every_source() {
    let watched = AHashSet::from_iter([leader()]);
    let twice = |name: &str| -> Value {
        let mut value = fixture(name);
        let legs = value["legs"].as_array_mut().expect("legs");
        let mut again = legs
            .iter()
            .find(|l| l["maker"] == LEADER)
            .expect("leg")
            .clone();
        again["log_index"] = json!(900);
        legs.push(again);
        value
    };
    let ids = |signals: &[OrderFilledSignal]| -> Vec<String> {
        signals
            .iter()
            .map(OrderFilledSignal::copy_event_id)
            .collect()
    };
    let dir = TempDir::new().expect("dir");
    let feed = supervisor(OnchainDetectionConfig::default(), &dir);
    let pending = ids(&ingest(&feed, &frame(&twice("fill_pending")), &watched).await);
    assert_eq!(pending.len(), 2);
    assert_ne!(pending[0], pending[1]);
    let mined = twice("fill_mined");
    assert_eq!(ids(&ingest(&feed, &frame(&mined), &watched).await), pending);

    // The later leg is listed first, and only it gets through. The log brings the other one.
    let mut reversed = mined.clone();
    reversed["legs"].as_array_mut().expect("legs").reverse();
    let dir = TempDir::new().expect("dir");
    let mixed = supervisor(OnchainDetectionConfig::default(), &dir);
    let later = frame(&reversed).leader_fills(&watched).remove(1);
    let later = mixed.accept_mined_fill(later).await.expect("later fill");
    let log = log_of(&at_index(mined.clone(), 162));
    let earlier = mixed.ingest_eth_log_value(&log, &watched, false).await;
    let earlier = earlier.expect("journal").expect("earlier fill");
    assert_eq!(ids(&[earlier, later]), pending);

    let dir = TempDir::new().expect("dir");
    let logs = supervisor(OnchainDetectionConfig::default(), &dir);
    let mut from_logs = Vec::new();
    for index in [162, 900] {
        let log = log_of(&at_index(mined.clone(), index));
        let signal = logs.ingest_eth_log_value(&log, &watched, false);
        from_logs.extend(signal.await.expect("journal"));
    }
    assert_eq!(ids(&from_logs), pending);
}

/// Even if the logs of two partial exits arrive the wrong way round.
#[tokio::test]
async fn partial_exits_are_numbered_by_their_place_in_the_block() {
    let watched = AHashSet::from_iter([leader()]);
    let mut chain = Chain::holding(4_000);
    chain.settled = true; // 3,000 shares held at every block.
    chain.logs = || [162, 900].map(partial_exit).to_vec();
    let dir = TempDir::new().expect("dir");
    let detection = supervisor(with_chain(chain.serve().await), &dir);
    let mut seen = Vec::new();
    for index in [900, 162] {
        let log = partial_exit(index);
        let signal = detection.ingest_eth_log_value(&log, &watched, false).await;
        let signal = signal.expect("journal").expect("signal");
        seen.push((signal.occurrence, signal.leader_sell_fraction));
    }
    let share = |held: u32| Some(Decimal::from(1_000) / Decimal::from(held));
    assert_eq!(seen, [(1, share(2_000)), (0, share(3_000))]);
}

fn partial_exit(index: u64) -> Value {
    log_of(&at_index(sell("fill_mined"), index))
}

/// The same mined order at another place in the block.
fn at_index(mut mined: Value, index: u64) -> Value {
    for leg in mined["legs"].as_array_mut().expect("legs") {
        if leg["maker"] == LEADER {
            leg["log_index"] = json!(index);
        }
    }
    mined
}

fn second_sale() -> Value {
    at_index(other_order(sell("fill_mined"), 2), 300)
}

fn later_purchase() -> Value {
    at_index(other_order(fixture("fill_mined"), 3), 400)
}

/// A leader sells 1,000 of 2,000 shares twice. Together that is the whole position.
#[tokio::test]
async fn two_overlapping_sells_add_up_to_a_complete_exit() {
    let watched = AHashSet::from_iter([leader()]);
    let dir = TempDir::new().expect("dir");
    let detection = supervisor(with_chain(Chain::holding(2_000).serve().await), &dir);
    let half = Decimal::new(5, 1);
    let first = ingest(&detection, &frame(&sell("fill_pending")), &watched).await;
    assert_eq!(first[0].leader_sell_fraction, Some(half));
    let second = other_order(sell("fill_pending"), 2);
    let overlapping = ingest(&detection, &frame(&second), &watched).await;
    assert!(overlapping.is_empty(), "its balance ignores the first sale");

    // Both settle in one block, where the node only knows the balance before either.
    let dir = TempDir::new().expect("dir");
    let mut chain = Chain::holding(3_000);
    chain.settled = true; // 2,000 shares held at every block.
    chain.logs = || {
        let block = [sell("fill_mined"), second_sale(), later_purchase()];
        block.iter().map(log_of).collect()
    };
    let detection = supervisor(with_chain(chain.serve().await), &dir);
    let mut fractions = Vec::new();
    // The later purchase arrives first, as it can after an interruption.
    for value in [later_purchase(), sell("fill_mined"), second_sale()] {
        let signals = ingest(&detection, &frame(&value), &watched).await;
        fractions.extend(signals[0].leader_sell_fraction);
    }
    assert_eq!(fractions, [half, Decimal::ONE]);
}

/// Either half alone could make a partial sale look like a complete exit. The emergency
/// fraction is the rule for every unproven sale.
#[tokio::test]
async fn an_exit_needs_both_the_balance_and_the_logs_of_its_block() {
    let watched = AHashSet::from_iter([leader()]);
    let position = Chain {
        settled: true,
        ..Chain::holding(2_000)
    };
    let without_logs = Chain {
        logs: || vec![log_of(&later_purchase())],
        ..position
    };
    let without_balance = Chain {
        stateless: true,
        logs: || {
            let bought = at_index(other_order(fixture("fill_mined"), 3), 100);
            vec![log_of(&bought), log_of(&sell("fill_mined"))]
        },
        ..position
    };
    for (case, chain) in [("logs", without_logs), ("balance", without_balance)] {
        let dir = TempDir::new().expect("dir");
        let detection = supervisor(with_chain(chain.serve().await), &dir);
        let signals = ingest(&detection, &frame(&sell("fill_mined")), &watched).await;
        let fraction = signals[0].leader_sell_fraction;
        assert_eq!(fraction, Some(Decimal::new(15, 2)), "no {case}");
        let resolution = signals[0].sell_fraction_resolution.as_str();
        assert_eq!(resolution, "emergency_fallback_0_15", "no {case}");
    }
}

fn mined_block() -> u64 {
    fixture("fill_mined")["block"]["number"]
        .as_u64()
        .expect("block number")
}

/// Free public nodes keep old state only for minutes. What the leader holds now still tells how
/// much of the position went, as long as the node has seen the sale.
#[tokio::test]
async fn without_old_state_an_exit_is_sized_by_what_the_leader_still_holds() {
    let watched = AHashSet::from_iter([leader()]);
    let emergency = Some(Decimal::new(15, 2));
    let half = Some(Decimal::new(5, 1));
    for (case, head, expected) in [
        ("after the sale", mined_block() + 5, half),
        ("behind the sale", mined_block() - 2, emergency),
    ] {
        let chain = Chain {
            settled: true,
            pruned: true,
            head: Some(head),
            ..Chain::holding(2_000) // 1,000 sold, 1,000 left
        };
        let dir = TempDir::new().expect("dir");
        let detection = supervisor(with_chain(chain.serve().await), &dir);
        let signals = ingest(&detection, &frame(&sell("fill_mined")), &watched).await;
        assert_eq!(signals[0].leader_sell_fraction, expected, "{case}");
    }
}

/// A bot that was off for days misses the trades of that time and goes on with the next one.
#[tokio::test]
async fn a_long_absence_is_skipped_and_the_next_trade_is_seen() {
    let dir = TempDir::new().expect("dir");
    let journal = SqliteDetectionState::open(&dir.path().join("detection.sqlite3"), 4096);
    journal
        .expect("journal")
        .advance_checkpoint("polygon_logs_v2", 1, "", 0)
        .expect("last seen block");
    let chain = Chain {
        head: Some(mined_block()),
        ..Chain::holding(4_000)
    };
    let detection = supervisor(with_chain(chain.serve().await), &dir);
    let seen = run_for(detection, 1, Duration::from_secs(8)).await;
    assert_eq!(seen.len(), 1);
}

/// A trade happens between the last look at the logs and the new subscription, and the stream
/// delivers the next one before the first is read. They have to be copied in their order, unless
/// the node needs too long for the first.
#[tokio::test]
async fn a_live_trade_waits_for_the_missed_ones() {
    async fn session(mut socket: axum::extract::ws::WebSocket) {
        use axum::extract::ws::Message;
        while let Some(Ok(Message::Text(text))) = socket.recv().await {
            let request: Value = serde_json::from_str(&text).expect("request");
            let id = request["id"].as_u64().expect("id");
            let confirmed = json!({"jsonrpc": "2.0", "id": id, "result": format!("0x{id}")});
            let mut frames = vec![confirmed];
            if id == 1 {
                frames.push(json!({
                    "jsonrpc": "2.0",
                    "method": "eth_subscription",
                    "params": {"subscription": "0x1", "result": log_of(&later_purchase())},
                }));
            }
            for frame in frames {
                let text = Message::Text(frame.to_string().into());
                socket.send(text).await.expect("send");
            }
        }
    }
    let missed = fixture("fill_mined")["tx_hash"].clone();
    let live = later_purchase()["tx_hash"].clone();
    for (node_delay, longest, expected) in [
        (150, 15_000, json!([missed, live])),
        (1_000, 200, json!([live, missed])),
    ] {
        let stream = Router::new().route(
            "/",
            get(|upgrade: WebSocketUpgrade| async move { upgrade.on_upgrade(session) }),
        );
        let chain = Chain {
            head: Some(mined_block()),
            delay: Duration::from_millis(node_delay),
            logs: || vec![log_of(&fixture("fill_mined"))],
            ..Chain::holding(4_000)
        };
        let config = OnchainDetectionConfig {
            rpc_ws_url: Some(format!("ws://{}/", listen(stream).await)),
            longest_catch_up: Duration::from_millis(longest),
            ..with_chain(chain.serve().await)
        };
        let dir = TempDir::new().expect("dir");
        let seen = run_for(supervisor(config, &dir), 2, Duration::from_secs(10)).await;
        let trades: Vec<&str> = seen.iter().map(|trade| trade.tx_hash.as_str()).collect();
        assert_eq!(json!(trades), expected, "node needs {node_delay} ms");
    }
}

/// Not every node writes the time into its logs. A trade that is caught up after an outage must
/// not look new, or the age limit for buys would let it through.
#[tokio::test]
async fn a_caught_up_trade_has_the_time_of_its_block() {
    for (block_age, expected) in [(Some(7_200), Some(7_200)), (None, None)] {
        let dir = TempDir::new().expect("dir");
        let journal = SqliteDetectionState::open(&dir.path().join("detection.sqlite3"), 4096);
        journal
            .expect("journal")
            .advance_checkpoint("polygon_logs_v2", mined_block() - 10, "", 0)
            .expect("last seen block");
        let chain = Chain {
            head: Some(mined_block()),
            block_age,
            logs: || {
                let mut log = log_of(&sell("fill_mined"));
                log.as_object_mut().expect("log").remove("blockTimestamp");
                vec![log]
            },
            ..Chain::holding(4_000)
        };
        let detection = supervisor(with_chain(chain.serve().await), &dir);
        let seen = run_for(detection, 1, Duration::from_secs(2)).await;
        let age = seen
            .first()
            .map(|trade| now() - trade.event_ts.expect("time") / 60 * 60);
        // Within a minute. Without an answer the trade is kept for the next try.
        assert_eq!(age.map(|age| age / 120), expected.map(|age| age / 120));
    }
}

fn now() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp()).expect("after 1970")
}

/// A stream that stops answering is replaced, and trades it never reported come from the logs.
#[tokio::test]
async fn a_silent_stream_is_replaced_and_its_gaps_are_filled() {
    let connections = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&connections);
    let silent = Router::new().route(
        "/",
        get(move |upgrade: WebSocketUpgrade| {
            let counter = Arc::clone(&counter);
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                // Never read, so not even a ping is answered.
                upgrade.on_upgrade(|socket| async move {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    drop(socket);
                })
            }
        }),
    );
    let chain = Chain {
        head: Some(mined_block()),
        ..Chain::holding(4_000)
    };
    let config = OnchainDetectionConfig {
        rpc_ws_url: Some(format!("ws://{}/", listen(silent).await)),
        stream_ping_interval: Duration::from_millis(50),
        stream_idle_limit: Duration::from_millis(200),
        catch_up_interval: Duration::from_millis(50),
        ..with_chain(chain.serve().await)
    };
    let dir = TempDir::new().expect("dir");
    let seen = run_for(supervisor(config, &dir), 2, Duration::from_secs(3)).await;
    assert_eq!(seen.len(), 1, "from the logs, and only once");
    assert!(connections.load(Ordering::SeqCst) > 1, "reconnected");
}

#[tokio::test]
async fn a_node_behind_the_leaders_last_trades_proves_no_pending_sell() {
    let watched = AHashSet::from_iter([leader()]);
    for (case, earlier, pending) in [
        (
            "the node has not seen the mined purchase",
            Some(later_purchase()),
            sell("fill_pending"),
        ),
        (
            "an earlier transaction of the sender is open",
            None,
            other_order(sell("fill_pending"), 1),
        ),
    ] {
        let dir = TempDir::new().expect("dir");
        let detection = supervisor(with_chain(Chain::holding(4_000).serve().await), &dir);
        if let Some(mined) = earlier {
            assert_eq!(ingest(&detection, &frame(&mined), &watched).await.len(), 1);
        }
        let signals = ingest(&detection, &frame(&pending), &watched).await;
        assert!(signals.is_empty(), "{case}");
    }
}

#[tokio::test]
async fn a_failed_settlement_is_not_copied_even_if_its_proof_is_under_way() {
    let watched = AHashSet::from_iter([leader()]);
    let failure = |status: &str| {
        let mut value = sell("fill_pending");
        value["status"] = json!(status);
        frame(&value)
    };
    for status in ["reverted", "dropped", "replaced"] {
        let dir = TempDir::new().expect("dir");
        let detection = supervisor(with_chain(Chain::holding(4_000).serve().await), &dir);
        let fill = frame(&sell("fill_pending"))
            .leader_fills(&watched)
            .remove(0);
        let proof = detection.accept_pending_sell(fill);
        detection.report_failed_settlement(&failure(status));
        assert!(proof.await.is_none(), "{status} during the proof");

        let dir = TempDir::new().expect("dir");
        let detection = supervisor(OnchainDetectionConfig::default(), &dir);
        detection.report_failed_settlement(&failure(status));
        let late = ingest(&detection, &frame(&fixture("fill_pending")), &watched).await;
        assert!(late.is_empty(), "{status} before the pending frame");
    }
}

/// Run the supervisor until `signals` delivered `count` signals or `limit` passed.
async fn run_for(
    detection: OnchainDetectionSupervisor,
    count: usize,
    limit: Duration,
) -> Vec<OrderFilledSignal> {
    let (_roster, watched) = watch::channel(vec![leader()]);
    let (signal_tx, mut signals) = mpsc::channel(64);
    let (stop, stopped) = watch::channel(false);
    let run = tokio::spawn(Arc::new(detection).run_until_shutdown(watched, signal_tx, stopped));
    let mut received = Vec::new();
    let _ = tokio::time::timeout(limit, async {
        while received.len() < count {
            received.extend(signals.recv().await);
        }
    })
    .await;
    stop.send(true).expect("stop");
    run.await.expect("join").expect("clean stop");
    received
}

#[tokio::test]
async fn a_mined_exit_survives_a_stop_until_it_is_acknowledged() {
    let watched = AHashSet::from_iter([leader()]);
    let dir = TempDir::new().expect("dir");
    let server = Arc::new(FeedServer {
        script: vec![sell("fill_mined")],
        ..FeedServer::default()
    });
    let stalled = Chain {
        delay: Duration::from_secs(30),
        ..Chain::holding(4_000)
    };
    let config = OnchainDetectionConfig {
        rpc_http_url: Some(stalled.serve().await),
        ..feed_config(&server).await
    };
    let stopped = run_for(supervisor(config, &dir), 1, Duration::from_millis(400)).await;
    assert!(stopped.is_empty(), "stopped during the proof");

    // The fill was never journaled, so the next report still counts.
    let detection = supervisor(with_chain(Chain::holding(4_000).serve().await), &dir);
    let exit = ingest(&detection, &frame(&sell("fill_mined")), &watched).await;
    assert_eq!(exit.len(), 1);
    drop(detection);

    // Now it is journaled but not acknowledged: every new run sends the same signal again.
    let journal = SqliteDetectionState::open(&dir.path().join("detection.sqlite3"), 4096);
    let mut journal = journal.expect("journal");
    assert_eq!(journal.undelivered(0).expect("queue"), exit);
    // An unreadable row of another version is skipped, and detection still starts.
    let raw = rusqlite::Connection::open(dir.path().join("detection.sqlite3")).expect("raw");
    raw.execute_batch(
        "INSERT INTO native_inclusions VALUES ('x:1:b', 'x:1', 'x', 1, 'b', 0, 0);
         INSERT INTO undelivered_signals VALUES ('x:1', '{\"v\":9}', 9999999999999);",
    )
    .expect("foreign row");
    drop(raw);
    let feedless = || OnchainDetectionConfig {
        rpc_http_url: Some("http://127.0.0.1:9/".to_owned()),
        ..OnchainDetectionConfig::default()
    };
    let resent = run_for(supervisor(feedless(), &dir), 2, Duration::from_millis(200)).await;
    assert_eq!(resent, exit);
    assert!(
        ingest(
            &supervisor(feedless(), &dir),
            &frame(&sell("fill_mined")),
            &watched
        )
        .await
        .is_empty()
    );
    journal.mark_delivered(&exit[0]).expect("acknowledge");
    let after = run_for(supervisor(feedless(), &dir), 1, Duration::from_millis(200)).await;
    assert!(after.is_empty(), "acknowledged signals are not repeated");
}

/// The block that takes the place of an orphaned one, with a sale of 1,000 shares.
fn replacement_block() -> Value {
    let mut exit = other_order(sell("fill_mined"), 2);
    exit["block"]["hash"] = json!(format!("0x{}", "c2".repeat(32)));
    exit
}

#[tokio::test]
async fn a_reorganized_block_neither_resends_nor_resizes() {
    let watched = AHashSet::from_iter([leader()]);
    let dir = TempDir::new().expect("dir");
    let mut chain = Chain::holding(2_000);
    chain.settled = true; // 1,000 shares held at every block.
    chain.logs = || vec![log_of(&replacement_block())];
    let detection = supervisor(with_chain(chain.serve().await), &dir);
    let queued = || {
        SqliteDetectionState::open(&dir.path().join("detection.sqlite3"), 4096)
            .and_then(|mut journal| journal.undelivered(0))
            .expect("queue")
    };
    let mut orphaned = log_of(&fixture("fill_mined"));
    let bought = detection.ingest_eth_log_value(&orphaned, &watched, false);
    assert!(bought.await.expect("journal").is_some());
    assert_eq!(queued().len(), 1);
    orphaned["removed"] = json!(true);
    let removed = detection.ingest_eth_log_value(&orphaned, &watched, false);
    assert!(removed.await.expect("journal").is_none());
    assert!(queued().is_empty(), "that trade never happened");

    // It sells everything that was held before either block.
    let signals = ingest(&detection, &frame(&replacement_block()), &watched).await;
    assert_eq!(signals[0].leader_sell_fraction, Some(Decimal::ONE));
}

#[tokio::test]
async fn without_a_node_a_possible_replacement_is_refused() {
    let watched = AHashSet::from_iter([leader()]);
    let dir = TempDir::new().expect("dir");
    let detection = supervisor(OnchainDetectionConfig::default(), &dir);
    let copied = ingest(&detection, &frame(&fixture("fill_pending")), &watched).await;
    assert_eq!(copied.len(), 1);
    let unclear = settled_as(fixture("fill_mined"), 0xb);
    assert!(
        ingest(&detection, &frame(&unclear), &watched)
            .await
            .is_empty()
    );
    let own = ingest(&detection, &frame(&fixture("fill_mined")), &watched).await;
    assert_eq!(own[0].copy_event_id(), copied[0].copy_event_id());
}

/// Start a supervisor on a scripted feed whose balance proofs take `delay`.
async fn scripted(
    early: Vec<Value>,
    script: Vec<Value>,
    delay: Duration,
    dir: &TempDir,
) -> OnchainDetectionSupervisor {
    let server = Arc::new(FeedServer {
        early,
        script,
        ..FeedServer::default()
    });
    let chain = Chain {
        delay,
        ..Chain::holding(1_000)
    };
    let config = OnchainDetectionConfig {
        rpc_http_url: Some(chain.serve().await),
        ..feed_config(&server).await
    };
    supervisor(config, dir)
}

#[tokio::test]
async fn a_buy_never_overtakes_the_sell_before_it() {
    let delay = Duration::from_millis(40);
    let script = vec![
        sell("fill_pending"),
        other_order(fixture("fill_pending"), 2),
        elsewhere(other_order(fixture("fill_pending"), 3)),
    ];
    let dir = TempDir::new().expect("dir");
    let detection = scripted(Vec::new(), script, delay, &dir).await;
    let order = run_for(detection, 3, Duration::from_millis(900)).await;
    let order: Vec<_> = order.iter().map(|s| (s.side, s.token_id == "7")).collect();
    assert_eq!(
        order,
        [(OrderSide::Buy, true), (OrderSide::Sell, false)],
        "the BUY behind the SELL is left to its mined fill"
    );

    // The same with mined fills: the pending BUY waits for the exit that is still being sized.
    let script = vec![
        sell("fill_mined"),
        other_order(fixture("fill_pending"), 2),
        other_order(fixture("fill_mined"), 2),
    ];
    let dir = TempDir::new().expect("dir");
    let detection = scripted(Vec::new(), script, delay, &dir).await;
    let order = run_for(detection, 3, Duration::from_millis(1_500)).await;
    let order: Vec<_> = order.iter().map(|s| (s.side, s.provisional)).collect();
    assert_eq!(order, [(OrderSide::Sell, false), (OrderSide::Buy, false)]);
}

#[tokio::test]
async fn a_full_mined_queue_does_not_stall_pending_fills() {
    let mut script: Vec<Value> = (10..1_300)
        .map(|n| other_order(sell("fill_mined"), n))
        .collect();
    script.push(elsewhere(other_order(fixture("fill_pending"), 5)));
    let dir = TempDir::new().expect("dir");
    let telemetry = Arc::new(TelemetryHub::default());
    let detection = scripted(Vec::new(), script, Duration::from_secs(5), &dir)
        .await
        .with_telemetry(Arc::clone(&telemetry));
    let first = run_for(detection, 1, Duration::from_secs(4)).await;
    assert_eq!(first.len(), 1, "the socket is still read");
    assert!(first[0].provisional);
    let reported = telemetry.snapshot(50).to_string();
    assert!(reported.contains("mined_queue_full"));
}

#[tokio::test]
async fn an_acknowledgement_does_not_hide_a_degraded_feed() {
    let status = |state: &str| json!({"type": "status", "state": state});
    for (script, available) in [(vec![], false), (vec![status("live")], true)] {
        let dir = TempDir::new().expect("dir");
        let health = Arc::new(FlashFeedHealth::default());
        let detection = scripted(vec![status("degraded")], script, Duration::ZERO, &dir)
            .await
            .with_flash_feed(Arc::clone(&health));
        run_for(detection, 1, Duration::from_millis(150)).await;
        assert_eq!(
            health.is_available(Utc::now().timestamp_millis()),
            available
        );
    }
}

#[tokio::test]
async fn a_socket_that_never_upgrades_is_retried() {
    let server = Arc::new(FeedServer::default());
    let mut config = feed_config(&server).await;
    let silent = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = silent.local_addr().expect("address");
    config.bravado.as_mut().expect("feed").ws_url = format!("ws://{address}/ws/console");
    config.connect_timeout = Duration::from_millis(100);
    let dir = TempDir::new().expect("dir");
    run_for(supervisor(config, &dir), 1, Duration::from_millis(700)).await;
    assert!(server.grants.load(Ordering::SeqCst) >= 2, "tried again");
}

#[tokio::test]
async fn the_credential_never_follows_a_redirect() {
    let reached = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&reached);
    let elsewhere = listen(Router::new().fallback(move || async move {
        counter.fetch_add(1, Ordering::SeqCst);
        Json(json!({"token": "stolen"}))
    }))
    .await;
    let server = Arc::new(FeedServer::default());
    let mut config = feed_config(&server).await;
    let target = format!("http://{elsewhere}/mempool/token");
    let redirect = axum::response::Redirect::temporary(&target);
    let grants = listen(Router::new().fallback(move || async move { redirect })).await;
    config.bravado.as_mut().expect("feed").api_origin = format!("http://{grants}");
    let dir = TempDir::new().expect("dir");
    run_for(supervisor(config, &dir), 1, Duration::from_millis(300)).await;
    assert_eq!(reached.load(Ordering::SeqCst), 0);
}

/// Found on the live feed: proofs inside the read loop made Flash slower than Standard.
#[tokio::test]
async fn slow_sell_proofs_never_delay_the_pending_fills_behind_them() {
    let mut script = Vec::new();
    for i in 0..5 {
        for name in ["fill_pending", "fill_mined"] {
            let mut value = sell(name);
            value["tx_hash"] = json!(format!("0x{i:064x}"));
            script.push(value);
        }
    }
    script.push(elsewhere(fixture("fill_pending")));
    let server = Arc::new(FeedServer {
        script,
        ..FeedServer::default()
    });
    let slow = Chain {
        delay: Duration::from_millis(700),
        ..Chain::holding(4_000)
    };
    let config = OnchainDetectionConfig {
        rpc_http_url: Some(slow.serve().await),
        ..feed_config(&server).await
    };
    let dir = TempDir::new().expect("dir");
    let health = Arc::new(FlashFeedHealth::default());
    let detection = Arc::new(supervisor(config, &dir).with_flash_feed(Arc::clone(&health)));
    let (_roster, watched) = watch::channel(vec![leader()]);
    let (signal_tx, mut signals) = mpsc::channel(64);
    let (stop, stopped) = watch::channel(false);
    let run = tokio::spawn(detection.run_until_shutdown(watched, signal_tx, stopped));
    while !health.is_available(Utc::now().timestamp_millis()) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let first = tokio::time::timeout(Duration::from_millis(400), signals.recv())
        .await
        .expect("the BUY must not wait for the proofs")
        .expect("signal");
    assert_eq!((first.side, first.provisional), (OrderSide::Buy, true));
    stop.send(true).expect("stop");
    run.await.expect("join").expect("clean stop");
}

#[tokio::test]
async fn failed_settlements_and_late_pending_frames_emit_nothing() {
    let watched = AHashSet::from_iter([leader()]);
    let dir = TempDir::new().expect("dir");
    let telemetry = Arc::new(TelemetryHub::default());
    let detection =
        supervisor(OnchainDetectionConfig::default(), &dir).with_telemetry(Arc::clone(&telemetry));
    for status in ["reverted", "dropped", "replaced", "finalized"] {
        let mut value = fixture("fill_pending");
        value["status"] = json!(status);
        let signals = ingest(&detection, &frame(&value), &watched).await;
        assert!(signals.is_empty(), "{status}");
    }
    let reported = telemetry.snapshot(10).to_string();
    for (status, visible) in [("reverted", true), ("dropped", true), ("finalized", false)] {
        assert_eq!(reported.contains(status), visible, "{status}");
    }
    let mined = frame(&fixture("fill_mined"));
    let fill = mined.leader_fills(&watched).remove(0);
    let received_at = fill.received_at;
    tokio::time::sleep(Duration::from_millis(5)).await;
    // A fill that waited in the queue keeps its arrival time.
    let signal = detection.accept_mined_fill(fill).await.expect("signal");
    assert_eq!(signal.observed_at, Some(received_at));
    let late = frame(&fixture("fill_pending"));
    assert!(ingest(&detection, &late, &watched).await.is_empty());
}

#[test]
fn credential_comes_from_private_settings_only_and_is_redacted() {
    let load = |yaml: &str, env: &[(&str, &str)]| {
        let root = TempDir::new().expect("root");
        std::fs::create_dir(root.path().join("config")).expect("config dir");
        std::fs::write(root.path().join("config/detection.yml"), yaml).expect("yaml");
        AppConfig::load(LoadConfigOptions {
            deployment_root: Some(root.path().to_path_buf()),
            env_vars: Some(
                env.iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect(),
            ),
            ..LoadConfigOptions::default()
        })
    };
    let config = load(
        "verify_erc1155_prefill: true\n",
        &[
            ("PMCOPY__DETECTION__BRAVADO__API_KEY", "private-key-id"),
            ("PMCOPY__DETECTION__BRAVADO__API_SECRET", "private-hmac"),
        ],
    )
    .expect("environment credential");
    assert_eq!(
        config.str_at(&["detection", "bravado", "api_secret"]),
        "private-hmac"
    );
    assert!(!config.to_redacted_json().to_string().contains("private-"));
    for key in ["api_key", "api_secret"] {
        let yaml = format!("bravado:\n  {key}: private-value\n");
        assert!(load(&yaml, &[]).is_err(), "{key} must not live in YAML");
    }
}
