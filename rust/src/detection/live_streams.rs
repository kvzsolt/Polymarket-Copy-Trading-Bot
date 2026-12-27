//! Live Polygon JSON-RPC WebSocket (`eth_subscribe("logs")` across grouped 100-leader batches) &
//! Bravado mempool fill feed `OnchainDetectionSupervisor` with bounded `eth_getLogs` catch-up,
//! ERC-1155 `balanceOf(address,uint256)` pre-fill inventory proof, `SqliteDetectionState` dedup/reorg
//! ledger, `LeaderSellScopeGuard` + PostgreSQL persistence, and exponential reconnect backoff.

use std::fmt;
use std::future::Future;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, Instant};

use ahash::AHashSet;
use alloy_primitives::{Address, U256};
use alloy_sol_types::{SolCall, sol};
use chrono::Utc;
use futures_util::stream::FuturesUnordered;
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::postgres::PgPool;
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::detection::bravado::{
    BravadoFeedConfig, FeedFrame, LeaderFill, SettlementNonce, subscription_messages,
};
use crate::detection::order_filled::{
    DetectionConfidence, LeaderSellScopeGuard, MAX_FILL_AMOUNT, ORDER_FILLED_TOPIC0_HEX,
    OrderFilledSignal, WATCHED_TOPIC_FILTER_CAP, WatchedRole, amounts_to_size_price_usdc,
    build_signal_from_log, decode_order_filled_log, grouped_log_subscription_batches,
};
use crate::detection::positions::{FillRef, PositionOrder, SellHold};
use crate::detection::providers::{ProviderRevisionLedger, plan_bounded_log_recovery};
use crate::detection::sqlite_state::{MinedActionObservation, SqliteDetectionState};
use crate::domain::contracts::{
    CTF_ADDRESS, CTF_EXCHANGE_V2_ADDRESS, EXCHANGE_V3_ADDRESS, NEG_RISK_EXCHANGE_V2_ADDRESS,
    POSITION_MANAGER_ADDRESS,
};
use crate::domain::flash_feed::FlashFeedHealth;
use crate::domain::secrets::REDACTED_MASK;
use crate::error::{BotError, BotResult};
use crate::math::units::{EvmAddress, MICRO_SCALE, OrderSide};
use crate::storage::postgres::extended_repos::LeaderSellSafetyScopeRepo;
use crate::telemetry::{TelemetryEventType, TelemetryHub};

sol! {
    function balanceOf(address account, uint256 id) external view returns (uint256);
}

const MAX_RPC_WS_FRAME_BYTES: usize = 2 * 1024 * 1024;
const FEED_PING_INTERVAL: Duration = Duration::from_secs(15);
/// Three unanswered pings: the socket is dead even though it still looks open.
const FEED_IDLE_LIMIT: Duration = Duration::from_secs(45);
/// A pending SELL that cannot prove the leader's balance this fast is left to the mined fill.
const PENDING_SELL_PROOF_TIMEOUT: Duration = Duration::from_millis(1_500);
/// Pending SELL proofs in flight. Above this the SELL is left to the mined fill as well.
const MAX_PENDING_SELL_PROOFS: usize = 32;
/// Mined fills waiting for their balance proof. Above this they are left to the Polygon logs.
const MINED_FILL_QUEUE: usize = 1_024;
/// Locks that keep the two mined sources in order per position. Positions may share one.
const MINED_TURNS: usize = 64;
/// The feed can be a moment ahead of the node that is asked for the logs of a block. Waiting
/// two seconds for a mined exit is cheaper than sizing it by the emergency fraction.
const BLOCK_LOG_ATTEMPTS: u32 = 6;
const BLOCK_LOG_RETRY_DELAY: Duration = Duration::from_millis(400);
/// Reads of a leader's old balance before its current one has to do.
const BALANCE_ATTEMPTS: u32 = 3;

type PolygonStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;
/// Undelivered signals of an earlier run are still sent this long, about as far as the default
/// log recovery reaches back.
const UNDELIVERED_LIMIT_MS: i64 = 4 * 60 * 60 * 1_000;

/// Holds back the trades of a new stream until the ones missed before it are through. A leader who
/// bought during the interruption and sells right after it would otherwise be followed the wrong
/// way round.
struct LiveGate {
    open_subscriptions: u64,
    subscribed: watch::Sender<bool>,
    caught_up: watch::Receiver<bool>,
    held: Vec<Value>,
    held_bytes: usize,
}

/// Pause between two attempts to catch up while live trades wait for it.
const CATCH_UP_RETRY: Duration = Duration::from_secs(2);
/// A log takes about one kilobyte. A node that sends more than this while the gate is closed is
/// not reporting trades.
const MAX_HELD_BYTES: usize = 16 * 1_024 * 1_024;

impl LiveGate {
    /// The held trades go first, so the gate stays closed until they are taken.
    fn is_open(&self) -> bool {
        self.held.is_empty() && *self.caught_up.borrow()
    }

    async fn caught_up(&mut self) {
        // The sender lives as long as the session.
        let _ = self.caught_up.wait_for(|&done| done).await;
    }

    fn confirm_subscription(&mut self) {
        self.open_subscriptions = self.open_subscriptions.saturating_sub(1);
        if self.open_subscriptions == 0 {
            self.subscribed.send_replace(true);
        }
    }

    /// Whether a log of `bytes` may pass now. If not, it is held.
    fn lets_through(&mut self, log: &Value, bytes: usize) -> BotResult<bool> {
        if self.is_open() {
            return Ok(true);
        }
        self.held_bytes += bytes;
        if self.held_bytes > MAX_HELD_BYTES {
            return Err(BotError::Transport("polygon_ws_backlog_oversized".into()));
        }
        self.held.push(log.clone());
        Ok(false)
    }

    fn take_held(&mut self) -> Vec<Value> {
        self.held_bytes = 0;
        std::mem::take(&mut self.held)
    }
}

/// Configuration for `OnchainDetectionSupervisor` (`Debug` redacts provider URLs carrying API keys).
#[derive(Clone)]
pub struct OnchainDetectionConfig {
    pub rpc_ws_url: Option<String>,
    pub rpc_http_url: Option<String>,
    pub bravado: Option<BravadoFeedConfig>,
    pub stream_id: String,
    pub group_size: usize,
    pub overlap_blocks: u64,
    pub maximum_gap_blocks: u64,
    pub max_chunk_blocks: u64,
    pub verify_erc1155_prefill: bool,
    /// Limit for one WebSocket connection attempt, TLS and upgrade included.
    pub connect_timeout: Duration,
    pub stream_ping_interval: Duration,
    /// A Polygon stream without any frame for this long, not even a pong, is replaced.
    pub stream_idle_limit: Duration,
    /// How often the logs are read again next to an open stream.
    pub catch_up_interval: Duration,
    /// How long the trades missed before a new stream may hold back its live ones.
    pub longest_catch_up: Duration,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for OnchainDetectionConfig {
    fn default() -> Self {
        Self {
            rpc_ws_url: None,
            rpc_http_url: None,
            bravado: None,
            stream_id: "polygon_logs_v2".to_owned(),
            group_size: WATCHED_TOPIC_FILTER_CAP,
            overlap_blocks: 5,
            maximum_gap_blocks: 2_000,
            max_chunk_blocks: 250,
            verify_erc1155_prefill: true,
            connect_timeout: Duration::from_secs(10),
            stream_ping_interval: Duration::from_secs(15),
            stream_idle_limit: Duration::from_secs(45),
            catch_up_interval: Duration::from_secs(60),
            longest_catch_up: Duration::from_secs(15),
            initial_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(30),
        }
    }
}

impl fmt::Debug for OnchainDetectionConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OnchainDetectionConfig")
            .field(
                "rpc_ws_url",
                &self.rpc_ws_url.as_ref().map(|_| REDACTED_MASK),
            )
            .field(
                "rpc_http_url",
                &self.rpc_http_url.as_ref().map(|_| REDACTED_MASK),
            )
            .field("bravado", &self.bravado)
            .field("stream_id", &self.stream_id)
            .field("group_size", &self.group_size)
            .field("verify_erc1155_prefill", &self.verify_erc1155_prefill)
            .finish()
    }
}

/// Encode `ERC1155.balanceOf(account, token_id)` calldata (`0x00fdd58e...`).
pub fn encode_erc1155_balance_of_calldata(
    account: EvmAddress,
    token_id: &str,
) -> BotResult<String> {
    let tid_u256 = U256::from_str_radix(token_id.trim(), 10)
        .map_err(|_| BotError::InvalidAmount("invalid decimal token_id for balanceOf".into()))?;
    let call = balanceOfCall {
        account: Address::from_slice(account.as_bytes()),
        id: tid_u256,
    };
    Ok(format!("0x{}", hex::encode(call.abi_encode())))
}

/// Decode `eth_call` hex result of `ERC1155.balanceOf` into 6-decimal `Decimal` shares.
pub fn decode_erc1155_balance_shares(raw_hex: &str) -> BotResult<Decimal> {
    let stripped = raw_hex
        .trim()
        .strip_prefix("0x")
        .or_else(|| raw_hex.trim().strip_prefix("0X"))
        .unwrap_or_else(|| raw_hex.trim());
    if stripped.is_empty() {
        return Err(BotError::Transport("empty_erc1155_balance_result".into()));
    }
    let padded = if stripped.len() < 64 {
        format!("{stripped:0>64}")
    } else {
        stripped.to_owned()
    };
    let bytes = hex::decode(&padded)
        .map_err(|_| BotError::Transport("malformed_erc1155_balance_hex".into()))?;
    let decoded = balanceOfCall::abi_decode_returns(&bytes)
        .map_err(|_| BotError::Transport("erc1155_abi_decode_failed".into()))?;
    let raw_micro: u128 = decoded
        .try_into()
        .ok()
        .filter(|raw| *raw <= MAX_FILL_AMOUNT)
        .ok_or_else(|| BotError::InvalidAmount("erc1155_balance_overflow".into()))?;
    Ok(Decimal::from(raw_micro) / Decimal::from(MICRO_SCALE))
}

/// A mined fill on its way to the copy worker. Dropping it after sending lets the next fill of
/// the position pass.
struct MinedDelivery<'a> {
    signal: OrderFilledSignal,
    _turn: tokio::sync::MutexGuard<'a, ()>,
    _hold: Option<SellHold>,
}

struct QueuedFill {
    fill: LeaderFill,
    hold: Option<SellHold>,
}

/// Runnable multipath leader trade detection supervisor.
pub struct OnchainDetectionSupervisor {
    config: OnchainDetectionConfig,
    sqlite_state: Arc<Mutex<SqliteDetectionState>>,
    sell_scope_guard: Arc<LeaderSellScopeGuard>,
    revision_ledger: Arc<Mutex<ProviderRevisionLedger>>,
    pg_pool: Option<PgPool>,
    http: reqwest::Client,
    stream_connected: Arc<AtomicBool>,
    last_event_ms: Arc<AtomicI64>,
    flash_feed: Arc<FlashFeedHealth>,
    telemetry: Option<Arc<TelemetryHub>>,
    positions: PositionOrder,
    mined_turns: [tokio::sync::Mutex<()>; MINED_TURNS],
    turn_hasher: ahash::RandomState,
    undelivered_sent: AtomicBool,
}

#[allow(deprecated)]
fn ensure_rustls_ring_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

impl OnchainDetectionSupervisor {
    pub fn new(
        config: OnchainDetectionConfig,
        sqlite_state: Arc<Mutex<SqliteDetectionState>>,
        sell_scope_guard: Arc<LeaderSellScopeGuard>,
        pg_pool: Option<PgPool>,
    ) -> BotResult<Self> {
        ensure_rustls_ring_provider();
        let http = reqwest::Client::builder()
            .no_proxy()
            // A redirect would carry the feed credential headers to another origin.
            .redirect(reqwest::redirect::Policy::none())
            .tcp_nodelay(true)
            .timeout(Duration::from_secs(8))
            .connect_timeout(Duration::from_secs(3))
            .build()
            .map_err(|_| BotError::Transport("detection_http_client_init_failed".into()))?;

        Ok(Self {
            config,
            sqlite_state,
            sell_scope_guard,
            revision_ledger: Arc::new(Mutex::new(ProviderRevisionLedger::new())),
            pg_pool,
            http,
            stream_connected: Arc::new(AtomicBool::new(false)),
            last_event_ms: Arc::new(AtomicI64::new(0)),
            flash_feed: Arc::default(),
            telemetry: None,
            positions: PositionOrder::default(),
            mined_turns: std::array::from_fn(|_| tokio::sync::Mutex::new(())),
            turn_hasher: ahash::RandomState::new(),
            undelivered_sent: AtomicBool::new(false),
        })
    }

    /// Share the gauge that tells task policy whether Flash may rely on pending fills.
    #[must_use]
    pub fn with_flash_feed(mut self, flash_feed: Arc<FlashFeedHealth>) -> Self {
        self.flash_feed = flash_feed;
        self
    }

    /// Share the settlements that failed, so the copy worker can drop a signal still queued.
    #[must_use]
    pub fn with_positions(mut self, positions: PositionOrder) -> Self {
        self.positions = positions;
        self
    }

    /// Report feed state changes and failed leader settlements to the operator console.
    #[must_use]
    pub fn with_telemetry(mut self, telemetry: Arc<TelemetryHub>) -> Self {
        self.telemetry = Some(telemetry);
        self
    }

    fn report_feed(&self, state: &str, detail: &str, tx_hash: Option<&str>) {
        if let Some(ref telemetry) = self.telemetry {
            telemetry.emit(
                TelemetryEventType::WssState,
                "detection",
                json!({
                    "stream": "bravado_fills",
                    "state": state,
                    "detail": detail,
                    "tx_hash": tx_hash,
                }),
            );
        }
    }

    fn mark_feed_live(&self) {
        if self.flash_feed.mark_live() {
            self.report_feed("live", "", None);
        }
    }

    #[must_use]
    pub fn is_connected(&self) -> bool {
        self.stream_connected.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn last_event_ms(&self) -> i64 {
        self.last_event_ms.load(Ordering::Acquire)
    }

    /// Rehydrate in-memory `LeaderSellScopeGuard` from durable `leader_sell_safety_scopes` rows in PostgreSQL.
    pub async fn rehydrate_sell_safety_scopes(&self) -> BotResult<usize> {
        let Some(ref pool) = self.pg_pool else {
            return Ok(0);
        };
        let rows = LeaderSellSafetyScopeRepo::list_degraded_scopes(pool).await?;
        let parsed: Vec<(EvmAddress, String)> = rows
            .into_iter()
            .filter_map(|r| {
                let addr = EvmAddress::from_str(&r.leader_wallet).ok()?;
                Some((addr, r.token_id))
            })
            .collect();
        Ok(self.sell_scope_guard.hydrate_degraded_scopes(parsed))
    }

    /// Supervise Polygon JSON-RPC `eth_subscribe("logs")` (with pre-stream `eth_getLogs` catch-up)
    /// and the optional Bravado fill feed concurrently with exponential reconnect backoff until `shutdown` triggers.
    pub async fn run_until_shutdown(
        self: Arc<Self>,
        watched_rx: watch::Receiver<Vec<EvmAddress>>,
        signal_tx: mpsc::Sender<OrderFilledSignal>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> BotResult<()> {
        let _ = self.rehydrate_sell_safety_scopes().await;
        self.send_undelivered(&signal_tx).await?;

        let mut handles = Vec::new();

        if self.config.rpc_ws_url.is_some() {
            let sup = Arc::clone(&self);
            let wrx = watched_rx.clone();
            let stx = signal_tx.clone();
            let srx = shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                sup.supervise_polygon_ws_loop(wrx, stx, srx).await;
            }));
        } else if self.config.rpc_http_url.is_some() {
            // Fallback HTTP `eth_getLogs` polling loop when only an HTTP RPC URL is configured.
            let sup = Arc::clone(&self);
            let wrx = watched_rx.clone();
            let stx = signal_tx.clone();
            let srx = shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                sup.supervise_http_get_logs_poll_loop(wrx, stx, srx).await;
            }));
        }

        if let Some(feed) = self.config.bravado.clone() {
            let sup = Arc::clone(&self);
            let wrx = watched_rx;
            let stx = signal_tx;
            let srx = shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                sup.supervise_bravado_loop(&feed, wrx, stx, srx).await;
            }));
        }

        if handles.is_empty() {
            return Ok(());
        }

        let _ = shutdown_rx.wait_for(|&stop| stop).await;
        self.stream_connected.store(false, Ordering::Release);
        for h in handles {
            h.abort();
        }
        Ok(())
    }

    /// Send the mined signals that an earlier run journaled but never finished. The journal
    /// already counts them as seen, so no source would report them again.
    async fn send_undelivered(&self, signal_tx: &mpsc::Sender<OrderFilledSignal>) -> BotResult<()> {
        if self.undelivered_sent.load(Ordering::Acquire) {
            return Ok(());
        }
        let oldest_ms = Utc::now().timestamp_millis() - UNDELIVERED_LIMIT_MS;
        let signals = self.sqlite_state.lock().undelivered(oldest_ms)?;
        for signal in signals {
            let _ = signal_tx.send(signal).await;
        }
        self.undelivered_sent.store(true, Ordering::Release);
        Ok(())
    }

    async fn supervise_http_get_logs_poll_loop(
        &self,
        mut watched_rx: watch::Receiver<Vec<EvmAddress>>,
        signal_tx: mpsc::Sender<OrderFilledSignal>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let mut backoff = self.config.initial_backoff.max(Duration::from_millis(250));
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            let wallets = watched_rx.borrow_and_update().clone();
            if wallets.is_empty() {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() { break; }
                    }
                    res = watched_rx.changed() => {
                        if res.is_err() { break; }
                    }
                }
                continue;
            }
            match self.catch_up_from_checkpoint(&wallets, &signal_tx).await {
                Ok(_) => {
                    self.stream_connected.store(true, Ordering::Release);
                    backoff = self.config.initial_backoff.max(Duration::from_millis(250));
                    tokio::select! {
                        _ = shutdown_rx.changed() => {
                            if *shutdown_rx.borrow() { break; }
                        }
                        _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "polygon_logs_unavailable");
                    self.stream_connected.store(false, Ordering::Release);
                    tokio::select! {
                        _ = shutdown_rx.changed() => {
                            if *shutdown_rx.borrow() { break; }
                        }
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(self.config.max_backoff);
                }
            }
        }
    }

    async fn supervise_polygon_ws_loop(
        &self,
        mut watched_rx: watch::Receiver<Vec<EvmAddress>>,
        signal_tx: mpsc::Sender<OrderFilledSignal>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let mut backoff = self.config.initial_backoff.max(Duration::from_millis(50));
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            let wallets = watched_rx.borrow_and_update().clone();
            if wallets.is_empty() {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() { break; }
                    }
                    res = watched_rx.changed() => {
                        if res.is_err() { break; }
                    }
                }
                continue;
            }

            let session_started = Instant::now();
            // Also when the stream cannot be opened, trades keep arriving at the pace of the retries.
            if let Err(error) = self.catch_up_from_checkpoint(&wallets, &signal_tx).await {
                tracing::warn!(%error, "polygon_logs_unavailable");
            }
            if let Err(error) = self
                .run_polygon_ws_session(&wallets, &mut watched_rx, &signal_tx, &mut shutdown_rx)
                .await
            {
                tracing::warn!(%error, "polygon_stream_interrupted");
            }
            self.stream_connected.store(false, Ordering::Release);

            if *shutdown_rx.borrow() {
                break;
            }
            if session_started.elapsed() >= Duration::from_secs(30) {
                backoff = self.config.initial_backoff.max(Duration::from_millis(50));
            }
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() { break; }
                }
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(self.config.max_backoff);
        }
    }

    /// Keep the feed connected and process its mined fills in order next to it.
    async fn supervise_bravado_loop(
        &self,
        feed: &BravadoFeedConfig,
        watched_rx: watch::Receiver<Vec<EvmAddress>>,
        signal_tx: mpsc::Sender<OrderFilledSignal>,
        shutdown_rx: watch::Receiver<bool>,
    ) {
        let (mined_tx, mut mined_rx) = mpsc::channel::<QueuedFill>(MINED_FILL_QUEUE);
        let signals = signal_tx.clone();
        let mined_worker = async move {
            while let Some(QueuedFill { fill, hold }) = mined_rx.recv().await {
                if let Some(delivery) = self.admit_feed_fill(fill, hold).await {
                    let _ = signals.send(delivery.signal.clone()).await;
                }
            }
        };
        tokio::join!(
            self.keep_bravado_connected(feed, watched_rx, signal_tx, mined_tx, shutdown_rx),
            mined_worker,
        );
    }

    async fn keep_bravado_connected(
        &self,
        feed: &BravadoFeedConfig,
        mut watched_rx: watch::Receiver<Vec<EvmAddress>>,
        signal_tx: mpsc::Sender<OrderFilledSignal>,
        mined_tx: mpsc::Sender<QueuedFill>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let initial = self.config.initial_backoff.max(Duration::from_millis(50));
        let mut backoff = initial;
        while !*shutdown_rx.borrow() {
            let started = Instant::now();
            let outcome = tokio::select! {
                _ = shutdown_rx.wait_for(|&stop| stop) => break,
                outcome = self.run_bravado_session(feed, &mut watched_rx, &signal_tx, &mined_tx) => outcome,
            };
            self.flash_feed.mark_lost(Utc::now().timestamp_millis());
            match outcome {
                Ok(()) if watched_rx.has_changed().is_err() => break,
                Ok(()) => {
                    // The leader roster changed: resubscribe at once.
                    backoff = initial;
                    continue;
                }
                Err(error) => self.report_feed("interrupted", &error.to_string(), None),
            }
            if started.elapsed() >= Duration::from_secs(30) {
                backoff = initial;
            }
            tokio::select! {
                _ = shutdown_rx.wait_for(|&stop| stop) => break,
                () = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(self.config.max_backoff);
        }
        self.flash_feed.mark_lost(Utc::now().timestamp_millis());
    }

    /// Perform bounded `eth_getLogs` catch-up from `SqliteDetectionState::get_checkpoint` up to `eth_blockNumber`.
    pub async fn catch_up_from_checkpoint(
        &self,
        watched_wallets: &[EvmAddress],
        signal_tx: &mpsc::Sender<OrderFilledSignal>,
    ) -> BotResult<usize> {
        let Some(ref http_url) = self.config.rpc_http_url else {
            return Ok(0);
        };
        if watched_wallets.is_empty() {
            return Ok(0);
        }

        let checkpoint_opt = {
            let guard = self.sqlite_state.lock();
            guard.get_checkpoint(&self.config.stream_id)?
        };
        let head_block = self.rpc_eth_block_number(http_url).await?;
        let Some(cp) = checkpoint_opt else {
            let now_ms = Utc::now().timestamp_millis();
            let mut guard = self.sqlite_state.lock();
            let _ = guard.advance_checkpoint(&self.config.stream_id, head_block, "", now_ms)?;
            return Ok(0);
        };

        let windows = match plan_bounded_log_recovery(
            cp.block_number,
            head_block,
            self.config.overlap_blocks,
            self.config.maximum_gap_blocks,
            self.config.max_chunk_blocks,
        ) {
            Ok(w) => w,
            Err(_) => {
                // Too much to read, and trades this old must not be copied any more. Waiting
                // would only miss the next ones too.
                tracing::error!(
                    from_block = cp.block_number,
                    to_block = head_block,
                    "trades_missed: the bot was away for too long and skips these blocks. Check \
                     whether the followed traders still hold your open positions."
                );
                self.report_feed("trades_missed", "gap_exceeds_limit", None);
                let now_ms = Utc::now().timestamp_millis();
                self.sqlite_state.lock().advance_checkpoint(
                    &self.config.stream_id,
                    head_block,
                    "",
                    now_ms,
                )?;
                return Ok(0);
            }
        };
        if windows.is_empty() {
            return Ok(0);
        }

        let watched_set: AHashSet<EvmAddress> = watched_wallets.iter().copied().collect();
        let batches = grouped_log_subscription_batches(watched_wallets, self.config.group_size);
        let mut emitted = 0_usize;

        for win in &windows {
            for pair in &batches {
                for sub_param in pair {
                    let Some(filter_obj) = sub_param
                        .as_array()
                        .and_then(|arr| arr.get(1))
                        .and_then(Value::as_object)
                    else {
                        continue;
                    };
                    let mut get_logs_filter = filter_obj.clone();
                    get_logs_filter.insert(
                        "fromBlock".into(),
                        Value::String(format!("0x{:x}", win.from_block)),
                    );
                    get_logs_filter.insert(
                        "toBlock".into(),
                        Value::String(format!("0x{:x}", win.to_block)),
                    );

                    let logs = self
                        .rpc_eth_get_logs(http_url, Value::Object(get_logs_filter))
                        .await?;
                    for log_val in &logs {
                        if let Some(delivery) = self.admit_log(log_val, &watched_set, true).await?
                            && signal_tx.send(delivery.signal.clone()).await.is_ok()
                        {
                            emitted += 1;
                        }
                    }
                }
            }
            let now_ms = Utc::now().timestamp_millis();
            let mut guard = self.sqlite_state.lock();
            let _ = guard.advance_checkpoint(&self.config.stream_id, win.to_block, "", now_ms)?;
        }

        Ok(emitted)
    }

    async fn run_polygon_ws_session(
        &self,
        initial_wallets: &[EvmAddress],
        watched_rx: &mut watch::Receiver<Vec<EvmAddress>>,
        signal_tx: &mpsc::Sender<OrderFilledSignal>,
        shutdown_rx: &mut watch::Receiver<bool>,
    ) -> BotResult<()> {
        let ws_url = self
            .config
            .rpc_ws_url
            .as_deref()
            .ok_or_else(|| BotError::Config("rpc_ws_url missing".into()))?;

        let (mut ws, _) = timeout(self.config.connect_timeout, connect_async(ws_url))
            .await
            .map_err(|_| BotError::Transport("polygon_ws_connect_timeout".into()))?
            .map_err(|_| BotError::Transport("polygon_ws_connect_failed".into()))?;
        self.stream_connected.store(true, Ordering::Release);

        let watched_set: AHashSet<EvmAddress> = initial_wallets.iter().copied().collect();
        let batches = grouped_log_subscription_batches(initial_wallets, self.config.group_size);
        let mut req_id = 1_u64;
        for batch in batches {
            for params_val in batch {
                let sub_msg = json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "method": "eth_subscribe",
                    "params": params_val,
                });
                req_id += 1;
                ws.send(Message::Text(sub_msg.to_string().into()))
                    .await
                    .map_err(|_| BotError::Transport("polygon_ws_subscribe_failed".into()))?;
            }
        }

        // Side by side, because both may wait for the same position.
        let (subscribed, is_subscribed) = watch::channel(false);
        let (caught_up, is_caught_up) = watch::channel(false);
        let gate = LiveGate {
            open_subscriptions: req_id - 1,
            subscribed,
            caught_up: is_caught_up,
            held: Vec::new(),
            held_bytes: 0,
        };
        // Late copies are better than none, so a slow node cannot hold back the live trades.
        let give_up = async {
            tokio::time::sleep(self.config.longest_catch_up).await;
            caught_up.send_replace(true);
            std::future::pending().await
        };
        tokio::select! {
            ended = self.read_polygon_ws(ws, gate, &watched_set, watched_rx, signal_tx, shutdown_rx) => ended,
            () = self.keep_caught_up(initial_wallets, signal_tx, is_subscribed, &caught_up) => Ok(()),
            () = give_up => Ok(()),
        }
    }

    /// Read the logs again while a stream is open. The first pass covers the moment between the
    /// last read and the subscription, the later ones everything the stream does not report, and
    /// they move the last seen block forward while no followed trader trades.
    ///
    /// `caught_up` is set after the first pass that began with every subscription in place: only
    /// then no trade is missing between the logs and the stream.
    async fn keep_caught_up(
        &self,
        wallets: &[EvmAddress],
        signal_tx: &mpsc::Sender<OrderFilledSignal>,
        mut subscribed: watch::Receiver<bool>,
        caught_up: &watch::Sender<bool>,
    ) {
        loop {
            let complete = *subscribed.borrow_and_update();
            let read = self.catch_up_from_checkpoint(wallets, signal_tx).await;
            if let Err(error) = &read {
                tracing::warn!(%error, "polygon_logs_unavailable");
            }
            if complete && read.is_ok() {
                caught_up.send_replace(true);
            }
            let pause = if *caught_up.borrow() {
                self.config.catch_up_interval
            } else {
                self.config.catch_up_interval.min(CATCH_UP_RETRY)
            };
            tokio::select! {
                () = tokio::time::sleep(pause) => {}
                Ok(()) = subscribed.changed() => {}
            }
        }
    }

    async fn read_polygon_ws(
        &self,
        mut ws: PolygonStream,
        mut gate: LiveGate,
        watched_set: &AHashSet<EvmAddress>,
        watched_rx: &mut watch::Receiver<Vec<EvmAddress>>,
        signal_tx: &mpsc::Sender<OrderFilledSignal>,
        shutdown_rx: &mut watch::Receiver<bool>,
    ) -> BotResult<()> {
        let mut ping_interval = tokio::time::interval(self.config.stream_ping_interval);
        ping_interval.tick().await;
        let mut last_frame = Instant::now();

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        let _ = ws.close(None).await;
                        return Ok(());
                    }
                }
                changed = watched_rx.changed() => {
                    // Reconnect cleanly when leader roster changes so grouped `eth_subscribe` filters match 100%!
                    let _ = ws.close(None).await;
                    if changed.is_err() {
                        return Ok(());
                    }
                    return Ok(());
                }
                () = gate.caught_up(), if !gate.is_open() => {
                    for log in gate.take_held() {
                        if let Some(delivery) = self.admit_log(&log, watched_set, false).await? {
                            let _ = signal_tx.send(delivery.signal.clone()).await;
                        }
                    }
                }
                _ = ping_interval.tick() => {
                    if last_frame.elapsed() >= self.config.stream_idle_limit {
                        return Err(BotError::Transport("polygon_ws_idle".into()));
                    }
                    if ws.send(Message::Ping(Vec::new().into())).await.is_err() {
                        return Err(BotError::Transport("polygon_ws_ping_failed".into()));
                    }
                }
                frame_opt = ws.next() => {
                    last_frame = Instant::now();
                    match frame_opt {
                        Some(Ok(Message::Text(text))) => {
                            if text.len() > MAX_RPC_WS_FRAME_BYTES {
                                return Err(BotError::Transport("polygon_ws_frame_oversized".into()));
                            }
                            let Ok(env) = serde_json::from_str::<Value>(text.as_ref()) else {
                                continue;
                            };
                            if env.get("error").is_some() {
                                return Err(BotError::Transport("polygon_ws_subscription_refused".into()));
                            }
                            if env.get("id").is_some() && env.get("result").is_some() {
                                gate.confirm_subscription();
                            }
                            if env.get("method").and_then(Value::as_str) == Some("eth_subscription")
                                && let Some(log_val) = env.pointer("/params/result")
                                && gate.lets_through(log_val, text.len())?
                                && let Some(delivery) = self.admit_log(log_val, watched_set, false).await?
                            {
                                let _ = signal_tx.send(delivery.signal.clone()).await;
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            let _ = ws.send(Message::Pong(payload)).await;
                        }
                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                            return Err(BotError::Transport("polygon_ws_closed".into()));
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    /// Run one feed connection. `Ok` means the leader roster changed or its sender is gone.
    ///
    /// The loop never waits for an RPC call: a slow balance proof of one leader must not delay
    /// the pending fills of all others, whose whole value is being early.
    async fn run_bravado_session(
        &self,
        feed: &BravadoFeedConfig,
        watched_rx: &mut watch::Receiver<Vec<EvmAddress>>,
        signal_tx: &mpsc::Sender<OrderFilledSignal>,
        mined_tx: &mpsc::Sender<QueuedFill>,
    ) -> BotResult<()> {
        let wallets = watched_rx.borrow_and_update().clone();
        if wallets.is_empty() {
            // Nothing to follow: do not hold a metered connection open.
            let _ = watched_rx.changed().await;
            return Ok(());
        }
        let watched: AHashSet<EvmAddress> = wallets.iter().copied().collect();
        let grant = feed.fetch_grant(&self.http).await?;
        let connect = connect_async(feed.upgrade_request(&grant)?);
        let (mut ws, _) = timeout(self.config.connect_timeout, connect)
            .await
            .map_err(|_| BotError::Transport("bravado_ws_connect_timeout".into()))?
            .map_err(|_| BotError::Transport("bravado_ws_connect_failed".into()))?;
        let subscriptions = subscription_messages(&wallets);
        let mut unacknowledged = subscriptions.len();
        for message in subscriptions {
            ws.send(Message::Text(message.into()))
                .await
                .map_err(|_| BotError::Transport("bravado_ws_subscribe_failed".into()))?;
        }

        let mut ping = tokio::time::interval(FEED_PING_INTERVAL);
        ping.tick().await;
        let mut last_frame = Instant::now();
        // Set by the provider's own status frames, which may precede the acknowledgements.
        let mut degraded = false;
        let mut sell_proofs = FuturesUnordered::new();
        loop {
            tokio::select! {
                _ = watched_rx.changed() => {
                    let _ = ws.close(None).await;
                    return Ok(());
                }
                Some(proven) = sell_proofs.next() => {
                    if let Some(signal) = proven {
                        self.offer_pending(signal_tx, signal);
                    }
                }
                _ = ping.tick() => {
                    if last_frame.elapsed() >= FEED_IDLE_LIMIT {
                        return Err(BotError::Transport("bravado_ws_idle".into()));
                    }
                    ws.send(Message::Text(r#"{"type":"ping"}"#.into()))
                        .await
                        .map_err(|_| BotError::Transport("bravado_ws_ping_failed".into()))?;
                }
                frame = ws.next() => {
                    last_frame = Instant::now();
                    let text = match frame {
                        Some(Ok(Message::Text(text))) => text,
                        Some(Ok(Message::Close(_)) | Err(_)) | None => {
                            return Err(BotError::Transport("bravado_ws_closed".into()));
                        }
                        Some(Ok(_)) => continue,
                    };
                    if text.len() > MAX_RPC_WS_FRAME_BYTES {
                        return Err(BotError::Transport("bravado_ws_frame_oversized".into()));
                    }
                    let Ok(frame) = serde_json::from_str::<FeedFrame>(&text) else {
                        continue;
                    };
                    match frame.kind.as_str() {
                        "fill" => {
                            self.report_failed_settlement(&frame);
                            for fill in frame.leader_fills(&watched) {
                                if fill.mined.is_some() {
                                    self.queue_mined(mined_tx, fill).await;
                                } else if fill.side() == OrderSide::Buy {
                                    if let Some(signal) = self.accept_pending_buy(fill) {
                                        self.offer_pending(signal_tx, signal);
                                    }
                                } else {
                                    // Registers the SELL now; without a proof it blocks later
                                    // fills of the position until its mined twin is through.
                                    let proof = self.accept_pending_sell(fill);
                                    if sell_proofs.len() < MAX_PENDING_SELL_PROOFS {
                                        sell_proofs.push(proof);
                                    }
                                }
                            }
                        }
                        "subscribed" => {
                            unacknowledged = unacknowledged.saturating_sub(1);
                            if unacknowledged == 0 && !degraded {
                                self.mark_feed_live();
                            }
                        }
                        "status" if frame.state == "live" => {
                            degraded = false;
                            if unacknowledged == 0 {
                                self.mark_feed_live();
                            }
                        }
                        "status" if frame.state == "degraded" => {
                            degraded = true;
                            self.flash_feed.mark_lost(Utc::now().timestamp_millis());
                            self.report_feed("degraded", "", None);
                        }
                        "error" => {
                            let code: String = frame
                                .code
                                .chars()
                                .filter(|c| c.is_ascii_uppercase() || *c == '_')
                                .take(40)
                                .collect();
                            return Err(BotError::Transport(format!("bravado_ws_error_{code}")));
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    /// Process one raw JSON-RPC `OrderFilled` log object (including `removed: true` reorg events),
    /// persisting into `SqliteDetectionState`, verifying ERC-1155 pre-fill inventory on SELLs, and
    /// returning `Some(OrderFilledSignal)` strictly when `ObservationDisposition::New` (or fresh `Recovered`).
    pub async fn ingest_eth_log_value(
        &self,
        log_val: &Value,
        watched_wallets: &AHashSet<EvmAddress>,
        is_recovery: bool,
    ) -> BotResult<Option<OrderFilledSignal>> {
        let delivery = self
            .admit_log(log_val, watched_wallets, is_recovery)
            .await?;
        Ok(delivery.map(|delivery| delivery.signal))
    }

    async fn admit_log(
        &self,
        log_val: &Value,
        watched_wallets: &AHashSet<EvmAddress>,
        is_recovery: bool,
    ) -> BotResult<Option<MinedDelivery<'_>>> {
        let is_removed = log_val
            .get("removed")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        if is_removed {
            let mut unremoved = log_val.clone();
            if let Some(obj) = unremoved.as_object_mut() {
                obj.insert("removed".into(), Value::Bool(false));
            }
            if let Some(decoded) = decode_order_filled_log(&unremoved) {
                let action_id = format!("{}:{}", decoded.tx_hash, decoded.log_index);
                let fp = compute_decoded_log_fingerprint(&decoded);
                let bn = decoded.block_number.unwrap_or(0);
                let mut guard = self.sqlite_state.lock();
                let _ = guard.observe(MinedActionObservation {
                    action_id: &action_id,
                    fingerprint: &fp,
                    tx_hash: &decoded.tx_hash,
                    block_number: bn,
                    block_hash: &decoded.block_hash,
                    removed: true,
                    recovered: is_recovery,
                });
                if bn > 0 {
                    let _ = guard.invalidate_block(&self.config.stream_id, bn, "reorg_removed_log");
                }
            }
            return Ok(None);
        }

        let Some(decoded) = decode_order_filled_log(log_val) else {
            return Ok(None);
        };
        let observed_at = Utc::now();
        let now_ms = observed_at.timestamp_millis();
        self.last_event_ms.store(now_ms, Ordering::Release);
        let action_id = format!("{}:{}", decoded.tx_hash, decoded.log_index);
        let event_ts = match (decoded.block_timestamp, decoded.block_number) {
            (Some(at), _) => at,
            // A trade that is caught up may be hours old, and not every node says so in its logs.
            // Reading them again repeats recent trades, whose time does not matter any more.
            (None, Some(block))
                if is_recovery && !self.sqlite_state.lock().is_journaled(&action_id)? =>
            {
                self.rpc_block_time(block).await?
            }
            _ => u64::try_from(observed_at.timestamp().max(0)).unwrap_or(0),
        };
        let Some(mut signal) = build_signal_from_log(&decoded, watched_wallets, Some(event_ts), "")
        else {
            return Ok(None);
        };
        signal.observed_at = Some(observed_at);

        let fp = compute_decoded_log_fingerprint(&decoded);
        let bn = decoded.block_number.unwrap_or(0);

        let hold =
            FillRef::of_signal(&signal).and_then(|fill| self.note_mined(&fill, &action_id, bn));
        let observation = MinedActionObservation {
            action_id: &action_id,
            fingerprint: &fp,
            tx_hash: &decoded.tx_hash,
            block_number: bn,
            block_hash: &decoded.block_hash,
            removed: false,
            recovered: is_recovery,
        };
        // Only reading the logs moves the last seen block: a live trade says nothing about the
        // blocks before it.
        self.admit_mined(signal, None, observation, hold).await
    }

    /// Tell the position tracker about a mined fill. The log recovery repeats recent blocks
    /// every few seconds and the second source repeats the first, so only a fill that is not
    /// journaled yet may change the order of its position.
    fn note_mined(&self, fill: &FillRef<'_>, action_id: &str, block: u64) -> Option<SellHold> {
        let repeated = self.sqlite_state.lock().is_journaled(action_id);
        if repeated.unwrap_or(false) {
            self.positions.repeated(fill, block);
            return None;
        }
        self.positions.mined(fill, block)
    }

    /// Let a mined fill through once, whichever source reports it first.
    ///
    /// The size is proven before the fill is journaled, and the journal entry carries the
    /// finished signal. A stop during the proof therefore leaves the fill unseen for the next
    /// run, and a stop after it leaves a signal that [`Self::send_undelivered`] sends again.
    async fn admit_mined(
        &self,
        mut signal: OrderFilledSignal,
        settlement: Option<SettlementNonce>,
        observation: MinedActionObservation<'_>,
        hold: Option<SellHold>,
    ) -> BotResult<Option<MinedDelivery<'_>>> {
        let slot = self
            .turn_hasher
            .hash_one((signal.leader_wallet, &signal.token_id));
        let slot = usize::try_from(slot % MINED_TURNS as u64).unwrap_or(0);
        let turn = self.mined_turns[slot].lock().await;
        let seen = {
            let mut journal = self.sqlite_state.lock();
            let seen = !journal.preview(observation.clone())?.is_forwarded();
            if seen {
                // A repeat may still be a reorg, which the journal has to record.
                journal.observe(observation.clone())?;
            }
            seen
        };
        if seen {
            return Ok(None);
        }
        signal.origin_tx = self.replaced_settlement(&signal, settlement).await?;
        self.apply_mined_sell_scope(&mut signal, &observation).await;
        let now_ms = Utc::now().timestamp_millis();
        let disposition =
            self.sqlite_state
                .lock()
                .journal_signal(observation, &mut signal, now_ms)?;
        Ok(disposition.is_forwarded().then_some(MinedDelivery {
            signal,
            _turn: turn,
            _hold: hold,
        }))
    }

    /// Return the earlier settlement that a mined one replaced, if a fill of it was copied.
    ///
    /// Sender and nonce decide. A log carries neither, so they are looked up, but only when a
    /// copied pending fill of the same order belongs to another transaction.
    async fn replaced_settlement(
        &self,
        signal: &OrderFilledSignal,
        settlement: Option<SettlementNonce>,
    ) -> BotResult<Option<String>> {
        let settlement = match (settlement, signal.order_hash) {
            (Some(settlement), _) => settlement,
            (None, None) => return Ok(None),
            (None, Some(order_hash)) => {
                let copied = self
                    .sqlite_state
                    .lock()
                    .pending_fills_of(&order_hash.to_lower_hex())?;
                if let Some((_, origin)) = copied.iter().find(|(tx, _)| *tx == signal.tx_hash) {
                    return Ok((*origin != signal.tx_hash).then(|| origin.clone()));
                }
                if copied.is_empty() {
                    return Ok(None);
                }
                // Guessing wrong would buy a second time, so without a node to ask the fill
                // is refused.
                let url = self.config.rpc_http_url.as_deref().ok_or_else(|| {
                    BotError::Transport("settlement_transaction_unavailable".into())
                })?;
                self.rpc_settlement_nonce(url, &signal.tx_hash).await?
            }
        };
        let origin = self
            .sqlite_state
            .lock()
            .settlement_origin(&settlement.sender.to_lower_hex(), settlement.nonce)?;
        Ok(origin.filter(|origin| *origin != signal.tx_hash))
    }

    /// Net shares the leader gained in a position within a block before one of its logs, and
    /// how many fills of the same order came before it in its settlement. The node's own logs
    /// answer this in chain order, whatever arrived here first or not at all.
    ///
    /// Returns `None` when the node does not show the fill itself: it then trails the feed or
    /// follows another fork. The query goes by number, because not every provider accepts a
    /// block hash.
    async fn query_net_shares_before_log(
        &self,
        url: &str,
        signal: &OrderFilledSignal,
        observation: &MinedActionObservation<'_>,
    ) -> Option<(Decimal, u32)> {
        let block = format!("0x{:x}", observation.block_number);
        let maker = format!("0x{:0>64}", &signal.leader_wallet.to_lower_hex()[2..]);
        let filter = json!({
            "fromBlock": block,
            "toBlock": block,
            "address": [CTF_EXCHANGE_V2_ADDRESS, NEG_RISK_EXCHANGE_V2_ADDRESS, EXCHANGE_V3_ADDRESS],
            "topics": [ORDER_FILLED_TOPIC0_HEX, null, maker],
        });
        let leader = AHashSet::from_iter([signal.leader_wallet]);
        for attempt in 0..BLOCK_LOG_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(BLOCK_LOG_RETRY_DELAY).await;
            }
            let Ok(logs) = self.rpc_eth_get_logs(url, filter.clone()).await else {
                continue;
            };
            let fills: Vec<OrderFilledSignal> = logs
                .iter()
                .filter_map(decode_order_filled_log)
                .filter(|log| log.block_hash == observation.block_hash)
                .filter_map(|log| build_signal_from_log(&log, &leader, None, ""))
                .collect();
            let is_this = |fill: &OrderFilledSignal| {
                fill.log_index == signal.log_index && fill.tx_hash == signal.tx_hash
            };
            if fills.iter().any(is_this) {
                let earlier = || fills.iter().filter(|f| f.log_index < signal.log_index);
                let same_order = earlier()
                    .filter(|f| f.tx_hash == signal.tx_hash && f.order_hash == signal.order_hash);
                let same_order = u32::try_from(same_order.count()).unwrap_or(u32::MAX);
                let net = earlier()
                    .filter(|f| f.token_id == signal.token_id)
                    .map(OrderFilledSignal::net_shares)
                    .sum();
                return Some((net, same_order));
            }
        }
        None
    }

    /// Size a mined leader SELL from its ERC-1155 balance at `block_number - 1` plus the fills
    /// before it in the same block, and update the durable BUY pause of its `(leader, token)`
    /// scope.
    async fn apply_mined_sell_scope(
        &self,
        signal: &mut OrderFilledSignal,
        observation: &MinedActionObservation<'_>,
    ) {
        let bn = observation.block_number;
        if signal.side == OrderSide::Sell {
            let proven_prefill = if self.config.verify_erc1155_prefill
                && bn > 0
                && let Some(ref http_url) = self.config.rpc_http_url
            {
                let balance = self.balance_before(http_url, signal, bn);
                let earlier = self.query_net_shares_before_log(http_url, signal, observation);
                let (balance, earlier) = tokio::join!(balance, earlier);
                if let Some((_, same_order)) = earlier {
                    signal.occurrence = signal.occurrence.max(same_order);
                }
                let proven = balance
                    .zip(earlier)
                    .map(|(balance, (net, _))| balance + net)
                    .filter(|b| *b > Decimal::ZERO);
                match proven {
                    Some(prefill) => Some(prefill),
                    None => self.balance_since(http_url, signal, bn).await,
                }
            } else {
                None
            };

            let decision = self.sell_scope_guard.resolve_sell_fraction(
                signal.leader_wallet,
                &signal.token_id,
                signal.size,
                proven_prefill,
            );
            if decision.degraded_scope_latched {
                tracing::error!(
                    leader = %signal.leader_wallet.to_lower_hex(),
                    token_id = %signal.token_id,
                    copied_fraction = %decision.fraction,
                    "leader_sale_size_unknown: the Polygon node did not say how much of the \
                     position was sold. Check your position."
                );
            }
            signal.leader_sell_fraction = Some(decision.fraction);
            signal.sell_fraction_resolution = decision.resolution.to_owned();

            if let Some(ref pool) = self.pg_pool {
                if decision.degraded_scope_latched {
                    let _ = LeaderSellSafetyScopeRepo::latch_degraded_scope(
                        pool,
                        signal.leader_wallet,
                        &signal.token_id,
                        decision.resolution,
                    )
                    .await;
                } else {
                    let _ = LeaderSellSafetyScopeRepo::clear_degraded_scope(
                        pool,
                        signal.leader_wallet,
                        &signal.token_id,
                    )
                    .await;
                }
            }
        } else {
            self.sell_scope_guard
                .clear_on_proven_event(signal.leader_wallet, &signal.token_id);
            if let Some(ref pool) = self.pg_pool {
                let _ = LeaderSellSafetyScopeRepo::clear_degraded_scope(
                    pool,
                    signal.leader_wallet,
                    &signal.token_id,
                )
                .await;
            }
        }
    }

    /// Stop everything still planned for a leader settlement that did not complete, and make it
    /// visible to the operator, because the bot never unwinds a Flash copy on its own.
    pub fn report_failed_settlement(&self, frame: &FeedFrame) {
        if matches!(frame.status.as_str(), "reverted" | "dropped" | "replaced") {
            self.positions
                .settlement_failed(&frame.tx_hash.to_ascii_lowercase());
            self.report_feed(
                "leader_settlement_failed",
                &frame.status,
                Some(&frame.tx_hash),
            );
        }
    }

    /// Record the fill in the revision ledger and return whether it was never seen before.
    fn first_sight(&self, fill: &LeaderFill) -> bool {
        let order = fill.order_hash.to_lower_hex();
        let source_id = format!("{}:{order}:{}", fill.tx_hash, fill.occurrence);
        self.revision_ledger
            .lock()
            .observe(source_id, fill.finality(), fill.mined.is_some())
            .is_ok_and(|(_, route)| route)
    }

    /// Hand a pending signal over without ever waiting. If the copy worker is that far behind,
    /// the head start is lost anyway and the mined fill does the job.
    fn offer_pending(
        &self,
        signal_tx: &mpsc::Sender<OrderFilledSignal>,
        signal: OrderFilledSignal,
    ) {
        if let Err(error) = signal_tx.try_send(signal) {
            let signal = error.into_inner();
            if let Some(fill) = FillRef::of_signal(&signal) {
                self.positions.defer(&fill);
            }
            self.report_feed("copy_queue_full", "pending", Some(&signal.tx_hash));
        }
    }

    /// Queue a mined fill for its proof without holding up the socket.
    ///
    /// When the queue is full the fill is not journaled, so the Polygon logs still deliver it.
    /// Only a setup without that second source has to wait instead.
    async fn queue_mined(&self, mined_tx: &mpsc::Sender<QueuedFill>, fill: LeaderFill) {
        let has_log_source = self.config.rpc_ws_url.is_some() || self.config.rpc_http_url.is_some();
        let permit = if has_log_source {
            mined_tx.try_reserve().ok()
        } else {
            mined_tx.reserve().await.ok()
        };
        if let Some(permit) = permit {
            let hold = self.note_feed_mined(&fill);
            permit.send(QueuedFill { fill, hold });
        } else {
            self.positions.defer(&FillRef::from(&fill));
            self.report_feed("mined_queue_full", "", Some(&fill.tx_hash));
        }
    }

    /// Turn a pending BUY into a Flash signal, once per order.
    #[must_use]
    pub fn accept_pending_buy(&self, fill: LeaderFill) -> Option<OrderFilledSignal> {
        let settlement = self.admit_pending(&fill)?;
        self.pending_signal(signal_from_fill(fill), settlement)
    }

    /// Turn a pending SELL into a Flash signal, once per order and only with a proven size.
    ///
    /// The fill takes its place in the position before the future is first polled, so a fill
    /// from the next frame cannot slip in front of it.
    pub fn accept_pending_sell(
        &self,
        fill: LeaderFill,
    ) -> impl Future<Output = Option<OrderFilledSignal>> {
        let admitted = self.admit_pending(&fill);
        async move {
            let settlement = admitted?;
            let mut signal = signal_from_fill(fill);
            let proof = self.pending_sell_fraction(&signal, settlement);
            let (fraction, block) = timeout(PENDING_SELL_PROOF_TIMEOUT, proof)
                .await
                .ok()
                .flatten()?;
            if !self
                .positions
                .confirm_sell(&FillRef::of_signal(&signal)?, block)
            {
                return None;
            }
            signal.leader_sell_fraction = Some(fraction);
            signal.sell_fraction_resolution = "pending_prefill_proven".to_owned();
            self.pending_signal(signal, settlement)
        }
    }

    /// Return the settlement of a pending fill that is new and next in its position. Without
    /// sender and nonce a replacement could not be recognised, so such a fill is not copied.
    fn admit_pending(&self, fill: &LeaderFill) -> Option<SettlementNonce> {
        let admitted = self.first_sight(fill) && self.positions.admit_pending(&FillRef::from(fill));
        fill.settlement.filter(|_| admitted)
    }

    /// Store under which identity a pending fill is copied, then release its signal. If that
    /// fails the fill is left to its mined twin, which could otherwise be copied again.
    fn pending_signal(
        &self,
        mut signal: OrderFilledSignal,
        settlement: SettlementNonce,
    ) -> Option<OrderFilledSignal> {
        let recorded = self.sqlite_state.lock().record_pending_fill(
            &signal.tx_hash,
            &signal.order_hash?.to_lower_hex(),
            (&settlement.sender.to_lower_hex(), settlement.nonce),
            Utc::now().timestamp_millis(),
        );
        match recorded {
            Ok(origin) => signal.origin_tx = (origin != signal.tx_hash).then_some(origin),
            Err(error) => {
                if let Some(fill) = FillRef::of_signal(&signal) {
                    self.positions.defer(&fill);
                }
                self.report_feed("fill_refused", &error.to_string(), Some(&signal.tx_hash));
                return None;
            }
        }
        self.note_event(&signal);
        Some(signal)
    }

    /// Turn a mined fill into a signal, unless the Polygon logs already reported it. Both
    /// sources write to the same journal, so whichever comes second is a duplicate.
    pub async fn accept_mined_fill(&self, fill: LeaderFill) -> Option<OrderFilledSignal> {
        let hold = self.note_feed_mined(&fill);
        let delivery = self.admit_feed_fill(fill, hold).await?;
        Some(delivery.signal)
    }

    fn note_feed_mined(&self, fill: &LeaderFill) -> Option<SellHold> {
        let mined = fill.mined.as_ref()?;
        let action_id = format!("{}:{}", fill.tx_hash, mined.log_index);
        self.note_mined(&FillRef::from(fill), &action_id, mined.block_number)
    }

    async fn admit_feed_fill(
        &self,
        fill: LeaderFill,
        hold: Option<SellHold>,
    ) -> Option<MinedDelivery<'_>> {
        let mined = fill.mined.clone()?;
        // Registers the fill, so a late pending frame can no longer be mistaken for a new one.
        self.first_sight(&fill);
        let fingerprint = compute_canonical_order_filled_fingerprint(
            &fill.tx_hash,
            mined.log_index,
            &fill.order_hash.to_lower_hex(),
            &fill.leader.to_lower_hex(),
            &mined.taker.to_lower_hex(),
            fill.maker_side,
            &fill.token_id,
            fill.maker_amount,
            fill.taker_amount,
        );
        let tx_hash = fill.tx_hash.clone();
        let settlement = fill.settlement;
        let observation = MinedActionObservation {
            action_id: &format!("{tx_hash}:{}", mined.log_index),
            fingerprint: &fingerprint,
            tx_hash: &tx_hash,
            block_number: mined.block_number,
            block_hash: &mined.block_hash,
            removed: false,
            recovered: false,
        };
        let admitted = self
            .admit_mined(signal_from_fill(fill), settlement, observation, hold)
            .await;
        match admitted {
            Ok(delivery) => {
                if let Some(ref delivery) = delivery {
                    self.note_event(&delivery.signal);
                }
                delivery
            }
            Err(error) => {
                self.report_feed("fill_refused", &error.to_string(), Some(&tx_hash));
                None
            }
        }
    }

    fn note_event(&self, signal: &OrderFilledSignal) {
        if let Some(at) = signal.observed_at {
            self.last_event_ms
                .store(at.timestamp_millis(), Ordering::Release);
        }
    }

    /// Prove which share of the position a still pending SELL disposes of, and at which block.
    ///
    /// Balance and settlement nonce are both read at one block hash, so neither the execution
    /// order inside the batch, nor a block arriving meanwhile, nor a reorg at that height can
    /// mix pre-trade and post-trade state. Without proof the SELL is left to the mined fill, which knows its exact block.
    /// Unlike a mined SELL this never touches the durable BUY pause, because a pending
    /// settlement can still fail.
    async fn pending_sell_fraction(
        &self,
        signal: &OrderFilledSignal,
        settlement: SettlementNonce,
    ) -> Option<(Decimal, u64)> {
        let url = self.config.rpc_http_url.as_deref()?;
        let latest = json!({"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockByNumber",
                            "params": ["latest", false]});
        let latest = self.post_json_rpc(url, &latest).await.ok()?;
        let block = json!({"blockHash": latest.pointer("/result/hash")?.as_str()?});
        let number = latest.pointer("/result/number")?.as_str()?;
        let number = u64::from_str_radix(number.strip_prefix("0x")?, 16).ok()?;
        let data =
            encode_erc1155_balance_of_calldata(signal.leader_wallet, &signal.token_id).ok()?;
        let balance_of = |contract: &str| json!([{"to": contract, "data": data}, block]);
        let sender = settlement.sender.to_lower_hex();
        let batch = json!([
            {"jsonrpc": "2.0", "id": 0, "method": "eth_getTransactionCount",
             "params": [sender, block]},
            {"jsonrpc": "2.0", "id": 1, "method": "eth_call", "params": balance_of(CTF_ADDRESS)},
            {"jsonrpc": "2.0", "id": 2, "method": "eth_call",
             "params": balance_of(POSITION_MANAGER_ADDRESS)},
        ]);
        let answers = self.post_json_rpc(url, &batch).await.ok()?;
        // Batch answers may come back in any order.
        let result = |id: u64| {
            answers
                .as_array()?
                .iter()
                .find(|answer| answer.get("id").and_then(Value::as_u64) == Some(id))?
                .get("result")?
                .as_str()
        };
        let sent = u64::from_str_radix(result(0)?.strip_prefix("0x")?, 16).ok()?;
        // Above the nonce the SELL is already included, below it earlier trades are missing.
        if sent != settlement.nonce {
            return None;
        }
        [1, 2]
            .into_iter()
            .filter_map(|id| decode_erc1155_balance_shares(result(id)?).ok())
            .find(|balance| *balance > Decimal::ZERO)
            .filter(|balance| *balance >= signal.size)
            .map(|balance| (signal.size / balance, number))
    }

    /// What the leader held before the block of a sale.
    async fn balance_before(
        &self,
        url: &str,
        signal: &OrderFilledSignal,
        block: u64,
    ) -> Option<Decimal> {
        for attempt in 0..BALANCE_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(BLOCK_LOG_RETRY_DELAY).await;
            }
            let (leader, token) = (signal.leader_wallet, &signal.token_id);
            if let Ok(balance) = self
                .query_erc1155_prefill_balance(url, leader, token, block - 1)
                .await
            {
                return Some(balance);
            }
        }
        None
    }

    /// The same from the state after the sale: what the leader holds now and what was sold. Free
    /// nodes drop older state within minutes. Trades since then are counted in, so this follows
    /// the position the leader has now.
    async fn balance_since(
        &self,
        url: &str,
        signal: &OrderFilledSignal,
        block: u64,
    ) -> Option<Decimal> {
        let head = self.rpc_eth_block_number(url).await.ok()?;
        if head < block {
            return None;
        }
        self.query_erc1155_prefill_balance(url, signal.leader_wallet, &signal.token_id, head)
            .await
            .ok()
            .map(|left| left + signal.size)
    }

    /// Query ERC-1155 `balanceOf(leader, token_id)` via JSON-RPC `eth_call` at `prefill_block_number`.
    pub async fn query_erc1155_prefill_balance(
        &self,
        rpc_http_url: &str,
        leader: EvmAddress,
        token_id: &str,
        prefill_block_number: u64,
    ) -> BotResult<Decimal> {
        let data_hex = encode_erc1155_balance_of_calldata(leader, token_id)?;
        let block_tag = format!("0x{prefill_block_number:x}");
        let mut unreadable = None;

        for contract in [CTF_ADDRESS, POSITION_MANAGER_ADDRESS] {
            let req_body = json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "eth_call",
                "params": [
                    {
                        "to": contract,
                        "data": data_hex,
                    },
                    block_tag,
                ],
            });
            let res = self.post_json_rpc(rpc_http_url, &req_body).await?;
            let balance = res
                .get("result")
                .and_then(Value::as_str)
                .ok_or_else(|| BotError::Transport("erc1155_balance_unavailable".into()))
                .and_then(decode_erc1155_balance_shares);
            match balance {
                Ok(balance) if balance > Decimal::ZERO => return Ok(balance),
                Ok(_) => {}
                Err(error) => unreadable = Some(error),
            }
        }
        // Zero is only an answer when both contracts gave one.
        unreadable.map_or(Ok(Decimal::ZERO), Err)
    }

    async fn rpc_eth_block_number(&self, rpc_http_url: &str) -> BotResult<u64> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "eth_blockNumber",
            "params": [],
        });
        let resp = self.post_json_rpc(rpc_http_url, &body).await?;
        let hex_s = resp
            .get("result")
            .and_then(Value::as_str)
            .ok_or_else(|| BotError::Transport("eth_blockNumber_missing_result".into()))?;
        let trimmed = hex_s
            .strip_prefix("0x")
            .or_else(|| hex_s.strip_prefix("0X"))
            .unwrap_or(hex_s);
        u64::from_str_radix(trimmed, 16)
            .map_err(|_| BotError::Transport("eth_blockNumber_invalid_hex".into()))
    }

    /// When a block was made, in seconds. An error keeps the trades of the block for the next try.
    async fn rpc_block_time(&self, block: u64) -> BotResult<u64> {
        let missing = || BotError::Transport("block_time_unavailable".into());
        let url = self.config.rpc_http_url.as_deref().ok_or_else(missing)?;
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockByNumber",
                          "params": [format!("0x{block:x}"), false]});
        let answer = self.post_json_rpc(url, &body).await?;
        answer
            .pointer("/result/timestamp")
            .and_then(Value::as_str)
            .and_then(|raw| u64::from_str_radix(raw.strip_prefix("0x")?, 16).ok())
            .ok_or_else(missing)
    }

    async fn rpc_settlement_nonce(&self, url: &str, tx_hash: &str) -> BotResult<SettlementNonce> {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": "eth_getTransactionByHash",
                          "params": [tx_hash]});
        let response = self.post_json_rpc(url, &body).await?;
        let field = |name: &str| response.get("result")?.get(name)?.as_str();
        let nonce = field("nonce").and_then(|raw| raw.strip_prefix("0x"));
        nonce
            .and_then(|raw| u64::from_str_radix(raw, 16).ok())
            .zip(field("from").and_then(|raw| EvmAddress::from_str(raw).ok()))
            .map(|(nonce, sender)| SettlementNonce { sender, nonce })
            .ok_or_else(|| BotError::Transport("settlement_transaction_unavailable".into()))
    }

    async fn rpc_eth_get_logs(
        &self,
        rpc_http_url: &str,
        filter_obj: Value,
    ) -> BotResult<Vec<Value>> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "eth_getLogs",
            "params": [filter_obj],
        });
        let resp = self.post_json_rpc(rpc_http_url, &body).await?;
        let arr = resp
            .get("result")
            .and_then(Value::as_array)
            .ok_or_else(|| BotError::Transport("eth_getLogs_missing_array_result".into()))?;
        Ok(arr.clone())
    }

    async fn post_json_rpc(&self, rpc_http_url: &str, body: &Value) -> BotResult<Value> {
        let resp = self
            .http
            .post(rpc_http_url)
            .json(body)
            .send()
            .await
            .map_err(|e| {
                let safe = e.without_url();
                BotError::Transport(format!("json_rpc_http_failed: {safe}"))
            })?;
        if !resp.status().is_success() {
            return Err(BotError::Transport(format!(
                "json_rpc_http_status_{}",
                resp.status().as_u16()
            )));
        }
        resp.json::<Value>().await.map_err(|e| {
            let safe = e.without_url();
            BotError::Transport(format!("json_rpc_decode_failed: {safe}"))
        })
    }
}

/// Build the bot's signal from a decoded feed fill.
fn signal_from_fill(fill: LeaderFill) -> OrderFilledSignal {
    let side = fill.side();
    let (size, price, usdc_size) =
        amounts_to_size_price_usdc(fill.maker_side, fill.maker_amount, fill.taker_amount);
    let mined = fill.mined.as_ref();
    OrderFilledSignal {
        leader_wallet: fill.leader,
        token_id: fill.token_id,
        side,
        size,
        price,
        usdc_size,
        tx_hash: fill.tx_hash,
        confidence: if mined.is_some() {
            DetectionConfidence::MinedAuthoritative
        } else {
            DetectionConfidence::PendingProbable
        },
        maker_side: fill.maker_side,
        watched_role: WatchedRole::Maker,
        event_ts: fill.event_ts,
        observed_at: Some(fill.received_at),
        log_index: mined.map(|m| m.log_index),
        condition_id: fill.condition_id,
        provisional: mined.is_none(),
        exchange: fill.exchange,
        order_hash: Some(fill.order_hash),
        block_number: mined.map(|m| m.block_number),
        block_hash: mined.map(|m| m.block_hash.clone()).unwrap_or_default(),
        leader_sell_fraction: None,
        sell_fraction_resolution: String::new(),
        origin_tx: None,
        occurrence: fill.occurrence,
    }
}

#[allow(clippy::too_many_arguments)]
fn compute_canonical_order_filled_fingerprint(
    tx_hash: &str,
    log_index: u64,
    order_hash_lower: &str,
    maker_lower: &str,
    taker_lower: &str,
    maker_side: u8,
    token_id: &str,
    maker_amount_filled: u128,
    taker_amount_filled: u128,
) -> String {
    let canonical = format!(
        "{}|{}|{}|{}|{}|{}|{}|{}|{}",
        tx_hash.to_ascii_lowercase(),
        log_index,
        order_hash_lower.to_ascii_lowercase(),
        maker_lower.to_ascii_lowercase(),
        taker_lower.to_ascii_lowercase(),
        maker_side,
        token_id.trim(),
        maker_amount_filled,
        taker_amount_filled,
    );
    hex::encode(Sha256::digest(canonical.as_bytes()))
}

fn compute_decoded_log_fingerprint(
    log: &crate::detection::order_filled::DecodedOrderFilledLog,
) -> String {
    compute_canonical_order_filled_fingerprint(
        &log.tx_hash,
        log.log_index,
        &log.order_hash.to_lower_hex(),
        &log.maker.to_lower_hex(),
        &log.taker.to_lower_hex(),
        log.maker_side,
        &log.token_id.to_string(),
        log.maker_amount_filled,
        log.taker_amount_filled,
    )
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::extract::ws::{Message as AxumWsMsg, WebSocketUpgrade};
    use axum::routing::{get, post};
    use tempfile::TempDir;
    use tokio::net::TcpListener;

    use super::*;
    use crate::detection::order_filled::log_subscription_params_for_watched;

    #[test]
    fn grouped_subscriptions_over_250_wallets_and_sqlite_checkpoints() {
        let wallets: Vec<EvmAddress> = (1..=250_u32)
            .map(|i| {
                let mut bytes = [0_u8; 20];
                bytes[16..20].copy_from_slice(&i.to_be_bytes());
                EvmAddress::from_bytes(bytes)
            })
            .collect();

        let batches = grouped_log_subscription_batches(&wallets, 100);
        assert_eq!(
            batches.len(),
            3,
            "250 wallets must split into 3 batches of <=100"
        );
        assert_eq!(batches[0][0][1]["topics"][2].as_array().unwrap().len(), 100);
        assert_eq!(batches[1][0][1]["topics"][2].as_array().unwrap().len(), 100);
        assert_eq!(batches[2][0][1]["topics"][2].as_array().unwrap().len(), 50);

        let flattened = log_subscription_params_for_watched(&wallets);
        assert_eq!(flattened.len(), 6, "3 maker + 3 taker subscriptions");

        let tmp = TempDir::new().expect("tmp");
        let mut sqlite =
            SqliteDetectionState::open(&tmp.path().join("det.sqlite3"), 4096).expect("open");
        assert!(sqlite.get_checkpoint("stream-a").unwrap().is_none());

        let cp1 = sqlite
            .advance_checkpoint("stream-a", 500, "0xhash500", 1_000)
            .unwrap();
        assert_eq!(cp1.block_number, 500);
        // Non-monotone advance at 490 must not regress checkpoint!
        let cp_same = sqlite
            .advance_checkpoint("stream-a", 490, "0xhash490", 1_005)
            .unwrap();
        assert_eq!(cp_same.block_number, 500);

        sqlite
            .observe(MinedActionObservation {
                action_id: "tx1:0",
                fingerprint: "fp1",
                tx_hash: "0x11",
                block_number: 501,
                block_hash: "0xhash501",
                removed: false,
                recovered: false,
            })
            .unwrap();
        sqlite
            .advance_checkpoint("stream-a", 501, "0xhash501", 1_010)
            .unwrap();

        let rolled = sqlite
            .invalidate_block("stream-a", 501, "chain_reorg")
            .unwrap();
        assert_eq!(rolled, Some(500));
        assert_eq!(sqlite.corrections_count().unwrap(), 1);
    }

    #[test]
    fn a_closed_gate_does_not_hold_any_amount() {
        let (subscribed, _) = watch::channel(false);
        let (caught_up, is_caught_up) = watch::channel(false);
        let mut gate = LiveGate {
            open_subscriptions: 1,
            subscribed,
            caught_up: is_caught_up,
            held: Vec::new(),
            held_bytes: 0,
        };
        let log = json!({});
        let half = MAX_HELD_BYTES / 2;
        assert!(!gate.lets_through(&log, half).unwrap());
        assert!(!gate.lets_through(&log, half).unwrap());
        assert!(gate.lets_through(&log, 1).is_err());
        caught_up.send_replace(true);
        assert_eq!(gate.take_held().len(), 2);
        assert!(gate.lets_through(&log, half).unwrap());
    }

    #[tokio::test]
    async fn supervisor_erc1155_prefill_proof_eth_get_logs_catchup_and_ws_stream() {
        let gv_raw =
            std::fs::read_to_string("tests/fixtures/golden_vectors.json").expect("golden_vectors");
        let gv: Value = serde_json::from_str(&gv_raw).expect("parse gv");
        let mut sell_log = gv["onchain_order_filled"]["raw_log"].clone();
        // Flip word 0 (`maker_side`) in `data` from `0` (BUY) to `1` (SELL) for watched maker `0x7777...`!
        let orig_data = sell_log["data"].as_str().unwrap();
        let mut sell_data = String::from("0x");
        sell_data.push_str(&format!("{:0>64x}", 1_u8));
        sell_data.push_str(&orig_data[2 + 64..]);
        sell_log["data"] = Value::String(sell_data);
        sell_log["blockNumber"] = Value::String("0x100".into());
        sell_log["blockHash"] = Value::String(format!("0x{}", "ab".repeat(32)));

        let sell_log_ws = {
            let mut ws_log = sell_log.clone();
            ws_log["transactionHash"] = Value::String(format!("0x{}", "99".repeat(32)));
            ws_log["blockNumber"] = Value::String("0x101".into());
            ws_log["blockHash"] = Value::String(format!("0x{}", "ef".repeat(32)));
            ws_log
        };

        let sell_log_rpc = sell_log.clone();
        let sell_log_stream = sell_log_ws.clone();

        let app = Router::new()
            .route(
                "/rpc",
                post(move |axum::Json(req): axum::Json<Value>| {
                    let log_copy = sell_log_rpc.clone();
                    async move {
                        let method = req["method"].as_str().unwrap_or("");
                        let resp = match method {
                            "eth_blockNumber" => json!({"jsonrpc":"2.0","id":1,"result":"0x100"}),
                            "eth_getBlockByNumber" => {
                                json!({"jsonrpc":"2.0","id":1,"result":{"timestamp":"0x6933d000"}})
                            }
                            "eth_getLogs" => {
                                // Return log only on maker topic filter (topics[2] non-null)
                                let is_maker_sub = !req["params"][0]["topics"][2].is_null();
                                if is_maker_sub {
                                    json!({"jsonrpc":"2.0","id":1,"result":[log_copy]})
                                } else {
                                    json!({"jsonrpc":"2.0","id":1,"result":[]})
                                }
                            }
                            "eth_call" => {
                                // Return 200 shares (`200_000_000` micro-units = `0x0bebc200`) at block `0xff`
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": 1,
                                    "result": format!("0x{:0>64x}", 200_000_000_u64)
                                })
                            }
                            _ => json!({"jsonrpc":"2.0","id":1,"result":null}),
                        };
                        axum::Json(resp)
                    }
                }),
            )
            .route(
                "/ws",
                get(move |ws: WebSocketUpgrade| {
                    let ws_log = sell_log_stream.clone();
                    async move {
                        ws.on_upgrade(move |mut socket| async move {
                            // Confirm both subscriptions, then push one `eth_subscription` log
                            for id in 1..=2 {
                                let _ = socket.recv().await;
                                let confirmed =
                                    json!({"jsonrpc": "2.0", "id": id, "result": "0x1"});
                                let text = confirmed.to_string().into();
                                let _ = socket.send(AxumWsMsg::Text(text)).await;
                            }
                            let push = json!({
                                "jsonrpc": "2.0",
                                "method": "eth_subscription",
                                "params": {
                                    "subscription": "0xsub1",
                                    "result": ws_log,
                                }
                            });
                            let _ = socket.send(AxumWsMsg::Text(push.to_string().into())).await;
                            tokio::time::sleep(Duration::from_secs(2)).await;
                        })
                    }
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let tmp = TempDir::new().unwrap();
        let mut st = SqliteDetectionState::open(&tmp.path().join("sup.sqlite3"), 4096).unwrap();
        st.advance_checkpoint("polygon_logs_v2", 0xfe, "0xfehash", 1_000)
            .unwrap();

        let cfg = OnchainDetectionConfig {
            rpc_ws_url: Some(format!("ws://{addr}/ws")),
            rpc_http_url: Some(format!("http://{addr}/rpc")),
            ..OnchainDetectionConfig::default()
        };
        assert!(format!("{cfg:?}").contains(REDACTED_MASK));

        let guard = Arc::new(LeaderSellScopeGuard::new());
        let sup = Arc::new(
            OnchainDetectionSupervisor::new(
                cfg,
                Arc::new(Mutex::new(st)),
                Arc::clone(&guard),
                None,
            )
            .unwrap(),
        );

        let leader =
            EvmAddress::from_str(gv["onchain_order_filled"]["maker"].as_str().unwrap()).unwrap();
        let (w_tx, w_rx) = watch::channel(vec![leader]);
        let (sig_tx, mut sig_rx) = mpsc::channel(16);
        let (stop_tx, stop_rx) = watch::channel(false);

        let sup_run = Arc::clone(&sup);
        let handle =
            tokio::spawn(async move { sup_run.run_until_shutdown(w_rx, sig_tx, stop_rx).await });

        let sig1 = tokio::time::timeout(Duration::from_secs(3), sig_rx.recv())
            .await
            .expect("catchup signal timeout")
            .expect("catchup signal");
        assert_eq!(sig1.side, OrderSide::Sell);
        assert_eq!(sig1.sell_fraction_resolution, "receipt_prefill_proven");
        assert!(sig1.leader_sell_fraction.unwrap() > Decimal::ZERO);
        assert!(!guard.is_buy_paused(leader, &sig1.token_id));

        let sig2 = tokio::time::timeout(Duration::from_secs(3), sig_rx.recv())
            .await
            .expect("ws signal timeout")
            .expect("ws signal");
        assert_eq!(sig2.block_number, Some(0x101));

        let _ = stop_tx.send(true);
        let _ = handle.await;
        drop(w_tx);
        srv.abort();
    }
}
