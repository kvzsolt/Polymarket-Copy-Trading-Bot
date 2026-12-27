//! `MarketDataService` (REST `/book` + `/markets/{condition_id}` + `/clob-markets/{condition_id}`
//! bootstrap/degraded fallback hydration + live Market WS supervisor into `MarketStateStore`) and
//! `SubscriptionReconciler` (computing watched `token_id`s from active tasks, open positions, and
//! active reservations and publishing diffs to a `tokio::sync::watch::Sender<Vec<String>>`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rust_decimal::Decimal;
use serde_json::Value;
use sqlx::Row;
use sqlx::postgres::PgPool;
use tokio::sync::{mpsc, watch};

use crate::adapters::polymarket::clob::BookLevel;
use crate::adapters::polymarket::gateway::ClobGateway;
use crate::adapters::polymarket::transport::{
    PolymarketHttpTransport, PolymarketService, RequestAuth,
};
use crate::adapters::polymarket::wire::Wire;
use crate::adapters::polymarket::ws_clients::{
    DEFAULT_MARKET_WS_URL, MarketWsControl, MarketWsInbound, run_market_ws_session,
};
use crate::error::{BotError, BotResult};
use crate::market_data::store::{
    MarketDataSource, MarketFreshnessPolicy, MarketStateStore, QuoteSnapshot, TickSnapshot,
};

/// Coordinates live Market WebSocket streaming and REST `/book` + `/clob-markets/{condition_id}`
/// bootstrap/fallback hydration into `MarketStateStore`.
pub struct MarketDataService {
    pub store: Arc<MarketStateStore>,
    pub gateway: Arc<dyn ClobGateway>,
    pub transport: Option<PolymarketHttpTransport>,
    pub freshness_policy: MarketFreshnessPolicy,
    pub market_ws_url: String,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

#[allow(deprecated)]
fn ensure_rustls_ring_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

impl MarketDataService {
    #[must_use]
    pub fn new(store: Arc<MarketStateStore>, gateway: Arc<dyn ClobGateway>) -> Self {
        ensure_rustls_ring_provider();
        Self {
            store,
            gateway,
            transport: None,
            freshness_policy: MarketFreshnessPolicy::default(),
            market_ws_url: DEFAULT_MARKET_WS_URL.to_owned(),
            initial_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(30),
        }
    }

    #[must_use]
    pub fn with_transport_and_ws_url(
        mut self,
        transport: Option<PolymarketHttpTransport>,
        market_ws_url: impl Into<String>,
    ) -> Self {
        self.transport = transport;
        self.market_ws_url = market_ws_url.into();
        self
    }

    /// Hydrate resting orderbook depth (`GET /book?token_id=...`) and tick/min-size/neg-risk
    /// metadata (`GET /markets/{condition_id}` or `GET /clob-markets/{condition_id}`) into `MarketStateStore`.
    pub async fn hydrate_token_from_rest(
        &self,
        token_id: &str,
        condition_id: Option<&str>,
        source: MarketDataSource,
    ) -> BotResult<QuoteSnapshot> {
        let tid = token_id.trim();
        if tid.is_empty() {
            return Err(BotError::Validation("token_id must be non-empty".into()));
        }

        let requested_at = Instant::now();
        let book = self.gateway.get_orderbook(tid).await?;
        let read_at = Instant::now();
        let effective_cid = condition_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&book.condition_id);

        let (tick_size, min_order_size, neg_risk) =
            match self.fetch_market_execution_params(tid, effective_cid).await {
                Ok(params) => params,
                Err(_) => (book.tick_size, book.minimum_order_size, book.negative_risk),
            };

        let (bids, asks) = (tradable_levels(&book.bids), tradable_levels(&book.asks));

        let now = Instant::now();
        self.store.set_execution_metadata(
            tid,
            if effective_cid.is_empty() {
                None
            } else {
                Some(effective_cid)
            },
            tick_size,
            min_order_size,
            neg_risk,
            source,
            now,
        );
        self.store.store_rest_book(
            tid,
            if effective_cid.is_empty() {
                None
            } else {
                Some(effective_cid)
            },
            bids,
            asks,
            tick_size,
            source,
            requested_at,
            read_at,
        );

        self.store
            .get_executable_quote(tid, &self.freshness_policy, now)
            .map_err(|reason| {
                BotError::Risk(format!("rest_hydrated_quote_not_executable:{reason}"))
            })
    }

    /// Bootstrap a batch of `(token_id, optional_condition_id)` pairs via REST (`MarketDataSource::RestBootstrap`).
    pub async fn bootstrap_tokens(
        &self,
        tokens: &[(String, Option<String>)],
    ) -> Vec<(String, BotResult<QuoteSnapshot>)> {
        let mut results = Vec::with_capacity(tokens.len());
        for (tid, cid_opt) in tokens {
            let res = self
                .hydrate_token_from_rest(tid, cid_opt.as_deref(), MarketDataSource::RestBootstrap)
                .await;
            results.push((tid.clone(), res));
        }
        results
    }

    /// Read fresh WSS executable quote from `MarketStateStore`, or transparently hydrate via
    /// degraded REST fallback (`MarketDataSource::RestDegraded`) on cache miss/staleness.
    pub async fn get_or_fallback_executable_quote(
        &self,
        token_id: &str,
        condition_id: Option<&str>,
    ) -> BotResult<QuoteSnapshot> {
        let now = Instant::now();
        if let Ok(q) = self
            .store
            .get_executable_quote(token_id, &self.freshness_policy, now)
        {
            return Ok(q);
        }
        self.hydrate_token_from_rest(token_id, condition_id, MarketDataSource::RestDegraded)
            .await
    }

    /// The highest price somebody pays now, if the stored book is current.
    #[must_use]
    pub fn best_bid(&self, token_id: &str) -> Option<Decimal> {
        self.store
            .get_executable_bid_depth(token_id, &self.freshness_policy, Instant::now())
            .ok()?
            .first()
            .map(|level| level.price)
    }

    /// What one share is worth now: the middle of the book, if the stored one is current.
    #[must_use]
    pub fn current_price(&self, token_id: &str) -> Option<Decimal> {
        self.store
            .fresh_midpoint_for(token_id, &self.freshness_policy, Instant::now())
    }

    /// Read or hydrate validated `TickSnapshot` (`tick_size`, `min_order_size`, `neg_risk`).
    pub async fn get_or_hydrate_tick(
        &self,
        token_id: &str,
        condition_id: &str,
    ) -> BotResult<TickSnapshot> {
        if let Some(t) = self.store.get_tick(token_id) {
            return Ok(t);
        }
        let (tick_size, min_order_size, neg_risk) = self
            .fetch_market_execution_params(token_id, condition_id)
            .await?;
        let now = Instant::now();
        self.store.set_execution_metadata(
            token_id,
            if condition_id.is_empty() {
                None
            } else {
                Some(condition_id)
            },
            tick_size,
            min_order_size,
            neg_risk,
            MarketDataSource::RestBootstrap,
            now,
        );
        self.store
            .get_tick(token_id)
            .ok_or_else(|| BotError::TickSizeUnavailable(token_id.to_owned()))
    }

    async fn fetch_market_execution_params(
        &self,
        token_id: &str,
        condition_id: &str,
    ) -> BotResult<(Decimal, Decimal, bool)> {
        if !condition_id.is_empty() {
            if let Ok(meta) = self
                .gateway
                .get_execution_metadata(token_id, condition_id)
                .await
            {
                return Ok((meta.tick_size, meta.min_order_size, meta.neg_risk));
            }
            // Fallback to `/clob-markets/{condition_id}` when direct HTTP transport is configured.
            if let Some(ref transport) = self.transport {
                let path = format!("/clob-markets/{}", condition_id.trim());
                if let Ok(val) = transport
                    .get_json(
                        PolymarketService::Clob,
                        &path,
                        &[],
                        RequestAuth::None,
                        false,
                    )
                    .await
                    && let Ok(row) = Wire::mapping(Some(&val))
                {
                    let tick = Wire::price(
                        row.get("minimum_tick_size")
                            .or_else(|| row.get("tick_size")),
                    )?;
                    let min_sz = Wire::decimal(
                        row.get("minimum_order_size")
                            .or_else(|| row.get("min_order_size")),
                        false,
                    )?;
                    let neg = row
                        .get("neg_risk")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    if tick > Decimal::ZERO && min_sz > Decimal::ZERO {
                        return Ok((tick, min_sz, neg));
                    }
                }
            }
        }
        let book = self.gateway.get_orderbook(token_id).await?;
        Ok((book.tick_size, book.minimum_order_size, book.negative_risk))
    }

    /// Supervise the Polymarket Market WebSocket session, dynamically applying `watched_rx`
    /// subscription diffs (`Subscribe` / `Unsubscribe`) and feeding inbound frames into
    /// `MarketStateStore` with exponential reconnect backoff until `shutdown_rx` signals `true`.
    pub async fn run_ws_supervisor(
        &self,
        mut watched_rx: watch::Receiver<Vec<String>>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> BotResult<()> {
        let mut backoff = self.initial_backoff.max(Duration::from_millis(50));

        loop {
            if *shutdown_rx.borrow() {
                self.store.end_market_stream();
                return Ok(());
            }

            let initial_tokens = watched_rx.borrow_and_update().clone();
            if initial_tokens.is_empty() {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            self.store.end_market_stream();
                            return Ok(());
                        }
                    }
                    res = watched_rx.changed() => {
                        if res.is_err() {
                            self.store.end_market_stream();
                            return Ok(());
                        }
                    }
                }
                continue;
            }

            let session_started = Instant::now();
            let (ctrl_tx, ctrl_rx) = mpsc::channel::<MarketWsControl>(64);
            let (in_tx, mut in_rx) = mpsc::channel::<MarketWsInbound>(512);
            let ws_url = self.market_ws_url.clone();
            let init_clone = initial_tokens.clone();

            let ws_task = tokio::spawn(async move {
                run_market_ws_session(&ws_url, init_clone, ctrl_rx, in_tx).await
            });

            let mut current_set: BTreeSet<String> = initial_tokens.iter().cloned().collect();

            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            let _ = ctrl_tx.send(MarketWsControl::Close).await;
                            ws_task.abort();
                            self.store.end_market_stream();
                            return Ok(());
                        }
                    }
                    changed = watched_rx.changed() => {
                        if changed.is_err() {
                            let _ = ctrl_tx.send(MarketWsControl::Close).await;
                            ws_task.abort();
                            self.store.end_market_stream();
                            return Ok(());
                        }
                        let next_vec = watched_rx.borrow_and_update().clone();
                        let next_set: BTreeSet<String> = next_vec.into_iter().collect();

                        let to_add: Vec<String> =
                            next_set.difference(&current_set).cloned().collect();
                        let to_remove: Vec<String> =
                            current_set.difference(&next_set).cloned().collect();

                        if !to_remove.is_empty() {
                            for tid in &to_remove {
                                self.store.remove_subscription(tid);
                            }
                            let _ = ctrl_tx.send(MarketWsControl::Unsubscribe(to_remove)).await;
                        }
                        if !to_add.is_empty() {
                            self.store.begin_market_stream(&to_add, Instant::now());
                            let _ = ctrl_tx.send(MarketWsControl::Subscribe(to_add)).await;
                        }
                        current_set = next_set;
                    }
                    inbound_opt = in_rx.recv() => {
                        match inbound_opt {
                            Some(MarketWsInbound::Connected) => {
                                let cur_vec: Vec<String> = current_set.iter().cloned().collect();
                                self.store.begin_market_stream(&cur_vec, Instant::now());
                            }
                            Some(MarketWsInbound::PongOrAlive(ts)) => {
                                self.store.on_market_ws_pong(ts);
                            }
                            Some(MarketWsInbound::TextFrame { raw, received_at }) => {
                                let _ = self.store.apply_raw_ws_frame(raw.as_bytes(), received_at);
                            }
                            Some(MarketWsInbound::Disconnected) | None => {
                                self.store.end_market_stream();
                                break;
                            }
                        }
                    }
                }
            }

            ws_task.abort();
            if *shutdown_rx.borrow() {
                return Ok(());
            }
            if session_started.elapsed() >= Duration::from_secs(30) {
                backoff = self.initial_backoff.max(Duration::from_millis(50));
            }
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        return Ok(());
                    }
                }
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(self.max_backoff);
        }
    }
}

/// Levels of one side of a book that can trade: a positive size at a price inside `(0, 1)`.
pub(crate) fn tradable_levels(levels: &[BookLevel]) -> BTreeMap<Decimal, Decimal> {
    levels
        .iter()
        .filter(|level| {
            level.size > Decimal::ZERO && level.price > Decimal::ZERO && level.price < Decimal::ONE
        })
        .map(|level| (level.price.normalize(), level.size.normalize()))
        .collect()
}

/// Computes the authoritative watched `token_id` set from active `copy_tasks` (open risk lots &
/// recent open leader signals), open non-dust `positions`, active `order_reservations`, and
/// runtime-pinned tokens, publishing sorted updates to a `tokio::sync::watch::Sender<Vec<String>>`.
pub struct SubscriptionReconciler {
    pool: Arc<PgPool>,
    watched_tx: watch::Sender<Vec<String>>,
    pinned_tokens: parking_lot::RwLock<BTreeSet<String>>,
}

impl SubscriptionReconciler {
    #[must_use]
    pub fn new(pool: Arc<PgPool>, watched_tx: watch::Sender<Vec<String>>) -> Self {
        Self {
            pool,
            watched_tx,
            pinned_tokens: parking_lot::RwLock::new(BTreeSet::new()),
        }
    }

    pub fn pin_token(&self, token_id: impl Into<String>) {
        let tid = token_id.into();
        let trimmed = tid.trim();
        if !trimmed.is_empty() {
            self.pinned_tokens.write().insert(trimmed.to_owned());
        }
    }

    pub fn unpin_token(&self, token_id: &str) {
        self.pinned_tokens.write().remove(token_id.trim());
    }

    pub async fn compute_watched_tokens(&self) -> BotResult<Vec<String>> {
        let mut tokens: BTreeSet<String> = self.pinned_tokens.read().clone();

        // 1. Open non-dust follower `positions`
        let pos_rows = sqlx::query(
            "SELECT DISTINCT token_id
             FROM positions
             WHERE ABS(size_tokens::numeric) > 0.000000000001
               AND COALESCE(lifecycle, 'active') <> 'settled'",
        )
        .fetch_all(&*self.pool)
        .await
        .map_err(|e| BotError::Storage(format!("reconcile position tokens failed: {e}")))?;

        for r in pos_rows {
            let tid: String = r.get("token_id");
            let trimmed = tid.trim();
            if !trimmed.is_empty() {
                tokens.insert(trimmed.to_owned());
            }
        }

        // 2. Active `order_reservations`
        let res_rows = sqlx::query(
            "SELECT DISTINCT token_id
             FROM order_reservations
             WHERE status = 'active'",
        )
        .fetch_all(&*self.pool)
        .await
        .map_err(|e| BotError::Storage(format!("reconcile reservation tokens failed: {e}")))?;

        for r in res_rows {
            let tid: String = r.get("token_id");
            let trimmed = tid.trim();
            if !trimmed.is_empty() {
                tokens.insert(trimmed.to_owned());
            }
        }

        // 3. Open protective-exit `copy_task_risk_lots` on non-deleted tasks
        let lot_rows = sqlx::query(
            "SELECT DISTINCT l.outcome_id
             FROM copy_task_risk_lots l
             JOIN copy_tasks t ON t.task_id = l.task_id
             WHERE l.status = 'open'
               AND t.status <> 'deleted'",
        )
        .fetch_all(&*self.pool)
        .await
        .map_err(|e| BotError::Storage(format!("reconcile risk lot tokens failed: {e}")))?;

        for r in lot_rows {
            let tid: String = r.get("outcome_id");
            let trimmed = tid.trim();
            if !trimmed.is_empty() {
                tokens.insert(trimmed.to_owned());
            }
        }

        // 4. Markets the followed traders were active in during the last day. Their next trade there
        //    then finds a current price. Without the limit the subscription would grow for ever.
        let sig_rows = sqlx::query(
            "SELECT DISTINCT s.token_id
             FROM leader_signals s
             JOIN copy_tasks t ON t.leader_wallet = s.leader_wallet
             WHERE t.status = 'active'
               AND t.deleted_at IS NULL
               AND s.market_status = 'open'
               AND s.observed_at > NOW() - INTERVAL '1 day'",
        )
        .fetch_all(&*self.pool)
        .await
        .map_err(|e| {
            BotError::Storage(format!("reconcile active task leader tokens failed: {e}"))
        })?;

        for r in sig_rows {
            let tid: String = r.get("token_id");
            let trimmed = tid.trim();
            if !trimmed.is_empty() {
                tokens.insert(trimmed.to_owned());
            }
        }

        Ok(tokens.into_iter().collect())
    }

    /// Recompute watched tokens and publish to `watched_tx` only when the sorted set changes.
    pub async fn reconcile_once(&self) -> BotResult<Vec<String>> {
        let next = self.compute_watched_tokens().await?;
        self.watched_tx.send_if_modified(|current| {
            if *current == next {
                false
            } else {
                *current = next.clone();
                true
            }
        });
        Ok(next)
    }

    /// Periodically reconcile watched Market WS tokens until `shutdown_rx` signals `true`.
    pub async fn run_until_shutdown(
        &self,
        interval: Duration,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> BotResult<()> {
        let _ = self.reconcile_once().await?;
        let mut ticker = tokio::time::interval(interval.max(Duration::from_millis(250)));
        ticker.tick().await;

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        return Ok(());
                    }
                }
                _ = ticker.tick() => {
                    let _ = self.reconcile_once().await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapters::polymarket::clob::{BookLevel, ClobOrderBook};
    use crate::adapters::polymarket::gateway::PaperExecutionGateway;

    #[tokio::test]
    async fn rest_bootstrap_and_fallback_hydration_populate_executable_quote_and_tick() {
        let store = Arc::new(MarketStateStore::new(256, None));
        let paper = Arc::new(PaperExecutionGateway::new());
        let cid = format!("0x{}", "22".repeat(32));
        let tid = "12345678901234567890";
        paper.set_book(ClobOrderBook {
            token_id: tid.to_owned(),
            condition_id: cid.clone(),
            timestamp: "1765000000".to_owned(),
            hash: "h1".to_owned(),
            bids: vec![BookLevel {
                price: Decimal::new(48, 2),
                size: Decimal::from(200),
            }],
            asks: vec![BookLevel {
                price: Decimal::new(51, 2),
                size: Decimal::from(250),
            }],
            minimum_order_size: Decimal::from(5),
            tick_size: Decimal::new(1, 2),
            negative_risk: false,
        });

        let svc = MarketDataService::new(Arc::clone(&store), paper);
        let quote = svc
            .get_or_fallback_executable_quote(tid, Some(&cid))
            .await
            .expect("fallback quote");
        assert_eq!(quote.best_bid, Decimal::new(48, 2));
        assert_eq!(quote.best_ask, Decimal::new(51, 2));
        assert_eq!(quote.source, MarketDataSource::RestDegraded);

        let tick = svc.get_or_hydrate_tick(tid, &cid).await.expect("tick");
        assert_eq!(tick.tick_size, Decimal::new(1, 2));
        assert_eq!(tick.min_order_size, Decimal::from(5));
        assert!(!tick.neg_risk);
    }
}
