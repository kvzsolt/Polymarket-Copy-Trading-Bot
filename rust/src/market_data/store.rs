//! Sharded, bounded-LRU `MarketStateStore` (`5,000` tokens default) with component-level source
//! isolation (`wss`, `rest_snapshot`, `rest_bootstrap`, `rest_degraded`), `20s` quiet-stream
//! continuity (`MarketFreshnessPolicy`), top-of-book conflict dirtying, and `PreSignPool` invalidation.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use dashmap::DashMap;
use lru::LruCache;
use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;

use crate::error::BotError;
use crate::market_data::decoder::{DecodedBookChange, DecodedMarketWsEvent, MarketBookDecoder};
use crate::math::units::TokenId;
use crate::signing::presign::PreSignPool;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketDataSource {
    Unknown,
    Wss,
    RestSnapshot,
    RestBootstrap,
    RestDegraded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DepthLevel {
    pub price: Decimal,
    pub size: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuoteSnapshot {
    pub token_id: String,
    pub best_bid: Decimal,
    pub best_ask: Decimal,
    pub source: MarketDataSource,
    pub updated_at: Instant,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TickSnapshot {
    pub token_id: String,
    pub tick_size: Decimal,
    pub min_order_size: Decimal,
    pub neg_risk: bool,
    pub source: MarketDataSource,
    pub updated_at: Instant,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenMarketState {
    pub token_id: String,
    pub condition_id: Option<String>,
    pub bids: BTreeMap<Decimal, Decimal>,
    pub asks: BTreeMap<Decimal, Decimal>,
    pub best_bid: Option<Decimal>,
    pub best_ask: Option<Decimal>,
    pub last_trade_price: Option<Decimal>,
    pub tick_size: Option<Decimal>,
    pub min_order_size: Option<Decimal>,
    pub neg_risk: Option<bool>,
    pub quote_source: MarketDataSource,
    pub book_source: MarketDataSource,
    pub tick_source: MarketDataSource,
    pub last_quote_at: Option<Instant>,
    pub last_book_at: Option<Instant>,
    pub last_tick_at: Option<Instant>,
    pub last_trade_at: Option<Instant>,
    pub stream_snapshot_received: bool,
    pub subscribed: bool,
    pub active: bool,
    pub resolved: bool,
    pub stale: bool,
    pub dirty: bool,
    pub dirty_reason: Option<String>,
}

impl TokenMarketState {
    pub fn new(token_id: String) -> Self {
        Self {
            token_id,
            condition_id: None,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            best_bid: None,
            best_ask: None,
            last_trade_price: None,
            tick_size: None,
            min_order_size: None,
            neg_risk: None,
            quote_source: MarketDataSource::Unknown,
            book_source: MarketDataSource::Unknown,
            tick_source: MarketDataSource::Unknown,
            last_quote_at: None,
            last_book_at: None,
            last_tick_at: None,
            last_trade_at: None,
            stream_snapshot_received: false,
            subscribed: false,
            active: true,
            resolved: false,
            stale: true,
            dirty: false,
            dirty_reason: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarketFreshness {
    pub current: bool,
    pub quiet: bool,
    pub reason: &'static str,
}

#[derive(Debug, Clone, Copy)]
pub struct MarketFreshnessPolicy {
    pub executable_quote_max_age: Duration,
    pub executable_book_max_age: Duration,
    pub wss_connection_max_silence: Duration,
    pub rest_snapshot_max_age: Duration,
}

impl Default for MarketFreshnessPolicy {
    fn default() -> Self {
        Self {
            executable_quote_max_age: Duration::from_secs(2),
            executable_book_max_age: Duration::from_secs(2),
            wss_connection_max_silence: Duration::from_secs(20),
            rest_snapshot_max_age: Duration::from_millis(1500),
        }
    }
}

/// Returns `true` when resting quotes look like an unpopulated/dust book (`bid <= 0.03 && ask >= 0.97`).
pub fn is_thin_or_empty_book(best_bid: Decimal, best_ask: Decimal) -> bool {
    best_bid <= Decimal::new(3, 2) && best_ask >= Decimal::new(97, 2)
}

/// High-concurrency market state cache keyed strictly by `token_id`.
pub struct MarketStateStore {
    max_tokens: usize,
    states: DashMap<String, Arc<RwLock<TokenMarketState>>>,
    lru_order: Mutex<LruCache<String, ()>>,
    ws_connected: AtomicBool,
    last_inbound_pong: RwLock<Option<Instant>>,
    presign_pool: Option<Arc<PreSignPool>>,
}

impl MarketStateStore {
    pub fn new(max_tokens: usize, presign_pool: Option<Arc<PreSignPool>>) -> Self {
        let cap = NonZeroUsize::new(max_tokens.max(16)).unwrap_or(NonZeroUsize::MIN);
        Self {
            max_tokens: cap.get(),
            states: DashMap::with_capacity(cap.get().min(1024)),
            lru_order: Mutex::new(LruCache::new(cap)),
            ws_connected: AtomicBool::new(false),
            last_inbound_pong: RwLock::new(None),
            presign_pool,
        }
    }

    fn ensure_token(&self, token_id: &str) -> Arc<RwLock<TokenMarketState>> {
        // The guard of the map must be gone before the other lock is taken: the eviction below
        // takes them the other way round.
        let existing = self.states.get(token_id).map(|cell| Arc::clone(&cell));
        if let Some(existing) = existing {
            self.lru_order.lock().put(token_id.to_owned(), ());
            return existing;
        }
        let mut lru = self.lru_order.lock();
        if lru.len() >= self.max_tokens
            && let Some((evicted_key, _)) = lru.pop_lru()
        {
            self.states.remove(&evicted_key);
        }
        lru.put(token_id.to_owned(), ());
        drop(lru);

        let entry = self
            .states
            .entry(token_id.to_owned())
            .or_insert_with(|| Arc::new(RwLock::new(TokenMarketState::new(token_id.to_owned()))));
        Arc::clone(&entry)
    }

    pub fn begin_market_stream(&self, subscribed_tokens: &[String], now: Instant) {
        self.ws_connected.store(true, Ordering::Release);
        *self.last_inbound_pong.write() = Some(now);
        for tid in subscribed_tokens {
            let cell = self.ensure_token(tid);
            let mut st = cell.write();
            st.subscribed = true;
            st.stream_snapshot_received = false;
        }
    }

    pub fn end_market_stream(&self) {
        self.ws_connected.store(false, Ordering::Release);
        for item in self.states.iter() {
            let mut st = item.value().write();
            st.stream_snapshot_received = false;
            // A book read over REST does not depend on the stream; its age limits it.
            if st.book_source == MarketDataSource::Wss {
                st.stale = true;
            }
        }
    }

    /// Record inbound WS frame or `"PONG"` liveness (outbound `"PING"` never calls this!).
    pub fn on_market_ws_pong(&self, now: Instant) {
        *self.last_inbound_pong.write() = Some(now);
    }

    pub fn remove_subscription(&self, token_id: &str) {
        if let Some(cell) = self.states.get(token_id) {
            let mut st = cell.write();
            st.subscribed = false;
            st.stream_snapshot_received = false;
            st.stale = true;
            st.dirty_reason = Some("unsubscribed".to_owned());
        }
    }

    /// Our own trade changed the book. The stream reports that itself; a book read over REST has
    /// to be read again. The order rules of the market stay known either way.
    pub fn evict(&self, token_id: &str) {
        if let Some(cell) = self.states.get(token_id) {
            let mut st = cell.write();
            if !st.stream_snapshot_received {
                st.stale = true;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn set_execution_metadata(
        &self,
        token_id: &str,
        condition_id: Option<&str>,
        tick_size: Decimal,
        min_order_size: Decimal,
        neg_risk: bool,
        source: MarketDataSource,
        now: Instant,
    ) {
        let cell = self.ensure_token(token_id);
        let mut st = cell.write();
        if let Some(cid) = condition_id {
            st.condition_id = Some(cid.to_owned());
        }
        st.tick_size = Some(tick_size.normalize());
        st.min_order_size = Some(min_order_size.normalize());
        st.neg_risk = Some(neg_risk);
        st.tick_source = source;
        st.last_tick_at = Some(now);
    }

    /// Replace full orderbook snapshot (`book` WS event or REST snapshot).
    #[allow(clippy::too_many_arguments)]
    pub fn replace_book_snapshot(
        &self,
        token_id: &str,
        condition_id: Option<&str>,
        bids: BTreeMap<Decimal, Decimal>,
        asks: BTreeMap<Decimal, Decimal>,
        event_best_bid: Option<Decimal>,
        event_best_ask: Option<Decimal>,
        tick_size: Option<Decimal>,
        last_trade_price: Option<Decimal>,
        source: MarketDataSource,
        now: Instant,
    ) {
        let cell = self.ensure_token(token_id);
        let mut st = cell.write();
        Self::write_book(
            &mut st,
            condition_id,
            bids,
            asks,
            event_best_bid,
            event_best_ask,
            tick_size,
            last_trade_price,
            source,
            now,
        );
    }

    /// Store a book read over REST between `requested_at` and `read_at`, unless a newer one arrived
    /// meanwhile. The old prices would pass for new ones.
    #[allow(clippy::too_many_arguments)]
    pub fn store_rest_book(
        &self,
        token_id: &str,
        condition_id: Option<&str>,
        bids: BTreeMap<Decimal, Decimal>,
        asks: BTreeMap<Decimal, Decimal>,
        tick_size: Decimal,
        source: MarketDataSource,
        requested_at: Instant,
        read_at: Instant,
    ) {
        let cell = self.ensure_token(token_id);
        let mut st = cell.write();
        let is_newer = st.last_book_at.is_some_and(|at| at >= requested_at);
        if is_newer && !st.stale && !st.dirty {
            return;
        }
        let tick_size = Some(tick_size);
        Self::write_book(
            &mut st,
            condition_id,
            bids,
            asks,
            None,
            None,
            tick_size,
            None,
            source,
            read_at,
        );
    }

    /// Whether the stream has not delivered a book of an unresolved token yet.
    #[must_use]
    pub fn lacks_streamed_book(&self, token_id: &str) -> bool {
        self.states.get(token_id).is_none_or(|cell| {
            let st = cell.read();
            !st.resolved && !st.stream_snapshot_received
        })
    }

    /// Store a book read over REST, unless the stream delivered one or the market resolved while
    /// the request was under way.
    pub fn fill_missing_book(
        &self,
        token_id: &str,
        bids: BTreeMap<Decimal, Decimal>,
        asks: BTreeMap<Decimal, Decimal>,
        now: Instant,
    ) {
        let cell = self.ensure_token(token_id);
        let mut st = cell.write();
        if st.resolved || st.stream_snapshot_received {
            return;
        }
        let source = MarketDataSource::RestDegraded;
        Self::write_book(
            &mut st, None, bids, asks, None, None, None, None, source, now,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn write_book(
        st: &mut TokenMarketState,
        condition_id: Option<&str>,
        bids: BTreeMap<Decimal, Decimal>,
        asks: BTreeMap<Decimal, Decimal>,
        event_best_bid: Option<Decimal>,
        event_best_ask: Option<Decimal>,
        tick_size: Option<Decimal>,
        last_trade_price: Option<Decimal>,
        source: MarketDataSource,
        now: Instant,
    ) {
        if bids.is_empty() && asks.is_empty() {
            st.stale = true;
            st.dirty = true;
            st.dirty_reason = Some("empty_book_snapshot".to_owned());
            return;
        }
        if let Some(cid) = condition_id {
            st.condition_id = Some(cid.to_owned());
        }
        st.best_bid = bids.keys().next_back().copied().or(event_best_bid);
        st.best_ask = asks.keys().next().copied().or(event_best_ask);
        st.bids = bids;
        st.asks = asks;
        st.book_source = source;
        st.quote_source = source;
        st.last_book_at = Some(now);
        st.last_quote_at = Some(now);
        if let Some(ltp) = last_trade_price {
            st.last_trade_price = Some(ltp);
            st.last_trade_at = Some(now);
        }
        // Informational tick update on `book` does NOT set `dirty` or masquerade quote/book source!
        if let Some(ts) = tick_size {
            st.tick_size = Some(ts.normalize());
            st.tick_source = source;
            st.last_tick_at = Some(now);
        }
        if source == MarketDataSource::Wss {
            st.stream_snapshot_received = true;
            st.subscribed = true;
        }
        st.stale = false;
        st.dirty = false;
        st.dirty_reason = None;
    }

    /// Apply pre-validated `price_change` deltas atomically per token.
    pub fn apply_book_deltas(
        &self,
        changes: &[DecodedBookChange],
        source: MarketDataSource,
        now: Instant,
    ) {
        for ch in changes {
            let cell = self.ensure_token(&ch.token_id);
            let mut st = cell.write();
            let side_map = match ch.side {
                crate::math::units::OrderSide::Buy => &mut st.bids,
                crate::math::units::OrderSide::Sell => &mut st.asks,
            };
            if ch.size <= Decimal::ZERO {
                side_map.remove(&ch.price);
            } else {
                side_map.insert(ch.price, ch.size);
            }
            st.best_bid = st.bids.keys().next_back().copied();
            st.best_ask = st.asks.keys().next().copied();
            if let Some(bb) = ch.best_bid {
                st.best_bid = Some(bb);
            }
            if let Some(ba) = ch.best_ask {
                st.best_ask = Some(ba);
            }
            st.book_source = source;
            st.quote_source = source;
            st.last_book_at = Some(now);
            st.last_quote_at = Some(now);
            st.stale = false;
        }
    }

    /// Process a raw Market WS JSON frame, enforcing all fail-closed staleness and `PreSignPool`
    /// invalidation rules.
    pub fn apply_raw_ws_frame(&self, raw_frame: &[u8], now: Instant) -> Result<usize, BotError> {
        self.on_market_ws_pong(now);
        let events = match MarketBookDecoder::decode_frame(raw_frame) {
            Ok(ev) => ev,
            Err(e) => {
                // Malformed/unattributable frame marks all subscribed tokens stale!
                for item in self.states.iter() {
                    let mut st = item.value().write();
                    st.stale = true;
                    st.dirty = true;
                    st.dirty_reason = Some("invalid_market_ws_frame".to_owned());
                }
                return Err(e);
            }
        };

        let count = events.len();
        for ev in events {
            match ev {
                DecodedMarketWsEvent::Book {
                    token_id,
                    condition_id,
                    bids,
                    asks,
                    best_bid,
                    best_ask,
                    tick_size,
                    last_trade_price,
                } => {
                    self.replace_book_snapshot(
                        &token_id,
                        condition_id.as_deref(),
                        bids,
                        asks,
                        best_bid,
                        best_ask,
                        tick_size,
                        last_trade_price,
                        MarketDataSource::Wss,
                        now,
                    );
                }
                DecodedMarketWsEvent::PriceChange { changes } => {
                    self.apply_book_deltas(&changes, MarketDataSource::Wss, now);
                }
                DecodedMarketWsEvent::BestBidAsk {
                    token_id,
                    best_bid,
                    best_ask,
                } => {
                    let cell = self.ensure_token(&token_id);
                    let mut st = cell.write();
                    // Conflict detection against live WSS resting depth!
                    if st.book_source == MarketDataSource::Wss {
                        if let (Some(bb), Some(max_bid)) = (best_bid, st.bids.keys().next_back())
                            && bb != *max_bid
                        {
                            st.dirty = true;
                            st.dirty_reason = Some("best_bid_conflicts_with_book".to_owned());
                        }
                        if let (Some(ba), Some(min_ask)) = (best_ask, st.asks.keys().next())
                            && ba != *min_ask
                        {
                            st.dirty = true;
                            st.dirty_reason = Some("best_ask_conflicts_with_book".to_owned());
                        }
                    }
                    if let Some(bb) = best_bid {
                        st.best_bid = Some(bb);
                    }
                    if let Some(ba) = best_ask {
                        st.best_ask = Some(ba);
                    }
                    // Anti-masquerade: `best_bid_ask` updates `quote_source`, NEVER `book_source`!
                    st.quote_source = MarketDataSource::Wss;
                    st.last_quote_at = Some(now);
                }
                DecodedMarketWsEvent::LastTradePrice { token_id, price } => {
                    let cell = self.ensure_token(&token_id);
                    let mut st = cell.write();
                    // Observability & conditional `last_price` evidence; never touches executable quote or book source!
                    st.last_trade_price = Some(price);
                    st.last_trade_at = Some(now);
                }
                DecodedMarketWsEvent::TickSizeChange {
                    token_id,
                    new_tick_size,
                } => {
                    let cell = self.ensure_token(&token_id);
                    let mut st = cell.write();
                    // Anti-masquerade: `tick_size_change` NEVER promotes `quote_source` or `book_source`!
                    st.tick_size = Some(new_tick_size.normalize());
                    st.tick_source = MarketDataSource::Wss;
                    st.last_tick_at = Some(now);
                    st.dirty = true;
                    st.dirty_reason = Some("tick_size_change_invalidate_sizing".to_owned());
                    drop(st);
                    if let Some(ref pool) = self.presign_pool
                        && let Ok(tid) = TokenId::parse(&token_id)
                    {
                        pool.invalidate_token(&tid);
                    }
                }
                DecodedMarketWsEvent::NewMarket {
                    asset_ids,
                    condition_id,
                } => {
                    for tid in asset_ids {
                        let cell = self.ensure_token(&tid);
                        let mut st = cell.write();
                        st.active = true;
                        st.resolved = false;
                        if let Some(ref cid) = condition_id {
                            st.condition_id = Some(cid.clone());
                        }
                    }
                }
                DecodedMarketWsEvent::MarketResolved {
                    asset_ids,
                    condition_id,
                } => {
                    for tid in asset_ids {
                        let cell = self.ensure_token(&tid);
                        let mut st = cell.write();
                        st.active = false;
                        st.resolved = true;
                        st.dirty = true;
                        st.stale = true;
                        st.stream_snapshot_received = false;
                        st.dirty_reason = Some("market_resolved".to_owned());
                        if let Some(ref cid) = condition_id {
                            st.condition_id = Some(cid.clone());
                        }
                        drop(st);
                        if let Some(ref pool) = self.presign_pool
                            && let Ok(parsed_tid) = TokenId::parse(&tid)
                        {
                            pool.invalidate_token(&parsed_tid);
                        }
                    }
                }
            }
        }
        Ok(count)
    }

    /// Read executable top-of-book quote (`0 < best_bid < best_ask < 1`, rejecting boundary `0` and `1`).
    pub fn get_executable_quote(
        &self,
        token_id: &str,
        policy: &MarketFreshnessPolicy,
        now: Instant,
    ) -> Result<QuoteSnapshot, &'static str> {
        let Some(cell) = self.states.get(token_id) else {
            return Err("token_unknown");
        };
        let st = cell.read();
        if st.resolved {
            return Err("market_resolved");
        }
        if st.dirty {
            return Err("market_dirty");
        }
        if st.stale {
            return Err("market_stale");
        }
        let freshness =
            self.evaluate_freshness(&st, st.quote_source, st.last_quote_at, policy, now);
        if !freshness.current {
            return Err(freshness.reason);
        }
        let (Some(bb), Some(ba)) = (st.best_bid, st.best_ask) else {
            return Err("quote_missing");
        };
        if bb <= Decimal::ZERO || ba <= Decimal::ZERO || bb >= ba || ba >= Decimal::ONE {
            return Err("quote_not_executable");
        }
        Ok(QuoteSnapshot {
            token_id: st.token_id.clone(),
            best_bid: bb,
            best_ask: ba,
            source: st.quote_source,
            updated_at: st.last_quote_at.unwrap_or(now),
        })
    }

    /// Read full fresh executable bid depth in descending price order for conservative
    /// depth-aware liquidation valuation (`LiquidationMarkPolicy::net_liquidation_value`).
    pub fn get_executable_bid_depth(
        &self,
        token_id: &str,
        policy: &MarketFreshnessPolicy,
        now: Instant,
    ) -> Result<Vec<DepthLevel>, &'static str> {
        let Some(cell) = self.states.get(token_id) else {
            return Err("token_unknown");
        };
        let st = cell.read();
        if st.resolved {
            return Err("market_resolved");
        }
        if st.dirty {
            return Err("market_dirty");
        }
        if st.stale {
            return Err("market_stale");
        }
        // After a WSS reconnect, require a full replacement `book` snapshot before returning
        // executable bid depth so pre-reconnect cached bids cannot inflate liquidation equity.
        if st.book_source == MarketDataSource::Wss && !st.stream_snapshot_received {
            return Err("awaiting_snapshot");
        }
        let freshness = self.evaluate_freshness(&st, st.book_source, st.last_book_at, policy, now);
        if !freshness.current {
            return Err(freshness.reason);
        }
        let bids: Vec<DepthLevel> = st
            .bids
            .iter()
            .rev()
            .filter_map(|(&price, &size)| {
                if price > Decimal::ZERO && price < Decimal::ONE && size > Decimal::ZERO {
                    Some(DepthLevel { price, size })
                } else {
                    None
                }
            })
            .collect();
        if bids.is_empty() {
            return Err("bid_depth_empty");
        }
        Ok(bids)
    }

    /// Return verified `last_trade_price` and its elapsed age for conditional `last_price`
    /// strategies, strictly bounded by the strategy's `max_age`.
    pub fn fresh_last_trade_price(
        &self,
        token_id: &str,
        max_age: Duration,
        now: Instant,
    ) -> Option<(Decimal, Duration)> {
        let cell = self.states.get(token_id)?;
        let st = cell.read();
        if st.resolved || st.dirty || st.stale {
            return None;
        }
        let px = st
            .last_trade_price
            .filter(|p| *p > Decimal::ZERO && *p < Decimal::ONE)?;
        let ts = st.last_trade_at?;
        let age = now.saturating_duration_since(ts);
        if age > max_age {
            return None;
        }
        Some((px, age))
    }

    /// Read validated tick metadata (`tick_size > 0`, `min_order_size > 0`, AND explicit `neg_risk: bool`).
    pub fn get_tick(&self, token_id: &str) -> Option<TickSnapshot> {
        let cell = self.states.get(token_id)?;
        let st = cell.read();
        let tick_size = st.tick_size.filter(|t| *t > Decimal::ZERO)?;
        let min_order_size = st.min_order_size.filter(|m| *m > Decimal::ZERO)?;
        let neg_risk = st.neg_risk?;
        Some(TickSnapshot {
            token_id: st.token_id.clone(),
            tick_size,
            min_order_size,
            neg_risk,
            source: st.tick_source,
            updated_at: st.last_tick_at?,
        })
    }

    pub fn snapshot_state(&self, token_id: &str) -> Option<TokenMarketState> {
        self.states.get(token_id).map(|c| c.read().clone())
    }

    #[must_use]
    pub fn tracked_token_count(&self) -> usize {
        self.states.len()
    }

    /// Return a validated, fresh midpoint for `token_id` under `MarketFreshnessPolicy::default()`.
    /// Rejects stale, dirty, resolved, inactive, disconnected, or expired cached quotes.
    #[must_use]
    pub fn midpoint_for(&self, token_id: &str) -> Option<Decimal> {
        self.fresh_midpoint_for(token_id, &MarketFreshnessPolicy::default(), Instant::now())
    }

    /// Return a validated midpoint for `token_id` strictly when market state is active, not stale,
    /// not dirty, not resolved, and satisfies `policy` freshness at `now`.
    #[must_use]
    pub fn fresh_midpoint_for(
        &self,
        token_id: &str,
        policy: &MarketFreshnessPolicy,
        now: Instant,
    ) -> Option<Decimal> {
        let st = self.snapshot_state(token_id)?;
        if st.stale || st.dirty || st.resolved || !st.active {
            return None;
        }
        let quote_fresh =
            self.evaluate_freshness(&st, st.quote_source, st.last_quote_at, policy, now);
        if quote_fresh.current {
            match (st.best_bid, st.best_ask) {
                (Some(b), Some(a)) if b > Decimal::ZERO && a > Decimal::ZERO && b <= a => {
                    return Some((b + a) / Decimal::from(2));
                }
                (Some(b), None) if b > Decimal::ZERO => return Some(b),
                (None, Some(a)) if a > Decimal::ZERO => return Some(a),
                _ => {}
            }
        }
        let trade_fresh =
            self.evaluate_freshness(&st, st.quote_source, st.last_trade_at, policy, now);
        if trade_fresh.current {
            return st.last_trade_price.filter(|&p| p > Decimal::ZERO);
        }
        None
    }

    /// Evaluate `MarketFreshnessPolicy` including `20s` quiet-stream WSS continuity!
    pub fn evaluate_freshness(
        &self,
        st: &TokenMarketState,
        source: MarketDataSource,
        updated_at: Option<Instant>,
        policy: &MarketFreshnessPolicy,
        now: Instant,
    ) -> MarketFreshness {
        let Some(ts) = updated_at else {
            return MarketFreshness {
                current: false,
                quiet: false,
                reason: "never_updated",
            };
        };
        let age = now.saturating_duration_since(ts);
        match source {
            MarketDataSource::Wss => {
                if !self.ws_connected.load(Ordering::Acquire) {
                    return MarketFreshness {
                        current: false,
                        quiet: false,
                        reason: "stream_disconnected",
                    };
                }
                if !st.subscribed {
                    return MarketFreshness {
                        current: false,
                        quiet: false,
                        reason: "unsubscribed",
                    };
                }
                if !st.stream_snapshot_received && age > policy.executable_book_max_age {
                    return MarketFreshness {
                        current: false,
                        quiet: false,
                        reason: "awaiting_snapshot",
                    };
                }
                let Some(last_pong) = *self.last_inbound_pong.read() else {
                    return MarketFreshness {
                        current: false,
                        quiet: false,
                        reason: "stream_silent",
                    };
                };
                if now.saturating_duration_since(last_pong) > policy.wss_connection_max_silence {
                    return MarketFreshness {
                        current: false,
                        quiet: false,
                        reason: "stream_silent",
                    };
                }
                if age <= policy.executable_quote_max_age {
                    MarketFreshness {
                        current: true,
                        quiet: false,
                        reason: "fresh_wss",
                    }
                } else {
                    MarketFreshness {
                        current: true,
                        quiet: true,
                        reason: "quiet_stream",
                    }
                }
            }
            MarketDataSource::RestSnapshot
            | MarketDataSource::RestBootstrap
            | MarketDataSource::RestDegraded => {
                if age <= policy.rest_snapshot_max_age {
                    MarketFreshness {
                        current: true,
                        quiet: false,
                        reason: "fresh_rest",
                    }
                } else {
                    MarketFreshness {
                        current: false,
                        quiet: false,
                        reason: "rest_snapshot_expired",
                    }
                }
            }
            MarketDataSource::Unknown => MarketFreshness {
                current: false,
                quiet: false,
                reason: "source_unknown",
            },
        }
    }
}

#[cfg(test)]
mod midpoint_freshness_tests {
    use super::*;

    #[test]
    fn fresh_midpoint_rejects_disconnected_dirty_resolved_and_expired_marks() {
        let store = MarketStateStore::new(64, None);
        let policy = MarketFreshnessPolicy::default();
        let t0 = Instant::now();
        let tok = "tok-fresh-mid-1";

        store.begin_market_stream(&[tok.to_owned()], t0);
        let mut bids = BTreeMap::new();
        bids.insert(Decimal::new(40, 2), Decimal::from(100));
        let mut asks = BTreeMap::new();
        asks.insert(Decimal::new(60, 2), Decimal::from(100));
        store.replace_book_snapshot(
            tok,
            Some("cond-1"),
            bids.clone(),
            asks.clone(),
            Some(Decimal::new(40, 2)),
            Some(Decimal::new(60, 2)),
            Some(Decimal::new(1, 2)),
            None,
            MarketDataSource::Wss,
            t0,
        );
        assert_eq!(
            store.fresh_midpoint_for(tok, &policy, t0),
            Some(Decimal::new(50, 2))
        );

        // Stream disconnect marks cached state stale -> midpoint MUST become None!
        store.end_market_stream();
        assert_eq!(store.fresh_midpoint_for(tok, &policy, t0), None);

        // Reconnect and replace with fresh REST snapshot -> valid at t0, expired after max_age!
        store.replace_book_snapshot(
            tok,
            Some("cond-1"),
            bids,
            asks,
            Some(Decimal::new(40, 2)),
            Some(Decimal::new(60, 2)),
            Some(Decimal::new(1, 2)),
            None,
            MarketDataSource::RestSnapshot,
            t0,
        );
        assert_eq!(
            store.fresh_midpoint_for(tok, &policy, t0),
            Some(Decimal::new(50, 2))
        );
        assert_eq!(
            store.fresh_midpoint_for(tok, &policy, t0 + Duration::from_secs(5)),
            None
        );

        // Resolved market MUST return None even with cached bid/ask!
        let _ = store.apply_raw_ws_frame(
            br#"{"event_type":"market_resolved","asset_id":"tok-fresh-mid-1"}"#,
            t0,
        );
        assert_eq!(store.fresh_midpoint_for(tok, &policy, t0), None);
    }
}

#[cfg(test)]
mod missing_book_tests {
    use super::*;

    fn side(price: i64) -> BTreeMap<Decimal, Decimal> {
        BTreeMap::from([(Decimal::new(price, 2), Decimal::from(500))])
    }

    fn best_bid(store: &MarketStateStore) -> Option<Decimal> {
        let now = Instant::now();
        store
            .get_executable_bid_depth("101", &MarketFreshnessPolicy::default(), now)
            .ok()
            .map(|bids| bids[0].price)
    }

    /// The request for a missing book can be overtaken by the stream or by the end of the market.
    #[test]
    fn a_late_rest_book_replaces_neither_a_streamed_one_nor_a_resolution() {
        let store = MarketStateStore::new(4, None);
        assert!(store.lacks_streamed_book("101"));
        store.fill_missing_book("101", side(40), side(60), Instant::now());
        assert_eq!(best_bid(&store), Some(Decimal::new(40, 2)));

        store.begin_market_stream(&["101".to_owned()], Instant::now());
        store.replace_book_snapshot(
            "101",
            None,
            side(45),
            side(55),
            None,
            None,
            None,
            None,
            MarketDataSource::Wss,
            Instant::now(),
        );
        assert!(!store.lacks_streamed_book("101"));
        store.fill_missing_book("101", side(40), side(60), Instant::now());
        assert_eq!(best_bid(&store), Some(Decimal::new(45, 2)));

        let resolved = r#"[{"event_type":"market_resolved","market":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","assets_ids":["101"]}]"#;
        store
            .apply_raw_ws_frame(resolved.as_bytes(), Instant::now())
            .expect("resolution");
        assert!(!store.lacks_streamed_book("101"));
        store.fill_missing_book("101", side(40), side(60), Instant::now());
        assert_eq!(best_bid(&store), None);
    }
}

#[cfg(test)]
mod concurrency_tests {
    use super::*;

    #[test]
    fn a_rest_book_does_not_replace_a_newer_streamed_one() {
        let store = MarketStateStore::new(16, None);
        let level = |cents: i64| BTreeMap::from([(Decimal::new(cents, 2), Decimal::from(100))]);
        let asked = Instant::now();
        let later = |ms: u64| asked + Duration::from_millis(ms);
        let rest = |bid: i64, requested_at: Instant, read_at: Instant| {
            store.store_rest_book(
                "1",
                None,
                level(bid),
                level(60),
                Decimal::new(1, 2),
                MarketDataSource::RestDegraded,
                requested_at,
                read_at,
            );
        };
        let book = || {
            let cell = store.states.get("1").expect("token");
            let st = cell.read();
            (st.best_bid, st.last_book_at)
        };
        rest(40, asked, later(100));
        let expected = (Some(Decimal::new(40, 2)), Some(later(100)));
        assert_eq!(book(), expected, "as old as it is");

        store.replace_book_snapshot(
            "1",
            None,
            level(50),
            level(60),
            None,
            None,
            None,
            None,
            MarketDataSource::Wss,
            later(300),
        );
        rest(30, later(200), later(400));
        assert_eq!(book().0, Some(Decimal::new(50, 2)), "the stream was faster");
        rest(35, later(500), later(600));
        assert_eq!(book().0, Some(Decimal::new(35, 2)));
    }

    #[test]
    fn a_full_cache_does_not_lock_up() {
        let store = Arc::new(MarketStateStore::new(16, None));
        let (done, finished) = std::sync::mpsc::channel();
        for thread in 0..8_u32 {
            let (store, done) = (Arc::clone(&store), done.clone());
            std::thread::spawn(move || {
                for step in 0..60_000_u32 {
                    store.ensure_token(&(step.wrapping_mul(7 + thread) % 20).to_string());
                }
                let _ = done.send(());
            });
        }
        for _ in 0..8 {
            let end = finished.recv_timeout(Duration::from_secs(20));
            assert!(end.is_ok(), "the threads wait for each other");
        }
    }
}
