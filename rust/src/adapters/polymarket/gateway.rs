//! Unified `ClobGateway` abstraction, `DirectClobGateway` (native Rust replacement for
//! `CcxtPredictionGateway`), and deterministic orderbook-walking `PaperExecutionGateway`.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::adapters::polymarket::clob::{
    BalanceAssetType, BinaryMarketOutcomes, BookLevel, CancellationResult, ClobOrderBook,
    ClobOrderRecord, ClobSubmitResult, ClobTradeFill, ExecutionMetadata, PolymarketClobClient,
};
use crate::domain::orders::{CanonicalOrderPayload, VenueOrderType};
use crate::error::BotError;
use crate::market_data::store::MarketStateStore;
use crate::math::units::{DecimalRounding, ExactDecimal, MICRO_SCALE, OrderSide};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Transport-neutral venue execution & reconciliation port.
pub trait ClobGateway: Send + Sync {
    fn get_orderbook<'a>(
        &'a self,
        token_id: &'a str,
    ) -> BoxFuture<'a, Result<ClobOrderBook, BotError>>;

    fn get_execution_metadata<'a>(
        &'a self,
        token_id: &'a str,
        condition_id: &'a str,
    ) -> BoxFuture<'a, Result<ExecutionMetadata, BotError>>;

    fn submit_signed_order<'a>(
        &'a self,
        payload: &'a CanonicalOrderPayload,
        erc7739_signature: &'a str,
        now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<ClobSubmitResult, BotError>>;

    fn cancel_order<'a>(
        &'a self,
        order_id: &'a str,
        now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<CancellationResult, BotError>>;

    fn get_order<'a>(
        &'a self,
        order_id: &'a str,
        now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<Option<ClobOrderRecord>, BotError>>;

    /// What paper mode simulated for an order, to be stored with it. `None` for a real exchange.
    fn simulated_execution(&self, _order_id: &str) -> Option<SimulatedExecution> {
        None
    }

    /// Bring back a stored simulation that a restart removed from memory.
    fn restore_simulated(&self, _execution: SimulatedExecution) {}

    fn list_open_orders<'a>(
        &'a self,
        market: Option<&'a str>,
        asset_id: Option<&'a str>,
        order_id: Option<&'a str>,
        now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<Vec<ClobOrderRecord>, BotError>>;

    fn get_fills<'a>(
        &'a self,
        market: Option<&'a str>,
        maker_address: Option<&'a str>,
        trade_id: Option<&'a str>,
        now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<Vec<ClobTradeFill>, BotError>>;

    /// Read live venue collateral (`pUSD`) balance in USDC (`None` when unsupported by paper/mock gateway).
    fn get_collateral_balance_usdc<'a>(
        &'a self,
        _signature_type: u8,
        _now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<Option<Decimal>, BotError>> {
        Box::pin(async { Ok(None) })
    }

    /// Tell the venue to read the wallet's cash again after money left it.
    fn refresh_collateral_balance<'a>(
        &'a self,
        _now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<(), BotError>> {
        Box::pin(async { Ok(()) })
    }

    /// Taker fee rate `r` of an outcome in `fee = shares * r * p * (1 - p)`; makers pay nothing.
    fn get_taker_fee_rate<'a>(
        &'a self,
        _token_id: &'a str,
        _condition_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<Decimal>, BotError>> {
        Box::pin(async { Ok(None) })
    }

    /// Price of the last trade in an outcome. It stays readable after the market closed.
    fn get_last_trade_price<'a>(
        &'a self,
        _token_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<Decimal>, BotError>> {
        Box::pin(async { Ok(None) })
    }

    /// Tell the venue to read balance and approval of a position again before it is sold.
    fn refresh_position_allowance<'a>(
        &'a self,
        _token_id: &'a str,
        _protocol_v2: bool,
        _now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<(), BotError>> {
        Box::pin(async { Ok(()) })
    }
}

/// Live project-owned gateway backed directly by `PolymarketClobClient` (zero CCXT).
#[derive(Clone)]
pub struct DirectClobGateway {
    clob: PolymarketClobClient,
}

impl DirectClobGateway {
    pub fn new(clob: PolymarketClobClient) -> Self {
        Self { clob }
    }

    #[inline]
    pub fn client(&self) -> &PolymarketClobClient {
        &self.clob
    }

    pub async fn get_binary_outcomes(
        &self,
        condition_id: &str,
    ) -> Result<BinaryMarketOutcomes, BotError> {
        self.clob.get_binary_outcomes(condition_id).await
    }

    /// Return normalized fills expanding `MAKER` `maker_orders[]` legs and deduplicating by
    /// `(trade_id, order_id, bucket_index, size, price)`.
    pub async fn get_fills_filtered(
        &self,
        market: Option<&str>,
        maker_address: Option<&str>,
        trade_id: Option<&str>,
        order_id: Option<&str>,
        now_unix_secs: i64,
    ) -> Result<Vec<ClobTradeFill>, BotError> {
        let raw_trades = self
            .clob
            .list_trades(market, maker_address, trade_id, now_unix_secs)
            .await?;
        let owner_key = self
            .clob
            .l2_session()
            .map(|s| s.credentials.api_key().to_owned());

        let mut out = Vec::with_capacity(raw_trades.len());
        let mut seen: HashSet<(String, String, Option<u64>, Decimal, Decimal)> = HashSet::new();

        for trade in &raw_trades {
            if let Some(tid_filter) = trade_id
                && trade.trade_id != tid_filter
            {
                continue;
            }
            for leg in trade.expand_legs(maker_address, order_id, owner_key.as_deref()) {
                let leg_oid = leg.order_id.clone().unwrap_or_default();
                let dedupe_key = (
                    leg.trade_id.clone(),
                    leg_oid,
                    leg.bucket_index,
                    leg.size.normalize(),
                    leg.price.normalize(),
                );
                if seen.insert(dedupe_key) {
                    out.push(leg);
                }
            }
        }
        Ok(out)
    }
}

impl ClobGateway for DirectClobGateway {
    fn get_orderbook<'a>(
        &'a self,
        token_id: &'a str,
    ) -> BoxFuture<'a, Result<ClobOrderBook, BotError>> {
        Box::pin(async move { self.clob.get_order_book(token_id).await })
    }

    fn get_execution_metadata<'a>(
        &'a self,
        token_id: &'a str,
        condition_id: &'a str,
    ) -> BoxFuture<'a, Result<ExecutionMetadata, BotError>> {
        Box::pin(async move {
            self.clob
                .get_execution_metadata(token_id, condition_id)
                .await
        })
    }

    fn submit_signed_order<'a>(
        &'a self,
        payload: &'a CanonicalOrderPayload,
        erc7739_signature: &'a str,
        now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<ClobSubmitResult, BotError>> {
        Box::pin(async move {
            self.clob
                .post_order(payload, erc7739_signature, now_unix_secs)
                .await
        })
    }

    fn cancel_order<'a>(
        &'a self,
        order_id: &'a str,
        now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<CancellationResult, BotError>> {
        Box::pin(async move { self.clob.cancel_order(order_id, now_unix_secs).await })
    }

    fn get_order<'a>(
        &'a self,
        order_id: &'a str,
        now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<Option<ClobOrderRecord>, BotError>> {
        Box::pin(async move { self.clob.get_order(order_id, now_unix_secs).await })
    }

    fn list_open_orders<'a>(
        &'a self,
        market: Option<&'a str>,
        asset_id: Option<&'a str>,
        order_id: Option<&'a str>,
        now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<Vec<ClobOrderRecord>, BotError>> {
        Box::pin(async move {
            self.clob
                .list_open_orders(market, asset_id, order_id, now_unix_secs)
                .await
        })
    }

    fn get_fills<'a>(
        &'a self,
        market: Option<&'a str>,
        maker_address: Option<&'a str>,
        trade_id: Option<&'a str>,
        now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<Vec<ClobTradeFill>, BotError>> {
        Box::pin(async move {
            self.get_fills_filtered(market, maker_address, trade_id, None, now_unix_secs)
                .await
        })
    }

    fn get_collateral_balance_usdc<'a>(
        &'a self,
        signature_type: u8,
        now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<Option<Decimal>, BotError>> {
        Box::pin(async move {
            let snap = self
                .clob
                .get_balance_allowance(BalanceAssetType::Collateral, signature_type, now_unix_secs)
                .await?;
            let raw_micro =
                snap.balance.trim().parse::<u128>().map_err(|_| {
                    BotError::InvalidAmount("invalid collateral balance micro".into())
                })?;
            Ok(Some(Decimal::from(raw_micro) / Decimal::from(MICRO_SCALE)))
        })
    }

    fn refresh_collateral_balance<'a>(
        &'a self,
        now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<(), BotError>> {
        Box::pin(self.clob.update_collateral_allowance(3, now_unix_secs))
    }

    fn get_taker_fee_rate<'a>(
        &'a self,
        token_id: &'a str,
        condition_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<Decimal>, BotError>> {
        Box::pin(async move {
            // `/fee-rate` only tells whether a market charges fees, never how much.
            let market = self.clob.get_clob_market_v2(condition_id).await?;
            market.taker_fee_rate_for_token(token_id).map(Some)
        })
    }

    fn get_last_trade_price<'a>(
        &'a self,
        token_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<Decimal>, BotError>> {
        Box::pin(self.clob.get_last_trade_price(token_id))
    }

    fn refresh_position_allowance<'a>(
        &'a self,
        token_id: &'a str,
        protocol_v2: bool,
        now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<(), BotError>> {
        let token_id = token_id.to_owned();
        let asset = if protocol_v2 {
            BalanceAssetType::ConditionalV2 { token_id }
        } else {
            BalanceAssetType::Conditional { token_id }
        };
        Box::pin(async move {
            self.clob
                .update_balance_allowance(asset, 3, now_unix_secs)
                .await
        })
    }
}

/// An order of paper mode and what it traded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulatedExecution {
    pub order: ClobOrderRecord,
    pub fill: Option<ClobTradeFill>,
}

/// Deterministic orderbook-walking paper simulator.
/// Never transmits live orders. It walks the order book of the real market (or an injected book, or
/// the last book of `MarketStateStore` when the market cannot be read) respecting `post_only`,
/// FAK/FOK/GTC, `BUY` USDC spend budgets, and exponent-1 paper fees.
pub struct PaperExecutionGateway {
    /// Public reads of the real exchange. Orders never go there.
    venue: Option<Arc<dyn ClobGateway>>,
    seq: AtomicU64,
    books: Mutex<HashMap<String, ClobOrderBook>>,
    market_store: RwLock<Option<Arc<MarketStateStore>>>,
    fee_rate: RwLock<Decimal>,
    orders: Mutex<HashMap<String, ClobOrderRecord>>,
    fills: Mutex<Vec<ClobTradeFill>>,
}

impl Default for PaperExecutionGateway {
    fn default() -> Self {
        Self::new()
    }
}

impl PaperExecutionGateway {
    pub fn new() -> Self {
        Self {
            venue: None,
            seq: AtomicU64::new(1),
            books: Mutex::new(HashMap::new()),
            market_store: RwLock::new(None),
            fee_rate: RwLock::new(Decimal::ZERO),
            orders: Mutex::new(HashMap::new()),
            fills: Mutex::new(Vec::new()),
        }
    }

    pub fn with_market_store(store: Arc<MarketStateStore>) -> Self {
        let gw = Self::new();
        *gw.market_store.write() = Some(store);
        gw
    }

    pub fn with_config(
        market_store: Option<Arc<MarketStateStore>>,
        fee_rate: Decimal,
    ) -> Result<Self, BotError> {
        if fee_rate < Decimal::ZERO || fee_rate > Decimal::ONE {
            return Err(BotError::VenueFeeCurve("venue_fee_rate_invalid".to_owned()));
        }
        Ok(Self {
            venue: None,
            seq: AtomicU64::new(1),
            books: Mutex::new(HashMap::new()),
            market_store: RwLock::new(market_store),
            fee_rate: RwLock::new(fee_rate),
            orders: Mutex::new(HashMap::new()),
            fills: Mutex::new(Vec::new()),
        })
    }

    pub fn set_market_store(&self, store: Arc<MarketStateStore>) {
        *self.market_store.write() = Some(store);
    }

    pub fn set_fee_rate(&self, fee_rate: Decimal) -> Result<(), BotError> {
        if fee_rate < Decimal::ZERO || fee_rate > Decimal::ONE {
            return Err(BotError::VenueFeeCurve("venue_fee_rate_invalid".to_owned()));
        }
        *self.fee_rate.write() = fee_rate;
        Ok(())
    }

    pub fn fee_rate(&self) -> Decimal {
        *self.fee_rate.read()
    }

    pub fn set_book(&self, book: ClobOrderBook) {
        self.books.lock().insert(book.token_id.clone(), book);
    }

    /// Take books, order rules and fees from the real exchange.
    #[must_use]
    pub fn reading_from(mut self, venue: Arc<dyn ClobGateway>) -> Self {
        self.venue = Some(venue);
        self
    }

    fn injected_book(&self, token_id: &str) -> Option<ClobOrderBook> {
        self.books.lock().get(token_id).cloned()
    }

    /// The book an order meets now.
    async fn current_book(&self, token_id: &str) -> Result<ClobOrderBook, BotError> {
        if let Some(book) = self.injected_book(token_id) {
            return Ok(book);
        }
        let read = match &self.venue {
            Some(venue) => venue.get_orderbook(token_id).await,
            None => Err(BotError::PolymarketApi {
                code: "not_found".to_owned(),
                status: Some(404),
                ambiguous: false,
            }),
        };
        read.or_else(|error| self.stored_book(token_id).ok_or(error))
    }

    fn stored_book(&self, token_id: &str) -> Option<ClobOrderBook> {
        let store_opt = self.market_store.read().clone();
        let store = store_opt?;
        let st = store.snapshot_state(token_id)?;
        if st.resolved || st.stale || st.dirty || (st.bids.is_empty() && st.asks.is_empty()) {
            return None;
        }
        let bids = st
            .bids
            .iter()
            .rev()
            .map(|(price, size)| BookLevel {
                price: *price,
                size: *size,
            })
            .collect();
        let asks = st
            .asks
            .iter()
            .map(|(price, size)| BookLevel {
                price: *price,
                size: *size,
            })
            .collect();
        Some(ClobOrderBook {
            token_id: st.token_id,
            condition_id: st
                .condition_id
                .unwrap_or_else(|| format!("0x{}", "00".repeat(32))),
            timestamp: "0".to_owned(),
            hash: "market_state_store".to_owned(),
            bids,
            asks,
            minimum_order_size: st.min_order_size.unwrap_or(Decimal::ONE),
            tick_size: st.tick_size.unwrap_or_else(|| Decimal::new(1, 2)),
            negative_risk: st.neg_risk.unwrap_or(false),
        })
    }

    /// Walk resting share depth up to `price_limit` and return `(filled_shares, filled_notional)`.
    pub fn simulate_depth_walk(
        side: OrderSide,
        target_shares: Decimal,
        price_limit: Decimal,
        levels: &[BookLevel],
    ) -> Result<(Decimal, Decimal), BotError> {
        let (shares, notional, _, _) = Self::simulate_sell_share_walk(
            target_shares,
            price_limit,
            side,
            levels,
            Decimal::ZERO,
        )?;
        Ok((shares, notional))
    }

    /// Walk `BUY` USDC spend budget across ascending ask levels
    /// and compute exponent-1 paper taker fee `sum(filled_i * fee_rate * p_i * (1 - p_i))`.
    /// Returns `(filled_shares, filled_notional_usdc, remaining_usdc, realized_fee_usdc)`.
    pub fn simulate_buy_budget_walk(
        usdc_budget: Decimal,
        price_limit: Decimal,
        asks: &[BookLevel],
        fee_rate: Decimal,
    ) -> Result<(Decimal, Decimal, Decimal, Decimal), BotError> {
        let mut sorted = asks.to_vec();
        sorted.sort_by_key(|a| a.price);

        let dust = ExactDecimal::from_decimal(Decimal::new(1, 6)); // 0.000001
        let rate_ex = ExactDecimal::from_decimal(fee_rate);
        let mut rem_usdc = ExactDecimal::from_decimal(usdc_budget);
        let mut total_shares = ExactDecimal::zero();
        let mut total_notional = ExactDecimal::zero();
        let mut total_fee = ExactDecimal::zero();

        for lvl in &sorted {
            if lvl.price > price_limit {
                break;
            }
            if lvl.size <= Decimal::ZERO || lvl.price <= Decimal::ZERO || lvl.price >= Decimal::ONE
            {
                continue;
            }
            if rem_usdc <= dust {
                rem_usdc = ExactDecimal::zero();
                break;
            }
            let avail = ExactDecimal::from_decimal(lvl.size);
            let px = ExactDecimal::from_decimal(lvl.price);
            let lvl_notional = avail.mul_exact(&px);
            let spend = if rem_usdc < lvl_notional {
                rem_usdc.clone()
            } else {
                lvl_notional
            };

            let mut filled = spend.div_quantize(&px, 6, DecimalRounding::Down)?;
            let mut cost = filled.mul_exact(&px);
            if cost > rem_usdc {
                filled = rem_usdc.div_quantize(&px, 6, DecimalRounding::Down)?;
                cost = filled.mul_exact(&px);
            }
            if !filled.is_positive() {
                continue;
            }

            if rate_ex.is_positive() {
                let one_minus_p = ExactDecimal::from_decimal(Decimal::ONE - lvl.price);
                let lvl_fee = filled
                    .mul_exact(&rate_ex)
                    .mul_exact(&px)
                    .mul_exact(&one_minus_p);
                total_fee = total_fee.add_exact(&lvl_fee);
            }

            total_shares = total_shares.add_exact(&filled);
            total_notional = total_notional.add_exact(&cost);
            rem_usdc = rem_usdc.sub_exact(&cost);
            if rem_usdc <= dust {
                rem_usdc = ExactDecimal::zero();
                break;
            }
        }

        Ok((
            total_shares
                .quantize(6, DecimalRounding::Down)
                .to_decimal()?,
            total_notional
                .quantize(6, DecimalRounding::Down)
                .to_decimal()?,
            rem_usdc.quantize(6, DecimalRounding::Down).to_decimal()?,
            total_fee
                .quantize(6, DecimalRounding::HalfUp)
                .to_decimal()?,
        ))
    }

    fn simulate_sell_share_walk(
        target_shares: Decimal,
        price_limit: Decimal,
        side: OrderSide,
        levels: &[BookLevel],
        fee_rate: Decimal,
    ) -> Result<(Decimal, Decimal, Decimal, Decimal), BotError> {
        let mut sorted = levels.to_vec();
        match side {
            OrderSide::Buy => sorted.sort_by_key(|a| a.price),
            OrderSide::Sell => sorted.sort_by_key(|a| std::cmp::Reverse(a.price)),
        }
        let dust = ExactDecimal::from_decimal(Decimal::new(1, 6));
        let rate_ex = ExactDecimal::from_decimal(fee_rate);
        let mut rem_shares = ExactDecimal::from_decimal(target_shares);
        let mut total_shares = ExactDecimal::zero();
        let mut total_notional = ExactDecimal::zero();
        let mut total_fee = ExactDecimal::zero();

        for lvl in &sorted {
            let crosses = match side {
                OrderSide::Buy => lvl.price <= price_limit,
                OrderSide::Sell => lvl.price >= price_limit,
            };
            if !crosses || rem_shares <= dust {
                if rem_shares <= dust {
                    rem_shares = ExactDecimal::zero();
                }
                break;
            }
            if lvl.size <= Decimal::ZERO || lvl.price <= Decimal::ZERO || lvl.price >= Decimal::ONE
            {
                continue;
            }
            let avail = ExactDecimal::from_decimal(lvl.size);
            let raw_take = if avail < rem_shares {
                avail
            } else {
                rem_shares.clone()
            };
            let take = raw_take.quantize(6, DecimalRounding::Down);
            if !take.is_positive() {
                continue;
            }
            let px = ExactDecimal::from_decimal(lvl.price);
            if rate_ex.is_positive() {
                let one_minus_p = ExactDecimal::from_decimal(Decimal::ONE - lvl.price);
                let lvl_fee = take
                    .mul_exact(&rate_ex)
                    .mul_exact(&px)
                    .mul_exact(&one_minus_p);
                total_fee = total_fee.add_exact(&lvl_fee);
            }
            total_notional = total_notional.add_exact(&take.mul_exact(&px));
            total_shares = total_shares.add_exact(&take);
            rem_shares = rem_shares.sub_exact(&take);
            if rem_shares <= dust {
                rem_shares = ExactDecimal::zero();
                break;
            }
        }
        Ok((
            total_shares
                .quantize(6, DecimalRounding::Down)
                .to_decimal()?,
            total_notional
                .quantize(6, DecimalRounding::Down)
                .to_decimal()?,
            rem_shares.quantize(6, DecimalRounding::Down).to_decimal()?,
            total_fee
                .quantize(6, DecimalRounding::HalfUp)
                .to_decimal()?,
        ))
    }
}

impl ClobGateway for PaperExecutionGateway {
    fn get_orderbook<'a>(
        &'a self,
        token_id: &'a str,
    ) -> BoxFuture<'a, Result<ClobOrderBook, BotError>> {
        Box::pin(self.current_book(token_id))
    }

    fn get_execution_metadata<'a>(
        &'a self,
        token_id: &'a str,
        condition_id: &'a str,
    ) -> BoxFuture<'a, Result<ExecutionMetadata, BotError>> {
        Box::pin(async move {
            if let (None, Some(venue)) = (self.injected_book(token_id), &self.venue) {
                return venue.get_execution_metadata(token_id, condition_id).await;
            }
            let book = self.current_book(token_id).await?;
            let fee_rate_bps = (self.fee_rate() * Decimal::from(10_000u32))
                .trunc()
                .to_string()
                .parse::<u32>()
                .unwrap_or(0);
            Ok(ExecutionMetadata {
                token_id: book.token_id,
                condition_id: if condition_id.is_empty() {
                    book.condition_id
                } else {
                    condition_id.to_owned()
                },
                tick_size: book.tick_size,
                min_order_size: book.minimum_order_size,
                neg_risk: book.negative_risk,
                fee_rate_bps: Some(fee_rate_bps),
            })
        })
    }

    fn submit_signed_order<'a>(
        &'a self,
        payload: &'a CanonicalOrderPayload,
        _erc7739_signature: &'a str,
        now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<ClobSubmitResult, BotError>> {
        Box::pin(async move {
            payload.validate()?;
            // Nothing was sent anywhere, so a book that cannot be read is a definite refusal.
            let no_book = |_| BotError::PolymarketApi {
                code: "no_orderbook".to_owned(),
                status: Some(404),
                ambiguous: false,
            };
            let token_id = payload.token_id.as_str();
            let book = self.current_book(token_id).await.map_err(no_book)?;
            let configured_fee_rate = self
                .get_taker_fee_rate(token_id, &book.condition_id)
                .await
                .map_err(no_book)?
                .unwrap_or_else(|| self.fee_rate());

            let opp_levels = match payload.side {
                OrderSide::Buy => &book.asks,
                OrderSide::Sell => &book.bids,
            };

            // Reject crossing `post_only == true` limit orders before mutating state!
            if payload.post_only {
                let crosses = opp_levels.iter().any(|lvl| {
                    lvl.size > Decimal::ZERO
                        && match payload.side {
                            OrderSide::Buy => lvl.price <= payload.price_limit,
                            OrderSide::Sell => lvl.price >= payload.price_limit,
                        }
                });
                if crosses {
                    return Err(BotError::PolymarketApi {
                        code: "paper_post_only_would_cross".to_owned(),
                        status: Some(400),
                        ambiguous: false,
                    });
                }
            }

            let requested_shares = match payload.side {
                OrderSide::Buy => {
                    Decimal::from(payload.taker_amount_micro) / Decimal::from(MICRO_SCALE)
                }
                OrderSide::Sell => {
                    Decimal::from(payload.maker_amount_micro) / Decimal::from(MICRO_SCALE)
                }
            };

            let (filled_shares, filled_notional, remaining_budget, realized_fee) =
                if payload.post_only {
                    (
                        Decimal::ZERO,
                        Decimal::ZERO,
                        requested_shares,
                        Decimal::ZERO,
                    )
                } else {
                    match payload.side {
                        OrderSide::Buy => {
                            let usdc_budget = Decimal::from(payload.maker_amount_micro)
                                / Decimal::from(MICRO_SCALE);
                            Self::simulate_buy_budget_walk(
                                usdc_budget,
                                payload.price_limit,
                                opp_levels,
                                configured_fee_rate,
                            )?
                        }
                        OrderSide::Sell => Self::simulate_sell_share_walk(
                            requested_shares,
                            payload.price_limit,
                            OrderSide::Sell,
                            opp_levels,
                            configured_fee_rate,
                        )?,
                    }
                };

            let n = self.seq.fetch_add(1, Ordering::Relaxed);
            let oid = format!(
                "0x{}",
                hex::encode(Sha256::digest(
                    format!("paper:{n}:{}", payload.salt).as_bytes()
                ))
            );

            if payload.order_type == VenueOrderType::FOK
                && (filled_shares == Decimal::ZERO || remaining_budget > Decimal::ZERO)
            {
                return Ok(ClobSubmitResult {
                    accepted: false,
                    order_id: Some(oid),
                    status: "cancelled".to_owned(),
                    error_msg: "paper_fok_unfilled".to_owned(),
                    transaction_hashes: Vec::new(),
                    taking_amount: Some(Decimal::ZERO),
                    making_amount: Some(Decimal::ZERO),
                });
            }

            let status = if filled_shares == Decimal::ZERO {
                if payload.order_type == VenueOrderType::FAK {
                    "cancelled"
                } else {
                    "live"
                }
            } else if remaining_budget > Decimal::ZERO && payload.order_type == VenueOrderType::GTC
            {
                "live"
            } else {
                "confirmed"
            };

            let rec = ClobOrderRecord {
                order_id: oid.clone(),
                status: status.to_owned(),
                market: book.condition_id.clone(),
                asset_id: book.token_id.clone(),
                side: payload.side,
                original_size: requested_shares.max(filled_shares),
                size_matched: filled_shares,
                price: payload.price_limit,
                associate_trades: Vec::new(),
            };
            self.orders.lock().insert(oid.clone(), rec);

            if filled_shares > Decimal::ZERO {
                let avg_px = (filled_notional / filled_shares).round_dp(6);
                let fee_bps = (configured_fee_rate * Decimal::from(10_000u32)).normalize();
                self.fills.lock().push(ClobTradeFill {
                    // The counter starts again with the process, the order id does not repeat.
                    trade_id: format!("paper-trade-{oid}"),
                    order_id: Some(oid.clone()),
                    taker_order_id: Some(oid.clone()),
                    market: book.condition_id,
                    asset_id: book.token_id,
                    side: payload.side,
                    trader_side: Some("TAKER".to_owned()),
                    maker_address: Some(payload.maker.to_lower_hex()),
                    owner: None,
                    size: filled_shares,
                    price: avg_px,
                    fee_rate_bps: Some(fee_bps),
                    fee: Some(realized_fee),
                    fee_currency: Some("USDC".to_owned()),
                    bucket_index: Some(0),
                    status: "CONFIRMED".to_owned(),
                    match_time: Some(now_unix_secs.max(0) as u64),
                    transaction_hash: None,
                    maker_orders: Vec::new(),
                });
            }

            // Polymarket maker/taker leg semantics:
            // - BUY: maker gives USDC (`making_amount`), takes shares (`taking_amount`)
            // - SELL: maker gives shares (`making_amount`), takes USDC (`taking_amount`)
            let (making_amount, taking_amount) = match payload.side {
                OrderSide::Buy => (filled_notional, filled_shares),
                OrderSide::Sell => (filled_shares, filled_notional),
            };

            Ok(ClobSubmitResult {
                accepted: status != "cancelled" || filled_shares > Decimal::ZERO,
                order_id: Some(oid),
                status: status.to_owned(),
                error_msg: String::new(),
                transaction_hashes: Vec::new(),
                taking_amount: Some(taking_amount),
                making_amount: Some(making_amount),
            })
        })
    }

    fn cancel_order<'a>(
        &'a self,
        order_id: &'a str,
        _now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<CancellationResult, BotError>> {
        let mut orders = self.orders.lock();
        let canceled = if let Some(ord) = orders.get_mut(order_id) {
            if ord.status == "live" {
                ord.status = "cancelled".to_owned();
                true
            } else {
                false
            }
        } else {
            false
        };
        let oid = order_id.to_owned();
        Box::pin(async move {
            Ok(CancellationResult {
                order_id: oid,
                canceled,
            })
        })
    }

    fn get_order<'a>(
        &'a self,
        order_id: &'a str,
        _now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<Option<ClobOrderRecord>, BotError>> {
        let ord = self.orders.lock().get(order_id).cloned();
        Box::pin(async move { Ok(ord) })
    }

    fn simulated_execution(&self, order_id: &str) -> Option<SimulatedExecution> {
        let order = self.orders.lock().get(order_id).cloned()?;
        let fills = self.fills.lock();
        let fill = fills
            .iter()
            .find(|fill| fill.order_id.as_deref() == Some(order_id));
        Some(SimulatedExecution {
            order,
            fill: fill.cloned(),
        })
    }

    fn restore_simulated(&self, execution: SimulatedExecution) {
        let mut orders = self.orders.lock();
        if orders.contains_key(&execution.order.order_id) {
            return;
        }
        orders.insert(execution.order.order_id.clone(), execution.order);
        self.fills.lock().extend(execution.fill);
    }

    fn list_open_orders<'a>(
        &'a self,
        market: Option<&'a str>,
        asset_id: Option<&'a str>,
        order_id: Option<&'a str>,
        _now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<Vec<ClobOrderRecord>, BotError>> {
        if asset_id.is_some() && market.is_none() {
            return Box::pin(async {
                Err(BotError::PolymarketApi {
                    code: "input".to_owned(),
                    status: None,
                    ambiguous: false,
                })
            });
        }
        let out: Vec<ClobOrderRecord> = self
            .orders
            .lock()
            .values()
            .filter(|o| o.status == "live")
            .filter(|o| market.is_none_or(|m| o.market == m))
            .filter(|o| asset_id.is_none_or(|a| o.asset_id == a))
            .filter(|o| order_id.is_none_or(|id| o.order_id == id))
            .cloned()
            .collect();
        Box::pin(async move { Ok(out) })
    }

    fn get_fills<'a>(
        &'a self,
        market: Option<&'a str>,
        maker_address: Option<&'a str>,
        trade_id: Option<&'a str>,
        _now_unix_secs: i64,
    ) -> BoxFuture<'a, Result<Vec<ClobTradeFill>, BotError>> {
        let out: Vec<ClobTradeFill> = self
            .fills
            .lock()
            .iter()
            .filter(|f| market.is_none_or(|m| f.market == m))
            .filter(|f| {
                maker_address.is_none_or(|ma| {
                    f.maker_address
                        .as_deref()
                        .is_none_or(|fa| fa.eq_ignore_ascii_case(ma))
                })
            })
            .filter(|f| trade_id.is_none_or(|id| f.trade_id == id))
            .cloned()
            .collect();
        Box::pin(async move { Ok(out) })
    }

    fn get_taker_fee_rate<'a>(
        &'a self,
        token_id: &'a str,
        condition_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<Decimal>, BotError>> {
        Box::pin(async move {
            match (self.injected_book(token_id), &self.venue) {
                (None, Some(venue)) => venue.get_taker_fee_rate(token_id, condition_id).await,
                _ => Ok(Some(self.fee_rate())),
            }
        })
    }

    fn get_last_trade_price<'a>(
        &'a self,
        token_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<Decimal>, BotError>> {
        match &self.venue {
            Some(venue) => venue.get_last_trade_price(token_id),
            None => Box::pin(async { Ok(None) }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Duration as ChronoDuration, Utc};
    use std::collections::BTreeMap;
    use std::str::FromStr;
    use std::time::Instant;

    use crate::domain::contracts::CTF_EXCHANGE_V2_ADDRESS;
    use crate::domain::orders::VenueOrderType;
    use crate::market_data::store::{MarketDataSource, MarketStateStore};
    use crate::math::units::{Bytes32, EvmAddress, TokenId};

    fn sample_payload(
        token_id: &str,
        side: OrderSide,
        maker_micro: u64,
        taker_micro: u64,
        price_limit: Decimal,
        order_type: VenueOrderType,
        post_only: bool,
    ) -> CanonicalOrderPayload {
        let addr =
            EvmAddress::from_str("0x2222222222222222222222222222222222222222").expect("addr");
        CanonicalOrderPayload {
            venue_id: "polymarket".to_owned(),
            chain_id: 137,
            exchange_address: EvmAddress::from_str(CTF_EXCHANGE_V2_ADDRESS).expect("ex"),
            domain_version: "2".to_owned(),
            token_id: TokenId::parse(token_id).expect("tok"),
            side,
            maker: addr,
            signer: addr,
            maker_amount_micro: maker_micro,
            taker_amount_micro: taker_micro,
            signature_type: 3,
            salt: 7,
            timestamp_ms: 1_765_000_000_000,
            expiration_unix: 0,
            order_type,
            post_only,
            metadata_bytes32: Bytes32::ZERO,
            builder_bytes32: Bytes32::ZERO,
            price_limit,
            order_expires_at: Utc::now() + ChronoDuration::seconds(60),
        }
    }

    #[tokio::test]
    async fn paper_gateway_enforces_post_only_sell_making_taking_buy_budget_walk_and_store_fallback()
     {
        let store = Arc::new(MarketStateStore::new(64, None));
        let mut bids = BTreeMap::new();
        bids.insert(Decimal::new(60, 2), Decimal::from(10));
        let mut asks = BTreeMap::new();
        asks.insert(Decimal::new(50, 2), Decimal::from(4)); // $2.00 notional at $0.50
        asks.insert(Decimal::new(60, 2), Decimal::from(10)); // $6.00 notional at $0.60
        store.replace_book_snapshot(
            "555",
            Some("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            bids,
            asks,
            Some(Decimal::new(60, 2)),
            Some(Decimal::new(50, 2)),
            Some(Decimal::new(1, 2)),
            None,
            MarketDataSource::Wss,
            Instant::now(),
        );

        let gw = PaperExecutionGateway::with_config(Some(store), Decimal::new(2, 2))
            .expect("paper gateway config"); // 2% fee_rate

        // 1. Crossing post_only GTC BUY at 0.50 (best_ask = 0.50) MUST reject with paper_post_only_would_cross
        let post_only_buy = sample_payload(
            "555",
            OrderSide::Buy,
            2_000_000,
            4_000_000,
            Decimal::new(50, 2),
            VenueOrderType::GTC,
            true,
        );
        let err = gw
            .submit_signed_order(&post_only_buy, "0xsig", 1_765_000_000)
            .await
            .expect_err("crossing post_only must fail");
        match err {
            BotError::PolymarketApi {
                code,
                status,
                ambiguous,
            } => {
                assert_eq!(code, "paper_post_only_would_cross");
                assert_eq!(status, Some(400));
                assert!(!ambiguous);
            }
            other => panic!("unexpected error: {other:?}"),
        }

        // 2. SELL FAK of 5 shares at limit 0.55 against best_bid 0.60:
        // making_amount = filled shares (5), taking_amount = filled USDC notional (3.00)
        let sell_order = sample_payload(
            "555",
            OrderSide::Sell,
            5_000_000,
            2_750_000,
            Decimal::new(55, 2),
            VenueOrderType::FAK,
            false,
        );
        let sell_ack = gw
            .submit_signed_order(&sell_order, "0xsig", 1_765_000_000)
            .await
            .expect("sell ok");
        assert_eq!(sell_ack.making_amount, Some(Decimal::from(5)));
        assert_eq!(sell_ack.taking_amount, Some(Decimal::from(3)));

        // 3. BUY FAK spending $5.00 USDC budget across ask levels 0.50 (4 shares = $2.00) + 0.60 (5 shares = $3.00) -> 9 shares total!
        let buy_order = sample_payload(
            "555",
            OrderSide::Buy,
            5_000_000,
            8_333_333,
            Decimal::new(60, 2),
            VenueOrderType::FAK,
            false,
        );
        let buy_ack = gw
            .submit_signed_order(&buy_order, "0xsig", 1_765_000_000)
            .await
            .expect("buy walk ok");
        assert_eq!(buy_ack.making_amount, Some(Decimal::from(5)));
        assert_eq!(buy_ack.taking_amount, Some(Decimal::from(9)));
        let fills = gw
            .get_fills(None, None, None, 1_765_000_000)
            .await
            .expect("fills");
        let last_fill = fills.last().expect("buy fill");
        // Fee = 4 * 0.02 * 0.5 * 0.5 + 5 * 0.02 * 0.6 * 0.4 = 0.02 + 0.024 = 0.044
        assert_eq!(last_fill.fee, Some(Decimal::new(44, 3)));
    }
}
