//! Project-owned direct Polymarket CLOB REST client (`https://clob.polymarket.com`).
//!
//! Implements every public, L1 credential-derivation, and L2 trading/reconciliation endpoint
//! without CCXT or Polymarket SDKs, including:
//! - Dec 14, 2026 `GET /data/orders` rule (`asset_id` filter MUST also supply `market = <condition_id>`)
//! - `1,000`-page cursor cycle-protected private history pagination (`"" | "LTE=" | "END"` terminals)
//! - `MAKER` vs `TAKER` fill leg attribution (`maker_orders[]`, `fee`, `fee_rate_bps`, `bucket_index`)
//! - V2 `/clob-markets/{condition_id}` `"fd": {"to", "e", "r"}` fee-curve & binary outcome discovery
//! - `POST /v1/heartbeats` HTTP `400` rotated `heartbeat_id` recovery and `run_clob_heartbeat_loop`

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use reqwest::Method;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::adapters::polymarket::transport::{
    PolymarketHttpTransport, PolymarketService, RequestAuth,
};
use crate::adapters::polymarket::wire::{Page, Wire, api_err};
use crate::domain::orders::CanonicalOrderPayload;
use crate::domain::secrets::ClobOwnerCredentials;
use crate::error::BotError;
use crate::math::units::{EvmAddress, OrderSide};
use crate::signing::eip712::{LocalEoaSigner, clob_auth_digest};
use crate::signing::hmac::build_clob_l2_headers;

/// Terminal cursor sentinel returned by Polymarket CLOB paginated endpoints (`GET /data/trades`, `GET /data/orders`).
pub const CLOB_TERMINAL_CURSOR: &str = "LTE=";

/// Maximum pages scanned across private CLOB cursor endpoints (`_MAX_PRIVATE_HISTORY_PAGES = 1000`).
pub const CLOB_PRIVATE_MAX_PAGES: usize = 1_000;

/// Returns `true` when `cursor` is one of Polymarket CLOB's documented terminal cursor sentinels.
#[inline]
pub fn is_terminal_clob_cursor(cursor: &str) -> bool {
    matches!(cursor.trim(), "" | "LTE=" | "END")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: Decimal,
    pub size: Decimal,
}

impl BookLevel {
    pub fn parse_levels(val: Option<&Value>) -> Result<Vec<Self>, BotError> {
        let items = Wire::array(val, 1000)?;
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let row = Wire::mapping(Some(item))?;
            out.push(Self {
                price: Wire::price(row.get("price"))?,
                size: Wire::decimal(row.get("size"), false)?,
            });
        }
        Ok(out)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClobOrderBook {
    pub token_id: String,
    pub condition_id: String,
    pub timestamp: String,
    pub hash: String,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub minimum_order_size: Decimal,
    pub tick_size: Decimal,
    pub negative_risk: bool,
}

impl ClobOrderBook {
    pub fn from_wire(val: &Value) -> Result<Self, BotError> {
        let row = Wire::mapping(Some(val))?;
        let minimum = Wire::decimal(row.get("min_order_size"), false)?;
        let tick = Wire::price(row.get("tick_size"))?;
        if minimum <= Decimal::ZERO || tick <= Decimal::ZERO {
            return Err(api_err("schema"));
        }
        Ok(Self {
            token_id: Wire::uint_str(row.get("asset_id"))?,
            condition_id: Wire::hex_sized(row.get("market"), 32)?,
            timestamp: Wire::uint_str(row.get("timestamp"))?,
            hash: Wire::text(row.get("hash"), 256, false)?,
            bids: BookLevel::parse_levels(row.get("bids"))?,
            asks: BookLevel::parse_levels(row.get("asks"))?,
            minimum_order_size: minimum,
            tick_size: tick,
            negative_risk: Wire::boolean(row.get("neg_risk"))?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionMetadata {
    pub token_id: String,
    pub condition_id: String,
    pub tick_size: Decimal,
    pub min_order_size: Decimal,
    pub neg_risk: bool,
    pub fee_rate_bps: Option<u32>,
}

/// Token descriptor inside `GET /clob-markets/{condition_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClobMarketV2Token {
    pub token_id: String,
    pub outcome: Option<String>,
}

/// Forward venue fee-curve metadata (`"fd": {"to", "e", "r"}`) from `GET /clob-markets/{condition_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClobMarketV2FeeCurve {
    pub taker_only: bool,
    pub exponent: u32,
    pub rate: Decimal,
}

/// Parsed `GET /clob-markets/{condition_id}` metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClobMarketV2Metadata {
    pub condition_id: String,
    pub tokens: Vec<ClobMarketV2Token>,
    pub tick_size: Option<Decimal>,
    pub min_order_size: Option<Decimal>,
    pub neg_risk: Option<bool>,
    pub fee_curve: Option<ClobMarketV2FeeCurve>,
    /// Legacy flag (`tbf`) that tells only whether the market charges fees. The venue leaves it
    /// out together with the schedule when a market is free of fees.
    pub charges_fees: bool,
}

impl ClobMarketV2Metadata {
    /// Enforce the invariants of a fee rate:
    /// exact 1-token membership, `fd.to == true`, `fd.e == 1`, and `0 <= fd.r <= 1`.
    pub fn taker_fee_rate_for_token(&self, token_id: &str) -> Result<Decimal, BotError> {
        let matches = self
            .tokens
            .iter()
            .filter(|t| t.token_id == token_id)
            .count();
        if matches != 1 {
            return Err(BotError::VenueFeeCurve(
                "venue_fee_token_mismatch".to_owned(),
            ));
        }
        let Some(ref fc) = self.fee_curve else {
            // A fee-free market has no schedule; one that charges must state it.
            if !self.charges_fees {
                return Ok(Decimal::ZERO);
            }
            return Err(BotError::VenueFeeCurve(
                "venue_fee_curve_unavailable".to_owned(),
            ));
        };
        if !fc.taker_only {
            return Err(BotError::VenueFeeCurve(
                "venue_fee_curve_unavailable".to_owned(),
            ));
        }
        if fc.exponent != 1 {
            return Err(BotError::VenueFeeCurve(
                "venue_fee_curve_unsupported".to_owned(),
            ));
        }
        if fc.rate < Decimal::ZERO || fc.rate > Decimal::ONE {
            return Err(BotError::VenueFeeCurve("venue_fee_rate_invalid".to_owned()));
        }
        Ok(fc.rate)
    }
}

/// Exact labelled YES/NO token mapping for counter-trade routing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BinaryMarketOutcomes {
    pub condition_id: String,
    pub yes_token: String,
    pub no_token: String,
}

impl BinaryMarketOutcomes {
    pub fn new(
        condition_id: impl Into<String>,
        yes_token: impl Into<String>,
        no_token: impl Into<String>,
    ) -> Result<Self, BotError> {
        let cid = Wire::hex_sized(Some(&Value::String(condition_id.into())), 32)?;
        let yes = Wire::uint_str(Some(&Value::String(yes_token.into())))?;
        let no = Wire::uint_str(Some(&Value::String(no_token.into())))?;
        if yes == "0" || no == "0" || yes == no {
            return Err(api_err("schema"));
        }
        Ok(Self {
            condition_id: cid,
            yes_token: yes,
            no_token: no,
        })
    }

    /// Resolve opposite outcome strictly by exact `(token_id, outcome_label)` pair, never array order.
    pub fn opposite(&self, token_id: &str, outcome_label: &str) -> Result<&str, BotError> {
        if outcome_label.eq_ignore_ascii_case("YES") && token_id == self.yes_token {
            Ok(&self.no_token)
        } else if outcome_label.eq_ignore_ascii_case("NO") && token_id == self.no_token {
            Ok(&self.yes_token)
        } else {
            Err(BotError::Validation(
                "source outcome does not match binary market".to_owned(),
            ))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClobSubmitResult {
    pub accepted: bool,
    pub order_id: Option<String>,
    pub status: String,
    pub error_msg: String,
    pub transaction_hashes: Vec<String>,
    pub taking_amount: Option<Decimal>,
    pub making_amount: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancellationResult {
    pub order_id: String,
    pub canceled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchCancellationResult {
    pub canceled: Vec<String>,
    pub not_canceled: HashMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BalanceAssetType {
    Collateral,
    /// Position of a CTF market.
    Conditional {
        token_id: String,
    },
    /// Position of a Protocol V2 market.
    ConditionalV2 {
        token_id: String,
    },
}

impl BalanceAssetType {
    /// Wire name and, for a position, its validated id.
    fn wire(&self) -> Result<(&'static str, Option<String>), BotError> {
        let (name, token_id) = match self {
            Self::Collateral => return Ok(("COLLATERAL", None)),
            Self::Conditional { token_id } => ("CONDITIONAL", token_id),
            Self::ConditionalV2 { token_id } => ("CONDITIONAL-V2", token_id),
        };
        Wire::uint_str(Some(&Value::String(token_id.clone()))).map(|id| (name, Some(id)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BalanceAllowanceSnapshot {
    pub balance: String,
    pub allowance: Option<String>,
    pub allowances: HashMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClobOrderRecord {
    pub order_id: String,
    pub status: String,
    pub market: String,
    pub asset_id: String,
    pub side: OrderSide,
    pub original_size: Decimal,
    pub size_matched: Decimal,
    pub price: Decimal,
    pub associate_trades: Vec<String>,
}

/// Maker resting-order leg inside a CLOB `/data/trades` row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClobMakerOrderLeg {
    pub order_id: String,
    pub asset_id: Option<String>,
    pub maker_address: Option<String>,
    pub owner: Option<String>,
    pub side: Option<OrderSide>,
    pub price: Decimal,
    pub matched_amount: Decimal,
    pub fee_rate_bps: Option<Decimal>,
    pub fee: Option<Decimal>,
    pub fee_currency: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClobTradeFill {
    pub trade_id: String,
    pub order_id: Option<String>,
    pub taker_order_id: Option<String>,
    pub market: String,
    pub asset_id: String,
    pub side: OrderSide,
    pub trader_side: Option<String>,
    pub maker_address: Option<String>,
    pub owner: Option<String>,
    pub size: Decimal,
    pub price: Decimal,
    pub fee_rate_bps: Option<Decimal>,
    pub fee: Option<Decimal>,
    pub fee_currency: Option<String>,
    pub bucket_index: Option<u64>,
    pub status: String,
    pub match_time: Option<u64>,
    pub transaction_hash: Option<String>,
    pub maker_orders: Vec<ClobMakerOrderLeg>,
}

impl ClobTradeFill {
    /// Expand a raw CLOB trade into maker or taker leg fills matching
    /// `CcxtPredictionGateway._trade_legs`.
    pub fn expand_legs(
        &self,
        filter_maker_address: Option<&str>,
        filter_order_id: Option<&str>,
        filter_owner_api_key: Option<&str>,
    ) -> Vec<Self> {
        let role = self
            .trader_side
            .as_deref()
            .unwrap_or("TAKER")
            .to_ascii_uppercase();

        if role == "MAKER" && !self.maker_orders.is_empty() {
            let single_maker = self.maker_orders.len() == 1;
            let any_owner_matches = filter_owner_api_key.is_some_and(|ok| {
                self.maker_orders
                    .iter()
                    .any(|m| m.owner.as_deref() == Some(ok))
            });

            let mut out = Vec::with_capacity(self.maker_orders.len());
            for leg in &self.maker_orders {
                if let Some(oid_filter) = filter_order_id
                    && !leg.order_id.eq_ignore_ascii_case(oid_filter)
                {
                    continue;
                }
                if let Some(addr_filter) = filter_maker_address
                    && let Some(ref leg_addr) = leg.maker_address
                    && !leg_addr.eq_ignore_ascii_case(addr_filter)
                {
                    continue;
                }
                if any_owner_matches
                    && let Some(owner_key) = filter_owner_api_key
                    && leg.owner.as_deref() != Some(owner_key)
                {
                    continue;
                }

                let (leg_fee, leg_currency) = if leg.fee.is_some() {
                    (leg.fee, leg.fee_currency.clone())
                } else if single_maker {
                    (self.fee, self.fee_currency.clone())
                } else {
                    (None, None)
                };

                out.push(Self {
                    trade_id: self.trade_id.clone(),
                    order_id: Some(leg.order_id.clone()),
                    taker_order_id: self.taker_order_id.clone(),
                    market: self.market.clone(),
                    asset_id: leg
                        .asset_id
                        .clone()
                        .unwrap_or_else(|| self.asset_id.clone()),
                    side: leg.side.unwrap_or(self.side),
                    trader_side: Some("MAKER".to_owned()),
                    maker_address: leg
                        .maker_address
                        .clone()
                        .or_else(|| self.maker_address.clone()),
                    owner: leg.owner.clone().or_else(|| self.owner.clone()),
                    size: leg.matched_amount,
                    price: leg.price,
                    fee_rate_bps: leg.fee_rate_bps.or(self.fee_rate_bps),
                    fee: leg_fee,
                    fee_currency: leg_currency,
                    bucket_index: self.bucket_index,
                    status: self.status.clone(),
                    match_time: self.match_time,
                    transaction_hash: self.transaction_hash.clone(),
                    maker_orders: vec![leg.clone()],
                });
            }
            return out;
        }

        let resolved_oid = self
            .order_id
            .clone()
            .or_else(|| self.taker_order_id.clone());
        if let Some(oid_filter) = filter_order_id {
            match resolved_oid.as_deref() {
                Some(oid) if oid.eq_ignore_ascii_case(oid_filter) => {}
                _ => return Vec::new(),
            }
        }
        if let Some(addr_filter) = filter_maker_address
            && let Some(ref ma) = self.maker_address
            && !ma.eq_ignore_ascii_case(addr_filter)
        {
            return Vec::new();
        }
        let mut single = self.clone();
        single.order_id = resolved_oid;
        single.trader_side = Some(role);
        vec![single]
    }
}

#[derive(Clone)]
pub struct ClobL2Session {
    pub owner_address: EvmAddress,
    pub credentials: ClobOwnerCredentials,
}

#[derive(Clone)]
pub struct PolymarketClobClient {
    transport: PolymarketHttpTransport,
    l2: Option<ClobL2Session>,
}

impl PolymarketClobClient {
    pub fn new(transport: PolymarketHttpTransport, l2: Option<ClobL2Session>) -> Self {
        Self { transport, l2 }
    }

    #[inline]
    pub fn l2_session(&self) -> Option<&ClobL2Session> {
        self.l2.as_ref()
    }

    fn require_l2(&self) -> Result<&ClobL2Session, BotError> {
        self.l2.as_ref().ok_or_else(|| api_err("auth"))
    }

    pub async fn get_server_time(&self) -> Result<u64, BotError> {
        let val = self
            .transport
            .get_json(
                PolymarketService::Clob,
                "/time",
                &[],
                RequestAuth::None,
                false,
            )
            .await?;
        Wire::integer_u64(Some(&val), i64::MAX as u64)
    }

    /// Check `https://polymarket.com/api/geoblock` (`blocked == false` required for live BUY entries).
    pub async fn is_geoblocked(&self) -> Result<bool, BotError> {
        let val = self
            .transport
            .get_json(
                PolymarketService::Geoblock,
                "",
                &[],
                RequestAuth::None,
                false,
            )
            .await?;
        let row = Wire::mapping(Some(&val))?;
        Wire::boolean(row.get("blocked"))
    }

    pub async fn get_order_book(&self, token_id: &str) -> Result<ClobOrderBook, BotError> {
        let tid = Wire::uint_str(Some(&Value::String(token_id.to_owned())))?;
        let val = self
            .transport
            .get_json(
                PolymarketService::Clob,
                "/book",
                &[("token_id", &tid)],
                RequestAuth::None,
                false,
            )
            .await?;
        let book = ClobOrderBook::from_wire(&val)?;
        if book.token_id != tid {
            return Err(api_err("schema"));
        }
        Ok(book)
    }

    /// Batch-fetch public orderbooks (`POST /books`).
    pub async fn post_books(&self, token_ids: &[String]) -> Result<Vec<ClobOrderBook>, BotError> {
        if token_ids.is_empty() || token_ids.len() > 500 {
            return Err(api_err("input"));
        }
        let mut req_arr = Vec::with_capacity(token_ids.len());
        for raw_tid in token_ids {
            let tid = Wire::uint_str(Some(&Value::String(raw_tid.clone())))?;
            req_arr.push(serde_json::json!({ "token_id": tid }));
        }
        let body = serde_json::to_vec(&Value::Array(req_arr)).map_err(|_| api_err("input"))?;
        let val = self
            .transport
            .post_public_read_json(PolymarketService::Clob, "/books", body)
            .await?;
        let items = Wire::array(Some(&val), 500)?;
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.push(ClobOrderBook::from_wire(item)?);
        }
        Ok(out)
    }

    pub async fn get_midpoint(&self, token_id: &str) -> Result<Decimal, BotError> {
        let tid = Wire::uint_str(Some(&Value::String(token_id.to_owned())))?;
        let val = self
            .transport
            .get_json(
                PolymarketService::Clob,
                "/midpoint",
                &[("token_id", &tid)],
                RequestAuth::None,
                false,
            )
            .await?;
        let row = Wire::mapping(Some(&val))?;
        Wire::price(row.get("mid"))
    }

    pub async fn post_midpoints(
        &self,
        token_ids: &[String],
    ) -> Result<HashMap<String, Decimal>, BotError> {
        if token_ids.is_empty() || token_ids.len() > 500 {
            return Err(api_err("input"));
        }
        let mut req_arr = Vec::with_capacity(token_ids.len());
        for raw_tid in token_ids {
            let tid = Wire::uint_str(Some(&Value::String(raw_tid.clone())))?;
            req_arr.push(serde_json::json!({ "token_id": tid }));
        }
        let body = serde_json::to_vec(&Value::Array(req_arr)).map_err(|_| api_err("input"))?;
        let val = self
            .transport
            .post_public_read_json(PolymarketService::Clob, "/midpoints", body)
            .await?;
        let row = Wire::mapping(Some(&val))?;
        let mut out = HashMap::with_capacity(row.len());
        for (k, v) in row {
            let tid = Wire::uint_str(Some(&Value::String(k.clone())))?;
            let px = match v {
                Value::Object(m) => Wire::price(m.get("mid"))?,
                other => Wire::price(Some(other))?,
            };
            out.insert(tid, px);
        }
        Ok(out)
    }

    pub async fn get_spread(&self, token_id: &str) -> Result<Decimal, BotError> {
        let tid = Wire::uint_str(Some(&Value::String(token_id.to_owned())))?;
        let val = self
            .transport
            .get_json(
                PolymarketService::Clob,
                "/spread",
                &[("token_id", &tid)],
                RequestAuth::None,
                false,
            )
            .await?;
        let row = Wire::mapping(Some(&val))?;
        Wire::price(row.get("spread"))
    }

    pub async fn post_spreads(
        &self,
        token_ids: &[String],
    ) -> Result<HashMap<String, Decimal>, BotError> {
        if token_ids.is_empty() || token_ids.len() > 500 {
            return Err(api_err("input"));
        }
        let mut req_arr = Vec::with_capacity(token_ids.len());
        for raw_tid in token_ids {
            let tid = Wire::uint_str(Some(&Value::String(raw_tid.clone())))?;
            req_arr.push(serde_json::json!({ "token_id": tid }));
        }
        let body = serde_json::to_vec(&Value::Array(req_arr)).map_err(|_| api_err("input"))?;
        let val = self
            .transport
            .post_public_read_json(PolymarketService::Clob, "/spreads", body)
            .await?;
        let row = Wire::mapping(Some(&val))?;
        let mut out = HashMap::with_capacity(row.len());
        for (k, v) in row {
            let tid = Wire::uint_str(Some(&Value::String(k.clone())))?;
            let sp = match v {
                Value::Object(m) => Wire::price(m.get("spread"))?,
                other => Wire::price(Some(other))?,
            };
            out.insert(tid, sp);
        }
        Ok(out)
    }

    /// Fetch `GET /price?token_id=...&side=...`, returning `Ok(None)` sentinel on HTTP `404`
    /// when no orderbook exists for the requested token ID.
    pub async fn get_price(
        &self,
        token_id: &str,
        side: OrderSide,
    ) -> Result<Option<Decimal>, BotError> {
        let tid = Wire::uint_str(Some(&Value::String(token_id.to_owned())))?;
        let res = self
            .transport
            .get_json(
                PolymarketService::Clob,
                "/price",
                &[("token_id", &tid), ("side", side.as_wire_str())],
                RequestAuth::None,
                false,
            )
            .await;
        match res {
            Ok(val) => {
                let row = Wire::mapping(Some(&val))?;
                Ok(Some(Wire::price(row.get("price"))?))
            }
            Err(BotError::PolymarketApi {
                status: Some(404), ..
            }) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Batch-fetch `POST /prices` for `(token_id, side)` pairs.
    pub async fn post_prices(
        &self,
        requests: &[(String, OrderSide)],
    ) -> Result<HashMap<String, HashMap<OrderSide, Decimal>>, BotError> {
        if requests.is_empty() || requests.len() > 500 {
            return Err(api_err("input"));
        }
        let mut req_arr = Vec::with_capacity(requests.len());
        for (raw_tid, side) in requests {
            let tid = Wire::uint_str(Some(&Value::String(raw_tid.clone())))?;
            req_arr.push(serde_json::json!({
                "token_id": tid,
                "side": side.as_wire_str(),
            }));
        }
        let body = serde_json::to_vec(&Value::Array(req_arr)).map_err(|_| api_err("input"))?;
        let val = self
            .transport
            .post_public_read_json(PolymarketService::Clob, "/prices", body)
            .await?;
        let root = Wire::mapping(Some(&val))?;
        let mut out: HashMap<String, HashMap<OrderSide, Decimal>> =
            HashMap::with_capacity(root.len());
        for (k, v) in root {
            let tid = Wire::uint_str(Some(&Value::String(k.clone())))?;
            let side_map = Wire::mapping(Some(v))?;
            let mut parsed_sides = HashMap::with_capacity(side_map.len());
            for (sk, sv) in side_map {
                let s = if sk.eq_ignore_ascii_case("BUY") {
                    OrderSide::Buy
                } else if sk.eq_ignore_ascii_case("SELL") {
                    OrderSide::Sell
                } else {
                    return Err(api_err("schema"));
                };
                parsed_sides.insert(s, Wire::price(Some(sv))?);
            }
            out.insert(tid, parsed_sides);
        }
        Ok(out)
    }

    /// Fetch `GET /fee-rate?token_id=...` (`base_fee` in basis points `0..=10_000`).
    pub async fn get_fee_rate(&self, token_id: &str) -> Result<u32, BotError> {
        let tid = Wire::uint_str(Some(&Value::String(token_id.to_owned())))?;
        let val = self
            .transport
            .get_json(
                PolymarketService::Clob,
                "/fee-rate",
                &[("token_id", &tid)],
                RequestAuth::None,
                false,
            )
            .await?;
        let row = Wire::mapping(Some(&val))?;
        let fee_str = Wire::uint_str(row.get("base_fee"))?;
        let bps = fee_str.parse::<u32>().map_err(|_| api_err("schema"))?;
        if bps > 10_000 {
            return Err(api_err("schema"));
        }
        Ok(bps)
    }

    pub async fn get_tick_size(&self, token_id: &str) -> Result<Decimal, BotError> {
        let tid = Wire::uint_str(Some(&Value::String(token_id.to_owned())))?;
        let val = self
            .transport
            .get_json(
                PolymarketService::Clob,
                "/tick-size",
                &[("token_id", &tid)],
                RequestAuth::None,
                false,
            )
            .await?;
        let row = Wire::mapping(Some(&val))?;
        let tick = Wire::price(row.get("minimum_tick_size"))?;
        if tick <= Decimal::ZERO {
            return Err(api_err("schema"));
        }
        Ok(tick)
    }

    pub async fn get_neg_risk(&self, token_id: &str) -> Result<bool, BotError> {
        let tid = Wire::uint_str(Some(&Value::String(token_id.to_owned())))?;
        let val = self
            .transport
            .get_json(
                PolymarketService::Clob,
                "/neg-risk",
                &[("token_id", &tid)],
                RequestAuth::None,
                false,
            )
            .await?;
        let row = Wire::mapping(Some(&val))?;
        Wire::boolean(row.get("neg_risk"))
    }

    /// Fetch V2 condition metadata (`GET /clob-markets/{condition_id}`) including `"fd": {"to", "e", "r"}`
    /// fee-curve metadata.
    pub async fn get_clob_market_v2(
        &self,
        condition_id: &str,
    ) -> Result<ClobMarketV2Metadata, BotError> {
        let cid = Wire::hex_sized(Some(&Value::String(condition_id.to_owned())), 32)?;
        let path = format!("/clob-markets/{cid}");
        let val = self
            .transport
            .get_json(
                PolymarketService::Clob,
                &path,
                &[],
                RequestAuth::None,
                false,
            )
            .await?;
        parse_clob_market_v2(&cid, &val)
    }

    /// Read exact binary YES/NO outcome token mapping from `GET /clob-markets/{condition_id}`
    ///.
    pub async fn get_binary_outcomes(
        &self,
        condition_id: &str,
    ) -> Result<BinaryMarketOutcomes, BotError> {
        let meta = self.get_clob_market_v2(condition_id).await?;
        if meta.tokens.len() != 2 {
            return Err(api_err("schema"));
        }
        let mut yes_tok: Option<String> = None;
        let mut no_tok: Option<String> = None;
        for tok in &meta.tokens {
            let Some(ref label) = tok.outcome else {
                return Err(api_err("schema"));
            };
            if label.eq_ignore_ascii_case("YES") {
                if yes_tok.is_some() {
                    return Err(api_err("schema"));
                }
                yes_tok = Some(tok.token_id.clone());
            } else if label.eq_ignore_ascii_case("NO") {
                if no_tok.is_some() {
                    return Err(api_err("schema"));
                }
                no_tok = Some(tok.token_id.clone());
            } else {
                return Err(api_err("schema"));
            }
        }
        match (yes_tok, no_tok) {
            (Some(y), Some(n)) => BinaryMarketOutcomes::new(meta.condition_id, y, n),
            _ => Err(api_err("schema")),
        }
    }

    /// Fetch `GET /markets/{condition_id}` and `GET /neg-risk?token_id=...` concurrently without
    /// fetching `/book` (copy-trade fast metadata path).
    pub async fn get_execution_metadata(
        &self,
        token_id: &str,
        condition_id: &str,
    ) -> Result<ExecutionMetadata, BotError> {
        let tid = Wire::uint_str(Some(&Value::String(token_id.to_owned())))?;
        let cid = Wire::hex_sized(Some(&Value::String(condition_id.to_owned())), 32)?;
        let market_path = format!("/markets/{cid}");

        let (market_res, neg_res) = tokio::join!(
            self.transport.get_json(
                PolymarketService::Clob,
                &market_path,
                &[],
                RequestAuth::None,
                false,
            ),
            self.get_neg_risk(&tid),
        );
        let market_val = market_res?;
        let neg_risk = neg_res?;
        let row = Wire::mapping(Some(&market_val))?;
        let tick_size = Wire::price(row.get("minimum_tick_size"))?;
        let min_order_size = Wire::decimal(row.get("minimum_order_size"), false)?;
        if tick_size <= Decimal::ZERO || min_order_size <= Decimal::ZERO {
            return Err(api_err("schema"));
        }
        let tokens = Wire::array(row.get("tokens"), 16)?;
        let token_member = tokens.iter().any(|item| {
            item.as_object()
                .and_then(|m| m.get("token_id"))
                .and_then(Value::as_str)
                == Some(tid.as_str())
        });
        if !token_member {
            return Err(api_err("schema"));
        }
        let fee_rate_bps = row
            .get("maker_base_fee")
            .or_else(|| row.get("taker_base_fee"))
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok());

        Ok(ExecutionMetadata {
            token_id: tid,
            condition_id: cid,
            tick_size,
            min_order_size,
            neg_risk,
            fee_rate_bps,
        })
    }

    /// Derive (`create == false` -> `GET /auth/derive-api-key`) or create once (`create == true`
    /// -> `POST /auth/api-key`) L2 CLOB credentials using a local EOA signer.
    pub async fn obtain_l2_credentials_local(
        &self,
        signer: &LocalEoaSigner,
        chain_id: u64,
        now_unix_secs: i64,
        nonce: u64,
        create: bool,
    ) -> Result<ClobOwnerCredentials, BotError> {
        let ts_str = now_unix_secs.to_string();
        let digest = clob_auth_digest(signer.address(), &ts_str, nonce, chain_id);
        let sig_hex = signer.sign_digest_hex(&digest)?;
        let auth = RequestAuth::ClobL1 {
            address: signer.address().to_lower_hex(),
            signature: sig_hex,
            timestamp: ts_str,
            nonce: nonce.to_string(),
        };
        let val = if create {
            self.transport
                .mutate_json(
                    PolymarketService::Clob,
                    Method::POST,
                    "/auth/api-key",
                    Vec::new(),
                    auth,
                    Some(200),
                )
                .await?
        } else {
            self.transport
                .get_json(
                    PolymarketService::Clob,
                    "/auth/derive-api-key",
                    &[],
                    auth,
                    false,
                )
                .await?
        };
        let row = Wire::mapping(Some(&val))?;
        let api_key = Wire::text(row.get("apiKey"), 256, false)?;
        let secret = Wire::text(row.get("secret"), 512, false)?;
        let passphrase = Wire::text(row.get("passphrase"), 256, false)?;
        ClobOwnerCredentials::new(api_key, secret, passphrase)
    }

    /// List API key UUIDs associated with the authenticated account (`GET /auth/api-keys`).
    pub async fn list_api_keys(&self, now_unix_secs: i64) -> Result<Vec<String>, BotError> {
        let session = self.require_l2()?;
        let path = "/auth/api-keys";
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "GET",
            path,
            b"",
        )?;
        let val = self
            .transport
            .get_json(
                PolymarketService::Clob,
                path,
                &[],
                RequestAuth::ClobL2(headers),
                false,
            )
            .await?;
        let arr = match &val {
            Value::Array(items) => items,
            other => {
                let row = Wire::mapping(Some(other))?;
                Wire::array(row.get("apiKeys"), 256)?
            }
        };
        if arr.len() > 256 {
            return Err(api_err("schema"));
        }
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            out.push(Wire::text(Some(item), 256, false)?);
        }
        Ok(out)
    }

    /// Delete the currently authenticated L2 API key (`DELETE /auth/api-key`).
    pub async fn delete_api_key(&self, now_unix_secs: i64) -> Result<(), BotError> {
        let session = self.require_l2()?;
        let path = "/auth/api-key";
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "DELETE",
            path,
            b"",
        )?;
        let _ = self
            .transport
            .mutate_json_detailed(
                PolymarketService::Clob,
                Method::DELETE,
                path,
                None,
                RequestAuth::ClobL2(headers),
                true,
                true,
                Some(200),
            )
            .await
            .map_err(|f| f.error)?;
        Ok(())
    }

    /// Check account-level closed-only circuit breaker (`GET /auth/ban-status/closed-only`).
    pub async fn get_closed_only_ban_status(&self, now_unix_secs: i64) -> Result<bool, BotError> {
        let session = self.require_l2()?;
        let path = "/auth/ban-status/closed-only";
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "GET",
            path,
            b"",
        )?;
        let val = self
            .transport
            .get_json(
                PolymarketService::Clob,
                path,
                &[],
                RequestAuth::ClobL2(headers),
                false,
            )
            .await?;
        match &val {
            Value::Bool(b) => Ok(*b),
            other => {
                let row = Wire::mapping(Some(other))?;
                Wire::boolean(row.get("closed_only").or_else(|| row.get("closedOnly")))
            }
        }
    }

    /// Encode exact `POST /order` wire JSON bytes, sign L2 HMAC over those exact bytes, and
    /// dispatch a single non-retried HTTP `POST /order`.
    pub async fn post_order(
        &self,
        payload: &CanonicalOrderPayload,
        erc7739_signature: &str,
        now_unix_secs: i64,
    ) -> Result<ClobSubmitResult, BotError> {
        let session = self.require_l2()?;
        let root_val =
            build_wire_order_entry(payload, erc7739_signature, session.credentials.api_key())?;
        let body_bytes = serde_json::to_vec(&root_val).map_err(|_| api_err("input"))?;
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "POST",
            "/order",
            &body_bytes,
        )?;

        let resp_val = self
            .transport
            .mutate_json(
                PolymarketService::Clob,
                Method::POST,
                "/order",
                body_bytes,
                RequestAuth::ClobL2(headers),
                None,
            )
            .await?;

        parse_clob_submit_result(&resp_val)
    }

    /// Submit a batch of pre-signed orders in one non-retried HTTP `POST /orders` request.
    pub async fn post_orders(
        &self,
        orders: &[(&CanonicalOrderPayload, &str)],
        now_unix_secs: i64,
    ) -> Result<Vec<ClobSubmitResult>, BotError> {
        if orders.is_empty() || orders.len() > 15 {
            return Err(api_err("input"));
        }
        let session = self.require_l2()?;
        let mut entries = Vec::with_capacity(orders.len());
        for (payload, sig) in orders {
            entries.push(build_wire_order_entry(
                payload,
                sig,
                session.credentials.api_key(),
            )?);
        }
        let body_bytes =
            serde_json::to_vec(&Value::Array(entries)).map_err(|_| api_err("input"))?;
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "POST",
            "/orders",
            &body_bytes,
        )?;
        let resp_val = self
            .transport
            .mutate_json(
                PolymarketService::Clob,
                Method::POST,
                "/orders",
                body_bytes,
                RequestAuth::ClobL2(headers),
                None,
            )
            .await?;
        let arr = Wire::array(Some(&resp_val), 15).map_err(|_| api_err("ambiguous"))?;
        if arr.len() != orders.len() {
            return Err(api_err("ambiguous"));
        }
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            out.push(parse_clob_submit_result(item)?);
        }
        Ok(out)
    }

    pub async fn cancel_order(
        &self,
        order_id: &str,
        now_unix_secs: i64,
    ) -> Result<CancellationResult, BotError> {
        let session = self.require_l2()?;
        let oid = Wire::hex_sized(Some(&Value::String(order_id.to_owned())), 32)?;
        let body = serde_json::to_vec(&serde_json::json!({ "orderID": oid }))
            .map_err(|_| api_err("input"))?;
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "DELETE",
            "/order",
            &body,
        )?;
        let raw = self
            .transport
            .mutate_json(
                PolymarketService::Clob,
                Method::DELETE,
                "/order",
                body,
                RequestAuth::ClobL2(headers),
                None,
            )
            .await?;

        let parse = || -> Result<CancellationResult, BotError> {
            let row = Wire::mapping(Some(&raw))?;
            let canceled_arr = Wire::array(row.get("canceled"), 1)?;
            let not_canceled =
                Wire::mapping(row.get("not_canceled").or_else(|| row.get("notCanceled")))?;
            if canceled_arr.len() == 1 && not_canceled.is_empty() {
                let c0 = Wire::hex_sized(Some(&canceled_arr[0]), 32)?;
                if c0.eq_ignore_ascii_case(&oid) {
                    return Ok(CancellationResult {
                        order_id: oid,
                        canceled: true,
                    });
                }
            }
            if canceled_arr.is_empty() && not_canceled.len() == 1 {
                let matched_reason = not_canceled
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(&oid))
                    .map(|(_, v)| v);
                if let Some(reason_v) = matched_reason {
                    Wire::text(Some(reason_v), 4096, true)?;
                    return Ok(CancellationResult {
                        order_id: oid,
                        canceled: false,
                    });
                }
            }
            Err(api_err("schema"))
        };
        parse().map_err(|_| api_err("ambiguous"))
    }

    /// Batch-cancel `1..=3000` order IDs via `DELETE /orders`.
    pub async fn cancel_orders(
        &self,
        order_ids: &[String],
        now_unix_secs: i64,
    ) -> Result<BatchCancellationResult, BotError> {
        if order_ids.is_empty() || order_ids.len() > 3000 {
            return Err(api_err("input"));
        }
        let session = self.require_l2()?;
        let mut validated = Vec::with_capacity(order_ids.len());
        for raw_oid in order_ids {
            let oid = Wire::hex_sized(Some(&Value::String(raw_oid.clone())), 32)?;
            validated.push(Value::String(oid));
        }
        let body = serde_json::to_vec(&Value::Array(validated)).map_err(|_| api_err("input"))?;
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "DELETE",
            "/orders",
            &body,
        )?;
        let raw = self
            .transport
            .mutate_json(
                PolymarketService::Clob,
                Method::DELETE,
                "/orders",
                body,
                RequestAuth::ClobL2(headers),
                None,
            )
            .await?;
        parse_batch_cancellation(&raw).map_err(|_| api_err("ambiguous"))
    }

    /// Account-wide emergency cancellation (`DELETE /cancel-all`, empty body).
    pub async fn cancel_all(
        &self,
        now_unix_secs: i64,
    ) -> Result<BatchCancellationResult, BotError> {
        let session = self.require_l2()?;
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "DELETE",
            "/cancel-all",
            b"",
        )?;
        let raw = self
            .transport
            .mutate_json_detailed(
                PolymarketService::Clob,
                Method::DELETE,
                "/cancel-all",
                None,
                RequestAuth::ClobL2(headers),
                false,
                false,
                None,
            )
            .await
            .map_err(|f| f.error)?;
        parse_batch_cancellation(&raw).map_err(|_| api_err("ambiguous"))
    }

    /// Cancel open orders scoped to `market` (`condition_id`) and/or `asset_id` (`DELETE /cancel-market-orders`).
    pub async fn cancel_market_orders(
        &self,
        market: Option<&str>,
        asset_id: Option<&str>,
        now_unix_secs: i64,
    ) -> Result<BatchCancellationResult, BotError> {
        if market.is_none() && asset_id.is_none() {
            return Err(api_err("input"));
        }
        let session = self.require_l2()?;
        let mut payload_map = serde_json::Map::with_capacity(2);
        if let Some(m) = market {
            let cid = Wire::hex_sized(Some(&Value::String(m.to_owned())), 32)?;
            payload_map.insert("market".to_owned(), Value::String(cid));
        }
        if let Some(a) = asset_id {
            let tid = Wire::uint_str(Some(&Value::String(a.to_owned())))?;
            payload_map.insert("asset_id".to_owned(), Value::String(tid));
        }
        let body = serde_json::to_vec(&Value::Object(payload_map)).map_err(|_| api_err("input"))?;
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "DELETE",
            "/cancel-market-orders",
            &body,
        )?;
        let raw = self
            .transport
            .mutate_json(
                PolymarketService::Clob,
                Method::DELETE,
                "/cancel-market-orders",
                body,
                RequestAuth::ClobL2(headers),
                None,
            )
            .await?;
        parse_batch_cancellation(&raw).map_err(|_| api_err("ambiguous"))
    }

    /// Query `GET /data/order/{order_id}` (`None` on HTTP `404`).
    pub async fn get_order(
        &self,
        order_id: &str,
        now_unix_secs: i64,
    ) -> Result<Option<ClobOrderRecord>, BotError> {
        let session = self.require_l2()?;
        let oid = Wire::hex_sized(Some(&Value::String(order_id.to_owned())), 32)?;
        let path = format!("/data/order/{oid}");
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "GET",
            &path,
            b"",
        )?;
        let res = self
            .transport
            .get_json(
                PolymarketService::Clob,
                &path,
                &[],
                RequestAuth::ClobL2(headers),
                false,
            )
            .await;
        match res {
            Ok(Value::Null) => Ok(None),
            Ok(val) => Ok(Some(parse_clob_order(&val)?)),
            Err(BotError::PolymarketApi {
                status: Some(404), ..
            }) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Query one page of `GET /data/orders` enforcing the **Dec 14, 2026** Polymarket requirement:
    /// passing `asset_id` without `market` (`condition_id`) is rejected locally with `input`!
    pub async fn get_open_orders(
        &self,
        market: Option<&str>,
        asset_id: Option<&str>,
        order_id: Option<&str>,
        next_cursor: Option<&str>,
        now_unix_secs: i64,
    ) -> Result<Page<ClobOrderRecord>, BotError> {
        if asset_id.is_some() && market.is_none() {
            return Err(api_err("input"));
        }
        let session = self.require_l2()?;
        let path = "/data/orders";
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "GET",
            path,
            b"",
        )?;
        let mut q: Vec<(&str, &str)> = Vec::new();
        if let Some(m) = market {
            q.push(("market", m));
        }
        if let Some(a) = asset_id {
            q.push(("asset_id", a));
        }
        if let Some(id) = order_id {
            q.push(("id", id));
        }
        if let Some(cur) = next_cursor {
            q.push(("next_cursor", cur));
        }
        let val = self
            .transport
            .get_json(
                PolymarketService::Clob,
                path,
                &q,
                RequestAuth::ClobL2(headers),
                false,
            )
            .await?;
        if let Value::Array(arr) = &val {
            if arr.len() > 1000 {
                return Err(api_err("schema"));
            }
            let mut items = Vec::with_capacity(arr.len());
            for item in arr {
                items.push(parse_clob_order(item)?);
            }
            return Ok(Page {
                items,
                next_cursor: None,
            });
        }
        let row = Wire::mapping(Some(&val))?;
        let data = Wire::array(row.get("data").or_else(|| row.get("orders")), 1000)?;
        let mut items = Vec::with_capacity(data.len());
        for item in data {
            items.push(parse_clob_order(item)?);
        }
        let cur = Wire::cursor(row.get("next_cursor").or_else(|| row.get("nextCursor")))?
            .filter(|c| !is_terminal_clob_cursor(c));
        Ok(Page {
            items,
            next_cursor: cur,
        })
    }

    /// Walk up to `CLOB_PRIVATE_MAX_PAGES` (`1,000`) pages of `GET /data/orders` with `seen_cursors`
    /// cycle protection and `"" | "LTE=" | "END"` terminal cursor handling.
    pub async fn list_open_orders(
        &self,
        market: Option<&str>,
        asset_id: Option<&str>,
        order_id: Option<&str>,
        now_unix_secs: i64,
    ) -> Result<Vec<ClobOrderRecord>, BotError> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen_cursors: HashSet<String> = HashSet::new();
        for _ in 0..CLOB_PRIVATE_MAX_PAGES {
            let page = self
                .get_open_orders(market, asset_id, order_id, cursor.as_deref(), now_unix_secs)
                .await?;
            out.extend(page.items);
            match page.next_cursor {
                Some(c) if !is_terminal_clob_cursor(&c) => {
                    if !seen_cursors.insert(c.clone()) {
                        return Err(api_err("cursor"));
                    }
                    cursor = Some(c);
                }
                _ => return Ok(out),
            }
        }
        Err(api_err("page_limit"))
    }

    /// Query one page of `GET /data/trades` for private fill reconciliation.
    pub async fn get_trades(
        &self,
        market: Option<&str>,
        maker_address: Option<&str>,
        trade_id: Option<&str>,
        next_cursor: Option<&str>,
        now_unix_secs: i64,
    ) -> Result<Page<ClobTradeFill>, BotError> {
        let session = self.require_l2()?;
        let path = "/data/trades";
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "GET",
            path,
            b"",
        )?;
        let mut q: Vec<(&str, &str)> = Vec::new();
        if let Some(m) = market {
            q.push(("market", m));
        }
        if let Some(ma) = maker_address {
            q.push(("maker_address", ma));
        }
        if let Some(tid) = trade_id {
            q.push(("id", tid));
        }
        if let Some(cur) = next_cursor {
            q.push(("next_cursor", cur));
        }
        let val = self
            .transport
            .get_json(
                PolymarketService::Clob,
                path,
                &q,
                RequestAuth::ClobL2(headers),
                false,
            )
            .await?;
        if let Value::Array(arr) = &val {
            if arr.len() > 1000 {
                return Err(api_err("schema"));
            }
            let mut items = Vec::with_capacity(arr.len());
            for item in arr {
                items.push(parse_clob_trade(item)?);
            }
            return Ok(Page {
                items,
                next_cursor: None,
            });
        }
        let row = Wire::mapping(Some(&val))?;
        let data = Wire::array(row.get("data").or_else(|| row.get("trades")), 1000)?;
        let mut items = Vec::with_capacity(data.len());
        for item in data {
            items.push(parse_clob_trade(item)?);
        }
        let cur = Wire::cursor(row.get("next_cursor").or_else(|| row.get("nextCursor")))?
            .filter(|c| !is_terminal_clob_cursor(c));
        Ok(Page {
            items,
            next_cursor: cur,
        })
    }

    /// Walk up to `CLOB_PRIVATE_MAX_PAGES` (`1,000`) pages of `GET /data/trades` with `seen_cursors`
    /// cycle protection and `"" | "LTE=" | "END"` terminal cursor handling.
    pub async fn list_trades(
        &self,
        market: Option<&str>,
        maker_address: Option<&str>,
        trade_id: Option<&str>,
        now_unix_secs: i64,
    ) -> Result<Vec<ClobTradeFill>, BotError> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen_cursors: HashSet<String> = HashSet::new();
        for _ in 0..CLOB_PRIVATE_MAX_PAGES {
            let page = self
                .get_trades(
                    market,
                    maker_address,
                    trade_id,
                    cursor.as_deref(),
                    now_unix_secs,
                )
                .await?;
            out.extend(page.items);
            match page.next_cursor {
                Some(c) if !is_terminal_clob_cursor(&c) => {
                    if !seen_cursors.insert(c.clone()) {
                        return Err(api_err("cursor"));
                    }
                    cursor = Some(c);
                }
                _ => return Ok(out),
            }
        }
        Err(api_err("page_limit"))
    }

    /// Read CLOB cached balance and allowance (`GET /balance-allowance`) for `COLLATERAL` or `CONDITIONAL` `token_id`.
    pub async fn get_balance_allowance(
        &self,
        asset_type: BalanceAssetType,
        signature_type: u8,
        now_unix_secs: i64,
    ) -> Result<BalanceAllowanceSnapshot, BotError> {
        if signature_type > 3 {
            return Err(api_err("input"));
        }
        let session = self.require_l2()?;
        let path = "/balance-allowance";
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "GET",
            path,
            b"",
        )?;
        let sig_str = signature_type.to_string();
        let (asset_name, tid_validated) = asset_type.wire()?;
        let mut q = Vec::with_capacity(3);
        q.push(("asset_type", asset_name));
        if let Some(ref tid) = tid_validated {
            q.push(("token_id", tid.as_str()));
        }
        q.push(("signature_type", &sig_str));

        let val = self
            .transport
            .get_json(
                PolymarketService::Clob,
                path,
                &q,
                RequestAuth::ClobL2(headers),
                false,
            )
            .await?;
        let row = Wire::mapping(Some(&val))?;
        let balance = Wire::uint_str(row.get("balance"))?;
        let allowance = match row.get("allowance") {
            None | Some(Value::Null) => None,
            Some(v) => Some(Wire::uint_str(Some(v))?),
        };
        let mut allowances = HashMap::new();
        if let Some(Value::Object(map)) = row.get("allowances") {
            if map.len() > 32 {
                return Err(api_err("schema"));
            }
            for (spender, amt) in map {
                let sp = Wire::hex_sized(Some(&Value::String(spender.clone())), 20)?;
                allowances.insert(sp, Wire::uint_str(Some(amt))?);
            }
        }
        Ok(BalanceAllowanceSnapshot {
            balance,
            allowance,
            allowances,
        })
    }

    /// Refresh CLOB cached balance/allowance (`GET /balance-allowance/update`) for `COLLATERAL` or `CONDITIONAL` `token_id`.
    pub async fn update_balance_allowance(
        &self,
        asset_type: BalanceAssetType,
        signature_type: u8,
        now_unix_secs: i64,
    ) -> Result<(), BotError> {
        if signature_type > 3 {
            return Err(api_err("input"));
        }
        let session = self.require_l2()?;
        let path = "/balance-allowance/update";
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "GET",
            path,
            b"",
        )?;
        let sig_str = signature_type.to_string();
        let (asset_name, tid_validated) = asset_type.wire()?;
        let mut q = Vec::with_capacity(3);
        q.push(("asset_type", asset_name));
        if let Some(ref tid) = tid_validated {
            q.push(("token_id", tid.as_str()));
        }
        q.push(("signature_type", &sig_str));

        let _ = self
            .transport
            .get_json(
                PolymarketService::Clob,
                path,
                &q,
                RequestAuth::ClobL2(headers),
                true,
            )
            .await?;
        Ok(())
    }

    pub async fn update_collateral_allowance(
        &self,
        signature_type: u8,
        now_unix_secs: i64,
    ) -> Result<(), BotError> {
        self.update_balance_allowance(BalanceAssetType::Collateral, signature_type, now_unix_secs)
            .await
    }

    /// Send `POST /v1/heartbeats`, recovering once when Polymarket CLOB responds HTTP `400`
    /// with a rotated `heartbeat_id` (`{"error_msg":"Invalid Heartbeat ID","heartbeat_id":"..."}`).
    pub async fn post_heartbeat(
        &self,
        heartbeat_id: Option<&str>,
        now_unix_secs: i64,
    ) -> Result<String, BotError> {
        match self
            .post_heartbeat_single_shot(heartbeat_id.unwrap_or(""), now_unix_secs)
            .await
        {
            Ok(next_id) => Ok(next_id),
            Err(failure) => {
                if let Some(fields) = failure.safe_fields
                    && fields.status == 400
                    && let Some(rotated_id) = fields.heartbeat_id
                {
                    return self
                        .post_heartbeat_single_shot(&rotated_id, now_unix_secs)
                        .await
                        .map_err(|f| f.error);
                }
                Err(failure.error)
            }
        }
    }

    pub async fn send_heartbeat(
        &self,
        heartbeat_id: Option<&str>,
        now_unix_secs: i64,
    ) -> Result<String, BotError> {
        self.post_heartbeat(heartbeat_id, now_unix_secs).await
    }

    async fn post_heartbeat_single_shot(
        &self,
        heartbeat_id: &str,
        now_unix_secs: i64,
    ) -> Result<String, crate::adapters::polymarket::transport::PolymarketTransportFailure> {
        let session = self.require_l2()?;
        let path = "/v1/heartbeats";
        let body = serde_json::to_vec(&serde_json::json!({
            "heartbeat_id": heartbeat_id,
        }))
        .map_err(|_| api_err("input"))?;
        let headers = build_clob_l2_headers(
            session.owner_address,
            &session.credentials,
            now_unix_secs,
            "POST",
            path,
            &body,
        )?;
        let val = self
            .transport
            .mutate_json_detailed(
                PolymarketService::Clob,
                Method::POST,
                path,
                Some(body),
                RequestAuth::ClobL2(headers),
                false,
                false,
                None,
            )
            .await?;
        let row = Wire::mapping(Some(&val))?;
        Ok(Wire::text(
            row.get("heartbeat_id").or_else(|| row.get("heartbeatId")),
            128,
            false,
        )?)
    }
}

/// Continuously maintain Polymarket CLOB order heartbeats (`POST /v1/heartbeats`) at `interval`,
/// rotating `heartbeat_id` (including automatic HTTP `400` mismatch recovery) and recovering from
/// transient network/HTTP errors with bounded backoff until `stop_rx` fires.
pub async fn run_clob_heartbeat_loop(
    clob: Arc<PolymarketClobClient>,
    interval: Duration,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
) -> Result<(), BotError> {
    if interval.is_zero() || interval > Duration::from_secs(60) {
        return Err(api_err("input"));
    }
    if *stop_rx.borrow() {
        return Ok(());
    }

    let mut current_heartbeat_id: Option<String> = None;
    let mut err_backoff = interval
        .min(Duration::from_secs(2))
        .max(Duration::from_millis(250));
    let max_err_backoff = Duration::from_secs(30);
    loop {
        if *stop_rx.borrow() {
            return Ok(());
        }
        let now_unix_secs = chrono::Utc::now().timestamp();
        let wait_duration = match clob
            .post_heartbeat(current_heartbeat_id.as_deref(), now_unix_secs)
            .await
        {
            Ok(next_id) => {
                current_heartbeat_id = Some(next_id);
                err_backoff = interval
                    .min(Duration::from_secs(2))
                    .max(Duration::from_millis(250));
                interval
            }
            Err(BotError::PolymarketApi {
                status: Some(401 | 403),
                ..
            }) => {
                // Auth failure on L2 session is non-transient; surface it so caller can refresh L2 creds.
                return Err(api_err("auth"));
            }
            Err(err) => {
                tracing::warn!(error = %err, "clob_heartbeat_transient_error");
                current_heartbeat_id = None;
                let sleep_for = err_backoff;
                err_backoff = (err_backoff * 2).min(max_err_backoff);
                sleep_for
            }
        };

        tokio::select! {
            _ = tokio::time::sleep(wait_duration) => {}
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow() {
                    return Ok(());
                }
            }
        }
    }
}

fn build_wire_order_entry(
    payload: &CanonicalOrderPayload,
    erc7739_signature: &str,
    owner_api_key: &str,
) -> Result<Value, BotError> {
    payload.validate()?;

    let mut order_obj = serde_json::Map::with_capacity(14);
    order_obj.insert("salt".to_owned(), Value::Number(payload.salt.into()));
    order_obj.insert(
        "maker".to_owned(),
        Value::String(payload.maker.to_lower_hex()),
    );
    order_obj.insert(
        "signer".to_owned(),
        Value::String(payload.signer.to_lower_hex()),
    );
    order_obj.insert(
        "taker".to_owned(),
        Value::String(EvmAddress::ZERO.to_lower_hex()),
    );
    order_obj.insert(
        "tokenId".to_owned(),
        Value::String(payload.token_id.as_str().to_owned()),
    );
    order_obj.insert(
        "makerAmount".to_owned(),
        Value::String(payload.maker_amount_micro.to_string()),
    );
    order_obj.insert(
        "takerAmount".to_owned(),
        Value::String(payload.taker_amount_micro.to_string()),
    );
    order_obj.insert(
        "expiration".to_owned(),
        Value::String(payload.expiration_unix.to_string()),
    );
    order_obj.insert(
        "side".to_owned(),
        Value::String(payload.side.as_wire_str().to_owned()),
    );
    order_obj.insert(
        "signatureType".to_owned(),
        Value::Number(payload.signature_type.into()),
    );
    order_obj.insert(
        "timestamp".to_owned(),
        Value::Number(payload.timestamp_ms.into()),
    );
    order_obj.insert(
        "metadata".to_owned(),
        Value::String(payload.metadata_bytes32.to_lower_hex()),
    );
    order_obj.insert(
        "builder".to_owned(),
        Value::String(payload.builder_bytes32.to_lower_hex()),
    );
    order_obj.insert(
        "signature".to_owned(),
        Value::String(erc7739_signature.to_owned()),
    );

    let mut root = serde_json::Map::with_capacity(5);
    root.insert("order".to_owned(), Value::Object(order_obj));
    root.insert("owner".to_owned(), Value::String(owner_api_key.to_owned()));
    root.insert(
        "orderType".to_owned(),
        Value::String(payload.order_type.as_str().to_owned()),
    );
    root.insert("deferExec".to_owned(), Value::Bool(false));
    if payload.post_only {
        root.insert("postOnly".to_owned(), Value::Bool(true));
    }
    Ok(Value::Object(root))
}

fn parse_clob_submit_result(resp_val: &Value) -> Result<ClobSubmitResult, BotError> {
    let row = Wire::mapping(Some(resp_val)).map_err(|_| api_err("ambiguous"))?;
    let success = row.get("success").and_then(Value::as_bool).unwrap_or(false);
    let error_msg = row
        .get("errorMsg")
        .or_else(|| row.get("error"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let raw_oid = row
        .get("orderID")
        .or_else(|| row.get("orderId"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let order_id = if raw_oid.is_empty() {
        None
    } else {
        Some(
            Wire::hex_sized(Some(&Value::String(raw_oid.to_owned())), 32)
                .map_err(|_| api_err("ambiguous"))?,
        )
    };

    // `success == true` without `orderID` is ambiguous for the safety rules of this bot!
    if success && order_id.is_none() {
        return Err(api_err("ambiguous"));
    }

    let status = row
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or(if success { "live" } else { "rejected" })
        .to_owned();
    let tx_hashes = row
        .get("transactionsHashes")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let taking_amount = row.get("takingAmount").and_then(|v| {
        if v.as_str() == Some("") {
            None
        } else {
            Wire::decimal(Some(v), false).ok()
        }
    });
    let making_amount = row.get("makingAmount").and_then(|v| {
        if v.as_str() == Some("") {
            None
        } else {
            Wire::decimal(Some(v), false).ok()
        }
    });

    Ok(ClobSubmitResult {
        accepted: success,
        order_id,
        status,
        error_msg,
        transaction_hashes: tx_hashes,
        taking_amount,
        making_amount,
    })
}

fn parse_batch_cancellation(raw: &Value) -> Result<BatchCancellationResult, BotError> {
    let row = Wire::mapping(Some(raw))?;
    let canceled_arr = Wire::array(row.get("canceled"), 3000)?;
    let mut canceled = Vec::with_capacity(canceled_arr.len());
    for item in canceled_arr {
        canceled.push(Wire::hex_sized(Some(item), 32)?);
    }
    let not_canceled_map =
        Wire::mapping(row.get("not_canceled").or_else(|| row.get("notCanceled")))?;
    if not_canceled_map.len() > 3000 {
        return Err(api_err("schema"));
    }
    let mut not_canceled = HashMap::with_capacity(not_canceled_map.len());
    for (k, v) in not_canceled_map {
        let oid = Wire::hex_sized(Some(&Value::String(k.clone())), 32)?;
        let reason = Wire::text(Some(v), 4096, true)?;
        not_canceled.insert(oid, reason);
    }
    Ok(BatchCancellationResult {
        canceled,
        not_canceled,
    })
}

fn parse_clob_market_v2(
    requested_cid: &str,
    val: &Value,
) -> Result<ClobMarketV2Metadata, BotError> {
    let outer = Wire::mapping(Some(val))?;
    let row = match outer.get("data") {
        Some(Value::Object(inner)) => inner,
        _ => outer,
    };
    if let Some(declared_v) = row.get("condition_id").or_else(|| row.get("conditionId")) {
        let declared = Wire::hex_sized(Some(declared_v), 32)?;
        if !declared.eq_ignore_ascii_case(requested_cid) {
            return Err(api_err("schema"));
        }
    }

    let raw_tokens = Wire::array(row.get("t").or_else(|| row.get("tokens")), 256)?;
    if raw_tokens.is_empty() {
        return Err(api_err("schema"));
    }
    let mut tokens = Vec::with_capacity(raw_tokens.len());
    for item in raw_tokens {
        let t_obj = Wire::mapping(Some(item))?;
        let tid = Wire::uint_str(
            t_obj
                .get("t")
                .or_else(|| t_obj.get("token_id"))
                .or_else(|| t_obj.get("tokenId")),
        )?;
        let outcome = match t_obj.get("o").or_else(|| t_obj.get("outcome")) {
            None | Some(Value::Null) => None,
            Some(v) => Some(Wire::text(Some(v), 256, false)?),
        };
        tokens.push(ClobMarketV2Token {
            token_id: tid,
            outcome,
        });
    }

    let tick_size = match row
        .get("mts")
        .or_else(|| row.get("tick_size"))
        .or_else(|| row.get("minimum_tick_size"))
    {
        None | Some(Value::Null) => None,
        Some(v) => {
            let t = Wire::price(Some(v))?;
            if t <= Decimal::ZERO {
                return Err(api_err("schema"));
            }
            Some(t)
        }
    };

    let min_order_size = match row
        .get("mos")
        .or_else(|| row.get("min_order_size"))
        .or_else(|| row.get("minimum_order_size"))
    {
        None | Some(Value::Null) => None,
        Some(v) => {
            let m = Wire::decimal(Some(v), false)?;
            if m <= Decimal::ZERO {
                return Err(api_err("schema"));
            }
            Some(m)
        }
    };

    let neg_risk = match row
        .get("nr")
        .or_else(|| row.get("neg_risk"))
        .or_else(|| row.get("negRisk"))
    {
        None | Some(Value::Null) => None,
        Some(v) => Some(Wire::boolean(Some(v))?),
    };

    let fee_curve = match row.get("fd") {
        None | Some(Value::Null) => None,
        Some(fd_val) => {
            let fd = Wire::mapping(Some(fd_val))?;
            let taker_only = Wire::boolean(fd.get("to"))?;
            let exp_u64 = Wire::integer_u64(fd.get("e"), 64)?;
            let exponent = u32::try_from(exp_u64).map_err(|_| api_err("schema"))?;
            let rate = Wire::decimal(fd.get("r"), false)?;
            if rate > Decimal::ONE {
                return Err(BotError::VenueFeeCurve("venue_fee_rate_invalid".to_owned()));
            }
            Some(ClobMarketV2FeeCurve {
                taker_only,
                exponent,
                rate,
            })
        }
    };

    Ok(ClobMarketV2Metadata {
        condition_id: requested_cid.to_owned(),
        tokens,
        tick_size,
        min_order_size,
        neg_risk,
        fee_curve,
        charges_fees: !matches!(row.get("tbf"), None | Some(Value::Null))
            && row.get("tbf").and_then(Value::as_u64) != Some(0),
    })
}

fn parse_clob_order(val: &Value) -> Result<ClobOrderRecord, BotError> {
    let row = Wire::mapping(Some(val))?;
    let side_s = Wire::choice(row.get("side"), &["BUY", "SELL"])?;
    let side = if side_s == "BUY" {
        OrderSide::Buy
    } else {
        OrderSide::Sell
    };
    let assoc = row
        .get("associate_trades")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    Ok(ClobOrderRecord {
        order_id: Wire::hex_sized(row.get("id"), 32)?,
        status: Wire::text(row.get("status"), 64, false)?,
        market: Wire::hex_sized(row.get("market"), 32)?,
        asset_id: Wire::uint_str(row.get("asset_id"))?,
        side,
        original_size: Wire::decimal(row.get("original_size"), false)?,
        size_matched: Wire::decimal(row.get("size_matched"), false)?,
        price: Wire::price(row.get("price"))?,
        associate_trades: assoc,
    })
}

fn extract_explicit_fee(
    row: &serde_json::Map<String, Value>,
) -> Result<(Option<Decimal>, Option<String>), BotError> {
    if let Some(Value::Object(fee_obj)) = row.get("fee") {
        if let Some(amt_v) = fee_obj.get("cost").or_else(|| fee_obj.get("amount"))
            && !amt_v.is_null()
        {
            let amt = Wire::decimal(Some(amt_v), false)?;
            let currency = match fee_obj.get("currency") {
                None | Some(Value::Null) => None,
                Some(c) => Some(Wire::text(Some(c), 64, false)?),
            };
            return Ok((Some(amt), currency));
        }
        return Ok((None, None));
    }
    for key in ["fee", "fee_amount", "feeAmount"] {
        if let Some(v) = row.get(key)
            && !v.is_null()
            && v.as_str() != Some("")
        {
            return Ok((Some(Wire::decimal(Some(v), false)?), None));
        }
    }
    Ok((None, None))
}

/// Parse one raw CLOB `/data/trades` JSON object preserving `trader_side`, `maker_orders[]`,
/// `fee_rate_bps`, explicit `fee`/`fee_currency`, and `bucket_index`.
pub fn parse_clob_trade(val: &Value) -> Result<ClobTradeFill, BotError> {
    let row = Wire::mapping(Some(val))?;
    let side_s = Wire::choice(row.get("side"), &["BUY", "SELL"])?;
    let side = if side_s == "BUY" {
        OrderSide::Buy
    } else {
        OrderSide::Sell
    };

    let trader_side = match row.get("trader_side").or_else(|| row.get("traderSide")) {
        None | Some(Value::Null) => None,
        Some(v) => {
            let s = Wire::text(Some(v), 16, false)?.to_ascii_uppercase();
            if s != "MAKER" && s != "TAKER" {
                return Err(api_err("schema"));
            }
            Some(s)
        }
    };

    let taker_order_id = match row
        .get("taker_order_id")
        .or_else(|| row.get("takerOrderId"))
    {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(v) => Some(Wire::text(Some(v), 128, false)?),
    };

    let maker_address = match row.get("maker_address").or_else(|| row.get("makerAddress")) {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(v) => Some(Wire::hex_sized(Some(v), 20)?),
    };

    let owner = match row.get("owner") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(v) => Some(Wire::text(Some(v), 256, false)?),
    };

    let fee_rate_bps = match row.get("fee_rate_bps").or_else(|| row.get("feeRateBps")) {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(v) => Some(Wire::decimal(Some(v), false)?),
    };

    let (fee, fee_currency) = extract_explicit_fee(row)?;

    let bucket_index = match row.get("bucket_index").or_else(|| row.get("bucketIndex")) {
        None | Some(Value::Null) => None,
        Some(v) => {
            let s = Wire::uint_str(Some(v))?;
            Some(s.parse::<u64>().map_err(|_| api_err("schema"))?)
        }
    };

    let mut maker_orders = Vec::new();
    if let Some(raw_makers) = row.get("maker_orders").or_else(|| row.get("makerOrders"))
        && !raw_makers.is_null()
    {
        for m_val in Wire::array(Some(raw_makers), 256)? {
            let m_row = Wire::mapping(Some(m_val))?;
            let leg_oid = Wire::text(
                m_row
                    .get("order_id")
                    .or_else(|| m_row.get("orderId"))
                    .or_else(|| m_row.get("id")),
                128,
                false,
            )?;
            let leg_asset = match m_row
                .get("asset_id")
                .or_else(|| m_row.get("token_id"))
                .or_else(|| m_row.get("tokenId"))
            {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) if s.is_empty() => None,
                Some(v) => Some(Wire::uint_str(Some(v))?),
            };
            let leg_maker_addr = match m_row
                .get("maker_address")
                .or_else(|| m_row.get("makerAddress"))
            {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) if s.is_empty() => None,
                Some(v) => Some(Wire::hex_sized(Some(v), 20)?),
            };
            let leg_owner = match m_row.get("owner") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) if s.is_empty() => None,
                Some(v) => Some(Wire::text(Some(v), 256, false)?),
            };
            let leg_side = match m_row.get("side") {
                None | Some(Value::Null) => None,
                Some(v) => {
                    let ls = Wire::choice(Some(v), &["BUY", "SELL"])?;
                    Some(if ls == "BUY" {
                        OrderSide::Buy
                    } else {
                        OrderSide::Sell
                    })
                }
            };
            let matched_amount = Wire::decimal(
                m_row
                    .get("matched_amount")
                    .or_else(|| m_row.get("matchedAmount"))
                    .or_else(|| m_row.get("size")),
                false,
            )?;
            let leg_price = Wire::price(m_row.get("price"))?;
            let leg_fee_bps = match m_row
                .get("fee_rate_bps")
                .or_else(|| m_row.get("feeRateBps"))
            {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) if s.is_empty() => None,
                Some(v) => Some(Wire::decimal(Some(v), false)?),
            };
            let (leg_fee, leg_currency) = extract_explicit_fee(m_row)?;

            maker_orders.push(ClobMakerOrderLeg {
                order_id: leg_oid,
                asset_id: leg_asset,
                maker_address: leg_maker_addr,
                owner: leg_owner,
                side: leg_side,
                price: leg_price,
                matched_amount,
                fee_rate_bps: leg_fee_bps,
                fee: leg_fee,
                fee_currency: leg_currency,
            });
        }
    }

    let direct_order_id = if trader_side.as_deref() == Some("MAKER") && maker_orders.len() == 1 {
        Some(maker_orders[0].order_id.clone())
    } else {
        taker_order_id.clone()
    };

    Ok(ClobTradeFill {
        trade_id: Wire::text(row.get("id"), 128, false)?,
        order_id: direct_order_id,
        taker_order_id,
        market: Wire::hex_sized(
            row.get("market")
                .or_else(|| row.get("condition_id"))
                .or_else(|| row.get("conditionId")),
            32,
        )?,
        asset_id: Wire::uint_str(row.get("asset_id").or_else(|| row.get("assetId")))?,
        side,
        trader_side,
        maker_address,
        owner,
        size: Wire::decimal(row.get("size"), false)?,
        price: Wire::price(row.get("price"))?,
        fee_rate_bps,
        fee,
        fee_currency,
        bucket_index,
        status: Wire::text(row.get("status"), 64, false)?,
        match_time: row
            .get("match_time")
            .and_then(|v| Wire::uint_str(Some(v)).ok())
            .and_then(|s| s.parse::<u64>().ok()),
        transaction_hash: row
            .get("transaction_hash")
            .or_else(|| row.get("transactionHash"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        maker_orders,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::routing::{delete, get, post};
    use std::str::FromStr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    use crate::adapters::polymarket::transport::{PolymarketOrigins, RequestBudget};

    fn dummy_clob_client(base_url: &str) -> PolymarketClobClient {
        let origins = PolymarketOrigins {
            clob: base_url.to_owned(),
            ..PolymarketOrigins::default()
        };
        let transport =
            PolymarketHttpTransport::new(origins, RequestBudget::default()).expect("transport");
        let owner =
            EvmAddress::from_str("0x1111111111111111111111111111111111111111").expect("owner");
        let creds =
            ClobOwnerCredentials::new("key-1", "c2VjcmV0X2h5ZHJhdGVkX2tleV8xMjM0NTY=", "pass-1")
                .expect("creds");
        PolymarketClobClient::new(
            transport,
            Some(ClobL2Session {
                owner_address: owner,
                credentials: creds,
            }),
        )
    }

    #[tokio::test]
    async fn post_heartbeat_rotates_on_http_400_and_v2_fee_curve_parses() {
        let hb_hits = Arc::new(AtomicUsize::new(0));
        let hb_hits_state = Arc::clone(&hb_hits);

        let app = Router::new()
            .route(
                "/v1/heartbeats",
                post(
                    move |State(counter): State<Arc<AtomicUsize>>, body: String| async move {
                        let n = counter.fetch_add(1, Ordering::SeqCst);
                        let req: Value = serde_json::from_str(&body).expect("hb json");
                        if n == 0 {
                            assert_eq!(req["heartbeat_id"].as_str(), Some("stale-hb"));
                            (
                                StatusCode::BAD_REQUEST,
                                [("content-type", "application/json")],
                                serde_json::json!({
                                    "error_msg": "Invalid Heartbeat ID",
                                    "heartbeat_id": "rotated-hb-1"
                                })
                                .to_string(),
                            )
                        } else {
                            assert_eq!(req["heartbeat_id"].as_str(), Some("rotated-hb-1"));
                            (
                                StatusCode::OK,
                                [("content-type", "application/json")],
                                serde_json::json!({"heartbeat_id": "rotated-hb-2"}).to_string(),
                            )
                        }
                    },
                ),
            )
            .route(
                "/clob-markets/0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                get(|| async move {
                    (
                        StatusCode::OK,
                        [("content-type", "application/json")],
                        serde_json::json!({
                            "condition_id": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "neg_risk": false,
                            "minimum_tick_size": "0.01",
                            "minimum_order_size": "5",
                            "tokens": [
                                {"token_id": "1001", "outcome": "Yes"},
                                {"token_id": "1002", "outcome": "No"}
                            ],
                            "fd": {
                                "to": true,
                                "e": 1,
                                "r": "0.02"
                            }
                        })
                        .to_string(),
                    )
                }),
            )
            .route(
                "/price",
                get(|| async move {
                    (
                        StatusCode::NOT_FOUND,
                        [("content-type", "application/json")],
                        r#"{"error":"No orderbook exists for the requested token id"}"#.to_owned(),
                    )
                }),
            )
            .route(
                "/auth/api-key",
                delete(|| async move {
                    (
                        StatusCode::OK,
                        [("content-type", "text/plain")],
                        "OK".to_owned(),
                    )
                }),
            )
            .with_state(hb_hits_state);

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = dummy_clob_client(&format!("http://{addr}"));
        let next_hb = client
            .post_heartbeat(Some("stale-hb"), 1_765_000_000)
            .await
            .expect("heartbeat rotated");
        assert_eq!(next_hb, "rotated-hb-2");
        assert_eq!(hb_hits.load(Ordering::SeqCst), 2);

        let cond = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let v2 = client.get_clob_market_v2(cond).await.expect("v2 market");
        assert_eq!(
            v2.taker_fee_rate_for_token("1001").expect("fee rate"),
            Decimal::new(2, 2)
        );
        let outcomes = client.get_binary_outcomes(cond).await.expect("binary");
        assert_eq!(outcomes.yes_token, "1001");
        assert_eq!(outcomes.no_token, "1002");

        // 404 on /price returns Ok(None)
        assert_eq!(
            client
                .get_price("1001", OrderSide::Buy)
                .await
                .expect("404 sentinel"),
            None
        );

        // Plain-text "OK" on DELETE /auth/api-key succeeds cleanly
        client.delete_api_key(1_765_000_000).await.expect("del key");
    }

    #[test]
    fn only_a_market_that_charges_nothing_may_lack_a_fee_schedule() {
        let condition = format!("0x{}", "aa".repeat(32));
        let rate = |extra: Value| {
            let mut market = serde_json::json!({"t": [{"t": "1001", "o": "Yes"}]});
            market
                .as_object_mut()
                .expect("market")
                .extend(extra.as_object().expect("extra").clone());
            parse_clob_market_v2(&condition, &market)
                .expect("market")
                .taker_fee_rate_for_token("1001")
                .ok()
        };
        let schedule = serde_json::json!({"r": 0.05, "e": 1, "to": true});
        assert_eq!(
            rate(serde_json::json!({"tbf": 1000, "fd": schedule})),
            Some(Decimal::new(5, 2)),
            "the schedule, not the flag"
        );
        assert_eq!(rate(serde_json::json!({})), Some(Decimal::ZERO));
        assert_eq!(rate(serde_json::json!({"tbf": 0})), Some(Decimal::ZERO));
        assert_eq!(rate(serde_json::json!({"tbf": 1000})), None);
        assert_eq!(rate(serde_json::json!({"tbf": "1000"})), None);
    }

    #[test]
    fn parse_clob_trade_expands_maker_orders_with_exact_fee_accounting() {
        let trade_val = serde_json::json!({
            "id": "trade-99",
            "taker_order_id": "0x1111111111111111111111111111111111111111111111111111111111111111",
            "market": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "asset_id": "1001",
            "side": "BUY",
            "trader_side": "MAKER",
            "size": "10",
            "price": "0.50",
            "fee_rate_bps": "200",
            "bucket_index": 2,
            "status": "CONFIRMED",
            "maker_orders": [
                {
                    "order_id": "0x2222222222222222222222222222222222222222222222222222222222222222",
                    "maker_address": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "owner": "our-api-key",
                    "matched_amount": "4",
                    "fee_rate_bps": "0",
                    "fee": "0",
                    "price": "0.50",
                    "asset_id": "1001",
                    "side": "SELL"
                },
                {
                    "order_id": "0x3333333333333333333333333333333333333333333333333333333333333333",
                    "maker_address": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    "owner": "foreign-key",
                    "matched_amount": "6",
                    "fee_rate_bps": "0",
                    "price": "0.50",
                    "asset_id": "1001",
                    "side": "SELL"
                }
            ]
        });
        let parsed = parse_clob_trade(&trade_val).expect("parse trade");
        assert_eq!(parsed.bucket_index, Some(2));
        let ours = parsed.expand_legs(
            Some("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            None,
            Some("our-api-key"),
        );
        assert_eq!(ours.len(), 1);
        assert_eq!(
            ours[0].order_id.as_deref(),
            Some("0x2222222222222222222222222222222222222222222222222222222222222222")
        );
        assert_eq!(ours[0].size, Decimal::from(4));
        assert_eq!(ours[0].side, OrderSide::Sell);
        assert_eq!(ours[0].fee, Some(Decimal::ZERO));
    }
}
