//! Atomic validation of Polymarket Market WebSocket frames (`book`, `price_change`, `best_bid_ask`,
//! `last_trade_price`, `tick_size_change`, `new_market`, `market_resolved`) before shared state mutation.

use std::collections::BTreeMap;

use rust_decimal::Decimal;
use serde_json::Value;

use crate::adapters::polymarket::wire::Wire;
use crate::error::BotError;
use crate::math::units::{ExactDecimal, OrderSide};

const MAX_MARKET_FRAME_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedBookChange {
    pub token_id: String,
    pub side: OrderSide,
    pub price: Decimal,
    pub size: Decimal,
    pub best_bid: Option<Decimal>,
    pub best_ask: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodedMarketWsEvent {
    Book {
        token_id: String,
        condition_id: Option<String>,
        bids: BTreeMap<Decimal, Decimal>,
        asks: BTreeMap<Decimal, Decimal>,
        best_bid: Option<Decimal>,
        best_ask: Option<Decimal>,
        tick_size: Option<Decimal>,
        last_trade_price: Option<Decimal>,
    },
    PriceChange {
        changes: Vec<DecodedBookChange>,
    },
    BestBidAsk {
        token_id: String,
        best_bid: Option<Decimal>,
        best_ask: Option<Decimal>,
    },
    LastTradePrice {
        token_id: String,
        price: Decimal,
    },
    TickSizeChange {
        token_id: String,
        new_tick_size: Decimal,
    },
    NewMarket {
        asset_ids: Vec<String>,
        condition_id: Option<String>,
    },
    MarketResolved {
        asset_ids: Vec<String>,
        condition_id: Option<String>,
    },
}

pub struct MarketBookDecoder;

impl MarketBookDecoder {
    /// Strict depth price in `(0, 1)`.
    pub fn depth_price(val: Option<&Value>) -> Result<Decimal, BotError> {
        let d = Self::finite_decimal(val)?;
        if d <= Decimal::ZERO || d >= Decimal::ONE {
            return Err(BotError::InvalidAmount(
                "book depth price must be strictly in (0, 1)".to_owned(),
            ));
        }
        Ok(d.normalize())
    }

    /// Top-of-book boundary quote price in `[0, 1]` (`0` and `1` boundary markers preserved).
    pub fn quote_price(val: Option<&Value>) -> Result<Decimal, BotError> {
        let d = Self::finite_decimal(val)?;
        if d < Decimal::ZERO || d > Decimal::ONE {
            return Err(BotError::InvalidAmount(
                "quoted book boundary must be in [0, 1]".to_owned(),
            ));
        }
        Ok(d.normalize())
    }

    pub fn shares(val: Option<&Value>) -> Result<Decimal, BotError> {
        let d = Self::finite_decimal(val)?;
        if d < Decimal::ZERO {
            return Err(BotError::InvalidAmount(
                "book shares cannot be negative".to_owned(),
            ));
        }
        Ok(d.normalize())
    }

    /// Parse resting depth levels (`{"price","size"}` objects, `[price, size]` pairs, or `{price: size}` maps),
    /// omitting `size == 0` levels.
    pub fn levels(val: Option<&Value>) -> Result<BTreeMap<Decimal, Decimal>, BotError> {
        let mut out = BTreeMap::new();
        match val {
            Some(Value::Array(arr)) => {
                for item in arr {
                    let (p_val, s_val) = match item {
                        Value::Object(m) => (m.get("price"), m.get("size")),
                        Value::Array(pair) if pair.len() >= 2 => (Some(&pair[0]), Some(&pair[1])),
                        _ => {
                            return Err(BotError::InvalidAmount(
                                "malformed book level entry".to_owned(),
                            ));
                        }
                    };
                    let price = Self::depth_price(p_val)?;
                    let size = Self::shares(s_val)?;
                    if size > Decimal::ZERO {
                        out.insert(price, size);
                    }
                }
            }
            Some(Value::Object(map)) => {
                for (k, v) in map {
                    let kv = Value::String(k.clone());
                    let price = Self::depth_price(Some(&kv))?;
                    let size = Self::shares(Some(v))?;
                    if size > Decimal::ZERO {
                        out.insert(price, size);
                    }
                }
            }
            _ => {
                return Err(BotError::InvalidAmount(
                    "book levels must be array or mapping".to_owned(),
                ));
            }
        }
        Ok(out)
    }

    /// Pre-validate every item in a `price_changes` / `changes` array before mutating shared state.
    pub fn changes(
        val: Option<&Value>,
        fallback_asset_id: Option<&str>,
    ) -> Result<Vec<DecodedBookChange>, BotError> {
        let arr = val
            .and_then(Value::as_array)
            .ok_or_else(|| BotError::InvalidAmount("book changes must be an array".to_owned()))?;
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            let row = item.as_object().ok_or_else(|| {
                BotError::InvalidAmount("book change must be an object".to_owned())
            })?;
            let token_raw = row
                .get("asset_id")
                .or_else(|| row.get("asset"))
                .or_else(|| row.get("token_id"))
                .or_else(|| row.get("token"))
                .and_then(Value::as_str)
                .or(fallback_asset_id)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    BotError::InvalidAmount("unattributable_invalid_book_delta".to_owned())
                })?;

            let side_raw = row.get("side").and_then(Value::as_str).unwrap_or("");
            let side = if side_raw.eq_ignore_ascii_case("BUY")
                || side_raw.eq_ignore_ascii_case("BID")
            {
                OrderSide::Buy
            } else if side_raw.eq_ignore_ascii_case("SELL") || side_raw.eq_ignore_ascii_case("ASK")
            {
                OrderSide::Sell
            } else {
                return Err(BotError::InvalidAmount(
                    "invalid book change side".to_owned(),
                ));
            };

            let price = Self::depth_price(row.get("price"))?;
            let size = Self::shares(row.get("size"))?;
            let best_bid = match row.get("best_bid") {
                Some(v) if !v.is_null() => Some(Self::quote_price(Some(v))?),
                _ => None,
            };
            let best_ask = match row.get("best_ask") {
                Some(v) if !v.is_null() => Some(Self::quote_price(Some(v))?),
                _ => None,
            };

            out.push(DecodedBookChange {
                token_id: token_raw.to_owned(),
                side,
                price,
                size,
                best_bid,
                best_ask,
            });
        }
        Ok(out)
    }

    /// Parse a single JSON Market WS frame (object or batch array of objects) into validated events.
    pub fn decode_frame(raw: &[u8]) -> Result<Vec<DecodedMarketWsEvent>, BotError> {
        let root = Wire::decode(raw, MAX_MARKET_FRAME_BYTES)?;
        let items: Vec<&Value> = match &root {
            Value::Array(arr) => arr.iter().collect(),
            other => vec![other],
        };
        let mut events = Vec::with_capacity(items.len());
        for item in items {
            let row = item
                .as_object()
                .ok_or_else(|| BotError::InvalidAmount("invalid_market_ws_frame".to_owned()))?;
            let ev_type = row
                .get("event_type")
                .or_else(|| row.get("type"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();

            match ev_type.as_str() {
                "book" => {
                    let token_id = extract_required_token(row)?;
                    let bids = Self::levels(row.get("bids").or_else(|| row.get("buys")))?;
                    let asks = Self::levels(row.get("asks").or_else(|| row.get("sells")))?;
                    let best_bid = opt_quote(row, &["best_bid"])?;
                    let best_ask = opt_quote(row, &["best_ask"])?;
                    let tick_size = match row.get("tick_size") {
                        Some(v) if !v.is_null() => Some(Self::depth_price(Some(v))?),
                        _ => None,
                    };
                    let last_trade_price = match row.get("last_trade_price") {
                        Some(v) if !v.is_null() && v.as_str() != Some("") => {
                            Some(Self::quote_price(Some(v))?)
                        }
                        _ => None,
                    };
                    let condition_id = row
                        .get("market")
                        .or_else(|| row.get("condition_id"))
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    events.push(DecodedMarketWsEvent::Book {
                        token_id,
                        condition_id,
                        bids,
                        asks,
                        best_bid,
                        best_ask,
                        tick_size,
                        last_trade_price,
                    });
                }
                "price_change" => {
                    let fallback = row
                        .get("asset_id")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    let changes_val = row.get("price_changes").or_else(|| row.get("changes"));
                    let changes = Self::changes(changes_val, fallback)?;
                    events.push(DecodedMarketWsEvent::PriceChange { changes });
                }
                "best_bid_ask" => {
                    let token_id = extract_required_token(row)?;
                    let best_bid = opt_quote(row, &["best_bid", "bid"])?;
                    let best_ask = opt_quote(row, &["best_ask", "ask"])?;
                    events.push(DecodedMarketWsEvent::BestBidAsk {
                        token_id,
                        best_bid,
                        best_ask,
                    });
                }
                "last_trade_price" => {
                    let token_id = extract_required_token(row)?;
                    let price = Self::quote_price(row.get("price"))?;
                    events.push(DecodedMarketWsEvent::LastTradePrice { token_id, price });
                }
                "tick_size_change" => {
                    let token_id = extract_required_token(row)?;
                    let tick_val = row.get("new_tick_size").or_else(|| row.get("tick_size"));
                    let new_tick_size = Self::depth_price(tick_val)?;
                    events.push(DecodedMarketWsEvent::TickSizeChange {
                        token_id,
                        new_tick_size,
                    });
                }
                "new_market" => {
                    let asset_ids = extract_asset_list(row);
                    let condition_id = row
                        .get("market")
                        .or_else(|| row.get("condition_id"))
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    events.push(DecodedMarketWsEvent::NewMarket {
                        asset_ids,
                        condition_id,
                    });
                }
                "market_resolved" => {
                    let asset_ids = extract_asset_list(row);
                    let condition_id = row
                        .get("market")
                        .or_else(|| row.get("condition_id"))
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    events.push(DecodedMarketWsEvent::MarketResolved {
                        asset_ids,
                        condition_id,
                    });
                }
                _ => {}
            }
        }
        Ok(events)
    }

    fn finite_decimal(val: Option<&Value>) -> Result<Decimal, BotError> {
        let s = match val {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Number(n)) => n.to_string(),
            _ => {
                return Err(BotError::InvalidAmount(
                    "book numeric field is invalid".to_owned(),
                ));
            }
        };
        ExactDecimal::parse_str(&s)?.to_decimal()
    }
}

fn extract_required_token(row: &serde_json::Map<String, Value>) -> Result<String, BotError> {
    row.get("asset_id")
        .or_else(|| row.get("token_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| BotError::InvalidAmount("market ws event missing asset_id".to_owned()))
}

fn opt_quote(
    row: &serde_json::Map<String, Value>,
    keys: &[&str],
) -> Result<Option<Decimal>, BotError> {
    for k in keys {
        if let Some(v) = row.get(*k)
            && !v.is_null()
        {
            return Ok(Some(MarketBookDecoder::quote_price(Some(v))?));
        }
    }
    Ok(None)
}

fn extract_asset_list(row: &serde_json::Map<String, Value>) -> Vec<String> {
    let mut out = Vec::new();
    for key in ["assets_ids", "clob_token_ids"] {
        if let Some(arr) = row.get(key).and_then(Value::as_array) {
            for v in arr {
                if let Some(s) = v.as_str().map(str::trim).filter(|s| !s.is_empty())
                    && !out.iter().any(|x| x == s)
                {
                    out.push(s.to_owned());
                }
            }
        }
    }
    if let Some(single) = row
        .get("asset_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && !out.iter().any(|x| x == single)
    {
        out.push(single.to_owned());
    }
    out
}
