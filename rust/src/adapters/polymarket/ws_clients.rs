//! Native WebSocket protocol framing, parsers, and resilient supervisors for:
//! - Polymarket CLOB Market WS (`wss://ws-subscriptions-clob.polymarket.com/ws/market`)
//! - Polymarket CLOB User WS (`wss://ws-subscriptions-clob.polymarket.com/ws/user`)
//! - Polymarket Sports WS (`wss://sports-api.polymarket.com/ws`)

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

use crate::adapters::polymarket::wire::{Wire, api_err};
use crate::domain::secrets::ClobOwnerCredentials;
use crate::error::BotError;
use crate::market_data::store::MarketStateStore;

pub const DEFAULT_MARKET_WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
pub const DEFAULT_USER_WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/user";
pub const DEFAULT_SPORTS_WS_URL: &str = "wss://sports-api.polymarket.com/ws";

pub const MARKET_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
pub const MARKET_PONG_TIMEOUT: Duration = Duration::from_secs(10);
pub const SUPERVISOR_PING_INTERVAL: Duration = Duration::from_secs(10);
pub const SUPERVISOR_SILENCE_TIMEOUT: Duration = Duration::from_secs(20);
pub const WS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
pub const WS_RECONNECT_INITIAL_BACKOFF: Duration = Duration::from_secs(1);
pub const WS_RECONNECT_MAX_BACKOFF: Duration = Duration::from_secs(30);
pub const MAX_WS_FRAME_BYTES: usize = 1024 * 1024;

/// Build pre-allocation bounded `WebSocketConfig` enforcing `MAX_WS_FRAME_BYTES` on both
/// `max_message_size` and `max_frame_size` before `tungstenite` allocates frame buffers.
pub fn bounded_ws_config() -> WebSocketConfig {
    let mut cfg = WebSocketConfig::default();
    cfg.max_message_size = Some(MAX_WS_FRAME_BYTES);
    cfg.max_frame_size = Some(MAX_WS_FRAME_BYTES);
    cfg
}

/// Build initial Market WS subscription payload (`custom_feature_enabled: true`, `initial_dump: true`).
pub fn build_market_initial_subscribe(asset_ids: &[String]) -> Value {
    serde_json::json!({
        "type": "market",
        "assets_ids": asset_ids,
        "initial_dump": true,
        "level": 2,
        "custom_feature_enabled": true,
    })
}

/// Build dynamic Market WS subscribe payload (`operation: "subscribe"`).
pub fn build_market_dynamic_subscribe(asset_ids: &[String]) -> Value {
    serde_json::json!({
        "assets_ids": asset_ids,
        "operation": "subscribe",
        "level": 2,
        "custom_feature_enabled": true,
    })
}

/// Build dynamic Market WS unsubscribe payload (`operation: "unsubscribe"`).
pub fn build_market_dynamic_unsubscribe(asset_ids: &[String]) -> Value {
    serde_json::json!({
        "assets_ids": asset_ids,
        "operation": "unsubscribe",
    })
}

/// Build authenticated User WS subscription payload (`type: "user"`).
pub fn build_user_subscribe_payload(
    markets: &[String],
    credentials: &ClobOwnerCredentials,
) -> Value {
    serde_json::json!({
        "type": "user",
        "markets": markets,
        "auth": {
            "apiKey": credentials.api_key(),
            "secret": credentials.raw_secret(),
            "passphrase": credentials.passphrase(),
        }
    })
}

/// Build dynamic User WS market subscribe/unsubscribe payload (`operation: "subscribe" | "unsubscribe"`).
pub fn build_user_dynamic_markets_payload(markets: &[String], subscribe: bool) -> Value {
    serde_json::json!({
        "markets": markets,
        "operation": if subscribe { "subscribe" } else { "unsubscribe" },
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum UserOrderEventKind {
    Placement,
    Update,
    Cancellation,
    TradeMatched,
    TradeMined,
    TradeRetrying,
    TradeConfirmed,
    TradeFailed,
}

impl UserOrderEventKind {
    /// Only `Cancellation` on the `order` channel
    /// short-circuits REST closure polling as terminal; `TradeConfirmed` and `TradeRetrying`
    /// require REST closure verification.
    #[inline]
    pub const fn is_terminal_without_rest_poll(&self) -> bool {
        matches!(self, Self::Cancellation)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedUserWsEvidence {
    pub order_id: String,
    pub kind: UserOrderEventKind,
    pub size_matched: Option<Decimal>,
    pub timestamp_ms: u64,
    pub trade_id: Option<String>,
    pub market: Option<String>,
    pub asset_id: Option<String>,
    pub trader_side: Option<String>,
    pub price: Option<Decimal>,
}

/// Canonical event emitted by `run_user_ws_supervisor`.
pub type UserOrderWsEvent = ParsedUserWsEvidence;

/// Parse authenticated User WS `order` (`PLACEMENT`, `UPDATE`, `CANCELLATION`) and `trade`
/// (`MATCHED`, `MINED`, `RETRYING`, `CONFIRMED`, `FAILED`) frames without owner filtering,
/// rejecting multi-maker ambiguity.
pub fn parse_user_ws_frame(raw_frame: &[u8]) -> Result<Vec<ParsedUserWsEvidence>, BotError> {
    parse_user_ws_frame_for_owner(raw_frame, None)
}

/// Parse authenticated User WS `order` and `trade` frames, optionally filtering events and
/// `maker_orders[]` legs by `owner_api_key` (`ClobOwnerCredentials::api_key()`).
pub fn parse_user_ws_frame_for_owner(
    raw_frame: &[u8],
    owner_api_key: Option<&str>,
) -> Result<Vec<ParsedUserWsEvidence>, BotError> {
    if raw_frame.len() > MAX_WS_FRAME_BYTES {
        return Err(api_err("size"));
    }
    let trimmed = std::str::from_utf8(raw_frame)
        .map(str::trim)
        .unwrap_or_default();
    if trimmed.is_empty() || trimmed == "PONG" || trimmed == "PING" {
        return Ok(Vec::new());
    }

    let decoded = Wire::decode(raw_frame, MAX_WS_FRAME_BYTES)?;
    let items: Vec<&Value> = match &decoded {
        Value::Array(arr) => {
            if arr.len() > 512 {
                return Err(api_err("schema"));
            }
            arr.iter().collect()
        }
        other => vec![other],
    };

    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let row = Wire::mapping(Some(item))?;
        if row.contains_key("error") {
            return Err(api_err("auth"));
        }

        let ev_type = row
            .get("event_type")
            .or_else(|| row.get("type"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        let ts_ms = row
            .get("timestamp")
            .and_then(|v| Wire::uint_str(Some(v)).ok())
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let market = row
            .get("market")
            .and_then(|v| Wire::hex_sized(Some(v), 32).ok());
        let asset_id = row
            .get("asset_id")
            .and_then(|v| Wire::uint_str(Some(v)).ok());

        if ev_type == "order" {
            if let Some(expected_owner) = owner_api_key {
                let row_owner = row.get("owner").and_then(Value::as_str);
                if row_owner != Some(expected_owner) {
                    continue;
                }
            }
            let sub = row
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_uppercase();
            let kind = match sub.as_str() {
                "PLACEMENT" => UserOrderEventKind::Placement,
                "UPDATE" => UserOrderEventKind::Update,
                "CANCELLATION" => UserOrderEventKind::Cancellation,
                _ => continue,
            };
            let oid = Wire::hex_sized(row.get("id"), 32)?;
            let matched = Wire::decimal(row.get("size_matched"), false)?;
            let price = row.get("price").and_then(|v| Wire::price(Some(v)).ok());
            out.push(ParsedUserWsEvidence {
                order_id: oid,
                kind,
                size_matched: Some(matched),
                timestamp_ms: ts_ms,
                trade_id: None,
                market,
                asset_id,
                trader_side: None,
                price,
            });
        } else if ev_type == "trade" {
            let status = row
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_uppercase();
            let kind = match status.as_str() {
                "MATCHED" => UserOrderEventKind::TradeMatched,
                "MINED" => UserOrderEventKind::TradeMined,
                "RETRYING" => UserOrderEventKind::TradeRetrying,
                "CONFIRMED" => UserOrderEventKind::TradeConfirmed,
                "FAILED" => UserOrderEventKind::TradeFailed,
                _ => continue,
            };
            let trade_id = row
                .get("id")
                .and_then(|v| Wire::text(Some(v), 128, false).ok());
            let trader_side = row
                .get("trader_side")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_ascii_uppercase())
                .filter(|s| !s.is_empty());
            let row_price = row.get("price").and_then(|v| Wire::price(Some(v)).ok());
            let row_size = row
                .get("size")
                .and_then(|v| Wire::decimal(Some(v), false).ok());

            if trader_side.as_deref() == Some("MAKER") {
                let makers = Wire::array(row.get("maker_orders"), 128)?;
                if let Some(expected_owner) = owner_api_key {
                    for maker_val in makers {
                        let leg = Wire::mapping(Some(maker_val))?;
                        if leg.get("owner").and_then(Value::as_str) != Some(expected_owner) {
                            continue;
                        }
                        let oid = Wire::hex_sized(leg.get("order_id"), 32)?;
                        let matched = match leg.get("matched_amount") {
                            Some(v) => Some(Wire::decimal(Some(v), false)?),
                            None => None,
                        };
                        let leg_price = leg
                            .get("price")
                            .and_then(|v| Wire::price(Some(v)).ok())
                            .or(row_price);
                        let leg_asset = leg
                            .get("asset_id")
                            .and_then(|v| Wire::uint_str(Some(v)).ok())
                            .or_else(|| asset_id.clone());
                        out.push(ParsedUserWsEvidence {
                            order_id: oid,
                            kind: kind.clone(),
                            size_matched: matched,
                            timestamp_ms: ts_ms,
                            trade_id: trade_id.clone(),
                            market: market.clone(),
                            asset_id: leg_asset,
                            trader_side: Some("MAKER".to_owned()),
                            price: leg_price,
                        });
                    }
                } else {
                    if makers.len() != 1 {
                        return Err(api_err("ambiguous"));
                    }
                    let leg = Wire::mapping(Some(&makers[0]))?;
                    let oid = Wire::hex_sized(leg.get("order_id"), 32)?;
                    let matched = match leg.get("matched_amount") {
                        Some(v) => Some(Wire::decimal(Some(v), false)?),
                        None => None,
                    };
                    let leg_price = leg
                        .get("price")
                        .and_then(|v| Wire::price(Some(v)).ok())
                        .or(row_price);
                    let leg_asset = leg
                        .get("asset_id")
                        .and_then(|v| Wire::uint_str(Some(v)).ok())
                        .or_else(|| asset_id.clone());
                    out.push(ParsedUserWsEvidence {
                        order_id: oid,
                        kind,
                        size_matched: matched,
                        timestamp_ms: ts_ms,
                        trade_id,
                        market,
                        asset_id: leg_asset,
                        trader_side: Some("MAKER".to_owned()),
                        price: leg_price,
                    });
                }
                continue;
            }

            if let Some(expected_owner) = owner_api_key {
                let row_owner = row.get("owner").and_then(Value::as_str);
                if row_owner != Some(expected_owner) {
                    if trader_side.is_none()
                        && let Some(makers) = row.get("maker_orders").and_then(Value::as_array)
                    {
                        if makers.len() > 128 {
                            return Err(api_err("schema"));
                        }
                        for maker_val in makers {
                            let leg = Wire::mapping(Some(maker_val))?;
                            if leg.get("owner").and_then(Value::as_str) != Some(expected_owner) {
                                continue;
                            }
                            let oid = Wire::hex_sized(leg.get("order_id"), 32)?;
                            let matched = match leg.get("matched_amount") {
                                Some(v) => Some(Wire::decimal(Some(v), false)?),
                                None => None,
                            };
                            let leg_price = leg
                                .get("price")
                                .and_then(|v| Wire::price(Some(v)).ok())
                                .or(row_price);
                            let leg_asset = leg
                                .get("asset_id")
                                .and_then(|v| Wire::uint_str(Some(v)).ok())
                                .or_else(|| asset_id.clone());
                            out.push(ParsedUserWsEvidence {
                                order_id: oid,
                                kind: kind.clone(),
                                size_matched: matched,
                                timestamp_ms: ts_ms,
                                trade_id: trade_id.clone(),
                                market: market.clone(),
                                asset_id: leg_asset,
                                trader_side: Some("MAKER".to_owned()),
                                price: leg_price,
                            });
                        }
                    }
                    continue;
                }
            }

            let direct_oid = row
                .get("order_id")
                .or_else(|| row.get("taker_order_id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
            let resolved_oid = if let Some(d) = direct_oid {
                Wire::hex_sized(Some(&Value::String(d.to_owned())), 32)?
            } else if let Some(makers) = row.get("maker_orders").and_then(Value::as_array) {
                if makers.len() != 1 {
                    return Err(api_err("ambiguous"));
                }
                let m0 = Wire::mapping(Some(&makers[0]))?;
                Wire::hex_sized(m0.get("order_id"), 32)?
            } else {
                continue;
            };
            out.push(ParsedUserWsEvidence {
                order_id: resolved_oid,
                kind,
                size_matched: row_size,
                timestamp_ms: ts_ms,
                trade_id,
                market,
                asset_id,
                trader_side,
                price: row_price,
            });
        }
    }
    Ok(out)
}

#[derive(Debug, Clone)]
pub enum MarketWsControl {
    Subscribe(Vec<String>),
    Unsubscribe(Vec<String>),
    Close,
}

#[derive(Debug, Clone)]
pub enum MarketWsInbound {
    Connected,
    PongOrAlive(Instant),
    TextFrame { raw: String, received_at: Instant },
    Disconnected,
}

/// Drive one live Market WS session with literal `"PING"` every `5s`, `10s` inbound liveness
/// timeout, and pre-allocation `MAX_WS_FRAME_BYTES` frame limits.
/// Outbound `"PING"` timestamps are never counted toward inbound liveness!
pub async fn run_market_ws_session(
    ws_url: &str,
    initial_assets: Vec<String>,
    mut control_rx: mpsc::Receiver<MarketWsControl>,
    inbound_tx: mpsc::Sender<MarketWsInbound>,
) -> Result<(), BotError> {
    let (mut ws, _) = tokio::time::timeout(
        WS_CONNECT_TIMEOUT,
        connect_async_with_config(ws_url, Some(bounded_ws_config()), true),
    )
    .await
    .map_err(|_| api_err("ws_connect_timeout"))?
    .map_err(|_| api_err("ws_connect_failed"))?;

    let init_msg = build_market_initial_subscribe(&initial_assets).to_string();
    ws.send(Message::Text(init_msg.into()))
        .await
        .map_err(|_| api_err("ws_subscribe_failed"))?;
    ws.send(Message::Text("PING".into()))
        .await
        .map_err(|_| api_err("ws_ping_failed"))?;

    let _ = inbound_tx.send(MarketWsInbound::Connected).await;
    let mut last_inbound = Instant::now();
    let mut hb = tokio::time::interval(MARKET_HEARTBEAT_INTERVAL);
    hb.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    hb.tick().await;

    loop {
        tokio::select! {
            _ = hb.tick() => {
                if last_inbound.elapsed() > MARKET_PONG_TIMEOUT {
                    let _ = ws.close(None).await;
                    let _ = inbound_tx.send(MarketWsInbound::Disconnected).await;
                    return Err(api_err("ws_pong_timeout"));
                }
                if ws.send(Message::Text("PING".into())).await.is_err() {
                    let _ = inbound_tx.send(MarketWsInbound::Disconnected).await;
                    return Err(api_err("ws_send_failed"));
                }
            }
            cmd_opt = control_rx.recv() => {
                match cmd_opt {
                    Some(MarketWsControl::Subscribe(ids)) if !ids.is_empty() => {
                        let msg = build_market_dynamic_subscribe(&ids).to_string();
                        if ws.send(Message::Text(msg.into())).await.is_err() {
                            let _ = inbound_tx.send(MarketWsInbound::Disconnected).await;
                            return Err(api_err("ws_subscribe_failed"));
                        }
                    }
                    Some(MarketWsControl::Unsubscribe(ids)) if !ids.is_empty() => {
                        let msg = build_market_dynamic_unsubscribe(&ids).to_string();
                        if ws.send(Message::Text(msg.into())).await.is_err() {
                            let _ = inbound_tx.send(MarketWsInbound::Disconnected).await;
                            return Err(api_err("ws_unsubscribe_failed"));
                        }
                    }
                    Some(MarketWsControl::Close) | None => {
                        let _ = ws.close(None).await;
                        let _ = inbound_tx.send(MarketWsInbound::Disconnected).await;
                        return Ok(());
                    }
                    _ => {}
                }
            }
            frame_opt = ws.next() => {
                match frame_opt {
                    Some(Ok(Message::Text(text))) => {
                        let now = Instant::now();
                        last_inbound = now;
                        let s: &str = text.as_ref();
                        if s.len() > MAX_WS_FRAME_BYTES {
                            let _ = ws.close(None).await;
                            let _ = inbound_tx.send(MarketWsInbound::Disconnected).await;
                            return Err(api_err("size"));
                        }
                        if s == "PING" {
                            let _ = ws.send(Message::Text("PONG".into())).await;
                            let _ = inbound_tx.send(MarketWsInbound::PongOrAlive(now)).await;
                        } else if s == "PONG" {
                            let _ = inbound_tx.send(MarketWsInbound::PongOrAlive(now)).await;
                        } else {
                            let _ = inbound_tx
                                .send(MarketWsInbound::TextFrame {
                                    raw: s.to_owned(),
                                    received_at: now,
                                })
                                .await;
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        last_inbound = Instant::now();
                        let _ = ws.send(Message::Pong(payload)).await;
                    }
                    Some(Ok(Message::Pong(_))) => {
                        let now = Instant::now();
                        last_inbound = now;
                        let _ = inbound_tx.send(MarketWsInbound::PongOrAlive(now)).await;
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                        let _ = inbound_tx.send(MarketWsInbound::Disconnected).await;
                        return Err(api_err("ws_closed"));
                    }
                    _ => {}
                }
            }
        }
    }
}

fn normalize_subscription_ids(raw: &[String]) -> Vec<String> {
    let mut seen = HashSet::with_capacity(raw.len());
    let mut out = Vec::with_capacity(raw.len());
    for item in raw {
        let trimmed = item.trim();
        if !trimmed.is_empty() && seen.insert(trimmed.to_owned()) {
            out.push(trimmed.to_owned());
        }
    }
    out
}

fn diff_subscriptions(current: &[String], desired: &[String]) -> (Vec<String>, Vec<String>) {
    let cur_set: HashSet<&str> = current.iter().map(String::as_str).collect();
    let des_set: HashSet<&str> = desired.iter().map(String::as_str).collect();
    let to_add = desired
        .iter()
        .filter(|id| !cur_set.contains(id.as_str()))
        .cloned()
        .collect();
    let to_remove = current
        .iter()
        .filter(|id| !des_set.contains(id.as_str()))
        .cloned()
        .collect();
    (to_add, to_remove)
}

async fn sleep_or_stop(duration: Duration, stop_rx: &mut watch::Receiver<bool>) -> bool {
    if *stop_rx.borrow() {
        return true;
    }
    tokio::select! {
        _ = tokio::time::sleep(duration) => *stop_rx.borrow(),
        res = stop_rx.changed() => res.is_err() || *stop_rx.borrow(),
    }
}

/// Resilient Market WS supervisor maintaining `MarketStateStore` live depth & freshness:
/// - Pre-allocation `WebSocketConfig` (`MAX_WS_FRAME_BYTES`)
/// - Exponential reconnect backoff (`1s..=30s`) resetting on healthy connect
/// - `MarketStateStore::{begin_market_stream, apply_raw_ws_frame, on_market_ws_pong, remove_subscription, end_market_stream}`
/// - Dynamic token subscribe/unsubscribe updates via `tokens_rx`
/// - `10s` `"PING"` keepalive with `20s` inbound silence timeout
pub async fn run_market_ws_supervisor(
    ws_url: &str,
    store: Arc<MarketStateStore>,
    mut tokens_rx: watch::Receiver<Vec<String>>,
    mut stop_rx: watch::Receiver<bool>,
) -> Result<(), BotError> {
    let mut backoff = WS_RECONNECT_INITIAL_BACKOFF;

    loop {
        if *stop_rx.borrow() {
            store.end_market_stream();
            return Ok(());
        }

        let mut active_tokens = normalize_subscription_ids(&tokens_rx.borrow_and_update());
        let connect_fut = tokio::time::timeout(
            WS_CONNECT_TIMEOUT,
            connect_async_with_config(ws_url, Some(bounded_ws_config()), true),
        );
        let connect_res = tokio::select! {
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    store.end_market_stream();
                    return Ok(());
                }
                continue;
            }
            res = connect_fut => res,
        };

        let mut ws = match connect_res {
            Ok(Ok((stream, _))) => stream,
            _ => {
                store.end_market_stream();
                if sleep_or_stop(backoff, &mut stop_rx).await {
                    store.end_market_stream();
                    return Ok(());
                }
                backoff = backoff.saturating_mul(2).min(WS_RECONNECT_MAX_BACKOFF);
                continue;
            }
        };

        let init_msg = build_market_initial_subscribe(&active_tokens).to_string();
        if ws.send(Message::Text(init_msg.into())).await.is_err()
            || ws.send(Message::Text("PING".into())).await.is_err()
        {
            let _ = ws.close(None).await;
            store.end_market_stream();
            if sleep_or_stop(backoff, &mut stop_rx).await {
                store.end_market_stream();
                return Ok(());
            }
            backoff = backoff.saturating_mul(2).min(WS_RECONNECT_MAX_BACKOFF);
            continue;
        }

        backoff = WS_RECONNECT_INITIAL_BACKOFF;
        let connected_at = Instant::now();
        store.begin_market_stream(&active_tokens, connected_at);
        let mut last_inbound = connected_at;
        let mut ping_interval = tokio::time::interval(SUPERVISOR_PING_INTERVAL);
        ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ping_interval.tick().await;

        loop {
            tokio::select! {
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() {
                        let _ = ws.close(None).await;
                        store.end_market_stream();
                        return Ok(());
                    }
                }
                changed = tokens_rx.changed() => {
                    if changed.is_ok() {
                        let desired = normalize_subscription_ids(&tokens_rx.borrow_and_update());
                        let (to_add, to_remove) = diff_subscriptions(&active_tokens, &desired);
                        if !to_add.is_empty() {
                            let msg = build_market_dynamic_subscribe(&to_add).to_string();
                            if ws.send(Message::Text(msg.into())).await.is_err() {
                                break;
                            }
                            store.begin_market_stream(&to_add, Instant::now());
                        }
                        if !to_remove.is_empty() {
                            let msg = build_market_dynamic_unsubscribe(&to_remove).to_string();
                            if ws.send(Message::Text(msg.into())).await.is_err() {
                                break;
                            }
                            for tid in &to_remove {
                                store.remove_subscription(tid);
                            }
                        }
                        active_tokens = desired;
                    }
                }
                _ = ping_interval.tick() => {
                    if last_inbound.elapsed() > SUPERVISOR_SILENCE_TIMEOUT {
                        let _ = ws.close(None).await;
                        break;
                    }
                    if ws.send(Message::Text("PING".into())).await.is_err() {
                        break;
                    }
                }
                frame_opt = ws.next() => {
                    match frame_opt {
                        Some(Ok(Message::Text(text))) => {
                            let now = Instant::now();
                            last_inbound = now;
                            let s: &str = text.as_ref();
                            if s.len() > MAX_WS_FRAME_BYTES {
                                let _ = ws.close(None).await;
                                break;
                            }
                            if s == "PING" {
                                store.on_market_ws_pong(now);
                                if ws.send(Message::Text("PONG".into())).await.is_err() {
                                    break;
                                }
                            } else if s == "PONG" {
                                store.on_market_ws_pong(now);
                            } else if !s.trim().is_empty()
                                && store.apply_raw_ws_frame(s.as_bytes(), now).is_err()
                            {
                                let _ = ws.close(None).await;
                                break;
                            }
                        }
                        Some(Ok(Message::Binary(bin))) => {
                            let now = Instant::now();
                            last_inbound = now;
                            if bin.len() > MAX_WS_FRAME_BYTES {
                                let _ = ws.close(None).await;
                                break;
                            }
                            if bin.as_ref() == b"PING" {
                                store.on_market_ws_pong(now);
                                if ws.send(Message::Text("PONG".into())).await.is_err() {
                                    break;
                                }
                            } else if bin.as_ref() == b"PONG" {
                                store.on_market_ws_pong(now);
                            } else if !bin.is_empty()
                                && store.apply_raw_ws_frame(bin.as_ref(), now).is_err()
                            {
                                let _ = ws.close(None).await;
                                break;
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            let now = Instant::now();
                            last_inbound = now;
                            store.on_market_ws_pong(now);
                            if ws.send(Message::Pong(payload)).await.is_err() {
                                break;
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {
                            let now = Instant::now();
                            last_inbound = now;
                            store.on_market_ws_pong(now);
                        }
                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        store.end_market_stream();
        if sleep_or_stop(backoff, &mut stop_rx).await {
            store.end_market_stream();
            return Ok(());
        }
        backoff = backoff.saturating_mul(2).min(WS_RECONNECT_MAX_BACKOFF);
    }
}

/// Resilient authenticated User WS supervisor (`wss://ws-subscriptions-clob.polymarket.com/ws/user`)
/// sending the `auth` subscribe payload, `10s` `"PING"` heartbeats, owner API-key filtering,
/// and forwarding parsed `UserOrderWsEvent` items over `events_tx` until `stop_rx` fires.
pub async fn run_user_ws_supervisor(
    ws_url: &str,
    credentials: ClobOwnerCredentials,
    markets: Vec<String>,
    events_tx: mpsc::Sender<UserOrderWsEvent>,
    stop_rx: watch::Receiver<bool>,
) -> Result<(), BotError> {
    let (_markets_tx, markets_rx) = watch::channel(markets);
    run_user_ws_supervisor_dynamic(ws_url, credentials, markets_rx, events_tx, stop_rx).await
}

/// Resilient authenticated User WS supervisor supporting live market filter updates via `markets_rx`.
pub async fn run_user_ws_supervisor_dynamic(
    ws_url: &str,
    credentials: ClobOwnerCredentials,
    mut markets_rx: watch::Receiver<Vec<String>>,
    events_tx: mpsc::Sender<UserOrderWsEvent>,
    mut stop_rx: watch::Receiver<bool>,
) -> Result<(), BotError> {
    let mut backoff = WS_RECONNECT_INITIAL_BACKOFF;

    loop {
        if *stop_rx.borrow() || events_tx.is_closed() {
            return Ok(());
        }

        let mut active_markets = normalize_subscription_ids(&markets_rx.borrow_and_update());
        let connect_fut = tokio::time::timeout(
            WS_CONNECT_TIMEOUT,
            connect_async_with_config(ws_url, Some(bounded_ws_config()), true),
        );
        let connect_res = tokio::select! {
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    return Ok(());
                }
                continue;
            }
            res = connect_fut => res,
        };

        let mut ws = match connect_res {
            Ok(Ok((stream, _))) => stream,
            _ => {
                if sleep_or_stop(backoff, &mut stop_rx).await {
                    return Ok(());
                }
                backoff = backoff.saturating_mul(2).min(WS_RECONNECT_MAX_BACKOFF);
                continue;
            }
        };

        let auth_msg = build_user_subscribe_payload(&active_markets, &credentials).to_string();
        if ws.send(Message::Text(auth_msg.into())).await.is_err()
            || ws.send(Message::Text("PING".into())).await.is_err()
        {
            let _ = ws.close(None).await;
            if sleep_or_stop(backoff, &mut stop_rx).await {
                return Ok(());
            }
            backoff = backoff.saturating_mul(2).min(WS_RECONNECT_MAX_BACKOFF);
            continue;
        }

        backoff = WS_RECONNECT_INITIAL_BACKOFF;
        let mut last_inbound = Instant::now();
        let mut ping_interval = tokio::time::interval(SUPERVISOR_PING_INTERVAL);
        ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ping_interval.tick().await;

        let mut forward_closed = false;
        loop {
            tokio::select! {
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() {
                        let _ = ws.close(None).await;
                        return Ok(());
                    }
                }
                changed = markets_rx.changed() => {
                    if changed.is_ok() {
                        let desired = normalize_subscription_ids(&markets_rx.borrow_and_update());
                        let (to_add, to_remove) = diff_subscriptions(&active_markets, &desired);
                        if !to_add.is_empty() {
                            let msg = build_user_dynamic_markets_payload(&to_add, true).to_string();
                            if ws.send(Message::Text(msg.into())).await.is_err() {
                                break;
                            }
                        }
                        if !to_remove.is_empty() {
                            let msg = build_user_dynamic_markets_payload(&to_remove, false).to_string();
                            if ws.send(Message::Text(msg.into())).await.is_err() {
                                break;
                            }
                        }
                        active_markets = desired;
                    }
                }
                _ = ping_interval.tick() => {
                    if last_inbound.elapsed() > SUPERVISOR_SILENCE_TIMEOUT {
                        let _ = ws.close(None).await;
                        break;
                    }
                    if ws.send(Message::Text("PING".into())).await.is_err() {
                        break;
                    }
                }
                frame_opt = ws.next() => {
                    match frame_opt {
                        Some(Ok(Message::Text(text))) => {
                            last_inbound = Instant::now();
                            let s: &str = text.as_ref();
                            if s.len() > MAX_WS_FRAME_BYTES {
                                let _ = ws.close(None).await;
                                break;
                            }
                            if s == "PING" {
                                if ws.send(Message::Text("PONG".into())).await.is_err() {
                                    break;
                                }
                                continue;
                            }
                            if s == "PONG" || s.trim().is_empty() {
                                continue;
                            }
                            match parse_user_ws_frame_for_owner(
                                s.as_bytes(),
                                Some(credentials.api_key()),
                            ) {
                                Ok(events) => {
                                    for ev in events {
                                        tokio::select! {
                                            send_res = events_tx.send(ev) => {
                                                if send_res.is_err() {
                                                    forward_closed = true;
                                                    break;
                                                }
                                            }
                                            changed = stop_rx.changed() => {
                                                if changed.is_err() || *stop_rx.borrow() {
                                                    let _ = ws.close(None).await;
                                                    return Ok(());
                                                }
                                            }
                                        }
                                    }
                                    if forward_closed {
                                        let _ = ws.close(None).await;
                                        return Ok(());
                                    }
                                }
                                Err(_) => {
                                    let _ = ws.close(None).await;
                                    break;
                                }
                            }
                        }
                        Some(Ok(Message::Binary(bin))) => {
                            last_inbound = Instant::now();
                            if bin.len() > MAX_WS_FRAME_BYTES {
                                let _ = ws.close(None).await;
                                break;
                            }
                            if bin.as_ref() == b"PING" {
                                if ws.send(Message::Text("PONG".into())).await.is_err() {
                                    break;
                                }
                                continue;
                            }
                            if bin.as_ref() == b"PONG" || bin.is_empty() {
                                continue;
                            }
                            match parse_user_ws_frame_for_owner(
                                bin.as_ref(),
                                Some(credentials.api_key()),
                            ) {
                                Ok(events) => {
                                    for ev in events {
                                        tokio::select! {
                                            send_res = events_tx.send(ev) => {
                                                if send_res.is_err() {
                                                    forward_closed = true;
                                                    break;
                                                }
                                            }
                                            changed = stop_rx.changed() => {
                                                if changed.is_err() || *stop_rx.borrow() {
                                                    let _ = ws.close(None).await;
                                                    return Ok(());
                                                }
                                            }
                                        }
                                    }
                                    if forward_closed {
                                        let _ = ws.close(None).await;
                                        return Ok(());
                                    }
                                }
                                Err(_) => {
                                    let _ = ws.close(None).await;
                                    break;
                                }
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            last_inbound = Instant::now();
                            if ws.send(Message::Pong(payload)).await.is_err() {
                                break;
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {
                            last_inbound = Instant::now();
                        }
                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        if sleep_or_stop(backoff, &mut stop_rx).await {
            return Ok(());
        }
        backoff = backoff.saturating_mul(2).min(WS_RECONNECT_MAX_BACKOFF);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    #[test]
    fn parses_retrying_and_maker_owner_filtered_user_ws_frames() {
        let retrying = br#"{"event_type":"trade","id":"t-1","taker_order_id":"0x1111111111111111111111111111111111111111111111111111111111111111","owner":"my-key","status":"RETRYING","trader_side":"TAKER","size":"5.25","price":"0.52","timestamp":"1765000001"}"#;
        let evs = parse_user_ws_frame_for_owner(retrying, Some("my-key")).expect("retrying");
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].kind, UserOrderEventKind::TradeRetrying);
        assert!(!evs[0].kind.is_terminal_without_rest_poll());
        assert_eq!(evs[0].size_matched, Some(Decimal::new(525, 2)));

        // Foreign taker frame where our resting limit order is one of two maker legs
        let multi_maker = br#"{"event_type":"trade","id":"t-2","taker_order_id":"0x2222222222222222222222222222222222222222222222222222222222222222","owner":"foreign-taker","status":"CONFIRMED","trader_side":"MAKER","maker_orders":[{"order_id":"0x3333333333333333333333333333333333333333333333333333333333333333","owner":"other-maker","matched_amount":"1.0","price":"0.40"},{"order_id":"0x4444444444444444444444444444444444444444444444444444444444444444","owner":"my-key","matched_amount":"2.5","price":"0.40"}],"timestamp":"1765000002"}"#;
        // Without owner filter, multi-maker is rejected as ambiguous
        assert!(parse_user_ws_frame(multi_maker).is_err());
        // With owner filter, only our maker leg is extracted
        let ours = parse_user_ws_frame_for_owner(multi_maker, Some("my-key")).expect("maker leg");
        assert_eq!(ours.len(), 1);
        assert_eq!(
            ours[0].order_id,
            "0x4444444444444444444444444444444444444444444444444444444444444444"
        );
        assert_eq!(ours[0].kind, UserOrderEventKind::TradeConfirmed);
        assert_eq!(ours[0].size_matched, Some(Decimal::new(25, 1)));
    }

    #[tokio::test]
    async fn supervisors_reconnect_and_apply_frames_over_loopback_ws() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");

        let server = tokio::spawn(async move {
            // Connection 1: accept, read subscribe + PING, send book snapshot, then drop to test reconnect
            let (tcp1, _) = listener.accept().await.expect("accept 1");
            let mut ws1 = accept_async(tcp1).await.expect("ws1");
            let _sub = ws1.next().await;
            let _ping = ws1.next().await;
            let book_frame = r#"[{"event_type":"book","asset_id":"101","market":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","bids":[{"price":"0.48","size":"10"}],"asks":[{"price":"0.52","size":"12"}],"timestamp":"1765000000000","hash":"h1"}]"#;
            ws1.send(Message::Text(book_frame.into()))
                .await
                .expect("send book");
            let _ = ws1.close(None).await;

            // Connection 2: accept reconnect, read subscribe + PING, send updated book snapshot (`0.49`), wait for close
            let (tcp2, _) = listener.accept().await.expect("accept 2");
            let mut ws2 = accept_async(tcp2).await.expect("ws2");
            let _sub2 = ws2.next().await;
            let _ping2 = ws2.next().await;
            let book_frame_2 = r#"[{"event_type":"book","asset_id":"101","market":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","bids":[{"price":"0.49","size":"11"}],"asks":[{"price":"0.52","size":"12"}],"timestamp":"1765000001000","hash":"h2"}]"#;
            ws2.send(Message::Text(book_frame_2.into()))
                .await
                .expect("send book 2");
            while let Some(Ok(msg)) = ws2.next().await {
                if msg.is_close() {
                    break;
                }
            }
        });

        let store = Arc::new(MarketStateStore::new(64, None));
        let (_tok_tx, tok_rx) = watch::channel(vec!["101".to_owned()]);
        let (stop_tx, stop_rx) = watch::channel(false);
        let ws_url = format!("ws://{addr}");
        let store_clone = Arc::clone(&store);
        let sup = tokio::spawn(async move {
            run_market_ws_supervisor(&ws_url, store_clone, tok_rx, stop_rx).await
        });

        // Wait up to 5s for reconnect + connection 2 book snapshot (`0.49`) to populate live state
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut saw_reconnected = false;
        while Instant::now() < deadline {
            if let Some(st) = store.snapshot_state("101")
                && !st.stale
                && st.best_bid == Some(Decimal::new(49, 2))
            {
                saw_reconnected = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            saw_reconnected,
            "market supervisor must reconnect and apply post-reconnect book snapshot"
        );

        stop_tx.send(true).expect("stop");
        sup.await.expect("join sup").expect("sup ok");
        server.await.expect("join server");
    }
}
