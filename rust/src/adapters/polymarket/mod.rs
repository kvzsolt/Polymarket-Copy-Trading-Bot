//! Project-owned, zero-SDK, zero-CCXT direct Polymarket protocol clients:
//! - `wire`: strict duplicate-key-rejecting JSON & Decimal/uint/hex validators + `PageGuard`
//! - `transport`: split execution vs read `reqwest` pools, streaming byte caps, ambiguity safety
//! - `clob`: public & L1/L2 authenticated CLOB REST client (orders, books, cancels, trades, fees, heartbeats)
//! - `gamma`: Gamma market discovery, metadata & conserved payout resolution (`v1` & `v2`)
//! - `data`: Data API `/v2/*` cursor-only analytics & `/v2/status` freshness probe
//! - `relayer`: Relayer v2 (`WALLET-CREATE`, `WALLET` `Batch`, `/deployed`, transaction lookup)
//! - `settlement`: `PolygonSettlementReader` JSON-RPC CTF/receipt verifier & `PolymarketSettlementGateway`
//! - `ws_clients`: Market WS & User WS bounded supervisors (`WebSocketConfig`, `10s` PING/PONG)
//! - `gateway`: `ClobGateway` trait, `DirectClobGateway`, and `PaperExecutionGateway`

pub mod clob;
pub mod data;
pub mod gamma;
pub mod gateway;
pub mod relayer;
pub mod settlement;
pub mod transport;
pub mod wire;
pub mod ws_clients;
