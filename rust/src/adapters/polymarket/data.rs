//! Direct Polymarket Data API v2 client (`https://data-api.polymarket.com/v2`) with strict
//! cursor-only pagination (`offset` forbidden, `limit` omitted on cursor continuation),
//! `/v2/status` freshness probing, `/v2/activity`, `/v2/closed-positions`, and dust-inclusive
//! `filter_type=TOKENS&include_archived=true` holdings discovery.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::adapters::polymarket::transport::{
    PolymarketHttpTransport, PolymarketService, RequestAuth,
};
use crate::adapters::polymarket::wire::{Page, PageGuard, Wire, api_err};
use crate::domain::contracts::POLYGON_CHAIN_ID;
use crate::error::BotError;
use crate::math::units::OrderSide;

pub const POSITION_STATES: &[&str] = &[
    "OPEN",
    "REDEEMABLE",
    "REDEEMABLE_LOST",
    "MERGEABLE",
    "CLOSED",
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataPosition {
    pub wallet: String,
    pub token_id: String,
    pub condition_id: String,
    pub current_size: Decimal,
    pub average_price: Decimal,
    pub entry_cost_usdc: Decimal,
    pub entry_fees_usdc: Decimal,
    pub total_cost_usdc: Decimal,
    pub status: String,
    pub redeemable: bool,
    pub mergeable: bool,
}

impl DataPosition {
    pub fn from_wire(val: &Value) -> Result<Self, BotError> {
        let row = Wire::mapping(Some(val))?;
        Ok(Self {
            wallet: Wire::hex_sized(row.get("proxy_wallet"), 20)?,
            token_id: Wire::uint_str(row.get("token_id"))?,
            condition_id: Wire::hex_sized(row.get("condition_id"), 32)?,
            current_size: Wire::decimal(row.get("current_size"), false)?,
            average_price: Wire::price(row.get("avg_price"))?,
            entry_cost_usdc: Wire::decimal(row.get("entry_cost_usdc"), false)?,
            entry_fees_usdc: Wire::decimal(row.get("entry_fees_usdc"), false)?,
            total_cost_usdc: Wire::decimal(row.get("total_cost_usdc"), false)?,
            status: Wire::choice(row.get("status"), POSITION_STATES)?.to_owned(),
            redeemable: Wire::boolean(row.get("redeemable"))?,
            mergeable: Wire::boolean(row.get("mergeable"))?,
        })
    }
}

/// Dust-inclusive token holding returned by `GET /v2/positions?status=OPEN&filter_type=TOKENS&include_archived=true`
///.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataTokenPosition {
    pub wallet: String,
    pub token_id: String,
    pub opposite_token_id: Option<String>,
    pub condition_id: Option<String>,
    pub outcome_index: Option<u8>,
    pub negative_risk: Option<bool>,
    pub current_size: Decimal,
    pub current_price: Option<Decimal>,
    pub current_value: Option<Decimal>,
    pub average_price: Option<Decimal>,
    pub redeemable: Option<bool>,
    pub title: String,
}

impl DataTokenPosition {
    pub fn from_wire(val: &Value) -> Result<Self, BotError> {
        let row = Wire::mapping(Some(val))?;
        let wallet = Wire::hex_sized(
            row.get("proxy_wallet").or_else(|| row.get("proxyWallet")),
            20,
        )?;
        let token_id = Wire::uint_str(row.get("token_id").or_else(|| row.get("asset")))?;
        if token_id == "0" {
            return Err(api_err("schema"));
        }
        let opposite_token_id = match row
            .get("opposite_token_id")
            .or_else(|| row.get("oppositeAsset"))
        {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if s.is_empty() => None,
            Some(v) => Some(Wire::uint_str(Some(v))?),
        };
        let condition_id = match row.get("condition_id").or_else(|| row.get("conditionId")) {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if s.is_empty() => None,
            Some(v) => Some(Wire::hex_sized(Some(v), 32)?),
        };
        let outcome_index = match row.get("outcome_index").or_else(|| row.get("outcomeIndex")) {
            None | Some(Value::Null) => None,
            Some(v) => {
                let idx = Wire::integer_u64(Some(v), 1)?;
                Some(idx as u8)
            }
        };
        let negative_risk = match row.get("negative_risk").or_else(|| row.get("negativeRisk")) {
            None | Some(Value::Null) => None,
            Some(v) => Some(Wire::boolean(Some(v))?),
        };
        let current_size =
            Wire::decimal(row.get("current_size").or_else(|| row.get("size")), false)?;
        let current_price = match row.get("current_price").or_else(|| row.get("curPrice")) {
            None | Some(Value::Null) => None,
            Some(v) => Some(Wire::price(Some(v))?),
        };
        let current_value = match row.get("current_value").or_else(|| row.get("currentValue")) {
            None | Some(Value::Null) => None,
            Some(v) => Some(Wire::decimal(Some(v), false)?),
        };
        let average_price = match row.get("avg_price").or_else(|| row.get("avgPrice")) {
            None | Some(Value::Null) => None,
            Some(v) => Some(Wire::price(Some(v))?),
        };
        let redeemable = match row.get("redeemable") {
            None | Some(Value::Null) => None,
            Some(v) => Some(Wire::boolean(Some(v))?),
        };
        let title = row
            .get("title")
            .and_then(Value::as_str)
            .map(|s| {
                s.chars()
                    .filter(|c| !c.is_control())
                    .take(200)
                    .collect::<String>()
            })
            .unwrap_or_default();

        Ok(Self {
            wallet,
            token_id,
            opposite_token_id,
            condition_id,
            outcome_index,
            negative_risk,
            current_size,
            current_price,
            current_value,
            average_price,
            redeemable,
            title,
        })
    }
}

/// Closed position projection returned by `GET /v2/closed-positions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataClosedPosition {
    pub wallet: String,
    pub token_id: String,
    pub condition_id: String,
    pub current_size: Decimal,
    pub total_size: Option<Decimal>,
    pub average_price: Option<Decimal>,
    pub realized_pnl: Option<Decimal>,
    pub timestamp: Option<u64>,
}

impl DataClosedPosition {
    pub fn from_wire(val: &Value) -> Result<Self, BotError> {
        let row = Wire::mapping(Some(val))?;
        let wallet = Wire::hex_sized(
            row.get("proxy_wallet").or_else(|| row.get("proxyWallet")),
            20,
        )?;
        let token_id = Wire::uint_str(row.get("token_id").or_else(|| row.get("asset")))?;
        if token_id == "0" {
            return Err(api_err("schema"));
        }
        let condition_id = Wire::hex_sized(
            row.get("condition_id").or_else(|| row.get("conditionId")),
            32,
        )?;
        let current_size = match row.get("current_size") {
            None | Some(Value::Null) => Decimal::ZERO,
            Some(v) => Wire::decimal(Some(v), false)?,
        };
        let total_size = match row.get("total_size").or_else(|| row.get("totalBought")) {
            None | Some(Value::Null) => None,
            Some(v) => Some(Wire::decimal(Some(v), false)?),
        };
        let average_price = match row.get("avg_price").or_else(|| row.get("avgPrice")) {
            None | Some(Value::Null) => None,
            Some(v) => Some(Wire::price(Some(v))?),
        };
        let realized_pnl = match row.get("realized_pnl").or_else(|| row.get("realizedPnl")) {
            None | Some(Value::Null) => None,
            Some(v) => Some(Wire::decimal(Some(v), true)?),
        };
        let timestamp = match row.get("last_event_at").or_else(|| row.get("timestamp")) {
            None | Some(Value::Null) => None,
            Some(v) => Some(Wire::integer_u64(Some(v), 1_000_000_000_000)?),
        };
        Ok(Self {
            wallet,
            token_id,
            condition_id,
            current_size,
            total_size,
            average_price,
            realized_pnl,
            timestamp,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DataTrade {
    pub wallet: String,
    pub token_id: String,
    pub condition_id: String,
    pub transaction_hash: String,
    pub side: OrderSide,
    pub size: Decimal,
    pub price: Decimal,
    pub timestamp: u64,
}

impl DataTrade {
    pub fn from_wire(val: &Value) -> Result<Self, BotError> {
        let row = Wire::mapping(Some(val))?;
        let side_s = Wire::choice(row.get("side"), &["BUY", "SELL"])?;
        Ok(Self {
            wallet: Wire::hex_sized(row.get("proxy_wallet"), 20)?,
            token_id: Wire::uint_str(row.get("token_id"))?,
            condition_id: Wire::hex_sized(row.get("condition_id"), 32)?,
            transaction_hash: Wire::hex_sized(row.get("transaction_hash"), 32)?,
            side: if side_s == "BUY" {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            },
            size: Wire::decimal(row.get("size"), false)?,
            price: Wire::price(row.get("price"))?,
            timestamp: Wire::integer_u64(row.get("timestamp"), i64::MAX as u64)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DataActivityRow {
    pub activity_type: String,
    pub wallet: String,
    pub token_id: Option<String>,
    pub condition_id: Option<String>,
    pub side: Option<OrderSide>,
    pub size: Option<Decimal>,
    pub usdc_size: Option<Decimal>,
    pub price: Option<Decimal>,
    pub timestamp: u64,
    pub transaction_hash: Option<String>,
}

impl DataActivityRow {
    pub fn from_wire(val: &Value) -> Result<Self, BotError> {
        let row = Wire::mapping(Some(val))?;
        let activity_type = Wire::text(row.get("type"), 64, false)?;
        let wallet = Wire::hex_sized(
            row.get("proxy_wallet").or_else(|| row.get("proxyWallet")),
            20,
        )?;
        let token_id = match row.get("token_id").or_else(|| row.get("asset")) {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if s.is_empty() => None,
            Some(v) => Some(Wire::uint_str(Some(v))?),
        };
        let condition_id = match row.get("condition_id").or_else(|| row.get("conditionId")) {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if s.is_empty() => None,
            Some(v) => Some(Wire::hex_sized(Some(v), 32)?),
        };
        let side = match row.get("side") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if s.is_empty() => None,
            Some(v) => {
                let ss = Wire::choice(Some(v), &["BUY", "SELL"])?;
                Some(if ss == "BUY" {
                    OrderSide::Buy
                } else {
                    OrderSide::Sell
                })
            }
        };
        let size = match row.get("size") {
            None | Some(Value::Null) => None,
            Some(v) => Some(Wire::decimal(Some(v), false)?),
        };
        let usdc_size = match row.get("usdc_size").or_else(|| row.get("usdcSize")) {
            None | Some(Value::Null) => None,
            Some(v) => Some(Wire::decimal(Some(v), false)?),
        };
        let price = match row.get("price") {
            None | Some(Value::Null) => None,
            Some(v) => Some(Wire::price(Some(v))?),
        };
        let timestamp = Wire::integer_u64(row.get("timestamp"), 1_000_000_000_000)?;
        let transaction_hash = match row
            .get("transaction_hash")
            .or_else(|| row.get("transactionHash"))
        {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if s.is_empty() => None,
            Some(v) => Some(Wire::hex_sized(Some(v), 32)?),
        };

        Ok(Self {
            activity_type,
            wallet,
            token_id,
            condition_id,
            side,
            size,
            usdc_size,
            price,
            timestamp,
            transaction_hash,
        })
    }
}

/// Fail-closed policy bounds for `GET /v2/status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataApiFreshnessLimits {
    pub max_snapshot_age_seconds: u64,
    pub max_serving_lag_seconds: u64,
    pub max_ingestion_gap_blocks: u64,
}

impl Default for DataApiFreshnessLimits {
    fn default() -> Self {
        Self {
            max_snapshot_age_seconds: 60,
            max_serving_lag_seconds: 120,
            max_ingestion_gap_blocks: 64,
        }
    }
}

/// Evaluated Data API `/v2/status` freshness projection (`DataApiFreshnessResult`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataApiFreshnessResult {
    pub ready: bool,
    pub reason: String,
    pub snapshot_age_seconds: Option<u64>,
    pub serving_lag_seconds: Option<u64>,
    pub ingestion_gap_blocks: Option<u64>,
    /// Conservative UTC watermark up to which Data API serving projections are proven current
    /// (present only when `ready == true`, accounting for status snapshot age, worst serving lag,
    /// ingestion cursor block gap at ~2s/block, and clock-skew tolerance).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub projected_through: Option<DateTime<Utc>>,
}

#[derive(Clone)]
pub struct PolymarketDataClient {
    transport: PolymarketHttpTransport,
}

impl PolymarketDataClient {
    pub fn new(transport: PolymarketHttpTransport) -> Self {
        Self { transport }
    }

    fn decode_v2_page(
        val: &Value,
        limit: usize,
    ) -> Result<(&Vec<Value>, Option<String>), BotError> {
        let env = Wire::mapping(Some(val))?;
        let rows = Wire::array(env.get("data"), limit)?;
        let pag = Wire::mapping(env.get("pagination"))?;
        if let Some(served_lim_v) = pag.get("limit") {
            let served_lim = Wire::integer_u64(Some(served_lim_v), 1000)? as usize;
            if rows.len() > served_lim || served_lim > limit {
                return Err(api_err("schema"));
            }
        }
        let next_cursor = Wire::cursor(pag.get("next_cursor").or_else(|| pag.get("nextCursor")))?;
        let has_more = Wire::boolean(pag.get("has_more").or_else(|| pag.get("hasMore")))?;
        if has_more != next_cursor.is_some() {
            return Err(api_err("schema"));
        }
        Ok((rows, next_cursor))
    }

    /// Probe `GET /v2/status` and validate snapshot age, projection lag (`activity_feed`,
    /// `custody_balances`), Polygon `chain_id == 137`, and ingestion block gap.
    pub async fn get_status(
        &self,
        now: DateTime<Utc>,
        limits: &DataApiFreshnessLimits,
    ) -> Result<DataApiFreshnessResult, BotError> {
        if limits.max_snapshot_age_seconds == 0
            || limits.max_serving_lag_seconds == 0
            || limits.max_ingestion_gap_blocks == 0
        {
            return Err(api_err("input"));
        }
        let val = self
            .transport
            .get_json(
                PolymarketService::Data,
                "/v2/status",
                &[],
                RequestAuth::None,
                false,
            )
            .await?;
        evaluate_v2_status(&val, now, limits)
    }

    /// Sanitized startup/health wrapper returning `ready = false, reason = "freshness_unavailable"`
    /// on any transport or schema failure (`DataApiFreshnessProbe.check`).
    pub async fn check_freshness(
        &self,
        now: DateTime<Utc>,
        limits: &DataApiFreshnessLimits,
    ) -> DataApiFreshnessResult {
        match self.get_status(now, limits).await {
            Ok(res) => res,
            Err(_) => DataApiFreshnessResult {
                ready: false,
                reason: "freshness_unavailable".to_owned(),
                snapshot_age_seconds: None,
                serving_lag_seconds: None,
                ingestion_gap_blocks: None,
                projected_through: None,
            },
        }
    }

    pub async fn positions_page(
        &self,
        user: &str,
        status: &str,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<Page<DataPosition>, BotError> {
        if !(1..=1000).contains(&limit) {
            return Err(api_err("input"));
        }
        let u = Wire::hex_sized(Some(&Value::String(user.to_owned())), 20)?;
        let st = Wire::choice(Some(&Value::String(status.to_owned())), POSITION_STATES)?;
        let lim_s = limit.to_string();
        let mut q = vec![("user", u.as_str()), ("status", st)];
        // Without this a won position disappears from the answer once its market is archived,
        // although it still waits to be redeemed.
        if st != "CLOSED" {
            q.push(("include_archived", "true"));
        }
        if let Some(cur) = cursor {
            if cur.is_empty() || cur.len() > 4096 {
                return Err(api_err("input"));
            }
            q.push(("cursor", cur));
        } else {
            q.push(("limit", lim_s.as_str()));
        }

        let val = self
            .transport
            .get_json(
                PolymarketService::Data,
                "/v2/positions",
                &q,
                RequestAuth::None,
                false,
            )
            .await?;
        let (rows, next_cursor) = Self::decode_v2_page(&val, limit)?;
        let mut items = Vec::with_capacity(rows.len());
        for r in rows {
            let p = DataPosition::from_wire(r)?;
            if !p.wallet.eq_ignore_ascii_case(&u) {
                return Err(api_err("schema"));
            }
            items.push(p);
        }
        Ok(Page { items, next_cursor })
    }

    pub async fn list_positions(
        &self,
        user: &str,
        status: &str,
        limit: usize,
        max_pages: usize,
    ) -> Result<Vec<DataPosition>, BotError> {
        let mut guard = PageGuard::new(max_pages)?;
        let mut cursor: Option<String> = None;
        let mut out = Vec::new();
        for _ in 0..max_pages {
            let page = self
                .positions_page(user, status, limit, cursor.as_deref())
                .await?;
            guard.observe(
                page.items
                    .iter()
                    .map(|p| (p.wallet.to_ascii_lowercase(), p.token_id.clone())),
                page.next_cursor.as_deref(),
            )?;
            out.extend(page.items);
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => return Ok(out),
            }
        }
        Err(api_err("page_limit"))
    }

    /// Read one page of dust-inclusive `OPEN` token holdings (`filter_type=TOKENS`, `filter_amount=0`,
    /// `include_archived=true`).
    pub async fn token_positions_page(
        &self,
        user: &str,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<Page<DataTokenPosition>, BotError> {
        if !(1..=1000).contains(&limit) {
            return Err(api_err("input"));
        }
        let u = Wire::hex_sized(Some(&Value::String(user.to_owned())), 20)?;
        let lim_s = limit.to_string();
        let mut q = vec![
            ("user", u.as_str()),
            ("status", "OPEN"),
            ("filter_type", "TOKENS"),
            ("filter_amount", "0"),
            ("include_archived", "true"),
            ("limit", lim_s.as_str()),
        ];
        if let Some(cur) = cursor {
            if cur.is_empty() || cur.len() > 4096 {
                return Err(api_err("input"));
            }
            q.push(("cursor", cur));
        }

        let val = self
            .transport
            .get_json(
                PolymarketService::Data,
                "/v2/positions",
                &q,
                RequestAuth::None,
                false,
            )
            .await?;
        let (rows, next_cursor) = Self::decode_v2_page(&val, limit)?;
        let mut items = Vec::with_capacity(rows.len());
        for r in rows {
            let p = DataTokenPosition::from_wire(r)?;
            if !p.wallet.eq_ignore_ascii_case(&u) {
                return Err(api_err("schema"));
            }
            items.push(p);
        }
        Ok(Page { items, next_cursor })
    }

    /// List complete dust-inclusive token holdings (`filter_type=TOKENS`, `include_archived=true`),
    /// enforcing unique `token_id` and non-repeating cursors across up to `max_pages` (`1..=50`).
    pub async fn list_token_positions(
        &self,
        user: &str,
        limit: usize,
        max_pages: usize,
    ) -> Result<Vec<DataTokenPosition>, BotError> {
        if !(1..=50).contains(&max_pages) {
            return Err(api_err("input"));
        }
        let mut seen_tokens: HashSet<String> = HashSet::new();
        let mut seen_cursors: HashSet<String> = HashSet::new();
        let mut cursor: Option<String> = None;
        let mut out = Vec::new();

        for _ in 0..max_pages {
            let page = self
                .token_positions_page(user, limit, cursor.as_deref())
                .await?;
            for item in page.items {
                if !seen_tokens.insert(item.token_id.clone()) {
                    return Err(api_err("duplicate"));
                }
                out.push(item);
            }
            match page.next_cursor {
                None => return Ok(out),
                Some(next) => {
                    if !seen_cursors.insert(next.clone()) {
                        return Err(api_err("cursor"));
                    }
                    cursor = Some(next);
                }
            }
        }
        Err(api_err("page_limit"))
    }

    /// Read one page of `GET /v2/closed-positions` (`DataClosedPosition`).
    pub async fn closed_positions_page(
        &self,
        user: &str,
        start_ts: Option<u64>,
        end_ts: Option<u64>,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<Page<DataClosedPosition>, BotError> {
        if !(1..=1000).contains(&limit) {
            return Err(api_err("input"));
        }
        if let (Some(s), Some(e)) = (start_ts, end_ts)
            && s > e
        {
            return Err(api_err("input"));
        }
        let u = Wire::hex_sized(Some(&Value::String(user.to_owned())), 20)?;
        let lim_s = limit.to_string();
        let start_s = start_ts.map(|v| v.to_string());
        let end_s = end_ts.map(|v| v.to_string());

        let mut q = vec![
            ("user", u.as_str()),
            ("sort_by", "TIMESTAMP"),
            ("sort_direction", "DESC"),
        ];
        if let Some(ref s) = start_s {
            q.push(("start", s.as_str()));
        }
        if let Some(ref e) = end_s {
            q.push(("end", e.as_str()));
        }
        if let Some(cur) = cursor {
            if cur.is_empty() || cur.len() > 4096 {
                return Err(api_err("input"));
            }
            q.push(("cursor", cur));
        } else {
            q.push(("limit", lim_s.as_str()));
        }

        let val = self
            .transport
            .get_json(
                PolymarketService::Data,
                "/v2/closed-positions",
                &q,
                RequestAuth::None,
                false,
            )
            .await?;

        let (rows, next_cursor) = if let Value::Array(arr) = &val {
            if arr.len() > limit {
                return Err(api_err("schema"));
            }
            (arr, None)
        } else {
            Self::decode_v2_page(&val, limit)?
        };
        let mut items = Vec::with_capacity(rows.len());
        for r in rows {
            let p = DataClosedPosition::from_wire(r)?;
            if !p.wallet.eq_ignore_ascii_case(&u) {
                return Err(api_err("schema"));
            }
            items.push(p);
        }
        Ok(Page { items, next_cursor })
    }

    /// List closed positions (`GET /v2/closed-positions`) across up to `max_pages` (`1..=20`).
    pub async fn list_closed_positions(
        &self,
        user: &str,
        start_ts: Option<u64>,
        end_ts: Option<u64>,
        limit: usize,
        max_pages: usize,
    ) -> Result<Vec<DataClosedPosition>, BotError> {
        let mut guard = PageGuard::new(max_pages)?;
        let mut cursor: Option<String> = None;
        let mut out = Vec::new();
        for _ in 0..max_pages {
            let page = self
                .closed_positions_page(user, start_ts, end_ts, limit, cursor.as_deref())
                .await?;
            guard.observe(
                page.items.iter().map(|p| {
                    (
                        p.wallet.to_ascii_lowercase(),
                        p.token_id.clone(),
                        p.timestamp,
                    )
                }),
                page.next_cursor.as_deref(),
            )?;
            out.extend(page.items);
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => return Ok(out),
            }
        }
        Err(api_err("page_limit"))
    }

    /// Read one page of `GET /v2/activity` (`DataActivityRow`).
    pub async fn activity_page(
        &self,
        user: &str,
        activity_type: Option<&str>,
        start_ts: Option<u64>,
        end_ts: Option<u64>,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<Page<DataActivityRow>, BotError> {
        if !(1..=1000).contains(&limit) {
            return Err(api_err("input"));
        }
        if let (Some(s), Some(e)) = (start_ts, end_ts)
            && s > e
        {
            return Err(api_err("input"));
        }
        let u = Wire::hex_sized(Some(&Value::String(user.to_owned())), 20)?;
        let lim_s = limit.to_string();
        let start_s = start_ts.map(|v| v.to_string());
        let end_s = end_ts.map(|v| v.to_string());

        let mut q = vec![
            ("user", u.as_str()),
            ("sort_by", "TIMESTAMP"),
            ("sort_direction", "DESC"),
        ];
        if let Some(t) = activity_type {
            if t.is_empty() || t.len() > 64 {
                return Err(api_err("input"));
            }
            q.push(("type", t));
        }
        if let Some(ref s) = start_s {
            q.push(("start", s.as_str()));
        }
        if let Some(ref e) = end_s {
            q.push(("end", e.as_str()));
        }
        if let Some(cur) = cursor {
            if cur.is_empty() || cur.len() > 4096 {
                return Err(api_err("input"));
            }
            q.push(("cursor", cur));
        } else {
            q.push(("limit", lim_s.as_str()));
        }

        let val = self
            .transport
            .get_json(
                PolymarketService::Data,
                "/v2/activity",
                &q,
                RequestAuth::None,
                false,
            )
            .await?;

        let (rows, next_cursor) = if let Value::Array(arr) = &val {
            if arr.len() > limit {
                return Err(api_err("schema"));
            }
            (arr, None)
        } else {
            Self::decode_v2_page(&val, limit)?
        };
        let mut items = Vec::with_capacity(rows.len());
        for r in rows {
            let act = DataActivityRow::from_wire(r)?;
            if !act.wallet.eq_ignore_ascii_case(&u) {
                return Err(api_err("schema"));
            }
            if let Some(expected_type) = activity_type
                && !act.activity_type.eq_ignore_ascii_case(expected_type)
            {
                return Err(api_err("schema"));
            }
            items.push(act);
        }
        Ok(Page { items, next_cursor })
    }

    /// List activity rows (`GET /v2/activity`) across up to `max_pages` (`1..=20`).
    pub async fn list_activity(
        &self,
        user: &str,
        activity_type: Option<&str>,
        start_ts: Option<u64>,
        end_ts: Option<u64>,
        limit: usize,
        max_pages: usize,
    ) -> Result<Vec<DataActivityRow>, BotError> {
        let mut guard = PageGuard::new(max_pages)?;
        let mut cursor: Option<String> = None;
        let mut out = Vec::new();
        for _ in 0..max_pages {
            let page = self
                .activity_page(
                    user,
                    activity_type,
                    start_ts,
                    end_ts,
                    limit,
                    cursor.as_deref(),
                )
                .await?;
            guard.observe(
                page.items
                    .iter()
                    .enumerate()
                    .map(|(idx, row)| (row.clone(), out.len() + idx)),
                page.next_cursor.as_deref(),
            )?;
            out.extend(page.items);
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => return Ok(out),
            }
        }
        Err(api_err("page_limit"))
    }

    pub async fn trades_page(
        &self,
        user: &str,
        limit: usize,
        cursor: Option<&str>,
        taker_only: bool,
    ) -> Result<Page<DataTrade>, BotError> {
        if !(1..=1000).contains(&limit) {
            return Err(api_err("input"));
        }
        let u = Wire::hex_sized(Some(&Value::String(user.to_owned())), 20)?;
        let lim_s = limit.to_string();
        let taker_s = if taker_only { "true" } else { "false" };
        let mut q = vec![("user", u.as_str()), ("taker_only", taker_s)];
        if let Some(cur) = cursor {
            if cur.is_empty() || cur.len() > 4096 {
                return Err(api_err("input"));
            }
            q.push(("cursor", cur));
        } else {
            q.push(("limit", lim_s.as_str()));
        }

        let val = self
            .transport
            .get_json(
                PolymarketService::Data,
                "/v2/trades",
                &q,
                RequestAuth::None,
                false,
            )
            .await?;
        let (rows, next_cursor) = Self::decode_v2_page(&val, limit)?;
        let mut items = Vec::with_capacity(rows.len());
        for r in rows {
            let t = DataTrade::from_wire(r)?;
            if !t.wallet.eq_ignore_ascii_case(&u) {
                return Err(api_err("schema"));
            }
            items.push(t);
        }
        Ok(Page { items, next_cursor })
    }

    pub async fn list_trades(
        &self,
        user: &str,
        limit: usize,
        max_pages: usize,
        taker_only: bool,
    ) -> Result<Vec<DataTrade>, BotError> {
        let mut guard = PageGuard::new(max_pages)?;
        let mut cursor: Option<String> = None;
        let mut out = Vec::new();
        for _ in 0..max_pages {
            let page = self
                .trades_page(user, limit, cursor.as_deref(), taker_only)
                .await?;
            guard.observe(page.items.iter().cloned(), page.next_cursor.as_deref())?;
            out.extend(page.items);
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => return Ok(out),
            }
        }
        Err(api_err("page_limit"))
    }
}

fn evaluate_v2_status(
    payload: &Value,
    now: DateTime<Utc>,
    limits: &DataApiFreshnessLimits,
) -> Result<DataApiFreshnessResult, BotError> {
    let root = Wire::mapping(Some(payload))?;
    let data = Wire::mapping(root.get("data"))?;
    let reported_age = Wire::integer_u64(data.get("age_seconds"), u32::MAX as u64)?;
    let computed_raw = Wire::text(data.get("computed_at"), 64, false)?;
    let computed_at = DateTime::parse_from_rfc3339(&computed_raw)
        .map_err(|_| api_err("schema"))?
        .with_timezone(&Utc);

    let elapsed_ms = (now - computed_at).num_milliseconds();
    if elapsed_ms < -5_000 {
        return Err(api_err("schema"));
    }
    let ceil_elapsed_secs = if elapsed_ms <= 0 {
        0u64
    } else {
        (elapsed_ms as u64).div_ceil(1_000)
    };
    let effective_age = reported_age.max(ceil_elapsed_secs);

    let serving = Wire::mapping(data.get("serving"))?;
    let lag_seconds = Wire::integer_u64(serving.get("lag_seconds"), u32::MAX as u64)?;
    let mechanisms = Wire::array(serving.get("mechanisms"), 64)?;
    if mechanisms.is_empty() {
        return Err(api_err("schema"));
    }
    let mut observed: HashMap<String, u64> = HashMap::with_capacity(mechanisms.len());
    let mut max_mech_age = 0u64;
    for item in mechanisms {
        let m_row = Wire::mapping(Some(item))?;
        let name = Wire::text(m_row.get("name"), 128, false)?;
        let m_age = Wire::integer_u64(m_row.get("age_seconds"), u32::MAX as u64)?;
        if observed.insert(name, m_age).is_some() {
            return Err(api_err("schema"));
        }
        max_mech_age = max_mech_age.max(m_age);
    }
    if !observed.contains_key("activity_feed") || !observed.contains_key("custody_balances") {
        return Err(api_err("schema"));
    }
    let worst = Wire::text(serving.get("worst"), 128, false)?;
    if lag_seconds != max_mech_age || observed.get(&worst).copied() != Some(lag_seconds) {
        return Err(api_err("schema"));
    }

    let ingestion = Wire::mapping(data.get("ingestion"))?;
    let chain_id = Wire::integer_u64(ingestion.get("chain_id"), u64::MAX)?;
    if chain_id != POLYGON_CHAIN_ID {
        return Err(api_err("schema"));
    }
    let cursors = Wire::integer_u64(ingestion.get("cursors"), 10_000)?;
    if cursors == 0 {
        return Err(api_err("schema"));
    }
    let min_block = Wire::integer_u64(ingestion.get("min_synced_block"), u64::MAX)?;
    let max_block = Wire::integer_u64(ingestion.get("max_synced_block"), u64::MAX)?;
    if max_block < min_block {
        return Err(api_err("schema"));
    }
    let gap = max_block - min_block;

    let reason = if effective_age > limits.max_snapshot_age_seconds {
        "freshness_snapshot_stale"
    } else if effective_age.saturating_add(lag_seconds) > limits.max_serving_lag_seconds {
        "serving_projection_stale"
    } else if gap > limits.max_ingestion_gap_blocks {
        "ingestion_cursor_lag"
    } else {
        "freshness_observed"
    };

    let ready = reason == "freshness_observed";
    let projected_through = if ready {
        // Polygon averages ~2s/block; add 5s clock-skew margin matching the -5s future check above.
        let block_lag_secs = gap.saturating_mul(2);
        let conservative_lag = lag_seconds.saturating_add(block_lag_secs).saturating_add(5);
        let status_anchor = computed_at
            .min(now - chrono::Duration::seconds(i64::try_from(effective_age).unwrap_or(i64::MAX)));
        Some(
            status_anchor
                - chrono::Duration::seconds(i64::try_from(conservative_lag).unwrap_or(i64::MAX)),
        )
    } else {
        None
    };

    Ok(DataApiFreshnessResult {
        ready,
        reason: reason.to_owned(),
        snapshot_age_seconds: Some(effective_age),
        serving_lag_seconds: Some(lag_seconds),
        ingestion_gap_blocks: Some(gap),
        projected_through,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::StatusCode;
    use axum::routing::get;
    use tokio::net::TcpListener;

    use crate::adapters::polymarket::transport::{PolymarketOrigins, RequestBudget};

    #[tokio::test]
    async fn data_v2_status_activity_closed_and_token_positions_parse_cleanly() {
        let app = Router::new()
            .route(
                "/v2/status",
                get(|| async move {
                    (
                        StatusCode::OK,
                        [("content-type", "application/json")],
                        serde_json::json!({
                            "data": {
                                "computed_at": "2026-12-07T05:00:00Z",
                                "age_seconds": 3,
                                "serving": {
                                    "lag_seconds": 2,
                                    "worst": "activity_feed",
                                    "mechanisms": [
                                        {"name": "activity_feed", "age_seconds": 2},
                                        {"name": "custody_balances", "age_seconds": 1}
                                    ]
                                },
                                "ingestion": {
                                    "chain_id": 137,
                                    "cursors": 4,
                                    "min_synced_block": 65_000_000,
                                    "max_synced_block": 65_000_002
                                }
                            }
                        })
                        .to_string(),
                    )
                }),
            )
            .route(
                "/v2/activity",
                get(|| async move {
                    (
                        StatusCode::OK,
                        [("content-type", "application/json")],
                        serde_json::json!({
                            "data": [{
                                "proxy_wallet": "0x1111111111111111111111111111111111111111",
                                "type": "REDEEM",
                                "condition_id": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                "asset": "1001",
                                "timestamp": 1_765_000_000u64,
                                "transaction_hash": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                                "size": "12.5",
                                "usdc_size": "12.5"
                            }],
                            "pagination": {"has_more": false, "next_cursor": null}
                        })
                        .to_string(),
                    )
                }),
            )
            .route(
                "/v2/closed-positions",
                get(|| async move {
                    (
                        StatusCode::OK,
                        [("content-type", "application/json")],
                        serde_json::json!({
                            "data": [{
                                "proxy_wallet": "0x1111111111111111111111111111111111111111",
                                "asset": "1001",
                                "condition_id": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                "total_size": "10",
                                "realized_pnl": "4.5",
                                "avg_price": "0.55"
                            }],
                            "pagination": {"has_more": false, "next_cursor": null}
                        })
                        .to_string(),
                    )
                }),
            )
            .route(
                "/v2/positions",
                get(|| async move {
                    (
                        StatusCode::OK,
                        [("content-type", "application/json")],
                        serde_json::json!({
                            "data": [{
                                "proxy_wallet": "0x1111111111111111111111111111111111111111",
                                "asset": "1001",
                                "condition_id": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                "size": "0.0005",
                                "current_price": "1",
                                "outcome_index": 0,
                                "negative_risk": false,
                                "redeemable": true,
                                "title": "Will BTC hit 150k?"
                            }],
                            "pagination": {"has_more": false, "next_cursor": null}
                        })
                        .to_string(),
                    )
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let origins = PolymarketOrigins {
            data: format!("http://{addr}"),
            ..PolymarketOrigins::default()
        };
        let transport =
            PolymarketHttpTransport::new(origins, RequestBudget::default()).expect("transport");
        let client = PolymarketDataClient::new(transport);
        let now = DateTime::parse_from_rfc3339("2026-12-07T05:00:05Z")
            .expect("dt")
            .with_timezone(&Utc);

        let freshness = client
            .check_freshness(now, &DataApiFreshnessLimits::default())
            .await;
        assert!(freshness.ready);

        let wallet = "0x1111111111111111111111111111111111111111";
        let activity = client
            .list_activity(wallet, None, None, None, 50, 2)
            .await
            .expect("activity");
        assert_eq!(activity.len(), 1);
        assert_eq!(activity[0].activity_type, "REDEEM");

        let closed = client
            .list_closed_positions(wallet, None, None, 50, 2)
            .await
            .expect("closed");
        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].realized_pnl, Some(Decimal::new(45, 1)));

        let tokens = client
            .list_token_positions(wallet, 50, 2)
            .await
            .expect("tokens");
        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens[0].redeemable, Some(true));
    }
}
