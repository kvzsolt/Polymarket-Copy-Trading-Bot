//! Bounded off-hot-path market and leader portfolio enrichment for copy-task events.
//!
//! Resolves and caches public Polymarket Gamma market metadata (`condition_id`, `outcome_label`,
//! `market_title`, normalized console `category`, crypto `token_symbol` & `market_timeframe`,
//! `sports_market_type`, `liquidity_usdc`, `volume_24h_usdc`, `days_until_close` with ceiling
//! rounding, `expired_unresolved`, `is_resolved`) and leader collateral (`pUSD` ERC-20) /
//! open-position portfolio notional using bounded TTL LRU caches and async singleflight
//! deduplication without blocking WebSocket ingress loops.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use alloy_primitives::Address;
use alloy_sol_types::{SolCall, sol};
use chrono::{DateTime, Utc};
use lru::LruCache;
use parking_lot::Mutex;
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::broadcast;

use crate::adapters::polymarket::data::PolymarketDataClient;
use crate::adapters::polymarket::gamma::{GammaMarketMetadata, PolymarketGammaClient};
use crate::domain::contracts::PUSD_ADDRESS;
use crate::error::{BotError, BotResult};
use crate::math::units::{EvmAddress, MICRO_SCALE, OrderSide};
use crate::policy::domain::{CopySideFilter, CopyTask, CopyTaskStatus, TaskSizingMode};

sol! {
    function balanceOf(address owner) external view returns (uint256);
}

/// Embedded canonical category taxonomy.
pub const CANONICAL_MARKET_CATEGORIES_JSON: &str =
    include_str!("../../contracts/market_categories.json");

const MICROS_PER_SECOND: i128 = 1_000_000;
const MICROS_PER_DAY: i128 = 86_400 * MICROS_PER_SECOND;

/// Return the parsed canonical tag -> category map loaded from `contracts/market_categories.json`.
#[must_use]
pub fn category_by_tag_map() -> &'static BTreeMap<String, String> {
    static MAP: OnceLock<BTreeMap<String, String>> = OnceLock::new();
    MAP.get_or_init(|| {
        serde_json::from_str::<BTreeMap<String, String>>(CANONICAL_MARKET_CATEGORIES_JSON)
            .unwrap_or_default()
    })
}

/// Exact external enrichment reads required by active tasks on one leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LeaderEnrichmentDemand {
    pub need_market: bool,
    pub need_leader_cash: bool,
    pub need_leader_positions: bool,
}

/// Compute minimal Gamma/RPC/Data API reads demanded by matching active tasks.
#[must_use]
pub fn demand_for_tasks(
    side: OrderSide,
    tasks: &[CopyTask],
    shared_market_cap_required: bool,
    sports_type_cap_required: bool,
) -> LeaderEnrichmentDemand {
    let mut need_market = false;
    let mut need_cash = false;
    let mut need_positions = false;
    let is_buy = side == OrderSide::Buy;

    for task in tasks {
        if task.status != CopyTaskStatus::Active {
            continue;
        }
        if !task.reaction.enabled {
            continue;
        }
        if task.reaction.counter_trade || task.reaction.copy_side != CopySideFilter::Both {
            need_market = true;
        }
        let wants_buy =
            (is_buy && task.reaction.follow_buys) || (!is_buy && task.reaction.buy_on_sells);
        if !wants_buy {
            continue;
        }
        if task.market_filter.enabled
            || (task.spend.enabled && task.spend.one_entry_per_sports_type)
            || shared_market_cap_required
            || sports_type_cap_required
        {
            need_market = true;
        }
        let canonical_mode = TaskSizingMode::from_str(&task.sizing_mode)
            .map(|m| m.as_str().to_owned())
            .unwrap_or_else(|_| task.sizing_mode.trim().to_ascii_lowercase());
        if matches!(
            canonical_mode.as_str(),
            "balance_weighted" | "proportional" | "adaptive" | "tiered"
        ) {
            need_cash = true;
        } else if canonical_mode == "portfolio_weighted" {
            need_positions = true;
        }
    }

    LeaderEnrichmentDemand {
        need_market,
        need_leader_cash: need_cash,
        need_leader_positions: need_positions,
    }
}

/// Cached public market metadata keyed to one outcome token ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketMetadataSnapshot {
    pub condition_id: String,
    pub event_id: String,
    pub outcome_label: String,
    pub market_title: String,
    pub category: String,
    pub token_symbol: String,
    pub market_timeframe: String,
    pub sports_market_type: String,
    pub liquidity_usdc: Decimal,
    pub volume_24h_usdc: Decimal,
    pub end_date: Option<DateTime<Utc>>,
    pub is_closed: bool,
    pub is_resolved: bool,
}

/// Cached leader cash and open-position notional summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaderPortfolioSnapshot {
    pub pusd_balance: Option<Decimal>,
    pub total_portfolio_notional: Option<Decimal>,
    pub by_condition_notional: HashMap<String, Decimal>,
    pub observed_at: DateTime<Utc>,
    pub source: String,
}

/// Enriched event projection merged into `SourceTrade` + `TaskAdmissionContext` + `CopySizingRequest`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EnrichedEventFields {
    pub condition_id: String,
    pub outcome_label: String,
    pub market_title: String,
    pub category: String,
    pub token_symbol: String,
    pub market_timeframe: String,
    pub sports_market_type: String,
    pub market_liquidity_usdc: Decimal,
    pub market_volume_24h_usdc: Decimal,
    pub days_until_close: Option<Decimal>,
    pub market_is_expired: bool,
    pub market_is_resolved: bool,
    pub leader_pusd_balance: Option<Decimal>,
    pub leader_market_position_notional: Option<Decimal>,
    pub leader_total_portfolio_notional: Option<Decimal>,
    pub leader_market_weight: Option<Decimal>,
    pub leader_snapshot_as_of: Option<DateTime<Utc>>,
    pub leader_snapshot_source: Option<String>,
}

/// Strictly parse non-negative finite decimals (rejecting booleans, NaN, infinities, negatives).
#[must_use]
pub fn strict_non_negative_decimal(val: Option<&Value>) -> Option<Decimal> {
    let v = val?;
    let raw = match v {
        Value::String(s) => s.trim().to_owned(),
        Value::Number(n) => n.to_string(),
        _ => return None,
    };
    if raw.is_empty() {
        return None;
    }
    let parsed = Decimal::from_str_exact(&raw)
        .or_else(|_| Decimal::from_str(&raw))
        .ok()?;
    if parsed < Decimal::ZERO {
        return None;
    }
    Some(parsed)
}

/// Parse an ISO-8601 / RFC-3339 date-time string into UTC.
#[must_use]
pub fn parse_iso_datetime(value: &str) -> Option<DateTime<Utc>> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.with_timezone(&Utc));
    }
    if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%dT%H:%M:%S") {
        return Some(naive.and_utc());
    }
    if let Ok(naive_date) = chrono::NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        return naive_date.and_hms_opt(0, 0, 0).map(|dt| dt.and_utc());
    }
    None
}

/// Slugify text into lowercase ASCII hyphen-delimited tokens (`[^a-z0-9]+` -> `-`).
#[must_use]
pub fn slugify_tokens(text: &str) -> String {
    let mut parts = Vec::new();
    let mut cur = String::new();
    for ch in text.chars() {
        let lc = ch.to_ascii_lowercase();
        if lc.is_ascii_alphanumeric() {
            cur.push(lc);
        } else if !cur.is_empty() {
            parts.push(std::mem::take(&mut cur));
        }
    }
    if !cur.is_empty() {
        parts.push(cur);
    }
    parts.join("-")
}

/// Normalize Polymarket category/tags/title into canonical category IDs.
#[must_use]
pub fn normalize_category(raw_category: &str, tags: &[String], title: &str) -> String {
    let map = category_by_tag_map();
    let raw_slug = if raw_category.trim().is_empty() {
        String::new()
    } else {
        slugify_tokens(raw_category)
    };

    let mut slugs = Vec::with_capacity(tags.len() + 1);
    if !raw_slug.is_empty() {
        slugs.push(raw_slug.clone());
    }
    for tag in tags {
        let s = slugify_tokens(tag);
        if !s.is_empty() {
            slugs.push(s);
        }
    }

    for slug in &slugs {
        if let Some(mapped) = map.get(slug) {
            return mapped.clone();
        }
    }
    for slug in &slugs {
        let framed = format!("-{slug}-");
        for (key, mapped) in map {
            let needle = format!("-{key}-");
            if framed.contains(&needle) {
                return mapped.clone();
            }
        }
    }
    if detect_crypto_token_symbol(title).is_some() {
        return "crypto".to_owned();
    }
    raw_slug
}

fn tokenize_ascii_words(text: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut cur = String::new();
    for ch in text.chars() {
        if ch.is_ascii_alphanumeric() {
            cur.push(ch.to_ascii_lowercase());
        } else if !cur.is_empty() {
            words.push(std::mem::take(&mut cur));
        }
    }
    if !cur.is_empty() {
        words.push(cur);
    }
    words
}

fn detect_crypto_token_symbol(text: &str) -> Option<&'static str> {
    for word in tokenize_ascii_words(text) {
        match word.as_str() {
            "btc" | "bitcoin" => return Some("btc"),
            "eth" | "ethereum" => return Some("eth"),
            "sol" | "solana" => return Some("sol"),
            "xrp" | "ripple" => return Some("xrp"),
            "doge" | "dogecoin" => return Some("doge"),
            _ => {}
        }
    }
    None
}

fn timeframe_by_minutes(minutes: u32) -> Option<&'static str> {
    match minutes {
        5 => Some("5m"),
        15 => Some("15m"),
        60 => Some("1h"),
        240 => Some("4h"),
        1440 => Some("24h"),
        _ => None,
    }
}

fn extract_updown_slug_timeframe(slug: &str) -> Option<&'static str> {
    let lc = slug.to_ascii_lowercase();
    let idx = lc.find("updown-")?;
    let rest = &lc[idx + "updown-".len()..];
    let seg = rest.split('-').next()?;
    if seg.len() < 2 {
        return None;
    }
    let unit = seg.as_bytes()[seg.len() - 1] as char;
    let amount: u32 = seg[..seg.len() - 1].parse().ok()?;
    let minutes = match unit {
        'm' => amount,
        'h' => amount.checked_mul(60)?,
        'd' => amount.checked_mul(1440)?,
        _ => return None,
    };
    timeframe_by_minutes(minutes)
}

fn extract_word_timeframe(text: &str) -> Option<&'static str> {
    let words = tokenize_ascii_words(text);
    for i in 0..words.len() {
        let w = words[i].as_str();
        let next = words.get(i + 1).map(String::as_str);
        match (w, next) {
            ("5m" | "5min" | "5mins" | "5minute" | "5minutes", _)
            | ("5", Some("m" | "min" | "mins" | "minute" | "minutes")) => return Some("5m"),
            ("15m" | "15min" | "15mins" | "15minute" | "15minutes", _)
            | ("15", Some("m" | "min" | "mins" | "minute" | "minutes")) => return Some("15m"),
            ("1h" | "1hr" | "1hour" | "hourly", _) | ("1", Some("h" | "hr" | "hour")) => {
                return Some("1h");
            }
            ("4h" | "4hr" | "4hrs" | "4hour" | "4hours", _)
            | ("4", Some("h" | "hr" | "hrs" | "hour" | "hours")) => return Some("4h"),
            ("24h" | "24hr" | "24hrs" | "24hour" | "24hours" | "1d" | "1day" | "daily", _)
            | ("24", Some("h" | "hr" | "hrs" | "hour" | "hours"))
            | ("1", Some("d" | "day")) => return Some("24h"),
            _ => {}
        }
    }
    None
}

fn clock_minutes(hour: u32, minute: Option<u32>, meridiem: Option<&str>) -> Option<u32> {
    let mins = minute.unwrap_or(0);
    if mins >= 60 {
        return None;
    }
    let mut h = hour;
    if let Some(m) = meridiem {
        if !(1..=12).contains(&h) {
            return None;
        }
        if m.eq_ignore_ascii_case("PM") && h != 12 {
            h += 12;
        } else if m.eq_ignore_ascii_case("AM") && h == 12 {
            h = 0;
        }
    } else if h > 23 {
        return None;
    }
    Some(h * 60 + mins)
}

#[derive(Debug, Clone)]
struct ClockEndpoint<'a> {
    hour: u32,
    minute: Option<u32>,
    meridiem: Option<&'a str>,
}

fn parse_clock_endpoint_at(s: &str) -> Option<(ClockEndpoint<'_>, usize)> {
    let bytes = s.as_bytes();
    let mut i = 0;
    let start_digits = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() && i - start_digits < 2 {
        i += 1;
    }
    if i == start_digits {
        return None;
    }
    // Reject 3+ digit numbers
    if i < bytes.len() && bytes[i].is_ascii_digit() {
        return None;
    }
    let hour: u32 = s[start_digits..i].parse().ok()?;
    let mut minute = None;
    if i + 2 < bytes.len()
        && bytes[i] == b':'
        && bytes[i + 1].is_ascii_digit()
        && bytes[i + 2].is_ascii_digit()
    {
        minute = s[i + 1..i + 3].parse::<u32>().ok();
        i += 3;
    }
    let mut j = i;
    while j < bytes.len() && bytes[j].is_ascii_whitespace() {
        j += 1;
    }
    let mut meridiem = None;
    if j + 2 <= bytes.len() && bytes[j].is_ascii() && bytes[j + 1].is_ascii() {
        let b0 = bytes[j].to_ascii_lowercase();
        let b1 = bytes[j + 1].to_ascii_lowercase();
        if (b0 == b'a' || b0 == b'p') && b1 == b'm' {
            let after = bytes.get(j + 2).copied();
            if after.is_none_or(|b| !b.is_ascii_alphabetic()) {
                meridiem = Some(&s[j..j + 2]);
                i = j + 2;
            }
        }
    }
    Some((
        ClockEndpoint {
            hour,
            minute,
            meridiem,
        },
        i,
    ))
}

/// Extract duration in minutes from explicit clock ranges in a market title (e.g. `"12:00 PM - 1:00 PM"`),
/// strictly requiring explicit `:MM` or `AM/PM` on both endpoints so calendar ranges like `"December 5-6"` never match.
#[must_use]
pub fn title_duration_minutes(title: &str) -> Option<u32> {
    for (idx, ch) in title.char_indices() {
        if !ch.is_ascii_digit() {
            continue;
        }
        if idx > 0 && title.as_bytes()[idx - 1].is_ascii_digit() {
            continue;
        }
        let Some((start_ep, consumed1)) = parse_clock_endpoint_at(&title[idx..]) else {
            continue;
        };
        if start_ep.minute.is_none() && start_ep.meridiem.is_none() {
            continue;
        }
        let after1 = &title[idx + consumed1..];
        let trimmed = after1.trim_start();
        let after_dash = trimmed
            .strip_prefix('-')
            .or_else(|| trimmed.strip_prefix('\u{2013}'))
            .or_else(|| trimmed.strip_prefix('\u{2014}'));
        let Some(rest) = after_dash else {
            continue;
        };
        let rest_trimmed = rest.trim_start();
        let Some((end_ep, _)) = parse_clock_endpoint_at(rest_trimmed) else {
            continue;
        };
        if end_ep.minute.is_none() && end_ep.meridiem.is_none() {
            continue;
        }

        let mut resolved_start = start_ep.meridiem.or(end_ep.meridiem);
        let mut resolved_end = end_ep.meridiem.or(start_ep.meridiem);
        if end_ep.meridiem.is_none()
            && let Some(sm) = start_ep.meridiem
            && end_ep.hour == 12
            && start_ep.hour != 12
        {
            resolved_end = Some(if sm.eq_ignore_ascii_case("PM") {
                "AM"
            } else {
                "PM"
            });
        } else if start_ep.meridiem.is_none()
            && let Some(em) = end_ep.meridiem
            && start_ep.hour == 12
            && end_ep.hour != 12
        {
            resolved_start = Some(if em.eq_ignore_ascii_case("PM") {
                "AM"
            } else {
                "PM"
            });
        }

        let Some(start_m) = clock_minutes(start_ep.hour, start_ep.minute, resolved_start) else {
            continue;
        };
        let Some(end_m) = clock_minutes(end_ep.hour, end_ep.minute, resolved_end) else {
            continue;
        };
        let diff = if end_m > start_m {
            end_m - start_m
        } else {
            end_m + 24 * 60 - start_m
        };
        return Some(diff);
    }
    None
}

/// Extract `(token_symbol, market_timeframe)` from market title and slug.
#[must_use]
pub fn extract_crypto_tags(title: &str, slug: &str) -> (String, String) {
    let combined = format!("{title} {}", slug.replace('-', " "));
    let token_symbol = detect_crypto_token_symbol(&combined)
        .unwrap_or("")
        .to_owned();
    let timeframe = extract_updown_slug_timeframe(slug)
        .or_else(|| extract_word_timeframe(&combined))
        .or_else(|| title_duration_minutes(title).and_then(timeframe_by_minutes))
        .unwrap_or("")
        .to_owned();
    (token_symbol, timeframe)
}

/// Async singleflight group sharing one in-flight lookup across concurrent callers for the same key.
struct Singleflight<T: Clone + Send + 'static> {
    inflight: Mutex<HashMap<String, broadcast::Sender<T>>>,
}

impl<T: Clone + Send + 'static> Default for Singleflight<T> {
    fn default() -> Self {
        Self {
            inflight: Mutex::new(HashMap::new()),
        }
    }
}

impl<T: Clone + Send + 'static> Singleflight<T> {
    async fn run<F, Fut>(&self, key: &str, factory: F) -> Option<T>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = T>,
    {
        let existing_rx = {
            let mut guard = self.inflight.lock();
            if let Some(tx) = guard.get(key) {
                Some(tx.subscribe())
            } else {
                let (tx, _rx) = broadcast::channel(1);
                guard.insert(key.to_owned(), tx);
                None
            }
        };

        if let Some(mut rx) = existing_rx {
            return rx.recv().await.ok();
        }

        let result = factory().await;
        let tx_opt = self.inflight.lock().remove(key);
        if let Some(tx) = tx_opt {
            let _ = tx.send(result.clone());
        }
        Some(result)
    }
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Port abstracting Gamma asset lookup so unit tests can inject deterministic stubs.
pub trait GammaMarketLookupPort: Send + Sync {
    fn lookup_market_by_asset<'a>(
        &'a self,
        asset_id: &'a str,
        condition_id: Option<&'a str>,
    ) -> BoxFuture<'a, BotResult<Option<HashMap<String, GammaMarketMetadata>>>>;
}

impl GammaMarketLookupPort for PolymarketGammaClient {
    fn lookup_market_by_asset<'a>(
        &'a self,
        asset_id: &'a str,
        condition_id: Option<&'a str>,
    ) -> BoxFuture<'a, BotResult<Option<HashMap<String, GammaMarketMetadata>>>> {
        Box::pin(async move {
            PolymarketGammaClient::lookup_market_by_asset(self, asset_id, condition_id).await
        })
    }
}

/// Port reading a leader's collateral (`pUSD`) balance.
pub trait LeaderCollateralPort: Send + Sync {
    fn balance_pusd<'a>(&'a self, wallet: &'a str) -> BoxFuture<'a, BotResult<Option<Decimal>>>;
}

/// RPC-backed `ERC20(pUSD).balanceOf(wallet)` collateral reader.
pub struct RpcPusdCollateralReader {
    rpc_url: String,
    http: reqwest::Client,
}

impl RpcPusdCollateralReader {
    pub fn new(rpc_url: impl Into<String>) -> BotResult<Self> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(4))
            .build()
            .map_err(|_| BotError::Transport("collateral_rpc_client_init_failed".into()))?;
        Ok(Self {
            rpc_url: rpc_url.into(),
            http,
        })
    }
}

impl LeaderCollateralPort for RpcPusdCollateralReader {
    fn balance_pusd<'a>(&'a self, wallet: &'a str) -> BoxFuture<'a, BotResult<Option<Decimal>>> {
        Box::pin(async move {
            let addr = EvmAddress::from_str(wallet)?;
            let call = balanceOfCall {
                owner: Address::from_slice(addr.as_bytes()),
            };
            let data_hex = format!("0x{}", hex::encode(call.abi_encode()));
            let body = json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "eth_call",
                "params": [{ "to": PUSD_ADDRESS, "data": data_hex }, "latest"],
            });
            let resp = self
                .http
                .post(&self.rpc_url)
                .json(&body)
                .send()
                .await
                .map_err(|e| {
                    BotError::Transport(format!("collateral_rpc_failed: {}", e.without_url()))
                })?;
            if !resp.status().is_success() {
                return Ok(None);
            }
            let payload: Value = resp.json().await.map_err(|e| {
                BotError::Transport(format!("collateral_rpc_json_failed: {}", e.without_url()))
            })?;
            let Some(hex_str) = payload.get("result").and_then(Value::as_str) else {
                return Ok(None);
            };
            let stripped = hex_str
                .trim()
                .strip_prefix("0x")
                .or_else(|| hex_str.trim().strip_prefix("0X"))
                .unwrap_or_else(|| hex_str.trim());
            if stripped.is_empty() {
                return Ok(None);
            }
            let padded = if stripped.len() < 64 {
                format!("{stripped:0>64}")
            } else {
                stripped.to_owned()
            };
            let bytes = hex::decode(&padded)
                .map_err(|_| BotError::Transport("collateral_rpc_hex_invalid".into()))?;
            let decoded = balanceOfCall::abi_decode_returns(&bytes)
                .map_err(|_| BotError::Transport("collateral_rpc_abi_invalid".into()))?;
            let micro: u128 = decoded
                .try_into()
                .map_err(|_| BotError::InvalidAmount("collateral_balance_u128_overflow".into()))?;
            Ok(Some(Decimal::from(micro) / Decimal::from(MICRO_SCALE)))
        })
    }
}

/// Port reading open leader holdings (`Data API /v2/positions`).
pub trait LeaderPositionsPort: Send + Sync {
    fn open_positions<'a>(
        &'a self,
        wallet: &'a str,
    ) -> BoxFuture<'a, BotResult<Option<Vec<Value>>>>;
}

impl LeaderPositionsPort for PolymarketDataClient {
    fn open_positions<'a>(
        &'a self,
        wallet: &'a str,
    ) -> BoxFuture<'a, BotResult<Option<Vec<Value>>>> {
        Box::pin(async move {
            let rows = self.list_token_positions(wallet, 200, 5).await?;
            let mut vals = Vec::with_capacity(rows.len());
            for p in rows {
                if p.current_size <= Decimal::ZERO {
                    continue;
                }
                let (cur_px_val, cur_val) = match (p.current_value, p.current_price) {
                    (Some(v), Some(px)) => (json!(px.to_string()), v.normalize()),
                    (Some(v), None) => (Value::Null, v.normalize()),
                    (None, Some(px)) => (json!(px.to_string()), (p.current_size * px).normalize()),
                    // Never fabricate current market value from average acquisition price:
                    // fail closed so portfolio-weighted sizing treats valuation as unavailable.
                    (None, None) => return Ok(None),
                };
                vals.push(json!({
                    "conditionId": p.condition_id.unwrap_or_default(),
                    "size": p.current_size.to_string(),
                    "curPrice": cur_px_val,
                    "currentValue": cur_val.to_string(),
                }));
            }
            Ok(Some(vals))
        })
    }
}

/// Bounded TTL LRU cache around `GammaMarketLookupPort` with singleflight deduplication.
pub struct GammaMarketMetadataReader {
    gamma: Arc<dyn GammaMarketLookupPort>,
    ttl: Duration,
    request_timeout: Duration,
    cache: Mutex<LruCache<String, (Instant, Option<MarketMetadataSnapshot>)>>,
    inflight: Singleflight<Option<MarketMetadataSnapshot>>,
}

impl GammaMarketMetadataReader {
    pub fn new(
        gamma: Arc<dyn GammaMarketLookupPort>,
        ttl: Duration,
        max_entries: usize,
        request_timeout: Duration,
    ) -> Self {
        let cap = NonZeroUsize::new(max_entries.max(1)).unwrap_or(NonZeroUsize::MIN);
        Self {
            gamma,
            ttl: ttl.max(Duration::from_secs(1)),
            request_timeout: request_timeout.max(Duration::from_millis(100)),
            cache: Mutex::new(LruCache::new(cap)),
            inflight: Singleflight::default(),
        }
    }

    pub fn with_defaults(gamma: Arc<dyn GammaMarketLookupPort>) -> Self {
        Self::new(
            gamma,
            Duration::from_secs(300),
            512,
            Duration::from_millis(1500),
        )
    }

    /// Return cached or freshly fetched Gamma metadata for `token_id`.
    pub async fn lookup(
        &self,
        token_id: &str,
        condition_id: Option<&str>,
    ) -> Option<MarketMetadataSnapshot> {
        let token = token_id.trim();
        if token.is_empty() {
            return None;
        }
        let cond = condition_id.map(str::trim).filter(|s| {
            !s.is_empty()
                && *s != "0x0000000000000000000000000000000000000000000000000000000000000000"
        });
        let now_mono = Instant::now();
        {
            let mut guard = self.cache.lock();
            if let Some((exp, snap_opt)) = guard.get(token).cloned() {
                if exp > now_mono {
                    let cond_ok = match (&snap_opt, cond) {
                        (None, _) | (_, None) => true,
                        (Some(s), Some(c)) => s.condition_id.eq_ignore_ascii_case(c),
                    };
                    if cond_ok {
                        return snap_opt;
                    }
                } else {
                    guard.pop(token);
                }
            }
        }

        let inflight_key = format!(
            "{}:{}",
            token,
            cond.map(str::to_ascii_lowercase).unwrap_or_default()
        );
        self.inflight
            .run(&inflight_key, || self.fetch_and_cache(token, cond))
            .await
            .flatten()
    }

    async fn fetch_and_cache(
        &self,
        token: &str,
        cond: Option<&str>,
    ) -> Option<MarketMetadataSnapshot> {
        let res = tokio::time::timeout(
            self.request_timeout,
            self.gamma.lookup_market_by_asset(token, cond),
        )
        .await;

        let by_asset = match res {
            Ok(Ok(Some(map))) if !map.is_empty() => map,
            Ok(Ok(_)) => {
                let miss_ttl = self.ttl.min(Duration::from_secs(30));
                self.cache
                    .lock()
                    .put(token.to_owned(), (Instant::now() + miss_ttl, None));
                return None;
            }
            _ => return None,
        };

        let expires_at = Instant::now() + self.ttl;
        let mut matched = None;
        let mut guard = self.cache.lock();
        for (asset, meta) in by_asset {
            let mut category =
                normalize_category(&meta.raw_category, &meta.tags, &meta.market_title);
            let (token_symbol, timeframe) = extract_crypto_tags(&meta.market_title, &meta.slug);
            if !token_symbol.is_empty() && category.is_empty() {
                category = "crypto".to_owned();
            }
            let event_id = meta.event_id.trim().to_owned();
            let snap = MarketMetadataSnapshot {
                condition_id: meta.condition_id,
                event_id,
                outcome_label: meta.outcome_label,
                market_title: meta.market_title,
                category,
                token_symbol,
                market_timeframe: timeframe,
                sports_market_type: meta.sports_market_type,
                liquidity_usdc: meta.liquidity_usdc,
                volume_24h_usdc: meta.volume_24h_usdc,
                end_date: parse_iso_datetime(&meta.end_date_raw),
                is_closed: meta.closed,
                is_resolved: meta.resolved,
            };
            if asset == token {
                matched = Some(snap.clone());
            }
            guard.put(asset, (expires_at, Some(snap)));
        }
        matched
    }
}

type CashCacheEntry = (Instant, DateTime<Utc>, Option<Decimal>);
type PositionsCacheEntry = (Instant, DateTime<Utc>, Decimal, HashMap<String, Decimal>);

/// Combined off-hot-path market metadata + leader portfolio enricher.
pub struct SourceEventEnricher {
    markets: Arc<GammaMarketMetadataReader>,
    leader_collateral: Option<Arc<dyn LeaderCollateralPort>>,
    leader_positions: Option<Arc<dyn LeaderPositionsPort>>,
    leader_ttl: Duration,
    leader_timeout: Duration,
    cash_cache: Mutex<LruCache<String, CashCacheEntry>>,
    positions_cache: Mutex<LruCache<String, PositionsCacheEntry>>,
    inflight_cash: Singleflight<(DateTime<Utc>, Option<Decimal>)>,
    inflight_positions: Singleflight<(DateTime<Utc>, Option<Vec<Value>>)>,
}

impl SourceEventEnricher {
    pub fn new(
        markets: Arc<GammaMarketMetadataReader>,
        leader_collateral: Option<Arc<dyn LeaderCollateralPort>>,
        leader_positions: Option<Arc<dyn LeaderPositionsPort>>,
        leader_ttl: Duration,
        max_leaders: usize,
        leader_timeout: Duration,
    ) -> Self {
        let cap = NonZeroUsize::new(max_leaders.max(1)).unwrap_or(NonZeroUsize::MIN);
        Self {
            markets,
            leader_collateral,
            leader_positions,
            leader_ttl: leader_ttl.max(Duration::from_secs(1)),
            leader_timeout: leader_timeout.max(Duration::from_millis(100)),
            cash_cache: Mutex::new(LruCache::new(cap)),
            positions_cache: Mutex::new(LruCache::new(cap)),
            inflight_cash: Singleflight::default(),
            inflight_positions: Singleflight::default(),
        }
    }

    pub fn with_defaults(
        markets: Arc<GammaMarketMetadataReader>,
        leader_collateral: Option<Arc<dyn LeaderCollateralPort>>,
        leader_positions: Option<Arc<dyn LeaderPositionsPort>>,
    ) -> Self {
        Self::new(
            markets,
            leader_collateral,
            leader_positions,
            Duration::from_secs(30),
            256,
            Duration::from_millis(1500),
        )
    }

    /// Enrich market metadata and leader cash/positions demanded by `tasks` for one leader trade.
    #[allow(clippy::too_many_arguments)]
    pub async fn enrich_for_tasks(
        &self,
        leader_wallet: &str,
        token_id: &str,
        condition_id: Option<&str>,
        side: OrderSide,
        tasks: &[CopyTask],
        now: DateTime<Utc>,
        shared_market_cap_required: bool,
        sports_type_cap_required: bool,
    ) -> EnrichedEventFields {
        let mut demand = demand_for_tasks(
            side,
            tasks,
            shared_market_cap_required,
            sports_type_cap_required,
        );
        // Always resolve missing condition_id via Gamma so live/paper orders never use all-zero condition_id!
        let cond_missing = condition_id.is_none_or(|c| {
            let t = c.trim();
            t.is_empty()
                || t.eq_ignore_ascii_case(
                    "0x0000000000000000000000000000000000000000000000000000000000000000",
                )
        });
        if cond_missing {
            demand.need_market = true;
        }
        self.enrich_with_demand(leader_wallet, token_id, condition_id, demand, now)
            .await
    }

    pub async fn enrich_with_demand(
        &self,
        leader_wallet: &str,
        token_id: &str,
        condition_id: Option<&str>,
        demand: LeaderEnrichmentDemand,
        now: DateTime<Utc>,
    ) -> EnrichedEventFields {
        let mut out = EnrichedEventFields {
            condition_id: condition_id.unwrap_or("").trim().to_ascii_lowercase(),
            ..EnrichedEventFields::default()
        };
        if !demand.need_market && !demand.need_leader_cash && !demand.need_leader_positions {
            return out;
        }

        let market_fut = async {
            if demand.need_market {
                self.markets.lookup(token_id, condition_id).await
            } else {
                None
            }
        };
        let leader_fut = async {
            if demand.need_leader_cash || demand.need_leader_positions {
                self.leader_snapshot(
                    leader_wallet,
                    demand.need_leader_cash,
                    demand.need_leader_positions,
                    now,
                )
                .await
            } else {
                None
            }
        };
        let (market_opt, leader_opt) = tokio::join!(market_fut, leader_fut);

        if let Some(m) = market_opt {
            if !m.condition_id.is_empty() {
                out.condition_id = m.condition_id.to_ascii_lowercase();
            }
            out.outcome_label = m.outcome_label;
            out.market_title = m.market_title;
            out.category = m.category;
            out.token_symbol = m.token_symbol;
            out.market_timeframe = m.market_timeframe;
            out.sports_market_type = m.sports_market_type;
            out.market_liquidity_usdc = m.liquidity_usdc;
            out.market_volume_24h_usdc = m.volume_24h_usdc;
            if let Some(end_dt) = m.end_date {
                let delta_micros = (end_dt - now).num_microseconds().unwrap_or(0) as i128;
                if delta_micros <= 0 {
                    out.days_until_close = Some(Decimal::ZERO);
                    out.market_is_expired = true;
                } else {
                    let days = (Decimal::from(delta_micros) / Decimal::from(MICROS_PER_DAY))
                        .round_dp_with_strategy(4, RoundingStrategy::ToPositiveInfinity);
                    out.days_until_close = Some(days);
                }
            }
            if m.is_closed && !m.is_resolved {
                out.market_is_expired = true;
            }
            if m.is_resolved {
                out.market_is_resolved = true;
            }
        }

        if let Some(leader) = leader_opt {
            if let Some(bal) = leader.pusd_balance
                && bal > Decimal::ZERO
            {
                out.leader_pusd_balance = Some(bal);
            }
            if let Some(total_notional) = leader.total_portfolio_notional {
                let pos_notional = leader
                    .by_condition_notional
                    .get(&out.condition_id)
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                out.leader_market_position_notional = Some(pos_notional);
                out.leader_total_portfolio_notional = Some(total_notional);
                // Explicitly clear weight when total portfolio notional == 0.
                out.leader_market_weight = if total_notional > Decimal::ZERO {
                    Some((pos_notional / total_notional).min(Decimal::ONE))
                } else {
                    None
                };
            }
            if out.leader_pusd_balance.is_some() || out.leader_total_portfolio_notional.is_some() {
                out.leader_snapshot_as_of = Some(leader.observed_at);
                out.leader_snapshot_source = Some(leader.source);
            }
        }

        out
    }

    async fn leader_snapshot(
        &self,
        leader_wallet: &str,
        need_cash: bool,
        need_positions: bool,
        now: DateTime<Utc>,
    ) -> Option<LeaderPortfolioSnapshot> {
        let wallet = leader_wallet.trim().to_ascii_lowercase();
        if wallet.is_empty() {
            return None;
        }
        let now_mono = Instant::now();

        let mut has_cash = false;
        let mut cash: Option<Decimal> = None;
        let mut cash_observed_at: Option<DateTime<Utc>> = None;
        if need_cash && self.leader_collateral.is_some() {
            let mut guard = self.cash_cache.lock();
            if let Some((exp, obs, val)) = guard.get(&wallet).cloned() {
                if exp > now_mono {
                    has_cash = true;
                    cash_observed_at = Some(obs);
                    cash = val;
                } else {
                    guard.pop(&wallet);
                }
            }
        }

        let mut has_positions = false;
        let mut total_portfolio: Option<Decimal> = None;
        let mut by_condition: HashMap<String, Decimal> = HashMap::new();
        let mut positions_observed_at: Option<DateTime<Utc>> = None;
        if need_positions && self.leader_positions.is_some() {
            let mut guard = self.positions_cache.lock();
            if let Some((exp, obs, tot, map)) = guard.get(&wallet).cloned() {
                if exp > now_mono {
                    has_positions = true;
                    positions_observed_at = Some(obs);
                    total_portfolio = Some(tot);
                    by_condition = map;
                } else {
                    guard.pop(&wallet);
                }
            }
        }

        let fetch_cash = need_cash && self.leader_collateral.is_some() && !has_cash;
        let fetch_positions = need_positions && self.leader_positions.is_some() && !has_positions;

        let cash_fut = async {
            if fetch_cash {
                self.inflight_cash
                    .run(&wallet, || async {
                        let obs = Utc::now();
                        let val = if let Some(ref port) = self.leader_collateral {
                            tokio::time::timeout(self.leader_timeout, port.balance_pusd(&wallet))
                                .await
                                .ok()
                                .and_then(Result::ok)
                                .flatten()
                        } else {
                            None
                        };
                        (obs, val)
                    })
                    .await
            } else {
                None
            }
        };

        let pos_fut = async {
            if fetch_positions {
                self.inflight_positions
                    .run(&wallet, || async {
                        let obs = Utc::now();
                        let val = if let Some(ref port) = self.leader_positions {
                            tokio::time::timeout(self.leader_timeout, port.open_positions(&wallet))
                                .await
                                .ok()
                                .and_then(Result::ok)
                                .flatten()
                        } else {
                            None
                        };
                        (obs, val)
                    })
                    .await
            } else {
                None
            }
        };

        let (fetched_cash_opt, fetched_pos_opt) = tokio::join!(cash_fut, pos_fut);
        let fetch_mono = Instant::now();

        if let Some((obs_at, Some(bal))) = fetched_cash_opt {
            has_cash = true;
            cash = Some(bal);
            cash_observed_at = Some(obs_at);
            self.cash_cache.lock().put(
                wallet.clone(),
                (fetch_mono + self.leader_ttl, obs_at, Some(bal)),
            );
        }

        if let Some((obs_at, Some(rows))) = fetched_pos_opt {
            let mut parsed_by_condition: HashMap<String, Decimal> = HashMap::new();
            let mut total = Decimal::ZERO;
            let mut valuation_complete = true;

            for row in &rows {
                let Some(obj) = row.as_object() else {
                    valuation_complete = false;
                    break;
                };
                let raw_val = obj.get("currentValue");
                let raw_price = obj.get("curPrice");
                let raw_size = obj.get("size");
                let size = match raw_size {
                    None | Some(Value::Null) => Decimal::ZERO,
                    Some(v) => match strict_non_negative_decimal(Some(v)) {
                        Some(d) => d,
                        None => {
                            valuation_complete = false;
                            break;
                        }
                    },
                };
                let val = if let Some(v) = raw_val.filter(|v| !v.is_null()) {
                    match strict_non_negative_decimal(Some(v)) {
                        Some(d) => d,
                        None => {
                            valuation_complete = false;
                            break;
                        }
                    }
                } else if let Some(v) = raw_price.filter(|v| !v.is_null()) {
                    match strict_non_negative_decimal(Some(v)) {
                        Some(p) => size * p,
                        None => {
                            valuation_complete = false;
                            break;
                        }
                    }
                } else if size > Decimal::ZERO {
                    valuation_complete = false;
                    break;
                } else {
                    Decimal::ZERO
                };
                let cond = obj
                    .get("conditionId")
                    .or_else(|| obj.get("condition_id"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase();
                if !cond.is_empty() {
                    *parsed_by_condition.entry(cond).or_insert(Decimal::ZERO) += val;
                }
                total += val;
            }

            if valuation_complete {
                has_positions = true;
                total_portfolio = Some(total);
                by_condition = parsed_by_condition.clone();
                positions_observed_at = Some(obs_at);
                self.positions_cache.lock().put(
                    wallet,
                    (
                        fetch_mono + self.leader_ttl,
                        obs_at,
                        total,
                        parsed_by_condition,
                    ),
                );
            }
        }

        if !has_cash && !has_positions {
            return None;
        }

        let oldest_observed = match (cash_observed_at, positions_observed_at) {
            (Some(a), Some(b)) => a.min(b),
            (Some(a), None) => a,
            (None, Some(b)) => b,
            (None, None) => now,
        };
        let mut sources = Vec::new();
        if has_cash {
            sources.push("provider_rpc");
        }
        if has_positions {
            sources.push("data_api_v2");
        }
        Some(LeaderPortfolioSnapshot {
            pusd_balance: cash.filter(|b| *b > Decimal::ZERO),
            total_portfolio_notional: total_portfolio,
            by_condition_notional: by_condition,
            observed_at: oldest_observed,
            source: if sources.is_empty() {
                "unknown".to_owned()
            } else {
                sources.join("+")
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct MockGamma {
        calls: AtomicUsize,
        meta: GammaMarketMetadata,
    }

    impl GammaMarketLookupPort for MockGamma {
        fn lookup_market_by_asset<'a>(
            &'a self,
            asset_id: &'a str,
            _condition_id: Option<&'a str>,
        ) -> BoxFuture<'a, BotResult<Option<HashMap<String, GammaMarketMetadata>>>> {
            let aid = asset_id.to_owned();
            let meta = self.meta.clone();
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(20)).await;
                let mut m = HashMap::new();
                m.insert(aid, meta);
                Ok(Some(m))
            })
        }
    }

    struct MockPositions(Vec<Value>);
    impl LeaderPositionsPort for MockPositions {
        fn open_positions<'a>(
            &'a self,
            _wallet: &'a str,
        ) -> BoxFuture<'a, BotResult<Option<Vec<Value>>>> {
            let v = self.0.clone();
            Box::pin(async move { Ok(Some(v)) })
        }
    }

    #[test]
    fn category_map_crypto_tags_and_clock_range_parsing() {
        assert_eq!(category_by_tag_map().len(), 42);
        assert_eq!(
            normalize_category("Elections", &[], "Presidential race"),
            "politics"
        );
        assert_eq!(
            normalize_category("", &["NBA".into()], "Lakers vs Celtics"),
            "sports"
        );
        assert_eq!(
            normalize_category("", &[], "Will Bitcoin hit $150k?"),
            "crypto"
        );

        assert_eq!(
            extract_crypto_tags(
                "Bitcoin Up or Down - 12:00 PM - 1:00 PM ET",
                "btc-updown-15m-123"
            ),
            ("btc".to_owned(), "15m".to_owned())
        );
        assert_eq!(
            extract_crypto_tags("ETH price 12:00 PM - 1:00 PM", "eth-market"),
            ("eth".to_owned(), "1h".to_owned())
        );
        // Bare calendar ranges must NOT match as clock durations!
        assert_eq!(title_duration_minutes("Snowfall December 5-6"), None);
        assert_eq!(title_duration_minutes("11:45 PM - 12:00 AM"), Some(15));
        // Multibyte en-dash / em-dash immediately after digits must NEVER panic on UTF-8 slice!
        assert_eq!(
            title_duration_minutes("BTC 12:00\u{2013}12:15 ET"),
            Some(15)
        );
        assert_eq!(
            title_duration_minutes("ETH 12:00\u{2014}13:00 ET"),
            Some(60)
        );
    }

    #[tokio::test]
    async fn singleflight_ceiling_days_and_zero_portfolio_weight_clearing() {
        let gamma = Arc::new(MockGamma {
            calls: AtomicUsize::new(0),
            meta: GammaMarketMetadata {
                condition_id: "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                    .to_owned(),
                event_id: "evt-btc-100k".to_owned(),
                outcome_label: "Yes".to_owned(),
                market_title: "Will BTC close above 100k? 11:45 AM - 12:00 PM".to_owned(),
                slug: "btc-updown-15m-99".to_owned(),
                raw_category: "Cryptocurrency".to_owned(),
                tags: vec!["Bitcoin".to_owned()],
                sports_market_type: String::new(),
                liquidity_usdc: Decimal::from(50_000),
                volume_24h_usdc: Decimal::from(120_000),
                end_date_raw: "2026-12-08T00:00:01Z".to_owned(),
                closed: false,
                resolved: false,
            },
        });
        let reader = Arc::new(GammaMarketMetadataReader::with_defaults(gamma.clone()));
        let (r1, r2) = tokio::join!(reader.lookup("1001", None), reader.lookup("1001", None));
        assert!(r1.is_some() && r2.is_some());
        assert_eq!(
            gamma.calls.load(Ordering::SeqCst),
            1,
            "singleflight deduplicates"
        );

        let enricher =
            SourceEventEnricher::with_defaults(reader, None, Some(Arc::new(MockPositions(vec![]))));
        let now = DateTime::parse_from_rfc3339("2026-12-08T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let enriched = enricher
            .enrich_with_demand(
                "0x1111111111111111111111111111111111111111",
                "1001",
                None,
                LeaderEnrichmentDemand {
                    need_market: true,
                    need_leader_cash: false,
                    need_leader_positions: true,
                },
                now,
            )
            .await;
        // 1 second remaining -> ceil(1/86400, 4dp) = 0.0001
        assert_eq!(enriched.days_until_close, Some(Decimal::new(1, 4)));
        assert_eq!(enriched.category, "crypto");
        assert_eq!(enriched.token_symbol, "btc");
        assert_eq!(enriched.market_timeframe, "15m");
        assert_eq!(
            enriched.leader_total_portfolio_notional,
            Some(Decimal::ZERO)
        );
        assert_eq!(enriched.leader_market_weight, None);
    }
}
