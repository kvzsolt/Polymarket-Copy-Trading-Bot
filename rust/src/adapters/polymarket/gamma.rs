//! Direct Polymarket Gamma API client (`https://gamma-api.polymarket.com`) supporting both
//! Protocol `v1` (`clobTokenIds`, `umaResolutionStatus`) and `v2` (`positionIds`, `resolutionStatus`),
//! plus conserved binary payout resolution (`GammaMarketResolutionSource`, SHA-256 digest).

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use lru::LruCache;
use parking_lot::Mutex;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::adapters::polymarket::transport::{
    PolymarketHttpTransport, PolymarketService, RequestAuth,
};
use crate::adapters::polymarket::wire::{Page, PageGuard, Wire, api_err};
use crate::adapters::strict_json::canonicalize_sorted_json;
use crate::error::BotError;
use crate::math::units::ExactDecimal;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GammaMarket {
    pub id: String,
    pub condition_id: String,
    pub version: String,
    pub outcomes: Vec<String>,
    pub trading_ids: Vec<String>,
    pub closed: bool,
}

impl GammaMarket {
    pub fn from_wire(val: &Value) -> Result<Self, BotError> {
        let row = Wire::mapping(Some(val))?;
        let version = Wire::choice(row.get("version"), &["v1", "v2"])?.to_owned();

        let outcomes_val = match row.get("outcomes") {
            Some(Value::String(s)) => Wire::decode(s.as_bytes(), 8192)?,
            Some(other) => other.clone(),
            None => return Err(api_err("schema")),
        };
        let outcomes: Vec<String> = Wire::array(Some(&outcomes_val), 64)?
            .iter()
            .map(|item| Wire::text(Some(item), 256, false))
            .collect::<Result<_, _>>()?;

        let ids_val = if version == "v2" {
            row.get("positionIds")
                .cloned()
                .ok_or_else(|| api_err("schema"))?
        } else {
            match row.get("clobTokenIds") {
                Some(Value::String(s)) => Wire::decode(s.as_bytes(), 8192)?,
                Some(other) => other.clone(),
                None => return Err(api_err("schema")),
            }
        };
        let trading_ids: Vec<String> = Wire::array(Some(&ids_val), 64)?
            .iter()
            .map(|item| Wire::uint_str(Some(item)))
            .collect::<Result<_, _>>()?;

        let uniq_outcomes: HashSet<&str> = outcomes.iter().map(String::as_str).collect();
        let uniq_ids: HashSet<&str> = trading_ids.iter().map(String::as_str).collect();
        if outcomes.is_empty()
            || outcomes.len() != trading_ids.len()
            || uniq_outcomes.len() != outcomes.len()
            || uniq_ids.len() != trading_ids.len()
        {
            return Err(api_err("schema"));
        }

        Ok(Self {
            id: Wire::uint_str(row.get("id"))?,
            condition_id: Wire::hex_sized(row.get("conditionId"), 32)?,
            version,
            outcomes,
            trading_ids,
            closed: Wire::boolean(row.get("closed"))?,
        })
    }

    pub fn trading_id(&self, outcome: &str) -> Result<&str, BotError> {
        let pos = self
            .outcomes
            .iter()
            .position(|o| o == outcome)
            .ok_or_else(|| api_err("input"))?;
        Ok(&self.trading_ids[pos])
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GammaMarketMetadata {
    pub condition_id: String,
    pub event_id: String,
    pub outcome_label: String,
    pub market_title: String,
    pub slug: String,
    pub raw_category: String,
    pub tags: Vec<String>,
    pub sports_market_type: String,
    pub liquidity_usdc: Decimal,
    pub volume_24h_usdc: Decimal,
    pub end_date_raw: String,
    pub closed: bool,
    pub resolved: bool,
}

/// Markets asked for in one request.
const RESOLUTION_BATCH: usize = 20;

/// The final value of one share of an outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedOutcome {
    pub condition_id: String,
    pub token_id: String,
    pub payout: Decimal,
}

fn resolved_outcomes(row: &Value) -> Option<Vec<ResolvedOutcome>> {
    let market = GammaMarket::from_wire(row).ok()?;
    let is_resolved = ["umaResolutionStatus", "resolutionStatus"]
        .iter()
        .any(|name| row.get(*name).and_then(Value::as_str) == Some("resolved"));
    if !market.closed || !is_resolved {
        return None;
    }
    // Also checks that the payouts of both outcomes add up to one.
    let (numerators, denominator) =
        parse_conserved_outcome_prices(row.get("outcomePrices")).ok()?;
    let share = |numerator: u128| Decimal::from(numerator).checked_div(Decimal::from(denominator));
    market
        .trading_ids
        .iter()
        .zip(numerators)
        .map(|(token_id, numerator)| {
            Some(ResolvedOutcome {
                condition_id: market.condition_id.clone(),
                token_id: token_id.clone(),
                payout: share(numerator)?,
            })
        })
        .collect()
}

/// Finalised binary market resolution evidence from public Gamma.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GammaMarketResolution {
    pub condition_id: String,
    pub token_ids: [String; 2],
    pub negative_risk: bool,
    pub closed: bool,
    pub resolved: bool,
    pub finalized_at: Option<DateTime<Utc>>,
    pub payout_numerators: [u128; 2],
    pub payout_denominator: u128,
    pub observed_at: DateTime<Utc>,
    pub valid_until: DateTime<Utc>,
    pub evidence_reference: String,
    pub evidence_sha256: String,
}

#[derive(Clone)]
pub struct PolymarketGammaClient {
    transport: PolymarketHttpTransport,
}

impl PolymarketGammaClient {
    pub fn new(transport: PolymarketHttpTransport) -> Self {
        Self { transport }
    }

    pub async fn get_market(&self, market_id: &str) -> Result<GammaMarket, BotError> {
        let mid = Wire::uint_str(Some(&Value::String(market_id.to_owned())))?;
        let path = format!("/markets/{mid}");
        let val = self
            .transport
            .get_json(
                PolymarketService::Gamma,
                &path,
                &[],
                RequestAuth::None,
                false,
            )
            .await?;
        let m = GammaMarket::from_wire(&val)?;
        if m.id != mid {
            return Err(api_err("schema"));
        }
        Ok(m)
    }

    pub async fn markets_page(
        &self,
        limit: usize,
        after_cursor: Option<&str>,
        closed: bool,
    ) -> Result<Page<GammaMarket>, BotError> {
        if !(1..=100).contains(&limit) {
            return Err(api_err("input"));
        }
        let lim_s = limit.to_string();
        let closed_s = if closed { "true" } else { "false" };
        let mut q = vec![("limit", lim_s.as_str()), ("closed", closed_s)];
        if let Some(cur) = after_cursor {
            if cur.is_empty() || cur.len() > 4096 {
                return Err(api_err("input"));
            }
            q.push(("after_cursor", cur));
        }
        let val = self
            .transport
            .get_json(
                PolymarketService::Gamma,
                "/markets/keyset",
                &q,
                RequestAuth::None,
                false,
            )
            .await?;
        let row = Wire::mapping(Some(&val))?;
        let items = Wire::array(row.get("markets"), limit)?
            .iter()
            .map(GammaMarket::from_wire)
            .collect::<Result<Vec<_>, _>>()?;
        let next_cursor = Wire::cursor(row.get("next_cursor"))?;
        Ok(Page { items, next_cursor })
    }

    pub async fn list_markets(
        &self,
        limit: usize,
        max_pages: usize,
        closed: bool,
    ) -> Result<Vec<GammaMarket>, BotError> {
        let mut guard = PageGuard::new(max_pages)?;
        let mut cursor: Option<String> = None;
        let mut out = Vec::new();
        for _ in 0..max_pages {
            let page = self.markets_page(limit, cursor.as_deref(), closed).await?;
            guard.observe(
                page.items.iter().map(|m| m.id.clone()),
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

    pub async fn lookup_market_by_asset(
        &self,
        asset_id: &str,
        condition_id: Option<&str>,
    ) -> Result<Option<HashMap<String, GammaMarketMetadata>>, BotError> {
        let asset = Wire::uint_str(Some(&Value::String(asset_id.to_owned())))?;
        let cond = match condition_id {
            Some(c) => Some(Wire::hex_sized(Some(&Value::String(c.to_owned())), 32)?),
            None => None,
        };
        let mut q = vec![("closed", "any"), ("include_tag", "true"), ("limit", "5")];
        if let Some(ref c) = cond {
            q.push(("condition_ids", c.as_str()));
        } else {
            q.push(("clob_token_ids", asset.as_str()));
        }
        let val = self
            .transport
            .get_json(
                PolymarketService::Gamma,
                "/markets/keyset",
                &q,
                RequestAuth::None,
                false,
            )
            .await?;
        let root = Wire::mapping(Some(&val))?;
        let _ = Wire::cursor(root.get("next_cursor"))?;
        let rows = Wire::array(root.get("markets"), 5)?;
        if rows.is_empty() {
            return Ok(None);
        }
        for item in rows {
            let row = Wire::mapping(Some(item))?;
            let market = GammaMarket::from_wire(item)?;
            if let Some(ref c) = cond
                && !market.condition_id.eq_ignore_ascii_case(c)
            {
                return Err(api_err("schema"));
            }
            if market.trading_ids.iter().any(|tid| tid == &asset) {
                return Ok(Some(decode_market_metadata(row, &market)?));
            }
        }
        Err(api_err("schema"))
    }

    /// Fetch `/markets?condition_ids=<cid>&limit=2` and verify `closed == true`, UMA/v2 `"resolved"`
    /// status, exact conserved binary payout vector (`[1, 0]` / `[0, 1]`), and SHA-256 evidence digest
    ///.
    pub async fn resolve_market_payout_vector(
        &self,
        condition_id: &str,
    ) -> Result<GammaMarketResolution, BotError> {
        self.resolve_market_payout_vector_at(condition_id, Utc::now(), 120)
            .await
    }

    pub async fn resolve_market_payout_vector_at(
        &self,
        condition_id: &str,
        observed_at: DateTime<Utc>,
        validity_seconds: u64,
    ) -> Result<GammaMarketResolution, BotError> {
        if !(1..=3600).contains(&validity_seconds) {
            return Err(resolution_err("redemption_resolution_invalid"));
        }
        let cond = Wire::hex_sized(Some(&Value::String(condition_id.trim().to_owned())), 32)
            .map_err(|_| resolution_err("redemption_market_invalid"))?
            .to_ascii_lowercase();

        let val = self
            .transport
            .get_json(
                PolymarketService::Gamma,
                "/markets",
                // Without the flag the catalogue leaves closed markets out.
                &[("condition_ids", &cond), ("closed", "true"), ("limit", "2")],
                RequestAuth::None,
                false,
            )
            .await
            .map_err(|e| match e {
                BotError::PolymarketApi { ref code, .. } if code == "deadline" => {
                    resolution_err("redemption_resolution_timeout")
                }
                _ => resolution_err("redemption_resolution_unavailable"),
            })?;

        parse_gamma_resolution_document(&val, &cond, observed_at, validity_seconds)
    }

    /// What one share of every outcome pays, for those of `conditions` that are resolved.
    ///
    /// Markets that cannot be read are left out; the next call asks for them again.
    pub async fn resolved_payouts(
        &self,
        conditions: &[String],
    ) -> Result<Vec<ResolvedOutcome>, BotError> {
        let mut outcomes = Vec::new();
        for batch in conditions.chunks(RESOLUTION_BATCH) {
            let limit = batch.len().to_string();
            let mut query = vec![("closed", "true"), ("limit", limit.as_str())];
            query.extend(batch.iter().map(|id| ("condition_ids", id.as_str())));
            let rows = self
                .transport
                .get_json(
                    PolymarketService::Gamma,
                    "/markets",
                    &query,
                    RequestAuth::None,
                    false,
                )
                .await?;
            for row in Wire::array(Some(&rows), batch.len())? {
                outcomes.extend(resolved_outcomes(row).unwrap_or_default());
            }
        }
        Ok(outcomes)
    }

    /// Fetch single Gamma `/markets` row matching `condition_id` (`closed=true` then `closed=false`),
    /// used by `PolymarketSettlementGateway::inspect` to cross-check market metadata against chain.
    pub async fn fetch_single_market_row_by_condition(
        &self,
        condition_id: &str,
    ) -> Result<Value, BotError> {
        let cond = Wire::hex_sized(Some(&Value::String(condition_id.trim().to_owned())), 32)?
            .to_ascii_lowercase();
        for closed_flag in ["true", "false"] {
            let val = self
                .transport
                .get_json(
                    PolymarketService::Gamma,
                    "/markets",
                    &[
                        ("condition_ids", &cond),
                        ("closed", closed_flag),
                        ("limit", "2"),
                    ],
                    RequestAuth::None,
                    false,
                )
                .await?;
            let rows = Wire::array(Some(&val), 2)?;
            if rows.is_empty() {
                continue;
            }
            if rows.len() != 1 || !rows[0].is_object() {
                return Err(resolution_err("redemption_market_metadata_invalid"));
            }
            return Ok(rows[0].clone());
        }
        Err(resolution_err("redemption_market_metadata_not_found"))
    }
}

struct CachedResolution {
    expires_at: Instant,
    resolution: GammaMarketResolution,
}

/// Bounded TTL + LRU caching resolution reader (`GammaMarketResolutionSource`).
pub struct GammaMarketResolutionSource {
    gamma: PolymarketGammaClient,
    cache_ttl: Duration,
    validity_seconds: u64,
    cache: Mutex<LruCache<String, CachedResolution>>,
}

impl GammaMarketResolutionSource {
    pub fn new(
        gamma: PolymarketGammaClient,
        cache_ttl: Duration,
        validity_seconds: u64,
        max_entries: usize,
    ) -> Result<Self, BotError> {
        if !(1..=3600).contains(&validity_seconds)
            || cache_ttl > Duration::from_secs(validity_seconds)
            || !(1..=4096).contains(&max_entries)
        {
            return Err(BotError::Config(
                "gamma_resolution_source_bounds_invalid".to_owned(),
            ));
        }
        let cap = NonZeroUsize::new(max_entries).unwrap_or(NonZeroUsize::MIN);
        Ok(Self {
            gamma,
            cache_ttl,
            validity_seconds,
            cache: Mutex::new(LruCache::new(cap)),
        })
    }

    pub async fn read(
        &self,
        condition_id: &str,
        now: DateTime<Utc>,
    ) -> Result<GammaMarketResolution, BotError> {
        let cond = Wire::hex_sized(Some(&Value::String(condition_id.trim().to_owned())), 32)
            .map_err(|_| resolution_err("redemption_market_invalid"))?
            .to_ascii_lowercase();
        let mono_now = Instant::now();

        if !self.cache_ttl.is_zero() {
            let mut guard = self.cache.lock();
            if let Some(entry) = guard.get(&cond) {
                if mono_now < entry.expires_at && now < entry.resolution.valid_until {
                    return Ok(entry.resolution.clone());
                }
                guard.pop(&cond);
            }
        }

        let res = self
            .gamma
            .resolve_market_payout_vector_at(&cond, now, self.validity_seconds)
            .await?;

        if !self.cache_ttl.is_zero() {
            self.cache.lock().put(
                cond,
                CachedResolution {
                    expires_at: Instant::now() + self.cache_ttl,
                    resolution: res.clone(),
                },
            );
        }
        Ok(res)
    }
}

fn resolution_err(code: &str) -> BotError {
    BotError::PolymarketApi {
        code: code.to_owned(),
        status: None,
        ambiguous: false,
    }
}

fn parse_gamma_json_array(val: Option<&Value>) -> Result<Vec<Value>, BotError> {
    match val {
        Some(Value::Array(arr)) => Ok(arr.clone()),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Err(resolution_err("redemption_resolution_invalid"));
            }
            let decoded = Wire::decode(trimmed.as_bytes(), 8192)
                .map_err(|_| resolution_err("redemption_resolution_invalid"))?;
            decoded
                .as_array()
                .cloned()
                .ok_or_else(|| resolution_err("redemption_resolution_invalid"))
        }
        _ => Err(resolution_err("redemption_resolution_invalid")),
    }
}

fn parse_conserved_outcome_prices(val: Option<&Value>) -> Result<([u128; 2], u128), BotError> {
    let arr =
        parse_gamma_json_array(val).map_err(|_| resolution_err("redemption_payout_invalid"))?;
    if arr.len() != 2 {
        return Err(resolution_err("redemption_payout_invalid"));
    }
    let mut parsed_prices: Vec<ExactDecimal> = Vec::with_capacity(2);
    let mut max_scale: u32 = 0;

    for item in &arr {
        let raw_s = match item {
            Value::String(s) => s.clone(),
            Value::Number(n) => {
                let ns = n.to_string();
                if ns.contains('.') || ns.contains('e') || ns.contains('E') {
                    // Reject unquoted JSON floats!
                    return Err(resolution_err("redemption_payout_invalid"));
                }
                ns
            }
            _ => return Err(resolution_err("redemption_payout_invalid")),
        };
        let ex = ExactDecimal::parse_str(&raw_s)
            .map_err(|_| resolution_err("redemption_payout_invalid"))?
            .normalized();
        if ex.is_negative() || ex > ExactDecimal::from_u64(1) {
            return Err(resolution_err("redemption_payout_invalid"));
        }
        let plain = ex.to_plain_string();
        let scale = plain
            .split_once('.')
            .map(|(_, frac)| frac.len() as u32)
            .unwrap_or(0);
        if scale > 18 {
            return Err(resolution_err("redemption_payout_invalid"));
        }
        max_scale = max_scale.max(scale);
        parsed_prices.push(ex);
    }

    let denominator: u128 = 10u128.pow(max_scale);
    let den_ex = ExactDecimal::from_decimal(Decimal::from(denominator));
    let mut numerators = [0u128; 2];
    for (i, px) in parsed_prices.iter().enumerate() {
        let prod = px.mul_exact(&den_ex).normalized();
        let prod_str = prod.to_plain_string();
        if prod_str.contains('.') {
            return Err(resolution_err("redemption_payout_invalid"));
        }
        numerators[i] = prod_str
            .parse::<u128>()
            .map_err(|_| resolution_err("redemption_payout_invalid"))?;
    }

    let sum = numerators[0]
        .checked_add(numerators[1])
        .ok_or_else(|| resolution_err("redemption_payout_invalid"))?;
    if sum != denominator {
        return Err(resolution_err("redemption_payout_invalid"));
    }
    Ok((numerators, denominator))
}

fn parse_gamma_resolution_document(
    payload: &Value,
    condition: &str,
    observed_at: DateTime<Utc>,
    validity_seconds: u64,
) -> Result<GammaMarketResolution, BotError> {
    let arr = payload
        .as_array()
        .ok_or_else(|| resolution_err("redemption_resolution_invalid"))?;
    if arr.is_empty() {
        return Err(resolution_err("redemption_market_not_found"));
    }
    if arr.len() != 1 {
        return Err(resolution_err("redemption_resolution_ambiguous"));
    }
    let row = arr[0]
        .as_object()
        .ok_or_else(|| resolution_err("redemption_resolution_invalid"))?;

    let doc_cond = row
        .get("conditionId")
        .or_else(|| row.get("condition_id"))
        .and_then(Value::as_str)
        .ok_or_else(|| resolution_err("redemption_resolution_invalid"))?;
    if !doc_cond.eq_ignore_ascii_case(condition) {
        return Err(resolution_err("redemption_resolution_invalid"));
    }

    let tok_arr = parse_gamma_json_array(
        row.get("clobTokenIds")
            .or_else(|| row.get("clob_token_ids"))
            .or_else(|| row.get("positionIds")),
    )?;
    if tok_arr.len() != 2 {
        return Err(resolution_err("redemption_resolution_invalid"));
    }
    let t0 = Wire::uint_str(Some(&tok_arr[0]))
        .map_err(|_| resolution_err("redemption_resolution_invalid"))?;
    let t1 = Wire::uint_str(Some(&tok_arr[1]))
        .map_err(|_| resolution_err("redemption_resolution_invalid"))?;
    if t0 == "0" || t1 == "0" || t0 == t1 {
        return Err(resolution_err("redemption_resolution_invalid"));
    }

    let negative_risk = row
        .get("negRisk")
        .and_then(Value::as_bool)
        .ok_or_else(|| resolution_err("redemption_resolution_invalid"))?;
    let closed = row
        .get("closed")
        .and_then(Value::as_bool)
        .ok_or_else(|| resolution_err("redemption_resolution_invalid"))?;

    // Protocol V2 markets carry a null UMA status next to their own one.
    let status_val = ["umaResolutionStatus", "resolutionStatus"]
        .iter()
        .filter_map(|name| row.get(*name))
        .find(|status| !status.is_null());
    let uma_status: Option<String> = match status_val {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        _ => return Err(resolution_err("redemption_resolution_invalid")),
    };

    let resolved = closed && uma_status.as_deref() == Some("resolved");
    let closed_time_str = match row.get("closedTime") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        _ => return Err(resolution_err("redemption_resolution_invalid")),
    };

    let (finalized_at, payout_numerators, payout_denominator) = if resolved {
        let fin = closed_time_str
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|s| {
                DateTime::parse_from_rfc3339(s)
                    .or_else(|_| DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%#z"))
                    .ok()
            })
            .map(|dt| dt.with_timezone(&Utc));
        let (nums, den) = parse_conserved_outcome_prices(row.get("outcomePrices"))?;
        (fin, nums, den)
    } else {
        (None, [0, 0], 0)
    };

    let digest_doc = serde_json::json!({
        "closed": closed,
        "closed_time": closed_time_str,
        "condition_id": condition,
        "negative_risk": negative_risk,
        "observed_at": observed_at.to_rfc3339(),
        "outcome_prices": if resolved { row.get("outcomePrices").cloned().unwrap_or(Value::Null) } else { Value::Null },
        "payout_denominator": payout_denominator,
        "payout_numerators": [payout_numerators[0], payout_numerators[1]],
        "resolved": resolved,
        "token_ids": [&t0, &t1],
        "uma_resolution_status": uma_status,
    });
    let canonical = canonicalize_sorted_json(&digest_doc)
        .map_err(|_| resolution_err("redemption_resolution_invalid"))?;
    let evidence_sha256 = hex::encode(Sha256::digest(canonical.as_bytes()));

    Ok(GammaMarketResolution {
        condition_id: condition.to_owned(),
        token_ids: [t0, t1],
        negative_risk,
        closed,
        resolved,
        finalized_at,
        payout_numerators,
        payout_denominator,
        observed_at,
        valid_until: observed_at + ChronoDuration::seconds(validity_seconds as i64),
        evidence_reference: format!("gamma:market:{condition}"),
        evidence_sha256,
    })
}

fn opt_meta_text(val: Option<&Value>, max_len: usize) -> Result<String, BotError> {
    match val {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(s)) => {
            if s.len() > max_len
                || s.chars()
                    .any(|ch| (ch < ' ' && !matches!(ch, '\t' | '\n' | '\r')) || ch == '\x7f')
            {
                return Err(api_err("schema"));
            }
            Ok(s.replace(['\r', '\n', '\t'], " ").trim().to_owned())
        }
        _ => Err(api_err("schema")),
    }
}

fn opt_non_neg_decimal(val: Option<&Value>) -> Result<Decimal, BotError> {
    match val {
        None | Some(Value::Null) => Ok(Decimal::ZERO),
        Some(Value::String(s)) if s.is_empty() => Ok(Decimal::ZERO),
        Some(v) => {
            let parsed = Wire::decimal(Some(v), true)?;
            Ok(if parsed > Decimal::ZERO {
                parsed
            } else {
                Decimal::ZERO
            })
        }
    }
}

fn decode_market_metadata(
    row: &serde_json::Map<String, Value>,
    market: &GammaMarket,
) -> Result<HashMap<String, GammaMarketMetadata>, BotError> {
    let title = opt_meta_text(row.get("question"), 1024)?;
    let slug = opt_meta_text(row.get("slug"), 512)?;
    let raw_category = opt_meta_text(row.get("category"), 256)?;
    let sports_type = opt_meta_text(row.get("sportsMarketType"), 128)?;
    let liquidity = opt_non_neg_decimal(row.get("liquidityNum").or_else(|| row.get("liquidity")))?;
    let volume_24h = opt_non_neg_decimal(row.get("volume24hr"))?;
    let end_date_raw = opt_meta_text(row.get("endDate").or_else(|| row.get("endDateIso")), 64)?;
    let resolved = if market.version == "v2" {
        opt_meta_text(row.get("resolutionStatus"), 64)?.eq_ignore_ascii_case("resolved")
    } else {
        opt_meta_text(row.get("umaResolutionStatus"), 64)?.eq_ignore_ascii_case("resolved")
    };

    let mut tags = Vec::new();
    if let Some(raw_tags) = row.get("tags")
        && !raw_tags.is_null()
    {
        for item in Wire::array(Some(raw_tags), 256)?.iter().take(64) {
            let tag_obj = Wire::mapping(Some(item))?;
            for key in ["slug", "label"] {
                let t = opt_meta_text(tag_obj.get(key), 128)?;
                if !t.is_empty() {
                    tags.push(t);
                }
            }
        }
    }

    let event_id = row
        .get("events")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_object)
        .and_then(|ev| ev.get("id").or_else(|| ev.get("slug")))
        .and_then(|v| {
            v.as_str()
                .map(|s| s.trim().to_owned())
                .or_else(|| v.as_u64().map(|n| n.to_string()))
                .or_else(|| v.as_i64().map(|n| n.to_string()))
        })
        .filter(|s| !s.is_empty() && s.len() <= 256)
        .or_else(|| {
            row.get("negRiskMarketID")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty() && s.len() <= 256)
        })
        .unwrap_or_default();

    let mut out = HashMap::with_capacity(market.trading_ids.len());
    for (asset, outcome) in market.trading_ids.iter().zip(market.outcomes.iter()) {
        out.insert(
            asset.clone(),
            GammaMarketMetadata {
                condition_id: market.condition_id.clone(),
                event_id: event_id.clone(),
                outcome_label: outcome.clone(),
                market_title: title.clone(),
                slug: slug.clone(),
                raw_category: raw_category.clone(),
                tags: tags.clone(),
                sports_market_type: sports_type.clone(),
                liquidity_usdc: liquidity,
                volume_24h_usdc: volume_24h,
                end_date_raw: end_date_raw.clone(),
                closed: market.closed,
                resolved,
            },
        );
    }
    Ok(out)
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
    async fn gamma_resolve_market_payout_vector_enforces_closed_conservation_and_sha256() {
        let cond = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let app = Router::new().route(
            "/markets",
            get(|| async move {
                (
                    StatusCode::OK,
                    [("content-type", "application/json")],
                    serde_json::json!([{
                        "conditionId": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "negRisk": false,
                        "closed": true,
                        "umaResolutionStatus": "resolved",
                        "outcomes": "[\"Yes\", \"No\"]",
                        "outcomePrices": "[\"1\", \"0\"]",
                        "clobTokenIds": "[\"1001\", \"1002\"]"
                    }])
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
            gamma: format!("http://{addr}"),
            ..PolymarketOrigins::default()
        };
        let transport =
            PolymarketHttpTransport::new(origins, RequestBudget::default()).expect("transport");
        let gamma = PolymarketGammaClient::new(transport);

        let now = Utc::now();
        let res = gamma
            .resolve_market_payout_vector_at(cond, now, 60)
            .await
            .expect("resolve");
        assert!(res.closed);
        assert!(res.resolved);
        assert_eq!(res.payout_numerators, [1, 0]);
        assert_eq!(res.payout_denominator, 1);
        assert_eq!(res.evidence_sha256.len(), 64);

        let cached_source =
            GammaMarketResolutionSource::new(gamma, Duration::from_secs(30), 60, 32)
                .expect("source");
        let cached1 = cached_source
            .read(cond, now)
            .await
            .expect("cached resolve 1");
        let cached2 = cached_source
            .read(cond, now + ChronoDuration::seconds(1))
            .await
            .expect("cached resolve 2");
        assert_eq!(cached1.evidence_sha256, res.evidence_sha256);
        assert_eq!(cached2.evidence_sha256, cached1.evidence_sha256);
    }
}
