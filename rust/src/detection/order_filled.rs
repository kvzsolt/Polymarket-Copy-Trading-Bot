//! Polymarket CTF Exchange V2 `OrderFilled` (`0xd543adfd...`, 7 non-indexed words) log decoder,
//! watched-leader attribution, `eth_subscribe` filter builder, and `LeaderSellFractionResolver`
//! (`0.15` emergency fraction + BUY scope pause latch).

use std::collections::HashSet;
use std::str::FromStr;

use ahash::AHashSet;
use chrono::{DateTime, Utc};
use num_bigint::BigUint;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::contracts::{
    CTF_EXCHANGE_V2_ADDRESS, EXCHANGE_V3_ADDRESS, NEG_RISK_EXCHANGE_V2_ADDRESS,
};
use crate::math::units::{Bytes32, EvmAddress, MICRO_SCALE, OrderSide};

/// `keccak256("OrderFilled(bytes32,address,address,uint8,uint256,uint256,uint256,uint256,bytes32,bytes32)")`
pub const ORDER_FILLED_TOPIC0_HEX: &str =
    "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee";

pub const ORDER_FILLED_TOPIC0_BYTES: [u8; 32] = [
    0xd5, 0x43, 0xad, 0xfd, 0x94, 0x57, 0x73, 0xf1, 0xa6, 0x2f, 0x74, 0xf0, 0xee, 0x55, 0xa5, 0xe3,
    0xb9, 0xb1, 0xa2, 0x82, 0x62, 0x98, 0x0b, 0xa9, 0x0b, 0x1a, 0x89, 0xf2, 0xea, 0x84, 0xd8, 0xee,
];

/// 7 non-indexed 32-byte words = `224` bytes (`0xe0`).
pub const ORDER_FILLED_DATA_BYTES: usize = 7 * 32;

pub const MAKER_SIDE_BUY: u8 = 0;
pub const MAKER_SIDE_SELL: u8 = 1;
pub const WATCHED_TOPIC_FILTER_CAP: usize = 100;
/// Largest raw amount that `Decimal` can hold (96 bits). Converting a larger one panics.
pub const MAX_FILL_AMOUNT: u128 = (1 << 96) - 1;

/// Emergency sell fraction (`15%`) applied when receipt-backed pre-fill leader inventory proof is unavailable.
pub const EMERGENCY_SELL_FRACTION_STR: &str = "0.15";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DetectionConfidence {
    MarketUnattributed,
    PendingProbable,
    MinedAuthoritative,
    ConfirmedFinal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WatchedRole {
    Maker,
    Taker,
}

impl WatchedRole {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Maker => "maker",
            Self::Taker => "taker",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedOrderFilledLog {
    pub order_hash: Bytes32,
    pub maker: EvmAddress,
    pub taker: EvmAddress,
    pub maker_side: u8,
    pub token_id: String,
    pub maker_amount_filled: u128,
    pub taker_amount_filled: u128,
    pub fee: u128,
    pub builder: Bytes32,
    pub metadata: Bytes32,
    pub tx_hash: String,
    pub log_index: u64,
    pub block_number: Option<u64>,
    pub block_hash: String,
    /// Optional Alchemy `blockTimestamp` hex field, validated as `^0x[0-9a-fA-F]{1,16}$`.
    pub block_timestamp: Option<u64>,
    pub exchange: EvmAddress,
}

/// Validate an optional Alchemy `blockTimestamp` field (`^0x[0-9a-fA-F]{1,16}$`).
/// Returns `Ok(None)` when absent, `Ok(Some(secs))` when valid hex, or `Err` when malformed.
pub fn validate_alchemy_block_timestamp(log: &Value) -> Result<Option<u64>, &'static str> {
    let Some(obj) = log.as_object() else {
        return Ok(None);
    };
    let Some(raw) = obj.get("blockTimestamp") else {
        return Ok(None);
    };
    let Some(s) = raw.as_str() else {
        return Err("evidence_invalid_payload");
    };
    let Some(hex_part) = s.strip_prefix("0x") else {
        return Err("evidence_invalid_payload");
    };
    if hex_part.is_empty()
        || hex_part.len() > 16
        || !hex_part.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err("evidence_invalid_payload");
    }
    u64::from_str_radix(hex_part, 16)
        .map(Some)
        .map_err(|_| "evidence_invalid_payload")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OnchainTradeSignal {
    pub leader_wallet: EvmAddress,
    pub token_id: String,
    pub side: OrderSide,
    pub size: Decimal,
    pub price: Decimal,
    pub usdc_size: Decimal,
    pub tx_hash: String,
    pub confidence: DetectionConfidence,
    pub maker_side: u8,
    pub watched_role: WatchedRole,
    pub event_ts: Option<u64>,
    #[serde(default)]
    pub observed_at: Option<DateTime<Utc>>,
    pub log_index: Option<u64>,
    pub condition_id: String,
    pub provisional: bool,
    pub exchange: EvmAddress,
    pub order_hash: Option<Bytes32>,
    pub block_number: Option<u64>,
    pub block_hash: String,
    pub leader_sell_fraction: Option<Decimal>,
    pub sell_fraction_resolution: String,
    /// Settlement this fill was first copied under, when the present one replaced it.
    #[serde(default)]
    pub origin_tx: Option<String>,
    /// How many fills of the same order came before this one in the same settlement.
    #[serde(default)]
    pub occurrence: u32,
}

/// Fast zero-panic decoder for `eth_subscribe("logs")` `OrderFilled` log objects.
/// Returns `None` on `removed: true`, unknown exchange contracts, non-`OrderFilled` topics, or malformed hex.
pub fn decode_order_filled_log(log: &Value) -> Option<DecodedOrderFilledLog> {
    let obj = log.as_object()?;
    if obj.get("removed").and_then(Value::as_bool).unwrap_or(false) {
        return None;
    }

    let tx_hash_raw = obj
        .get("transactionHash")
        .or_else(|| obj.get("transaction_hash"))
        .and_then(Value::as_str)?;
    if tx_hash_raw.len() != 66
        || !tx_hash_raw.starts_with("0x") && !tx_hash_raw.starts_with("0X")
        || !tx_hash_raw[2..].bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    let tx_hash = tx_hash_raw.to_ascii_lowercase();

    let log_index = parse_hex_or_int_u64(obj.get("logIndex").or_else(|| obj.get("log_index"))?)?;

    let addr_str = obj.get("address")?.as_str()?;
    let exchange = EvmAddress::from_str(addr_str).ok()?;
    let ex_lower = exchange.to_lower_hex();
    if ex_lower != CTF_EXCHANGE_V2_ADDRESS
        && ex_lower != NEG_RISK_EXCHANGE_V2_ADDRESS
        && ex_lower != EXCHANGE_V3_ADDRESS
    {
        return None;
    }

    let topics = obj.get("topics")?.as_array()?;
    if topics.len() < 4 {
        return None;
    }
    let topic0 = parse_topic_bytes32(topics[0].as_str()?)?;
    if topic0 != ORDER_FILLED_TOPIC0_BYTES {
        return None;
    }
    let order_hash = Bytes32::from_bytes(parse_topic_bytes32(topics[1].as_str()?)?);
    let maker = parse_topic_address(topics[2].as_str()?)?;
    let taker = parse_topic_address(topics[3].as_str()?)?;

    let data_str = obj.get("data")?.as_str()?;
    let data_hex = data_str
        .strip_prefix("0x")
        .or_else(|| data_str.strip_prefix("0X"))
        .unwrap_or(data_str);
    if data_hex.len() < ORDER_FILLED_DATA_BYTES * 2 {
        return None;
    }
    let mut data = [0u8; ORDER_FILLED_DATA_BYTES];
    hex::decode_to_slice(&data_hex[..ORDER_FILLED_DATA_BYTES * 2], &mut data).ok()?;

    let maker_side_u128 = word_to_u128(&data, 0)?;
    if maker_side_u128 > 1 {
        return None;
    }
    let maker_side = maker_side_u128 as u8;
    let token_id = BigUint::from_bytes_be(&data[32..64]).to_str_radix(10);
    let maker_amount_filled = word_to_u128(&data, 2)?;
    let taker_amount_filled = word_to_u128(&data, 3)?;
    let fee = word_to_u128(&data, 4)?;

    let mut builder_arr = [0u8; 32];
    builder_arr.copy_from_slice(&data[160..192]);
    let mut meta_arr = [0u8; 32];
    meta_arr.copy_from_slice(&data[192..224]);

    let block_number = obj
        .get("blockNumber")
        .or_else(|| obj.get("block_number"))
        .and_then(parse_hex_or_int_u64);
    let block_hash = obj
        .get("blockHash")
        .or_else(|| obj.get("block_hash"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();

    let block_timestamp = match validate_alchemy_block_timestamp(log) {
        Ok(ts) => ts,
        Err(_) => return None,
    };

    Some(DecodedOrderFilledLog {
        order_hash,
        maker,
        taker,
        maker_side,
        token_id,
        maker_amount_filled,
        taker_amount_filled,
        fee,
        builder: Bytes32::from_bytes(builder_arr),
        metadata: Bytes32::from_bytes(meta_arr),
        tx_hash,
        log_index,
        block_number,
        block_hash,
        block_timestamp,
        exchange,
    })
}

/// Attribute a decoded `OrderFilled` log to the watched wallet that owns the filled order.
///
/// The V2 exchanges emit one log per order in a match, including the taker's own order, so the
/// `maker` field alone covers every fill of a wallet. The `taker` field of the other logs names
/// the counterparty: matching it too would repeat the same trade once per resting order, and as
/// a trade in the opposite outcome whenever the match mints or merges shares.
pub fn build_signal_from_log(
    log: &DecodedOrderFilledLog,
    watched_wallets: &AHashSet<EvmAddress>,
    event_ts: Option<u64>,
    condition_id: &str,
) -> Option<OnchainTradeSignal> {
    if !watched_wallets.contains(&log.maker)
        || log.maker_amount_filled.max(log.taker_amount_filled) > MAX_FILL_AMOUNT
    {
        return None;
    }
    let side = watched_side_from_maker_side(log.maker_side, WatchedRole::Maker);
    let (size, price, usdc_size) = amounts_to_size_price_usdc(
        log.maker_side,
        log.maker_amount_filled,
        log.taker_amount_filled,
    );

    Some(OnchainTradeSignal {
        leader_wallet: log.maker,
        token_id: log.token_id.clone(),
        side,
        size,
        price,
        usdc_size,
        tx_hash: log.tx_hash.clone(),
        confidence: DetectionConfidence::MinedAuthoritative,
        maker_side: log.maker_side,
        watched_role: WatchedRole::Maker,
        event_ts,
        observed_at: Some(Utc::now()),
        log_index: Some(log.log_index),
        condition_id: condition_id.to_owned(),
        provisional: false,
        exchange: log.exchange,
        order_hash: Some(log.order_hash),
        block_number: log.block_number,
        block_hash: log.block_hash.clone(),
        leader_sell_fraction: None,
        sell_fraction_resolution: String::new(),
        origin_tx: None,
        occurrence: 0,
    })
}

#[inline]
pub const fn watched_side_from_maker_side(maker_side: u8, role: WatchedRole) -> OrderSide {
    match (role, maker_side) {
        (WatchedRole::Maker, MAKER_SIDE_BUY) => OrderSide::Buy,
        (WatchedRole::Maker, _) => OrderSide::Sell,
        (WatchedRole::Taker, MAKER_SIDE_BUY) => OrderSide::Sell,
        (WatchedRole::Taker, _) => OrderSide::Buy,
    }
}

pub fn amounts_to_size_price_usdc(
    maker_side: u8,
    maker_filled: u128,
    taker_filled: u128,
) -> (Decimal, Decimal, Decimal) {
    let (size_raw, usdc_raw) = match maker_side {
        MAKER_SIDE_BUY => (taker_filled, maker_filled),
        MAKER_SIDE_SELL => (maker_filled, taker_filled),
        _ => return (Decimal::ZERO, Decimal::ZERO, Decimal::ZERO),
    };
    let scale = Decimal::from(MICRO_SCALE);
    let size = Decimal::from(size_raw) / scale;
    let usdc = Decimal::from(usdc_raw) / scale;
    let price = if maker_filled == 0 || taker_filled == 0 {
        Decimal::ZERO
    } else if maker_side == MAKER_SIDE_BUY {
        Decimal::from(maker_filled) / Decimal::from(taker_filled)
    } else {
        Decimal::from(taker_filled) / Decimal::from(maker_filled)
    };
    (size, price, usdc)
}

impl OnchainTradeSignal {
    /// Change of the leader's position: positive for a BUY, negative for a SELL.
    #[must_use]
    pub fn net_shares(&self) -> Decimal {
        match self.side {
            OrderSide::Buy => self.size,
            OrderSide::Sell => -self.size,
        }
    }

    /// Identity of the copied fill, equal for its pending and its mined observation.
    ///
    /// The durable order intent is keyed on this value, so acting on a pending fill makes a
    /// second order from its mined twin impossible, also after a restart and also when another
    /// transaction replaced the pending one. 128 bits of the order hash keep it within the 128
    /// characters that stored signal ids allow.
    #[must_use]
    pub fn copy_event_id(&self) -> String {
        let Some(hash) = self.order_hash else {
            return format!("{}:{}", self.tx_hash, self.log_index.unwrap_or(0));
        };
        let settlement = self.origin_tx.as_ref().unwrap_or(&self.tx_hash);
        let id = format!("{settlement}:{}", &hash.to_lower_hex()[2..34]);
        match self.occurrence {
            0 => id,
            n => format!("{id}:{n}"),
        }
    }
}

pub type OrderFilledSignal = OnchainTradeSignal;

/// Group watched wallets into `group_size`-capped (`default 100`) `(maker_role_sub, taker_role_sub)`
/// `eth_subscribe("logs")` batches so rosters larger than `100` leaders never drop any wallet.
pub fn grouped_log_subscription_batches(
    watched_wallets: &[EvmAddress],
    group_size: usize,
) -> Vec<Vec<Value>> {
    if watched_wallets.is_empty() {
        return Vec::new();
    }
    let mut unique: Vec<String> = watched_wallets
        .iter()
        .map(|a| format!("0x{:0>64}", &a.to_lower_hex()[2..]))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    unique.sort();

    let step = if group_size == 0 {
        WATCHED_TOPIC_FILTER_CAP
    } else {
        group_size
    };
    let addresses = vec![
        CTF_EXCHANGE_V2_ADDRESS,
        NEG_RISK_EXCHANGE_V2_ADDRESS,
        EXCHANGE_V3_ADDRESS,
    ];
    let topic0 = vec![ORDER_FILLED_TOPIC0_HEX];

    let mut batches = Vec::with_capacity(unique.len().div_ceil(step));
    for chunk in unique.chunks(step) {
        batches.push(vec![
            serde_json::json!(["logs", { "address": addresses, "topics": [topic0, Value::Null, chunk] }]),
            serde_json::json!(["logs", { "address": addresses, "topics": [topic0, Value::Null, Value::Null, chunk] }]),
        ]);
    }
    batches
}

/// Build `(maker_role_sub, taker_role_sub)` `eth_subscribe("logs")` parameter arrays chunked in
/// `WATCHED_TOPIC_FILTER_CAP` (`100`) batches, returning an empty vec when `watched` is empty.
pub fn log_subscription_params_for_watched(watched: &[EvmAddress]) -> Vec<Value> {
    grouped_log_subscription_batches(watched, WATCHED_TOPIC_FILTER_CAP)
        .into_iter()
        .flatten()
        .collect()
}

/// Receipt-backed leader pre-fill inventory proof & `0.15` emergency degradation + BUY scope pause guard.
#[derive(Debug, Default)]
pub struct LeaderSellScopeGuard {
    degraded_scopes: parking_lot::RwLock<AHashSet<(EvmAddress, String)>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SellFractionDecision {
    pub fraction: Decimal,
    pub resolution: &'static str,
    pub degraded_scope_latched: bool,
}

impl LeaderSellScopeGuard {
    pub fn new() -> Self {
        Self::default()
    }

    /// Resolve leader SELL fraction:
    /// - If `prefill_balance_shares` is proven (`> 0`), computes `min(1, sold_shares / prefill_balance)`
    ///   and clears any prior degraded latch on `(leader, token_id)`.
    /// - Otherwise degrades to `emergency_fraction = 0.15` AND latches a BUY pause on `(leader, token_id)`.
    pub fn resolve_sell_fraction(
        &self,
        leader: EvmAddress,
        token_id: &str,
        sold_shares: Decimal,
        proven_prefill_balance: Option<Decimal>,
    ) -> SellFractionDecision {
        if let Some(prefill) = proven_prefill_balance
            && prefill > Decimal::ZERO
            && sold_shares > Decimal::ZERO
        {
            self.degraded_scopes
                .write()
                .remove(&(leader, token_id.to_owned()));
            let raw = (sold_shares / prefill).min(Decimal::ONE);
            return SellFractionDecision {
                fraction: raw,
                resolution: "receipt_prefill_proven",
                degraded_scope_latched: false,
            };
        }
        self.degraded_scopes
            .write()
            .insert((leader, token_id.to_owned()));
        SellFractionDecision {
            fraction: Decimal::new(15, 2), // 0.15
            resolution: "emergency_fallback_0_15",
            degraded_scope_latched: true,
        }
    }

    /// Clear degraded latch when a subsequent receipt-proven event arrives for `(leader, token_id)`.
    pub fn clear_on_proven_event(&self, leader: EvmAddress, token_id: &str) {
        self.degraded_scopes
            .write()
            .remove(&(leader, token_id.to_owned()));
    }

    /// Returns `true` when new follower `BUY` entries must be denied (`leader_sell_fraction_scope_degraded`).
    pub fn is_buy_paused(&self, leader: EvmAddress, token_id: &str) -> bool {
        self.degraded_scopes
            .read()
            .contains(&(leader, token_id.to_owned()))
    }

    /// Rehydrate degraded `(leader, token_id)` BUY-pause scopes from durable PostgreSQL storage on startup.
    pub fn hydrate_degraded_scopes(
        &self,
        scopes: impl IntoIterator<Item = (EvmAddress, String)>,
    ) -> usize {
        let mut guard = self.degraded_scopes.write();
        let mut count = 0_usize;
        for pair in scopes {
            if guard.insert(pair) {
                count += 1;
            }
        }
        count
    }
}

fn parse_hex_or_int_u64(v: &Value) -> Option<u64> {
    match v {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => {
            let rest = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X"))?;
            if rest.is_empty() || rest.len() > 16 {
                return None;
            }
            u64::from_str_radix(rest, 16).ok()
        }
        _ => None,
    }
}

fn parse_topic_bytes32(s: &str) -> Option<[u8; 32]> {
    let rest = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .unwrap_or(s);
    if rest.len() > 64 {
        return None;
    }
    let padded = format!("{rest:0>64}");
    let mut out = [0u8; 32];
    hex::decode_to_slice(&padded, &mut out).ok()?;
    Some(out)
}

fn parse_topic_address(s: &str) -> Option<EvmAddress> {
    let b32 = parse_topic_bytes32(s)?;
    let mut addr = [0u8; 20];
    addr.copy_from_slice(&b32[12..32]);
    Some(EvmAddress::from_bytes(addr))
}

fn word_to_u128(data: &[u8], word_idx: usize) -> Option<u128> {
    let start = word_idx * 32;
    let slice = &data[start..start + 32];
    if slice[0..16].iter().any(|&b| b != 0) {
        return None;
    }
    let mut low = [0u8; 16];
    low.copy_from_slice(&slice[16..32]);
    Some(u128::from_be_bytes(low))
}
