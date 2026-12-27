//! Bravado mempool fill feed: grant, subscriptions and frame decoding.
//!
//! The feed reports every Polymarket settlement first as `pending` (decoded from the Polygon
//! mempool, before the block) and then as `mined` (decoded from the block's `OrderFilled`
//! logs). On 2026-12-23, 80 of 80 sampled mined legs matched the Polygon receipt field by
//! field, and the order hashes of all 198 compared pending and mined pairs were identical.
//!
//! Contract: <https://docs.bravadotrade.com/api/market-data/mempool-feed>.

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use ahash::AHashSet;
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::Sha256;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::http::header::AUTHORIZATION;

use crate::detection::order_filled::{
    MAKER_SIDE_BUY, MAKER_SIDE_SELL, MAX_FILL_AMOUNT, WATCHED_TOPIC_FILTER_CAP, WatchedRole,
    watched_side_from_maker_side,
};
use crate::detection::providers::ProviderFinality;
use crate::domain::contracts::{
    CTF_EXCHANGE_V2_ADDRESS, EXCHANGE_V3_ADDRESS, NEG_RISK_EXCHANGE_V2_ADDRESS,
};
use crate::domain::secrets::REDACTED_MASK;
use crate::error::{BotError, BotResult};
use crate::math::units::{Bytes32, EvmAddress, OrderSide};

const DEFAULT_API_ORIGIN: &str = "https://partner-api.bravadotrade.com";
const DEFAULT_WS_URL: &str = "wss://stream.bravadotrade.com/ws/console";
const TOKEN_PATH: &str = "/mempool/token";
/// SHA-256 of the empty body that every signed GET carries.
const EMPTY_BODY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const TOKEN_TIMEOUT: Duration = Duration::from_secs(5);

/// Credential and endpoints of the feed (`Debug` never prints the credential).
#[derive(Clone)]
pub struct BravadoFeedConfig {
    api_key: String,
    api_secret: String,
    pub api_origin: String,
    pub ws_url: String,
}

impl BravadoFeedConfig {
    /// Build the feed configuration, or `None` when no credential is configured.
    ///
    /// # Errors
    /// Returns `BotError::Config` when only one half of the credential is present.
    pub fn from_credentials(api_key: &str, api_secret: &str) -> BotResult<Option<Self>> {
        let (api_key, api_secret) = (api_key.trim(), api_secret.trim());
        match (api_key.is_empty(), api_secret.is_empty()) {
            (true, true) => Ok(None),
            (false, false) => Ok(Some(Self {
                api_key: api_key.to_owned(),
                api_secret: api_secret.to_owned(),
                api_origin: DEFAULT_API_ORIGIN.to_owned(),
                ws_url: DEFAULT_WS_URL.to_owned(),
            })),
            _ => Err(BotError::Config(
                "detection.bravado.api_key and api_secret must be configured together".into(),
            )),
        }
    }

    /// Exchange the signed credential for a short-lived feed grant.
    ///
    /// # Errors
    /// Returns a transport error that carries the HTTP status but never the credential.
    pub async fn fetch_grant(&self, http: &reqwest::Client) -> BotResult<String> {
        #[derive(Deserialize)]
        struct Grant {
            token: String,
        }
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let signature = sign_get(&self.api_secret, &timestamp, TOKEN_PATH)?;
        let response = http
            .get(format!("{}{TOKEN_PATH}", self.api_origin))
            .timeout(TOKEN_TIMEOUT)
            .header("X-BRAVADO-API-KEY", &self.api_key)
            .header("X-BRAVADO-TIMESTAMP", timestamp)
            .header("X-BRAVADO-SIGNATURE", signature)
            .send()
            .await
            .map_err(|_| BotError::Transport("bravado_grant_request_failed".into()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(BotError::Transport(format!(
                "bravado_grant_refused_{}",
                status.as_u16()
            )));
        }
        response
            .json::<Grant>()
            .await
            .map(|grant| grant.token)
            .map_err(|_| BotError::Transport("bravado_grant_malformed".into()))
    }

    /// Build the WebSocket upgrade. The grant travels as a header, so it can never show up in
    /// a logged URL. `mode=full` adds the order hash and log index the bot identifies fills by.
    ///
    /// # Errors
    /// Returns a transport error when the endpoint or the grant is not a valid header value.
    pub fn upgrade_request(&self, grant: &str) -> BotResult<Request> {
        let mut request = format!("{}?mode=full", self.ws_url)
            .into_client_request()
            .map_err(|_| BotError::Transport("bravado_ws_url_invalid".into()))?;
        let mut bearer = HeaderValue::from_str(&format!("Bearer {grant}"))
            .map_err(|_| BotError::Transport("bravado_grant_malformed".into()))?;
        bearer.set_sensitive(true);
        request.headers_mut().insert(AUTHORIZATION, bearer);
        Ok(request)
    }
}

impl fmt::Debug for BravadoFeedConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BravadoFeedConfig")
            .field("api_key", &REDACTED_MASK)
            .field("api_secret", &REDACTED_MASK)
            .field("api_origin", &self.api_origin)
            .field("ws_url", &self.ws_url)
            .finish()
    }
}

fn sign_get(secret: &str, timestamp_ms: &str, path: &str) -> BotResult<String> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())
        .map_err(|_| BotError::Config("bravado_secret_invalid".into()))?;
    mac.update(format!("{timestamp_ms}\nGET\n{path}\n{EMPTY_BODY_SHA256}").as_bytes());
    Ok(hex::encode(mac.finalize().into_bytes()))
}

/// One filtered subscription per 100 wallets.
///
/// The server closes the socket on client messages above 16 KiB, which about 350 wallets in
/// one message would reach.
#[must_use]
pub fn subscription_messages(wallets: &[EvmAddress]) -> Vec<String> {
    let unique: std::collections::BTreeSet<String> =
        wallets.iter().map(EvmAddress::to_lower_hex).collect();
    let unique: Vec<String> = unique.into_iter().collect();
    unique
        .chunks(WATCHED_TOPIC_FILTER_CAP)
        .map(|chunk| {
            json!({
                "op": "sub",
                "streams": ["fills:filtered"],
                "filters": {
                    "wallets": chunk,
                    "status": ["pending", "mined", "reverted", "dropped", "replaced"],
                },
            })
            .to_string()
        })
        .collect()
}

/// Any server frame. Unknown fields are ignored and missing ones stay empty. Legs are decoded
/// one by one, so a malformed leg never discards the other fills of its frame.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct FeedFrame {
    #[serde(rename = "type")]
    pub kind: String,
    pub status: String,
    pub state: String,
    pub code: String,
    pub tx_hash: String,
    exchange: String,
    sender_verified: Option<bool>,
    ts_seen: Option<u64>,
    from: String,
    nonce: Option<u64>,
    block: Option<FeedBlock>,
    legs: Vec<Value>,
}

#[derive(Debug, Default, Clone, Deserialize)]
#[serde(default)]
struct FeedBlock {
    number: u64,
    hash: String,
    timestamp: u64,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct FeedLeg {
    maker: String,
    taker: String,
    token_id: String,
    condition_id: String,
    side: String,
    shares: String,
    usdc: String,
    order_hash: String,
    log_index: Option<u64>,
}

/// Block coordinates that only a mined fill has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MinedFill {
    pub taker: EvmAddress,
    pub log_index: u64,
    pub block_number: u64,
    pub block_hash: String,
}

/// Sender and nonce of a settlement transaction. While the sender's transaction count at a
/// block has not passed the nonce, that block and all earlier ones cannot contain the trade.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettlementNonce {
    pub sender: EvmAddress,
    pub nonce: u64,
}

/// One order fill of a watched leader, in `OrderFilled` terms.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaderFill {
    pub leader: EvmAddress,
    pub tx_hash: String,
    pub order_hash: Bytes32,
    pub maker_side: u8,
    pub token_id: String,
    pub maker_amount: u128,
    pub taker_amount: u128,
    pub exchange: EvmAddress,
    pub condition_id: String,
    pub event_ts: Option<u64>,
    pub settlement: Option<SettlementNonce>,
    /// `None` while the settlement is only pending.
    pub mined: Option<MinedFill>,
    /// Arrival of the frame. A fill may wait for a proof, but its age counts from here.
    pub received_at: DateTime<Utc>,
    /// How many legs of the same order came before this one in the frame.
    pub occurrence: u32,
}

impl LeaderFill {
    #[must_use]
    pub const fn side(&self) -> OrderSide {
        watched_side_from_maker_side(self.maker_side, WatchedRole::Maker)
    }

    #[must_use]
    pub const fn finality(&self) -> ProviderFinality {
        if self.mined.is_some() {
            ProviderFinality::Confirmed
        } else {
            ProviderFinality::Provisional
        }
    }
}

impl FeedFrame {
    /// Extract the fills of orders that a watched wallet owns.
    ///
    /// Only `maker` identifies the owner of a leg, for the taker's own order too. Mined maker
    /// legs also carry the counterparty in `taker`, which must not be read as a second fill.
    #[must_use]
    pub fn leader_fills(&self, watched: &AHashSet<EvmAddress>) -> Vec<LeaderFill> {
        let mined = match self.status.as_str() {
            "mined" => true,
            // Anyone can broadcast calldata that names any wallet. Only a verified exchange
            // operator can settle it, so an unverified sender is never copied.
            "pending" if self.sender_verified == Some(true) => false,
            _ => return Vec::new(),
        };
        let Some(exchange) = exchange_address(&self.exchange) else {
            return Vec::new();
        };
        if self.kind != "fill" || self.tx_hash.len() != 66 {
            return Vec::new();
        }
        let received_at = Utc::now();
        let mut fills: Vec<LeaderFill> = Vec::new();
        for leg in &self.legs {
            let Ok(leg) = FeedLeg::deserialize(leg) else {
                continue;
            };
            fills.extend(self.leader_fill(leg, watched, exchange, mined, received_at));
        }
        // Chain order. Pending legs have no index yet and keep the order of the calldata.
        fills.sort_by_key(|fill| fill.mined.as_ref().map(|mined| mined.log_index));
        for i in 0..fills.len() {
            let (earlier, this) = fills.split_at(i);
            let earlier = earlier
                .iter()
                .filter(|f| f.order_hash == this[0].order_hash);
            fills[i].occurrence = u32::try_from(earlier.count()).unwrap_or(u32::MAX);
        }
        fills
    }

    fn leader_fill(
        &self,
        leg: FeedLeg,
        watched: &AHashSet<EvmAddress>,
        exchange: EvmAddress,
        mined: bool,
        received_at: DateTime<Utc>,
    ) -> Option<LeaderFill> {
        let leader = EvmAddress::from_str(&leg.maker).ok()?;
        if !watched.contains(&leader) || leg.token_id.is_empty() {
            return None;
        }
        let amount = |raw: &str| {
            let amount: u128 = raw.parse().ok()?;
            (1..=MAX_FILL_AMOUNT).contains(&amount).then_some(amount)
        };
        let (shares, usdc) = (amount(&leg.shares)?, amount(&leg.usdc)?);
        let (maker_side, maker_amount, taker_amount) = match leg.side.as_str() {
            "BUY" => (MAKER_SIDE_BUY, usdc, shares),
            "SELL" => (MAKER_SIDE_SELL, shares, usdc),
            _ => return None,
        };
        let mined = if mined {
            let block = self.block.as_ref().filter(|b| b.number > 0)?;
            Some(MinedFill {
                taker: EvmAddress::from_str(&leg.taker).ok()?,
                log_index: leg.log_index?,
                block_number: block.number,
                block_hash: block.hash.to_ascii_lowercase(),
            })
        } else {
            // Pending legs carry `log_index: 0` as a placeholder, not as a position.
            None
        };
        Some(LeaderFill {
            leader,
            tx_hash: self.tx_hash.to_ascii_lowercase(),
            order_hash: Bytes32::from_str(&leg.order_hash).ok()?,
            maker_side,
            token_id: leg.token_id,
            maker_amount,
            taker_amount,
            exchange,
            condition_id: leg.condition_id,
            event_ts: match &mined {
                Some(_) => self.block.as_ref().map(|b| b.timestamp),
                None => self.ts_seen.map(|ms| ms / 1_000),
            },
            settlement: self.settlement_nonce(),
            mined,
            received_at,
            occurrence: 0,
        })
    }

    fn settlement_nonce(&self) -> Option<SettlementNonce> {
        Some(SettlementNonce {
            sender: EvmAddress::from_str(&self.from).ok()?,
            nonce: self.nonce?,
        })
    }
}

/// Settling contract per feed label, verified against live receipts.
fn exchange_address(label: &str) -> Option<EvmAddress> {
    let address = match label {
        "ctf_v2" => CTF_EXCHANGE_V2_ADDRESS,
        "negrisk_v2" => NEG_RISK_EXCHANGE_V2_ADDRESS,
        "combo" => EXCHANGE_V3_ADDRESS,
        _ => return None,
    };
    EvmAddress::from_str(address).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEADER: &str = "0xcf070b9ed273abd6185a4253713ce8e64c0ec770";

    fn frame(name: &str) -> serde_json::Value {
        let path = format!("tests/fixtures/bravado/{name}.json");
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
    }

    fn fills(value: serde_json::Value, wallet: &str) -> Vec<LeaderFill> {
        let watched = AHashSet::from_iter([EvmAddress::from_str(wallet).unwrap()]);
        serde_json::from_value::<FeedFrame>(value)
            .unwrap()
            .leader_fills(&watched)
    }

    #[test]
    fn pending_and_mined_frames_describe_the_same_order_once() {
        let pending = fills(frame("fill_pending"), LEADER);
        let mined = fills(frame("fill_mined"), LEADER);
        assert_eq!((pending.len(), mined.len()), (1, 1), "one order, one fill");
        assert_eq!(pending[0].order_hash, mined[0].order_hash);
        assert_eq!(pending[0].tx_hash, mined[0].tx_hash);
        assert_eq!(pending[0].taker_amount, 1_000_000_000);
        assert_eq!(pending[0].finality(), ProviderFinality::Provisional);
        assert_eq!(mined[0].maker_side, MAKER_SIDE_BUY);
        assert_eq!(mined[0].maker_amount, 54_520_000);
        let coordinates = mined[0].mined.as_ref().unwrap();
        assert_eq!(coordinates.log_index, 162);
        assert_eq!(coordinates.taker, mined[0].exchange);
    }

    #[test]
    fn unverified_or_incomplete_frames_are_not_copied() {
        for (name, key, value) in [
            ("fill_pending", "sender_verified", json!(false)),
            ("fill_pending", "sender_verified", json!(null)),
            ("fill_pending", "exchange", json!("ctf_v9")),
            ("fill_pending", "status", json!("matched")),
            ("fill_mined", "status", json!("reverted")),
            ("fill_mined", "block", json!(null)),
        ] {
            let mut changed = frame(name);
            changed[key] = value.clone();
            assert!(fills(changed, LEADER).is_empty(), "{name} {key}={value}");
        }
    }

    #[test]
    fn one_malformed_leg_does_not_hide_the_leader_fill() {
        let mut value = frame("fill_mined");
        value["legs"][0] = json!({"role": "maker", "maker": "not-an-address"});
        assert_eq!(fills(value, LEADER).len(), 1);
        // Above 96 bits the decimal conversion would panic and take the feed worker down.
        for field in ["shares", "usdc"] {
            let mut value = frame("fill_mined");
            let legs = value["legs"].as_array_mut().unwrap();
            let mut oversized = legs.iter().find(|l| l["maker"] == LEADER).unwrap().clone();
            oversized[field] = json!((1_u128 << 96).to_string());
            legs.insert(0, oversized);
            assert_eq!(fills(value, LEADER).len(), 1, "{field}");
        }
    }

    #[test]
    fn subscriptions_stay_below_the_server_message_limit() {
        let wallets: Vec<EvmAddress> = (1..=250_u32)
            .map(|i| EvmAddress::from_str(&format!("0x{i:040x}")).unwrap())
            .collect();
        let messages = subscription_messages(&wallets);
        assert_eq!(messages.len(), 3);
        assert!(messages.iter().all(|m| m.len() < 16 * 1024));
        assert!(subscription_messages(&[]).is_empty());
    }

    #[test]
    fn credential_is_paired_signed_and_redacted() {
        assert!(
            BravadoFeedConfig::from_credentials("", " ")
                .unwrap()
                .is_none()
        );
        assert!(BravadoFeedConfig::from_credentials("key-id", "").is_err());
        let cfg = BravadoFeedConfig::from_credentials("key-id", "hmac-secret-value")
            .unwrap()
            .unwrap();
        let shown = format!("{cfg:?}");
        assert!(!shown.contains("key-id") && !shown.contains("hmac-secret"));
        // Expected value computed with Python's hmac module.
        assert_eq!(
            sign_get("hmac-secret-value", "1797989000000", TOKEN_PATH).unwrap(),
            "091a1b68f016ccd5e9df72fb66de8b96900a28b0290056d5f986e43033b334d7"
        );
        let request = cfg.upgrade_request("grant-token").unwrap();
        assert!(!request.uri().to_string().contains("grant-token"));
        assert!(!format!("{:?}", request.headers()).contains("grant-token"));
    }
}
