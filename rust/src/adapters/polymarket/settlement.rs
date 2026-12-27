//! Read-only Polygon settlement JSON-RPC verifier (`PolygonSettlementReader`) and gasless Relayer
//! redemption gateway (`PolymarketSettlementGateway`).
//!
//! Enforces:
//! - Strict read-only JSON-RPC allowlist (`eth_chainId`, `eth_blockNumber`, `eth_getCode`,
//!   `eth_call`, `eth_getBlockByNumber`, `eth_getTransactionReceipt`) with redacted RPC URLs.
//! - Block-pinned atomic CTF reads (`getOutcomeSlotCount`, `payoutDenominator`, `payoutNumerators`,
//!   `balanceOf`, `balanceOfBatch`, `isApprovedForAll`).
//! - Gamma resolution cross-check + `payoutDenominator > 0` verification before signing.
//! - Atomic `setApprovalForAll(true) -> redeemPositions -> setApprovalForAll(false)` batch construction.
//! - Finalized canonical receipt verification checking ERC-1155 `TransferSingle`/`TransferBatch`
//!   burn completeness (including NegRisk adapter forwarding) and `pUSD` `Transfer` payout conservation.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use alloy_primitives::{Address, B256, U256};
use alloy_sol_types::{SolCall, SolEvent, sol};
use futures_util::StreamExt;
use reqwest::redirect::Policy;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::adapters::polymarket::data::PolymarketDataClient;
use crate::adapters::polymarket::gamma::PolymarketGammaClient;
use crate::adapters::polymarket::relayer::{DepositWalletRelayerClient, RelayerWalletTransaction};
use crate::adapters::strict_json::parse_json_no_duplicate_keys;
use crate::domain::contracts::{
    CTF_ADDRESS, DEPOSIT_WALLET_FACTORY_ADDRESS, NEG_RISK_ADAPTER_ADDRESS, POLYGON_CHAIN_ID,
    PUSD_ADDRESS, SETTLEMENT_NEG_RISK_ADDRESS, SETTLEMENT_STANDARD_ADDRESS,
};
use crate::domain::secrets::{REDACTED_MASK, RedactedSecret};
use crate::error::BotError;
use crate::math::units::{
    Bytes32, DecimalRounding, EvmAddress, ExactDecimal, MICRO_SCALE, TokenId,
};
use crate::signing::create2::derive_deposit_wallet_addresses;
use crate::signing::eip712::{LocalEoaSigner, WalletBatch, WalletCall, abi_word_address};

const MAX_RPC_RESPONSE_BYTES: usize = 256 * 1024;
const ALLOWED_RPC_METHODS: &[&str] = &[
    "eth_chainId",
    "eth_blockNumber",
    "eth_getCode",
    "eth_call",
    "eth_getBlockByNumber",
    "eth_getTransactionReceipt",
    "eth_getLogs",
];

/// `keccak256("Transfer(address,address,uint256)")`, the ERC-20 transfer event.
const ERC20_TRANSFER_TOPIC: &str =
    "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

/// Blocks asked for in one `eth_getLogs` call; providers limit the range.
const LOG_WINDOW_BLOCKS: u64 = 250;

sol! {
    function getOutcomeSlotCount(bytes32 conditionId) external view returns (uint256);
    function payoutDenominator(bytes32 conditionId) external view returns (uint256);
    function payoutNumerators(bytes32 conditionId, uint256 index) external view returns (uint256);
    function balanceOf(address account, uint256 id) external view returns (uint256);
    function balanceOfBatch(address[] accounts, uint256[] ids) external view returns (uint256[]);
    function isApprovedForAll(address account, address operator) external view returns (bool);
    function setApprovalForAll(address operator, bool approved) external;
    function redeemPositions(
        address collateralToken,
        bytes32 parentCollectionId,
        bytes32 conditionId,
        uint256[] indexSets
    ) external;

    event Transfer(address indexed from, address indexed to, uint256 value);
    event TransferSingle(
        address indexed operator,
        address indexed from,
        address indexed to,
        uint256 id,
        uint256 value
    );
    event TransferBatch(
        address indexed operator,
        address indexed from,
        address indexed to,
        uint256[] ids,
        uint256[] values
    );
}

#[inline]
fn settlement_err(code: &str) -> BotError {
    BotError::PolymarketApi {
        code: code.to_owned(),
        status: None,
        ambiguous: code.contains("ambiguous") || code.contains("unconfirmed"),
    }
}

/// Binary condition and outcome-token pair eligible for CTF / NegRisk settlement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedemptionMarket {
    pub condition_id: Bytes32,
    pub token_ids: [TokenId; 2],
    pub negative_risk: bool,
    pub title: String,
}

impl RedemptionMarket {
    pub fn new(
        condition_id: Bytes32,
        token_ids: [TokenId; 2],
        negative_risk: bool,
        title: impl Into<String>,
    ) -> Result<Self, BotError> {
        if condition_id.is_zero()
            || token_ids[0].as_str() == "0"
            || token_ids[1].as_str() == "0"
            || token_ids[0] == token_ids[1]
        {
            return Err(BotError::Validation(
                "invalid_redemption_market_identity".to_owned(),
            ));
        }
        Ok(Self {
            condition_id,
            token_ids,
            negative_risk,
            title: title.into(),
        })
    }
}

/// Block-pinned on-chain settlement balances, payout vector, and operator approval state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedemptionSnapshot {
    pub market: RedemptionMarket,
    pub balances: [U256; 2],
    pub payout_numerators: [U256; 2],
    pub payout_denominator: U256,
    pub approval_required: bool,
    pub block_number: u64,
}

impl RedemptionSnapshot {
    pub fn new(
        market: RedemptionMarket,
        balances: [U256; 2],
        payout_numerators: [U256; 2],
        payout_denominator: U256,
        approval_required: bool,
        block_number: u64,
    ) -> Result<Self, BotError> {
        let sum = payout_numerators[0]
            .checked_add(payout_numerators[1])
            .ok_or_else(|| settlement_err("invalid_chain_settlement_evidence"))?;
        if sum != payout_denominator {
            return Err(settlement_err("invalid_chain_settlement_evidence"));
        }
        Ok(Self {
            market,
            balances,
            payout_numerators,
            payout_denominator,
            approval_required,
            block_number,
        })
    }

    #[inline]
    pub fn eligible(&self) -> bool {
        self.payout_denominator > U256::ZERO
            && (self.balances[0] > U256::ZERO || self.balances[1] > U256::ZERO)
    }

    /// Expected `pUSD` micro-units (`sum(balance_i * numerator_i / denominator)` floored per leg).
    pub fn expected_payout_units(&self) -> Result<U256, BotError> {
        if self.payout_denominator.is_zero() {
            return Ok(U256::ZERO);
        }
        let leg0 = self.balances[0]
            .checked_mul(self.payout_numerators[0])
            .ok_or_else(|| settlement_err("settlement_payout_overflow"))?
            / self.payout_denominator;
        let leg1 = self.balances[1]
            .checked_mul(self.payout_numerators[1])
            .ok_or_else(|| settlement_err("settlement_payout_overflow"))?
            / self.payout_denominator;
        leg0.checked_add(leg1)
            .ok_or_else(|| settlement_err("settlement_payout_overflow"))
    }

    /// Convert `expected_payout_units` (`10^-6` micro-pUSD) into exact `Decimal`.
    pub fn expected_payout_decimal(&self) -> Result<Decimal, BotError> {
        u256_micro_to_decimal(self.expected_payout_units()?)
    }
}

pub fn u256_micro_to_decimal(units: U256) -> Result<Decimal, BotError> {
    let ex = ExactDecimal::parse_str(&units.to_string())?;
    ex.div_quantize(
        &ExactDecimal::from_u64(MICRO_SCALE),
        6,
        DecimalRounding::Down,
    )?
    .to_decimal()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RedemptionState {
    Planned,
    Skipped,
    Pending,
    Confirmed,
    Failed,
    Expired,
    Cleared,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedemptionAuthorization {
    pub nonce: u64,
    pub deadline: u64,
    pub digest: Bytes32,
}

#[derive(Debug, Clone)]
pub struct PreparedSettlementBatch {
    pub authorization: RedemptionAuthorization,
    pub batch: WalletBatch,
    signature_hex: RedactedSecret,
}

impl PreparedSettlementBatch {
    #[inline]
    pub fn signature_hex(&self) -> &str {
        self.signature_hex.expose_secret()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedemptionConfirmation {
    pub state: RedemptionState,
    pub transaction_hash: Option<Bytes32>,
    pub received_payout_units: Option<U256>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettlementBlock {
    pub number: u64,
    pub timestamp: u64,
    pub block_hash: Bytes32,
}

/// An ERC-20 transfer found on the chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Erc20Transfer {
    pub transaction_hash: Bytes32,
    pub block_number: u64,
}

/// Build atomic `DepositWallet` redemption calls.
/// When `approval_required` is true, wraps `redeemPositions` inside `setApprovalForAll(true)` and
/// `setApprovalForAll(false)` in the same atomic batch so zero standing operator approval remains.
pub fn build_redemption_calls(snapshot: &RedemptionSnapshot) -> Result<Vec<WalletCall>, BotError> {
    if !snapshot.eligible() {
        return Err(BotError::Validation(
            "redemption_snapshot_not_eligible".to_owned(),
        ));
    }
    let adapter_str = if snapshot.market.negative_risk {
        SETTLEMENT_NEG_RISK_ADDRESS
    } else {
        SETTLEMENT_STANDARD_ADDRESS
    };
    let adapter = EvmAddress::from_str(adapter_str)?;
    let pusd = EvmAddress::from_str(PUSD_ADDRESS)?;
    let ctf = EvmAddress::from_str(CTF_ADDRESS)?;

    let redeem_data = redeemPositionsCall {
        collateralToken: Address::from_slice(pusd.as_bytes()),
        parentCollectionId: B256::ZERO,
        conditionId: B256::from_slice(snapshot.market.condition_id.as_bytes()),
        indexSets: vec![U256::from(1u8), U256::from(2u8)],
    }
    .abi_encode();

    let redemption_call = WalletCall {
        target: adapter,
        value_wei: 0,
        data: redeem_data,
    };

    if !snapshot.approval_required {
        return Ok(vec![redemption_call]);
    }

    let grant_data = setApprovalForAllCall {
        operator: Address::from_slice(adapter.as_bytes()),
        approved: true,
    }
    .abi_encode();
    let revoke_data = setApprovalForAllCall {
        operator: Address::from_slice(adapter.as_bytes()),
        approved: false,
    }
    .abi_encode();

    Ok(vec![
        WalletCall {
            target: ctf,
            value_wei: 0,
            data: grant_data,
        },
        redemption_call,
        WalletCall {
            target: ctf,
            value_wei: 0,
            data: revoke_data,
        },
    ])
}

/// Abstract signer capable of signing a `DepositWallet` `WalletBatch` (implemented by
/// `LocalSettlementBatchSigner`).
pub trait SettlementBatchSigner: Send + Sync {
    fn owner_address(&self) -> EvmAddress;

    fn sign_wallet_batch<'a>(
        &'a self,
        batch: &'a WalletBatch,
        chain_id: u64,
    ) -> Pin<Box<dyn Future<Output = Result<String, BotError>> + Send + 'a>>;
}

/// Local secp256k1 EOA `SettlementBatchSigner` verifying CREATE2 Deposit Wallet ownership.
#[derive(Clone, Debug)]
pub struct LocalSettlementBatchSigner {
    signer: LocalEoaSigner,
}

impl LocalSettlementBatchSigner {
    pub fn new(signer: LocalEoaSigner) -> Self {
        Self { signer }
    }
}

impl SettlementBatchSigner for LocalSettlementBatchSigner {
    fn owner_address(&self) -> EvmAddress {
        self.signer.address()
    }

    fn sign_wallet_batch<'a>(
        &'a self,
        batch: &'a WalletBatch,
        chain_id: u64,
    ) -> Pin<Box<dyn Future<Output = Result<String, BotError>> + Send + 'a>> {
        Box::pin(async move {
            if batch.owner != self.signer.address() {
                return Err(BotError::Signer("deposit_wallet_owner_mismatch".to_owned()));
            }
            let (uups, beacon) = derive_deposit_wallet_addresses(self.signer.address())?;
            if batch.wallet != uups && batch.wallet != beacon {
                return Err(BotError::Signer("deposit_wallet_owner_mismatch".to_owned()));
            }
            let digest = batch.eip712_digest(chain_id)?;
            self.signer.sign_digest_hex(&digest)
        })
    }
}

/// Read-only Polygon JSON-RPC verifier.
#[derive(Clone)]
pub struct PolygonSettlementReader {
    urls: Vec<RedactedSecret>,
    http: reqwest::Client,
    budget: Duration,
    next_id: Arc<AtomicU64>,
}

impl PolygonSettlementReader {
    pub fn new(
        primary_rpc_url: impl Into<String>,
        fallback_rpc_url: Option<String>,
        budget: Duration,
    ) -> Result<Self, BotError> {
        let primary = primary_rpc_url.into();
        if primary.trim().is_empty() || budget.is_zero() || budget > Duration::from_secs(60) {
            return Err(BotError::Config(
                "invalid_polygon_settlement_rpc_config".to_owned(),
            ));
        }
        let mut urls = vec![RedactedSecret::new(primary)];
        if let Some(fb) = fallback_rpc_url
            && !fb.trim().is_empty()
            && fb != urls[0].expose_secret()
        {
            urls.push(RedactedSecret::new(fb));
        }
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(3).min(budget))
            .pool_max_idle_per_host(8)
            .build()
            .map_err(|_| BotError::Transport("settlement_rpc_client_init_failed".to_owned()))?;

        Ok(Self {
            urls,
            http,
            budget,
            next_id: Arc::new(AtomicU64::new(1)),
        })
    }

    async fn rpc_read(&self, method: &str, params: Value) -> Result<Value, BotError> {
        if !ALLOWED_RPC_METHODS.contains(&method) {
            return Err(BotError::Validation("settlement_rpc_read_only".to_owned()));
        }
        let req_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": method,
            "params": params,
        });
        let body_bytes = serde_json::to_vec(&body)
            .map_err(|_| settlement_err("invalid_settlement_rpc_request"))?;

        let deadline = Instant::now() + self.budget;
        let mut last_reason = "unavailable";

        for pass in 0..2u32 {
            for url_secret in &self.urls {
                let now = Instant::now();
                if now >= deadline {
                    return Err(settlement_err("settlement_rpc_budget_exhausted"));
                }
                let remaining = (deadline - now).min(Duration::from_secs(10));
                let send_res = tokio::time::timeout(
                    remaining,
                    self.http
                        .post(url_secret.expose_secret())
                        .header("Content-Type", "application/json")
                        .header("Accept", "application/json")
                        .body(body_bytes.clone())
                        .send(),
                )
                .await;

                let resp = match send_res {
                    Ok(Ok(r)) => r,
                    Ok(Err(_)) | Err(_) => {
                        last_reason = "transport_unavailable";
                        continue;
                    }
                };

                let status = resp.status().as_u16();
                if !(200..300).contains(&status) {
                    if status == 408 || status == 429 || (500..600).contains(&status) {
                        last_reason = "http_transient";
                        continue;
                    }
                    return Err(settlement_err("settlement_rpc_http_error"));
                }

                let mut raw = Vec::with_capacity(1024);
                let mut stream = resp.bytes_stream();
                let mut stream_failed = false;
                while let Some(chunk_res) = stream.next().await {
                    if Instant::now() >= deadline {
                        return Err(settlement_err("settlement_rpc_budget_exhausted"));
                    }
                    let Ok(chunk) = chunk_res else {
                        stream_failed = true;
                        break;
                    };
                    if raw.len() + chunk.len() > MAX_RPC_RESPONSE_BYTES {
                        return Err(settlement_err("settlement_rpc_response_oversized"));
                    }
                    raw.extend_from_slice(&chunk);
                }
                if stream_failed {
                    last_reason = "transport_unavailable";
                    continue;
                }

                let envelope = parse_json_no_duplicate_keys(&raw, MAX_RPC_RESPONSE_BYTES)
                    .map_err(|_| settlement_err("invalid_settlement_rpc_response"))?;
                let obj = envelope
                    .as_object()
                    .ok_or_else(|| settlement_err("invalid_settlement_rpc_response"))?;
                if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
                    || obj.get("id").and_then(Value::as_u64) != Some(req_id)
                    || obj.contains_key("result") == obj.contains_key("error")
                {
                    return Err(settlement_err("invalid_settlement_rpc_response"));
                }
                if let Some(err_val) = obj.get("error") {
                    let code = err_val
                        .as_object()
                        .and_then(|m| m.get("code"))
                        .and_then(Value::as_i64);
                    if matches!(code, Some(-32603 | -32002 | -32005)) {
                        last_reason = "rpc_transient";
                        continue;
                    }
                    return Err(settlement_err("settlement_rpc_rejected"));
                }
                return Ok(obj.get("result").cloned().unwrap_or(Value::Null));
            }

            let backoff = Duration::from_millis(250 * (1u64 << pass));
            if Instant::now() + backoff >= deadline {
                return Err(settlement_err("settlement_rpc_budget_exhausted"));
            }
            tokio::time::sleep(backoff).await;
        }

        Err(settlement_err(last_reason))
    }

    pub async fn eth_chain_id(&self) -> Result<u64, BotError> {
        let res = self.rpc_read("eth_chainId", serde_json::json!([])).await?;
        parse_rpc_hex_u64(&res)
    }

    pub async fn eth_block_number(&self) -> Result<u64, BotError> {
        let res = self
            .rpc_read("eth_blockNumber", serde_json::json!([]))
            .await?;
        parse_rpc_hex_u64(&res)
    }

    pub async fn eth_get_code(
        &self,
        address: EvmAddress,
        block_tag: &str,
    ) -> Result<Vec<u8>, BotError> {
        let res = self
            .rpc_read(
                "eth_getCode",
                serde_json::json!([address.to_lower_hex(), block_tag]),
            )
            .await?;
        parse_rpc_hex_bytes(&res)
    }

    pub async fn eth_get_block_by_number(
        &self,
        block_tag: &str,
    ) -> Result<SettlementBlock, BotError> {
        let res = self
            .rpc_read(
                "eth_getBlockByNumber",
                serde_json::json!([block_tag, false]),
            )
            .await?;
        let obj = res
            .as_object()
            .ok_or_else(|| settlement_err("invalid_settlement_block"))?;
        let hash_s = obj
            .get("hash")
            .and_then(Value::as_str)
            .ok_or_else(|| settlement_err("invalid_settlement_block"))?;
        let block_hash =
            Bytes32::from_str(hash_s).map_err(|_| settlement_err("invalid_settlement_block"))?;
        let number = parse_rpc_hex_u64(
            obj.get("number")
                .ok_or_else(|| settlement_err("invalid_settlement_block"))?,
        )?;
        let timestamp = parse_rpc_hex_u64(
            obj.get("timestamp")
                .ok_or_else(|| settlement_err("invalid_settlement_block"))?,
        )?;
        Ok(SettlementBlock {
            number,
            timestamp,
            block_hash,
        })
    }

    pub async fn eth_get_transaction_receipt(
        &self,
        tx_hash: Bytes32,
    ) -> Result<Option<Value>, BotError> {
        let res = self
            .rpc_read(
                "eth_getTransactionReceipt",
                serde_json::json!([tx_hash.to_lower_hex()]),
            )
            .await?;
        if res.is_null() {
            Ok(None)
        } else {
            Ok(Some(res))
        }
    }

    pub async fn eth_call(
        &self,
        to: EvmAddress,
        data: &[u8],
        block_tag: &str,
    ) -> Result<Vec<u8>, BotError> {
        let call_obj = serde_json::json!({
            "to": to.to_lower_hex(),
            "data": format!("0x{}", hex::encode(data)),
        });
        let res = self
            .rpc_read("eth_call", serde_json::json!([call_obj, block_tag]))
            .await?;
        parse_rpc_hex_bytes(&res)
    }

    /// Read `balanceOf(owner)` of an ERC-20 token in base units as of the block `block`.
    ///
    /// # Errors
    /// Returns an error when no provider answers or the answer is no 256-bit number that fits.
    pub async fn erc20_balance(
        &self,
        token: EvmAddress,
        owner: EvmAddress,
        block: u64,
    ) -> Result<u128, BotError> {
        let mut data = vec![0x70, 0xa0, 0x82, 0x31];
        data.extend_from_slice(&abi_word_address(owner));
        let word = self.eth_call(token, &data, &format!("{block:#x}")).await?;
        if word.len() != 32 {
            return Err(settlement_err("invalid_settlement_contract_response"));
        }
        U256::from_be_slice(&word)
            .try_into()
            .map_err(|_| settlement_err("invalid_settlement_contract_response"))
    }

    /// Find the ERC-20 transfers of exactly `units` from one address to another, oldest first,
    /// in the blocks `first..=last`.
    ///
    /// # Errors
    /// Returns an error when one part of the range could not be read, so an empty result always
    /// means that there is no such transfer.
    pub async fn erc20_transfers(
        &self,
        token: EvmAddress,
        from: EvmAddress,
        to: EvmAddress,
        units: u128,
        blocks: std::ops::RangeInclusive<u64>,
    ) -> Result<Vec<Erc20Transfer>, BotError> {
        let topic = |address| format!("0x{}", hex::encode(abi_word_address(address)));
        let mut found = Vec::new();
        let mut first = *blocks.start();
        while first <= *blocks.end() {
            let last = (first + LOG_WINDOW_BLOCKS - 1).min(*blocks.end());
            let answer = self
                .rpc_read(
                    "eth_getLogs",
                    serde_json::json!([{
                        "address": token.to_lower_hex(),
                        "fromBlock": format!("{first:#x}"),
                        "toBlock": format!("{last:#x}"),
                        "topics": [ERC20_TRANSFER_TOPIC, topic(from), topic(to)],
                    }]),
                )
                .await?;
            let logs = answer
                .as_array()
                .ok_or_else(|| settlement_err("invalid_settlement_logs"))?;
            for log in logs {
                let field = |name: &str| {
                    log.get(name)
                        .ok_or_else(|| settlement_err("invalid_settlement_logs"))
                };
                let amount = parse_rpc_hex_bytes(field("data")?)?;
                if amount.len() != 32 || U256::from_be_slice(&amount) != U256::from(units) {
                    continue;
                }
                let hash = field("transactionHash")?.as_str().unwrap_or_default();
                found.push(Erc20Transfer {
                    transaction_hash: Bytes32::from_str(hash)
                        .map_err(|_| settlement_err("invalid_settlement_logs"))?,
                    block_number: parse_rpc_hex_u64(field("blockNumber")?)?,
                });
            }
            first = last + 1;
        }
        Ok(found)
    }

    pub async fn get_outcome_slot_count(
        &self,
        condition_id: Bytes32,
        block_tag: &str,
    ) -> Result<U256, BotError> {
        let ctf = EvmAddress::from_str(CTF_ADDRESS)?;
        let calldata = getOutcomeSlotCountCall {
            conditionId: B256::from_slice(condition_id.as_bytes()),
        }
        .abi_encode();
        let raw = self.eth_call(ctf, &calldata, block_tag).await?;
        getOutcomeSlotCountCall::abi_decode_returns(&raw)
            .map_err(|_| settlement_err("invalid_settlement_contract_response"))
    }

    pub async fn get_payout_denominator(
        &self,
        condition_id: Bytes32,
        block_tag: &str,
    ) -> Result<U256, BotError> {
        let ctf = EvmAddress::from_str(CTF_ADDRESS)?;
        let calldata = payoutDenominatorCall {
            conditionId: B256::from_slice(condition_id.as_bytes()),
        }
        .abi_encode();
        let raw = self.eth_call(ctf, &calldata, block_tag).await?;
        payoutDenominatorCall::abi_decode_returns(&raw)
            .map_err(|_| settlement_err("invalid_settlement_contract_response"))
    }

    pub async fn get_payout_numerators(
        &self,
        condition_id: Bytes32,
        index: u64,
        block_tag: &str,
    ) -> Result<U256, BotError> {
        let ctf = EvmAddress::from_str(CTF_ADDRESS)?;
        let calldata = payoutNumeratorsCall {
            conditionId: B256::from_slice(condition_id.as_bytes()),
            index: U256::from(index),
        }
        .abi_encode();
        let raw = self.eth_call(ctf, &calldata, block_tag).await?;
        payoutNumeratorsCall::abi_decode_returns(&raw)
            .map_err(|_| settlement_err("invalid_settlement_contract_response"))
    }

    pub async fn get_balance_of(
        &self,
        owner: EvmAddress,
        token_id: &TokenId,
        block_tag: &str,
    ) -> Result<U256, BotError> {
        let ctf = EvmAddress::from_str(CTF_ADDRESS)?;
        let id = U256::from_be_bytes(token_id.to_be_bytes32()?);
        let calldata = balanceOfCall {
            account: Address::from_slice(owner.as_bytes()),
            id,
        }
        .abi_encode();
        let raw = self.eth_call(ctf, &calldata, block_tag).await?;
        balanceOfCall::abi_decode_returns(&raw)
            .map_err(|_| settlement_err("invalid_settlement_contract_response"))
    }

    pub async fn get_balance_of_batch(
        &self,
        owners: &[EvmAddress],
        token_ids: &[TokenId],
        block_tag: &str,
    ) -> Result<Vec<U256>, BotError> {
        if owners.len() != token_ids.len() || owners.is_empty() {
            return Err(BotError::Validation(
                "balance_of_batch_length_mismatch".to_owned(),
            ));
        }
        let ctf = EvmAddress::from_str(CTF_ADDRESS)?;
        let accounts: Vec<Address> = owners
            .iter()
            .map(|a| Address::from_slice(a.as_bytes()))
            .collect();
        let mut ids = Vec::with_capacity(token_ids.len());
        for tid in token_ids {
            ids.push(U256::from_be_bytes(tid.to_be_bytes32()?));
        }
        let calldata = balanceOfBatchCall { accounts, ids }.abi_encode();
        let raw = self.eth_call(ctf, &calldata, block_tag).await?;
        balanceOfBatchCall::abi_decode_returns(&raw)
            .map_err(|_| settlement_err("invalid_settlement_contract_response"))
    }

    pub async fn get_is_approved_for_all(
        &self,
        owner: EvmAddress,
        operator: EvmAddress,
        block_tag: &str,
    ) -> Result<bool, BotError> {
        let ctf = EvmAddress::from_str(CTF_ADDRESS)?;
        let calldata = isApprovedForAllCall {
            account: Address::from_slice(owner.as_bytes()),
            operator: Address::from_slice(operator.as_bytes()),
        }
        .abi_encode();
        let raw = self.eth_call(ctf, &calldata, block_tag).await?;
        isApprovedForAllCall::abi_decode_returns(&raw)
            .map_err(|_| settlement_err("invalid_settlement_contract_response"))
    }

    /// Require Polygon mainnet (`chainId == 137`) and non-empty contract code at `wallet`.
    pub async fn require_wallet(&self, wallet: EvmAddress) -> Result<(), BotError> {
        if wallet.is_zero() {
            return Err(BotError::Unauthorized("invalid_deposit_wallet".to_owned()));
        }
        let chain = self.eth_chain_id().await?;
        if chain != POLYGON_CHAIN_ID {
            return Err(BotError::Unauthorized(
                "redemption_requires_polygon_mainnet".to_owned(),
            ));
        }
        let code = self.eth_get_code(wallet, "latest").await?;
        if code.is_empty() {
            return Err(BotError::Unauthorized(
                "deposit_wallet_not_deployed".to_owned(),
            ));
        }
        Ok(())
    }

    pub async fn finalized_timestamp(&self) -> Result<u64, BotError> {
        Ok(self.eth_get_block_by_number("finalized").await?.timestamp)
    }

    pub async fn latest_timestamp(&self) -> Result<u64, BotError> {
        Ok(self.eth_get_block_by_number("latest").await?.timestamp)
    }

    /// Read outcome slot count, payout vector, balances, and operator approval at one block height.
    pub async fn snapshot(
        &self,
        wallet: EvmAddress,
        market: RedemptionMarket,
    ) -> Result<RedemptionSnapshot, BotError> {
        let latest = self.eth_get_block_by_number("latest").await?;
        let tag = format!("0x{:x}", latest.number);
        let adapter = EvmAddress::from_str(if market.negative_risk {
            SETTLEMENT_NEG_RISK_ADDRESS
        } else {
            SETTLEMENT_STANDARD_ADDRESS
        })?;
        let cond = market.condition_id;

        let (slots_res, den_res, bal0_res, bal1_res, approved_res) = tokio::join!(
            self.get_outcome_slot_count(cond, &tag),
            self.get_payout_denominator(cond, &tag),
            self.get_balance_of(wallet, &market.token_ids[0], &tag),
            self.get_balance_of(wallet, &market.token_ids[1], &tag),
            self.get_is_approved_for_all(wallet, adapter, &tag),
        );
        let slots = slots_res?;
        if slots != U256::from(2u8) {
            return Err(settlement_err("unsupported_or_unknown_condition"));
        }
        let denominator = den_res?;
        let bal0 = bal0_res?;
        let bal1 = bal1_res?;
        let approved = approved_res?;

        let (num0_res, num1_res) = tokio::join!(
            self.get_payout_numerators(cond, 0, &tag),
            self.get_payout_numerators(cond, 1, &tag),
        );
        let num0 = num0_res?;
        let num1 = num1_res?;

        RedemptionSnapshot::new(
            market,
            [bal0, bal1],
            [num0, num1],
            denominator,
            !approved,
            latest.number,
        )
    }

    /// Verify canonical finalized receipt, ERC-1155 token burn completeness, and `pUSD` `Transfer`
    /// payout conservation.
    /// Returns `Ok(None)` when the transaction is unmined or not yet finalized.
    pub async fn receipt_payout(
        &self,
        wallet: EvmAddress,
        snapshot: &RedemptionSnapshot,
        tx_hash: Bytes32,
    ) -> Result<Option<U256>, BotError> {
        let Some(receipt_val) = self.eth_get_transaction_receipt(tx_hash).await? else {
            return Ok(None);
        };
        let receipt = receipt_val
            .as_object()
            .ok_or_else(|| settlement_err("invalid_settlement_response"))?;
        let returned_hash = receipt
            .get("transactionHash")
            .and_then(Value::as_str)
            .unwrap_or("");
        if !returned_hash.eq_ignore_ascii_case(&tx_hash.to_lower_hex()) {
            return Err(settlement_err("settlement_receipt_identity_mismatch"));
        }

        let block_num = parse_rpc_hex_u64(
            receipt
                .get("blockNumber")
                .ok_or_else(|| settlement_err("invalid_settlement_response"))?,
        )?;
        let finalized = self.eth_get_block_by_number("finalized").await?;
        if finalized.number < block_num {
            return Ok(None);
        }

        let canonical = self
            .eth_get_block_by_number(&format!("0x{block_num:x}"))
            .await?;
        let receipt_block_hash = receipt
            .get("blockHash")
            .and_then(Value::as_str)
            .unwrap_or("");
        if !receipt_block_hash.eq_ignore_ascii_case(&canonical.block_hash.to_lower_hex()) {
            return Err(settlement_err("settlement_receipt_not_canonical"));
        }

        let status = parse_rpc_hex_u64(
            receipt
                .get("status")
                .ok_or_else(|| settlement_err("invalid_settlement_response"))?,
        )?;
        if status == 0 {
            return Err(settlement_err("settlement_transaction_reverted"));
        }
        let receipt_to = receipt.get("to").and_then(Value::as_str).unwrap_or("");
        if status != 1 || !receipt_to.eq_ignore_ascii_case(DEPOSIT_WALLET_FACTORY_ADDRESS) {
            return Err(settlement_err("settlement_receipt_target_mismatch"));
        }

        let logs = receipt
            .get("logs")
            .and_then(Value::as_array)
            .ok_or_else(|| settlement_err("invalid_settlement_receipt_logs"))?;
        let credit = verify_receipt_logs_and_payout(wallet, snapshot, logs)?;
        Ok(Some(credit))
    }
}

impl fmt::Debug for PolygonSettlementReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PolygonSettlementReader")
            .field("endpoint_count", &self.urls.len())
            .field("urls", &REDACTED_MASK)
            .field("budget", &self.budget)
            .finish()
    }
}

fn verify_receipt_logs_and_payout(
    wallet: EvmAddress,
    snapshot: &RedemptionSnapshot,
    logs: &[Value],
) -> Result<U256, BotError> {
    if logs.len() > 10_000 {
        return Err(settlement_err("invalid_settlement_receipt_logs"));
    }
    let adapter = EvmAddress::from_str(if snapshot.market.negative_risk {
        SETTLEMENT_NEG_RISK_ADDRESS
    } else {
        SETTLEMENT_STANDARD_ADDRESS
    })?;
    let ctf = EvmAddress::from_str(CTF_ADDRESS)?;
    let pusd = EvmAddress::from_str(PUSD_ADDRESS)?;
    let legacy_neg_risk = EvmAddress::from_str(NEG_RISK_ADAPTER_ADDRESS)?;
    let zero_addr = EvmAddress::ZERO;

    let mut outflows: HashMap<U256, U256> = HashMap::new();
    let mut burns: HashMap<U256, U256> = HashMap::new();
    let mut forwarded: HashMap<U256, U256> = HashMap::new();
    let mut legacy_burns: HashMap<U256, U256> = HashMap::new();
    let mut credit = U256::ZERO;

    for raw_log in logs {
        let log_obj = raw_log
            .as_object()
            .ok_or_else(|| settlement_err("invalid_settlement_event"))?;
        let addr_s = log_obj.get("address").and_then(Value::as_str).unwrap_or("");
        let Ok(log_addr) = EvmAddress::from_str(addr_s) else {
            continue;
        };
        if log_addr != ctf && log_addr != pusd {
            continue;
        }
        let topics_arr = log_obj
            .get("topics")
            .and_then(Value::as_array)
            .filter(|a| !a.is_empty())
            .ok_or_else(|| settlement_err("invalid_settlement_event"))?;
        let data_bytes = parse_rpc_hex_bytes(
            log_obj
                .get("data")
                .ok_or_else(|| settlement_err("invalid_settlement_event"))?,
        )
        .map_err(|_| settlement_err("invalid_settlement_event"))?;

        let topic0_s = topics_arr[0]
            .as_str()
            .ok_or_else(|| settlement_err("invalid_settlement_event"))?;
        let topic0 =
            Bytes32::from_str(topic0_s).map_err(|_| settlement_err("invalid_settlement_event"))?;
        let topic0_b256 = B256::from_slice(topic0.as_bytes());

        if log_addr == pusd && topic0_b256 == Transfer::SIGNATURE_HASH {
            if topics_arr.len() != 3 {
                return Err(settlement_err("invalid_settlement_event"));
            }
            let to_addr = parse_topic_address(&topics_arr[2])?;
            if to_addr == wallet {
                if data_bytes.len() != 32 {
                    return Err(settlement_err("invalid_settlement_event"));
                }
                let val = U256::from_be_slice(&data_bytes);
                credit = credit
                    .checked_add(val)
                    .ok_or_else(|| settlement_err("settlement_payout_overflow"))?;
            }
        } else if log_addr == ctf
            && (topic0_b256 == TransferSingle::SIGNATURE_HASH
                || topic0_b256 == TransferBatch::SIGNATURE_HASH)
        {
            if topics_arr.len() != 4 {
                return Err(settlement_err("invalid_settlement_event"));
            }
            let source = parse_topic_address(&topics_arr[2])?;
            let target = parse_topic_address(&topics_arr[3])?;

            let pairs: Vec<(U256, U256)> = if topic0_b256 == TransferSingle::SIGNATURE_HASH {
                let mut b256_topics = Vec::with_capacity(4);
                for t in topics_arr {
                    let b = Bytes32::from_str(t.as_str().unwrap_or(""))
                        .map_err(|_| settlement_err("invalid_settlement_event"))?;
                    b256_topics.push(B256::from_slice(b.as_bytes()));
                }
                let decoded = TransferSingle::decode_raw_log(b256_topics, &data_bytes)
                    .map_err(|_| settlement_err("invalid_settlement_event"))?;
                vec![(decoded.id, decoded.value)]
            } else {
                let mut b256_topics = Vec::with_capacity(4);
                for t in topics_arr {
                    let b = Bytes32::from_str(t.as_str().unwrap_or(""))
                        .map_err(|_| settlement_err("invalid_settlement_event"))?;
                    b256_topics.push(B256::from_slice(b.as_bytes()));
                }
                let decoded = TransferBatch::decode_raw_log(b256_topics, &data_bytes)
                    .map_err(|_| settlement_err("invalid_settlement_event"))?;
                if decoded.ids.len() != decoded.values.len() {
                    return Err(settlement_err("invalid_settlement_event"));
                }
                decoded.ids.into_iter().zip(decoded.values).collect()
            };

            for (tok, sz) in pairs {
                if source == wallet && (target == adapter || target == zero_addr) {
                    let entry = outflows.entry(tok).or_insert(U256::ZERO);
                    *entry = entry.saturating_add(sz);
                }
                if (source == wallet || source == adapter) && target == zero_addr {
                    let entry = burns.entry(tok).or_insert(U256::ZERO);
                    *entry = entry.saturating_add(sz);
                }
                if snapshot.market.negative_risk {
                    if source == adapter && target == legacy_neg_risk {
                        let entry = forwarded.entry(tok).or_insert(U256::ZERO);
                        *entry = entry.saturating_add(sz);
                    }
                    if source == legacy_neg_risk && target == zero_addr {
                        let entry = legacy_burns.entry(tok).or_insert(U256::ZERO);
                        *entry = entry.saturating_add(sz);
                    }
                }
            }
        }
    }

    for (tid, required_size) in snapshot.market.token_ids.iter().zip(snapshot.balances) {
        let tok_u256 = U256::from_be_bytes(tid.to_be_bytes32()?);
        let direct_burn = burns.get(&tok_u256).copied().unwrap_or(U256::ZERO);
        let fwd_burn = forwarded
            .get(&tok_u256)
            .copied()
            .unwrap_or(U256::ZERO)
            .min(legacy_burns.get(&tok_u256).copied().unwrap_or(U256::ZERO));
        let total_burned = direct_burn.saturating_add(fwd_burn);
        let total_outflow = outflows.get(&tok_u256).copied().unwrap_or(U256::ZERO);

        if total_outflow < required_size || total_burned < required_size {
            return Err(settlement_err("settlement_burn_evidence_incomplete"));
        }
    }

    let expected = snapshot.expected_payout_units()?;
    if credit < expected {
        return Err(settlement_err("settlement_payout_evidence_incomplete"));
    }
    Ok(credit)
}

fn parse_topic_address(val: &Value) -> Result<EvmAddress, BotError> {
    let s = val
        .as_str()
        .ok_or_else(|| settlement_err("invalid_settlement_event"))?;
    let b32 = Bytes32::from_str(s).map_err(|_| settlement_err("invalid_settlement_event"))?;
    let bytes = b32.as_bytes();
    if bytes[0..12] != [0u8; 12] {
        return Err(settlement_err("invalid_settlement_event"));
    }
    let mut addr = [0u8; 20];
    addr.copy_from_slice(&bytes[12..32]);
    Ok(EvmAddress::from_bytes(addr))
}

fn parse_rpc_hex_u64(val: &Value) -> Result<u64, BotError> {
    let s = val
        .as_str()
        .ok_or_else(|| settlement_err("invalid_settlement_chain_integer"))?;
    let rest = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .ok_or_else(|| settlement_err("invalid_settlement_chain_integer"))?;
    if rest.is_empty() || rest.len() > 16 || !rest.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(settlement_err("invalid_settlement_chain_integer"));
    }
    u64::from_str_radix(rest, 16).map_err(|_| settlement_err("invalid_settlement_chain_integer"))
}

fn parse_rpc_hex_bytes(val: &Value) -> Result<Vec<u8>, BotError> {
    let s = val
        .as_str()
        .ok_or_else(|| settlement_err("invalid_settlement_contract_response"))?;
    let rest = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .ok_or_else(|| settlement_err("invalid_settlement_contract_response"))?;
    if rest.len() % 2 != 0 || !rest.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(settlement_err("invalid_settlement_contract_response"));
    }
    hex::decode(rest).map_err(|_| settlement_err("invalid_settlement_contract_response"))
}

/// Gasless Polymarket settlement orchestrator.
pub struct PolymarketSettlementGateway {
    data: PolymarketDataClient,
    gamma: PolymarketGammaClient,
    relayer: DepositWalletRelayerClient,
    chain: PolygonSettlementReader,
    signer: Option<Arc<dyn SettlementBatchSigner>>,
}

/// Seconds the signature of a redemption is valid, counted from its claim.
const REDEMPTION_VALID_SECONDS: u64 = 600;

/// Least time left before the deadline when a redemption is signed.
const REDEMPTION_MARGIN_SECONDS: u64 = 60;

/// When the signature of a redemption claimed at `claimed_at` expires, however late it is signed.
///
/// # Errors
/// Refuses a claim that is too old for the transaction to run in time.
fn redemption_deadline(claimed_at: i64, chain_now: u64) -> Result<u64, BotError> {
    let deadline = claimed_at.max(0) as u64 + REDEMPTION_VALID_SECONDS;
    if chain_now + REDEMPTION_MARGIN_SECONDS > deadline {
        return Err(settlement_err("redemption_claim_too_old"));
    }
    Ok(deadline)
}

impl PolymarketSettlementGateway {
    pub fn new(
        data: PolymarketDataClient,
        gamma: PolymarketGammaClient,
        relayer: DepositWalletRelayerClient,
        chain: PolygonSettlementReader,
        signer: Option<Arc<dyn SettlementBatchSigner>>,
    ) -> Self {
        Self {
            data,
            gamma,
            relayer,
            chain,
            signer,
        }
    }

    fn require_signer(&self) -> Result<&Arc<dyn SettlementBatchSigner>, BotError> {
        let s = self.signer.as_ref().ok_or_else(|| {
            BotError::Unauthorized("redemption_execution_credentials_required".to_owned())
        })?;
        if let Some(ak) = self.relayer.api_key_credentials()
            && ak.address() != s.owner_address()
        {
            return Err(BotError::Unauthorized(
                "relayer_api_key_address_does_not_match_signer".to_owned(),
            ));
        }
        Ok(s)
    }

    /// Discover binary `RedemptionMarket`s from dust-inclusive `list_token_positions`.
    pub async fn inventory(&self, wallet: EvmAddress) -> Result<Vec<RedemptionMarket>, BotError> {
        self.chain.require_wallet(wallet).await?;
        let holdings = self
            .data
            .list_token_positions(&wallet.to_lower_hex(), 500, 21)
            .await
            .map_err(|_| settlement_err("redemption_inventory_unavailable"))?;

        let mut by_condition: HashMap<Bytes32, RedemptionMarket> = HashMap::new();
        for row in holdings {
            if row.current_size <= Decimal::ZERO {
                continue;
            }
            let cid_s = row
                .condition_id
                .as_deref()
                .ok_or_else(|| settlement_err("redemption_inventory_identity_invalid"))?;
            let opp_s = row
                .opposite_token_id
                .as_deref()
                .ok_or_else(|| settlement_err("redemption_inventory_identity_invalid"))?;
            let idx = row
                .outcome_index
                .ok_or_else(|| settlement_err("redemption_inventory_identity_invalid"))?;
            let neg_risk = row
                .negative_risk
                .ok_or_else(|| settlement_err("redemption_inventory_identity_invalid"))?;

            let cid = Bytes32::from_str(cid_s)
                .map_err(|_| settlement_err("redemption_inventory_identity_invalid"))?;
            let tok_self = TokenId::parse(&row.token_id)
                .map_err(|_| settlement_err("redemption_inventory_identity_invalid"))?;
            let tok_opp = TokenId::parse(opp_s)
                .map_err(|_| settlement_err("redemption_inventory_identity_invalid"))?;
            let ordered = if idx == 0 {
                [tok_self, tok_opp]
            } else if idx == 1 {
                [tok_opp, tok_self]
            } else {
                return Err(settlement_err("redemption_inventory_identity_invalid"));
            };
            let market = RedemptionMarket::new(cid, ordered, neg_risk, row.title)?;
            if let Some(existing) = by_condition.get(&cid) {
                if existing.token_ids != market.token_ids
                    || existing.negative_risk != market.negative_risk
                {
                    return Err(settlement_err("redemption_inventory_identity_invalid"));
                }
            } else {
                by_condition.insert(cid, market);
            }
        }
        let mut sorted: Vec<RedemptionMarket> = by_condition.into_values().collect();
        sorted.sort_by_key(|m| m.condition_id);
        Ok(sorted)
    }

    /// Cross-check Gamma resolution/market identity against `market`, then read block-pinned
    /// on-chain `RedemptionSnapshot` and cross-verify payout vector consistency when resolved.
    pub async fn inspect(
        &self,
        wallet: EvmAddress,
        market: &RedemptionMarket,
    ) -> Result<RedemptionSnapshot, BotError> {
        let cid_hex = market.condition_id.to_lower_hex();
        let gamma_res = self.gamma.resolve_market_payout_vector(&cid_hex).await?;
        if gamma_res.token_ids[0] != market.token_ids[0].as_str()
            || gamma_res.token_ids[1] != market.token_ids[1].as_str()
            || gamma_res.negative_risk != market.negative_risk
        {
            return Err(settlement_err("redemption_market_metadata_conflicting"));
        }

        let snap = self.chain.snapshot(wallet, market.clone()).await?;
        if gamma_res.resolved && snap.payout_denominator > U256::ZERO {
            // Cross-verify conserved payout ratio `gamma_num / gamma_den == chain_num / chain_den`:
            let g0 = U256::from(gamma_res.payout_numerators[0]);
            let g1 = U256::from(gamma_res.payout_numerators[1]);
            let gd = U256::from(gamma_res.payout_denominator);
            if g0 * snap.payout_denominator != snap.payout_numerators[0] * gd
                || g1 * snap.payout_denominator != snap.payout_numerators[1] * gd
            {
                return Err(settlement_err("redemption_payout_chain_gamma_conflict"));
            }
        }
        Ok(snap)
    }

    /// Verify `payoutDenominator > 0` & positive held shares, verify CREATE2 Deposit Wallet
    /// ownership, read Relayer `WALLET` nonce, build `build_redemption_calls`, and sign `WalletBatch`.
    pub async fn prepare(
        &self,
        wallet: EvmAddress,
        snapshot: &RedemptionSnapshot,
        now_unix_secs: i64,
    ) -> Result<PreparedSettlementBatch, BotError> {
        if !snapshot.eligible() {
            return Err(settlement_err("redemption_snapshot_not_eligible"));
        }
        let signer = self.require_signer()?;
        let owner = signer.owner_address();
        let (uups, beacon) = derive_deposit_wallet_addresses(owner)?;
        if wallet != uups && wallet != beacon {
            return Err(BotError::Unauthorized(
                "deposit_wallet_owner_mismatch".to_owned(),
            ));
        }

        self.chain.require_wallet(wallet).await?;
        let nonce = self.relayer.wallet_nonce_at(owner, now_unix_secs).await?;
        let chain_ts = self.chain.latest_timestamp().await?;
        let deadline = redemption_deadline(now_unix_secs, chain_ts)?;

        let calls = build_redemption_calls(snapshot)?;
        let batch = WalletBatch {
            owner,
            wallet,
            nonce,
            deadline,
            calls,
        };
        let digest_raw = batch.eip712_digest(POLYGON_CHAIN_ID)?;
        let sig_hex = signer.sign_wallet_batch(&batch, POLYGON_CHAIN_ID).await?;

        Ok(PreparedSettlementBatch {
            authorization: RedemptionAuthorization {
                nonce,
                deadline,
                digest: Bytes32::from_bytes(digest_raw),
            },
            batch,
            signature_hex: RedactedSecret::new(sig_hex),
        })
    }

    /// Submit one prepared `WalletBatch` to Relayer v2 (`POST /submit`) with zero retries.
    pub async fn submit(
        &self,
        prepared: &PreparedSettlementBatch,
        now_unix_secs: i64,
    ) -> Result<RelayerWalletTransaction, BotError> {
        self.relayer
            .submit_batch(&prepared.batch, prepared.signature_hex(), now_unix_secs)
            .await
    }

    /// Inspect, require Gamma `resolved == true` AND on-chain `payoutDenominator > 0`, sign, and submit.
    /// The transaction can run until ten minutes after `now_unix_secs`, never later.
    pub async fn redeem_market(
        &self,
        wallet: EvmAddress,
        market: &RedemptionMarket,
        now_unix_secs: i64,
    ) -> Result<RelayerWalletTransaction, BotError> {
        let gamma_res = self
            .gamma
            .resolve_market_payout_vector(&market.condition_id.to_lower_hex())
            .await?;
        if !gamma_res.closed || !gamma_res.resolved || gamma_res.payout_denominator == 0 {
            return Err(settlement_err("redemption_market_unresolved"));
        }
        let snapshot = self.inspect(wallet, market).await?;
        if snapshot.payout_denominator.is_zero() || !snapshot.eligible() {
            return Err(settlement_err("redemption_snapshot_not_eligible"));
        }
        let prepared = self.prepare(wallet, &snapshot, now_unix_secs).await?;
        self.submit(&prepared, now_unix_secs).await
    }

    /// Confirm a submitted settlement attempt by combining Relayer `STATE_CONFIRMED` with
    /// finalized canonical receipt burn & `pUSD` payout conservation.
    pub async fn confirm(
        &self,
        wallet: EvmAddress,
        snapshot: &RedemptionSnapshot,
        transaction_id: Uuid,
        now_unix_secs: i64,
    ) -> Result<RedemptionConfirmation, BotError> {
        let relayer_tx = self
            .relayer
            .get_account_transaction_at(transaction_id, now_unix_secs)
            .await?;
        match relayer_tx.state.as_str() {
            "STATE_FAILED" | "STATE_INVALID" => Ok(RedemptionConfirmation {
                state: RedemptionState::Failed,
                transaction_hash: relayer_tx
                    .transaction_hash
                    .as_deref()
                    .and_then(|h| Bytes32::from_str(h).ok()),
                received_payout_units: None,
            }),
            "STATE_NEW" | "STATE_EXECUTED" | "STATE_MINED" => Ok(RedemptionConfirmation {
                state: RedemptionState::Pending,
                transaction_hash: relayer_tx
                    .transaction_hash
                    .as_deref()
                    .and_then(|h| Bytes32::from_str(h).ok()),
                received_payout_units: None,
            }),
            "STATE_CONFIRMED" => {
                let hash_s = relayer_tx
                    .transaction_hash
                    .as_deref()
                    .ok_or_else(|| settlement_err("relayer_transaction_hash_missing"))?;
                let tx_hash = Bytes32::from_str(hash_s)
                    .map_err(|_| settlement_err("invalid_settlement_transaction_hash"))?;
                match self.chain.receipt_payout(wallet, snapshot, tx_hash).await {
                    Ok(Some(payout_units)) => Ok(RedemptionConfirmation {
                        state: RedemptionState::Confirmed,
                        transaction_hash: Some(tx_hash),
                        received_payout_units: Some(payout_units),
                    }),
                    Ok(None) => Ok(RedemptionConfirmation {
                        state: RedemptionState::Pending,
                        transaction_hash: Some(tx_hash),
                        received_payout_units: None,
                    }),
                    Err(BotError::PolymarketApi { ref code, .. })
                        if code == "settlement_transaction_reverted" =>
                    {
                        Ok(RedemptionConfirmation {
                            state: RedemptionState::Failed,
                            transaction_hash: Some(tx_hash),
                            received_payout_units: None,
                        })
                    }
                    Err(e) => Err(e),
                }
            }
            _ => Err(settlement_err("unknown_relayer_transaction_state")),
        }
    }

    pub async fn finalized_timestamp(&self) -> Result<u64, BotError> {
        self.chain.finalized_timestamp().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A withdrawal waits eleven minutes for a redemption, counted from its claim.
    #[test]
    fn a_redemption_expires_ten_minutes_after_its_claim_however_late_it_is_signed() {
        assert_eq!(redemption_deadline(1_000, 900).unwrap(), 1_600);
        assert_eq!(redemption_deadline(1_000, 1_500).unwrap(), 1_600);
        for too_late in [1_541, 1_600, 9_000] {
            assert!(redemption_deadline(1_000, too_late).is_err(), "{too_late}");
        }
    }

    #[test]
    fn redemption_calls_and_receipt_burn_payout_conservation_verify_cleanly() {
        let cond =
            Bytes32::from_str("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
                .expect("cond");
        let wallet =
            EvmAddress::from_str("0x2222222222222222222222222222222222222222").expect("wal");
        let market = RedemptionMarket::new(
            cond,
            [
                TokenId::parse("1001").expect("t0"),
                TokenId::parse("1002").expect("t1"),
            ],
            false,
            "Test Resolved Market",
        )
        .expect("market");
        let snapshot = RedemptionSnapshot::new(
            market,
            [U256::from(10_000_000u64), U256::ZERO],
            [U256::from(1u8), U256::ZERO],
            U256::from(1u8),
            true,
            65_000_000,
        )
        .expect("snapshot");
        let calls = build_redemption_calls(&snapshot).expect("calls");
        assert_eq!(calls.len(), 3); // setApprovalForAll(true) -> redeemPositions -> setApprovalForAll(false)
        assert_eq!(
            snapshot.expected_payout_units().expect("payout"),
            U256::from(10_000_000u64)
        );

        let adapter = EvmAddress::from_str(SETTLEMENT_STANDARD_ADDRESS).expect("adapter");
        let ctf = EvmAddress::from_str(CTF_ADDRESS).expect("ctf");
        let pusd = EvmAddress::from_str(PUSD_ADDRESS).expect("pusd");
        let zero_topic = format!("0x{}", "00".repeat(32));
        let wallet_topic = format!("0x000000000000000000000000{}", &wallet.to_lower_hex()[2..]);
        let adapter_topic = format!("0x000000000000000000000000{}", &adapter.to_lower_hex()[2..]);

        // TransferSingle(operator=adapter, from=wallet, to=0x0, id=1001, value=10_000_000)
        let mut burn_data = [0u8; 64];
        burn_data[0..32].copy_from_slice(&U256::from(1001u64).to_be_bytes::<32>());
        burn_data[32..64].copy_from_slice(&U256::from(10_000_000u64).to_be_bytes::<32>());

        // Transfer(from=ctf, to=wallet, value=10_000_000)
        let credit_data = U256::from(10_000_000u64).to_be_bytes::<32>();

        let logs = vec![
            serde_json::json!({
                "address": ctf.to_lower_hex(),
                "topics": [
                    format!("0x{:x}", TransferSingle::SIGNATURE_HASH),
                    adapter_topic,
                    wallet_topic.clone(),
                    zero_topic
                ],
                "data": format!("0x{}", hex::encode(burn_data))
            }),
            serde_json::json!({
                "address": pusd.to_lower_hex(),
                "topics": [
                    format!("0x{:x}", Transfer::SIGNATURE_HASH),
                    format!("0x000000000000000000000000{}", &ctf.to_lower_hex()[2..]),
                    wallet_topic
                ],
                "data": format!("0x{}", hex::encode(credit_data))
            }),
        ];

        let verified_payout =
            verify_receipt_logs_and_payout(wallet, &snapshot, &logs).expect("verified logs");
        assert_eq!(verified_payout, U256::from(10_000_000u64));

        // Shortfall payout MUST fail conservation!
        let short_credit = U256::from(9_999_999u64).to_be_bytes::<32>();
        let bad_logs = vec![
            logs[0].clone(),
            serde_json::json!({
                "address": pusd.to_lower_hex(),
                "topics": [
                    format!("0x{:x}", Transfer::SIGNATURE_HASH),
                    format!("0x000000000000000000000000{}", &ctf.to_lower_hex()[2..]),
                    format!("0x000000000000000000000000{}", &wallet.to_lower_hex()[2..])
                ],
                "data": format!("0x{}", hex::encode(short_credit))
            }),
        ];
        assert!(verify_receipt_logs_and_payout(wallet, &snapshot, &bad_logs).is_err());
    }
}
