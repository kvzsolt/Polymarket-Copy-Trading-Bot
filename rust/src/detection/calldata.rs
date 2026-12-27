//! Compile-time ABI decoder for Polymarket V2 `matchOrders` (`0x3c2b4399`) and Gnosis Safe
//! `execTransaction` (`0x6a761202`) pending/mined calldata.

use ahash::AHashSet;
use alloy_sol_types::{SolCall, sol};

use crate::math::units::{Bytes32, EvmAddress};

sol! {
    #[derive(Debug)]
    struct SolOrder {
        uint256 salt;
        address maker;
        address signer;
        uint256 tokenId;
        uint256 makerAmount;
        uint256 takerAmount;
        uint8 side;
        uint8 signatureType;
        uint256 timestamp;
        bytes32 metadata;
        bytes32 builder;
        bytes signature;
    }

    #[derive(Debug)]
    function matchOrders(
        bytes32 conditionId,
        SolOrder takerOrder,
        SolOrder[] makerOrders,
        uint256 takerFillAmount,
        uint256[] makerFillAmounts,
        uint256 takerFeeAmount,
        uint256[] makerFeeAmounts
    );

    #[derive(Debug)]
    function execTransaction(
        address to,
        uint256 value,
        bytes data,
        uint8 operation,
        uint256 safeTxGas,
        uint256 baseGas,
        uint256 gasPrice,
        address gasToken,
        address refundReceiver,
        bytes signatures
    );
}

/// Canonical 4-byte selector `0x3c2b4399`.
pub const MATCH_ORDERS_SELECTOR: [u8; 4] = matchOrdersCall::SELECTOR;

/// Canonical 4-byte Gnosis Safe selector `0x6a761202`.
pub const SAFE_EXEC_TRANSACTION_SELECTOR: [u8; 4] = execTransactionCall::SELECTOR;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedCalldataOrder {
    pub salt: String,
    pub maker: EvmAddress,
    pub signer: EvmAddress,
    pub token_id: String,
    pub maker_amount: u128,
    pub taker_amount: u128,
    pub side: u8,
    pub signature_type: u8,
    pub timestamp: u64,
    pub metadata: Bytes32,
    pub builder: Bytes32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedMatchOrders {
    pub condition_id: Bytes32,
    pub taker_order: DecodedCalldataOrder,
    pub maker_orders: Vec<DecodedCalldataOrder>,
    pub taker_fill_amount: u128,
    pub maker_fill_amounts: Vec<u128>,
    pub taker_fee_amount: u128,
    pub maker_fee_amounts: Vec<u128>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedSourceCall {
    pub exchange_address: EvmAddress,
    pub safe_address: Option<EvmAddress>,
    pub match_orders: DecodedMatchOrders,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchedCalldataMatch {
    pub wallet: EvmAddress,
    pub is_maker_order: bool,
    pub maker_side: u8,
    pub token_id: String,
    pub maker_amount: u128,
    pub taker_amount: u128,
    pub maker_index: Option<usize>,
}

/// Qualify direct and Gnosis Safe (`operation == 0` Call only; DelegateCall rejected!) calls
/// targeting configured Polymarket CTF Exchange contracts.
pub struct SourceTransactionCalldataDecoder {
    exchanges: AHashSet<EvmAddress>,
}

impl SourceTransactionCalldataDecoder {
    pub fn new(exchanges: impl IntoIterator<Item = EvmAddress>) -> Self {
        Self {
            exchanges: exchanges.into_iter().collect(),
        }
    }

    pub fn decode(&self, tx_target: EvmAddress, calldata: &[u8]) -> Option<DecodedSourceCall> {
        if calldata.len() < 4 {
            return None;
        }
        if self.exchanges.contains(&tx_target) {
            let mo = decode_match_orders(calldata)?;
            return Some(DecodedSourceCall {
                exchange_address: tx_target,
                safe_address: None,
                match_orders: mo,
            });
        }
        if calldata[0..4] != SAFE_EXEC_TRANSACTION_SELECTOR {
            return None;
        }
        let safe_call = execTransactionCall::abi_decode(calldata).ok()?;
        // Reject DelegateCall (`operation != 0`)
        if safe_call.operation != 0 {
            return None;
        }
        let inner_target = EvmAddress::from_bytes(safe_call.to.into_array());
        if !self.exchanges.contains(&inner_target) {
            return None;
        }
        let mo = decode_match_orders(&safe_call.data)?;
        Some(DecodedSourceCall {
            exchange_address: inner_target,
            safe_address: Some(tx_target),
            match_orders: mo,
        })
    }
}

pub fn decode_match_orders(calldata: &[u8]) -> Option<DecodedMatchOrders> {
    if calldata.len() < 4 || calldata[0..4] != MATCH_ORDERS_SELECTOR {
        return None;
    }
    let decoded = matchOrdersCall::abi_decode(calldata).ok()?;
    let taker = convert_sol_order(&decoded.takerOrder)?;
    let mut makers = Vec::with_capacity(decoded.makerOrders.len());
    for m in &decoded.makerOrders {
        makers.push(convert_sol_order(m)?);
    }
    let taker_fill: u128 = decoded.takerFillAmount.try_into().ok()?;
    let taker_fee: u128 = decoded.takerFeeAmount.try_into().ok()?;
    let mut maker_fills = Vec::with_capacity(decoded.makerFillAmounts.len());
    for f in &decoded.makerFillAmounts {
        maker_fills.push((*f).try_into().ok()?);
    }
    let mut maker_fees = Vec::with_capacity(decoded.makerFeeAmounts.len());
    for f in &decoded.makerFeeAmounts {
        maker_fees.push((*f).try_into().ok()?);
    }

    Some(DecodedMatchOrders {
        condition_id: Bytes32::from_bytes(decoded.conditionId.0),
        taker_order: taker,
        maker_orders: makers,
        taker_fill_amount: taker_fill,
        maker_fill_amounts: maker_fills,
        taker_fee_amount: taker_fee,
        maker_fee_amounts: maker_fees,
    })
}

/// Find watched leader wallets across `taker_order.maker` and `maker_orders[i].maker`.
pub fn find_watched_wallets(
    call: &DecodedMatchOrders,
    watched: &AHashSet<EvmAddress>,
) -> Vec<WatchedCalldataMatch> {
    let mut out = Vec::new();
    if watched.contains(&call.taker_order.maker) {
        out.push(WatchedCalldataMatch {
            wallet: call.taker_order.maker,
            is_maker_order: false,
            maker_side: call.taker_order.side,
            token_id: call.taker_order.token_id.clone(),
            maker_amount: call.taker_order.maker_amount,
            taker_amount: call.taker_order.taker_amount,
            maker_index: None,
        });
    }
    for (idx, m) in call.maker_orders.iter().enumerate() {
        if watched.contains(&m.maker) {
            out.push(WatchedCalldataMatch {
                wallet: m.maker,
                is_maker_order: true,
                maker_side: m.side,
                token_id: m.token_id.clone(),
                maker_amount: m.maker_amount,
                taker_amount: m.taker_amount,
                maker_index: Some(idx),
            });
        }
    }
    out
}

fn convert_sol_order(o: &SolOrder) -> Option<DecodedCalldataOrder> {
    if o.side > 1 {
        return None;
    }
    Some(DecodedCalldataOrder {
        salt: o.salt.to_string(),
        maker: EvmAddress::from_bytes(o.maker.into_array()),
        signer: EvmAddress::from_bytes(o.signer.into_array()),
        token_id: o.tokenId.to_string(),
        maker_amount: o.makerAmount.try_into().ok()?,
        taker_amount: o.takerAmount.try_into().ok()?,
        side: o.side,
        signature_type: o.signatureType,
        timestamp: o.timestamp.try_into().unwrap_or(0),
        metadata: Bytes32::from_bytes(o.metadata.0),
        builder: Bytes32::from_bytes(o.builder.0),
    })
}
