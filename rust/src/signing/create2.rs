//! Polymarket Deposit Wallet (`signatureType = 3`) Solady CREATE2 derivation (`UUPS` & `Beacon`)
//! and settlement `redeemPositions` / ERC-20 / ERC-1155 ABI call builders.

use std::str::FromStr;

use crate::domain::contracts::{
    CTF_ADDRESS, DEPOSIT_WALLET_BEACON_ADDRESS, DEPOSIT_WALLET_FACTORY_ADDRESS,
    DEPOSIT_WALLET_IMPL_UUPS_ADDRESS, PUSD_ADDRESS, SETTLEMENT_NEG_RISK_ADDRESS,
    SETTLEMENT_STANDARD_ADDRESS,
};
use crate::error::BotError;
use crate::math::units::{Bytes32, EvmAddress};
use crate::signing::eip712::{
    WalletCall, abi_word_address, abi_word_u64, abi_word_u128, keccak256,
};

const UUPS_RUNTIME_SUFFIX_HEX: &str = "60095155f3363d3d373d3d363d7f360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc545af43d6000803e6038573d6000fd5b3d6000f3";

const BEACON_RUNTIME_SUFFIX_HEX: &str = "60195155f3363d3d373d3d363d602036600436635c60da1b60e01b36527fa3f0ad74e5423aebfd80d3ef4346578335a9a72aeaee59ff6cb3582b35133d50545afa5036515af43d6000803e604d573d6000fd5b3d6000f3";

/// Compute both official Deposit Wallet CREATE2 addresses `(uups_wallet, beacon_wallet)` for an
/// EOA `signer`.
///
/// Used exclusively to verify a configured funder address during settlement/redemption — never
/// to invent unverified live trading addresses.
pub fn derive_deposit_wallet_addresses(
    signer: EvmAddress,
) -> Result<(EvmAddress, EvmAddress), BotError> {
    let factory = EvmAddress::from_str(DEPOSIT_WALLET_FACTORY_ADDRESS)?;
    let uups_impl = EvmAddress::from_str(DEPOSIT_WALLET_IMPL_UUPS_ADDRESS)?;
    let beacon_target = EvmAddress::from_str(DEPOSIT_WALLET_BEACON_ADDRESS)?;

    // args = abi.encode(["address", "bytes32"], [FACTORY, left_pad_32(signer)]) -> 64 bytes
    let mut args = [0u8; 64];
    args[0..32].copy_from_slice(&abi_word_address(factory));
    args[32..64].copy_from_slice(&abi_word_address(signer));
    let args_len = args.len() as u128; // 64

    let uups_prefix_int: u128 = 0x6100_3D3D_8160_233D_3973u128 + (args_len << 56);
    let uups_prefix_10 = &uups_prefix_int.to_be_bytes()[6..16];
    let uups_suffix = hex::decode(UUPS_RUNTIME_SUFFIX_HEX)
        .map_err(|_| BotError::Signer("uups suffix decode failed".to_owned()))?;
    let mut uups_initcode = Vec::with_capacity(10 + 20 + uups_suffix.len() + 64);
    uups_initcode.extend_from_slice(uups_prefix_10);
    uups_initcode.extend_from_slice(uups_impl.as_bytes());
    uups_initcode.extend_from_slice(&uups_suffix);
    uups_initcode.extend_from_slice(&args);

    let beacon_prefix_int: u128 = 0x6100_523D_8160_233D_3973u128 + (args_len << 56);
    let beacon_prefix_10 = &beacon_prefix_int.to_be_bytes()[6..16];
    let beacon_suffix = hex::decode(BEACON_RUNTIME_SUFFIX_HEX)
        .map_err(|_| BotError::Signer("beacon suffix decode failed".to_owned()))?;
    let mut beacon_initcode = Vec::with_capacity(10 + 20 + beacon_suffix.len() + 64);
    beacon_initcode.extend_from_slice(beacon_prefix_10);
    beacon_initcode.extend_from_slice(beacon_target.as_bytes());
    beacon_initcode.extend_from_slice(&beacon_suffix);
    beacon_initcode.extend_from_slice(&args);

    let salt = keccak256(&args);
    let create2 = |initcode: &[u8]| -> EvmAddress {
        let mut pre = [0u8; 85];
        pre[0] = 0xff;
        pre[1..21].copy_from_slice(factory.as_bytes());
        pre[21..53].copy_from_slice(&salt);
        pre[53..85].copy_from_slice(&keccak256(initcode));
        let h = keccak256(&pre);
        let mut addr = [0u8; 20];
        addr.copy_from_slice(&h[12..32]);
        EvmAddress::from_bytes(addr)
    };

    Ok((create2(&uups_initcode), create2(&beacon_initcode)))
}

/// Encode ERC-20 `approve(address,uint256)` (`0x095ea7b3`).
pub fn encode_erc20_approve(token: EvmAddress, spender: EvmAddress, units: u128) -> WalletCall {
    let mut data = Vec::with_capacity(68);
    data.extend_from_slice(&[0x09, 0x5e, 0xa7, 0xb3]);
    data.extend_from_slice(&abi_word_address(spender));
    if units == u128::MAX {
        data.extend_from_slice(&[0xff; 32]);
    } else {
        data.extend_from_slice(&abi_word_u128(units));
    }
    WalletCall {
        target: token,
        value_wei: 0,
        data,
    }
}

/// Encode ERC-20 `transfer(address,uint256)` (`0xa9059cbb`).
pub fn encode_erc20_transfer(token: EvmAddress, recipient: EvmAddress, units: u128) -> WalletCall {
    let mut data = Vec::with_capacity(68);
    data.extend_from_slice(&[0xa9, 0x05, 0x9c, 0xbb]);
    data.extend_from_slice(&abi_word_address(recipient));
    data.extend_from_slice(&abi_word_u128(units));
    WalletCall {
        target: token,
        value_wei: 0,
        data,
    }
}

/// Encode ERC-1155 `setApprovalForAll(address,bool)` (`0xa22cb465`).
pub fn encode_erc1155_set_approval_for_all(
    contract: EvmAddress,
    operator: EvmAddress,
    approved: bool,
) -> WalletCall {
    let mut data = Vec::with_capacity(68);
    data.extend_from_slice(&[0xa2, 0x2c, 0xb4, 0x65]);
    data.extend_from_slice(&abi_word_address(operator));
    data.extend_from_slice(&abi_word_u64(u64::from(approved)));
    WalletCall {
        target: contract,
        value_wei: 0,
        data,
    }
}

/// Build the settlement `WalletCall` tuple (`redeemPositions(pUSD, 0x00..00, conditionId, [1, 2])`,
/// optionally sandwiched by temporary `CTF.setApprovalForAll(adapter, true/false)`).
pub fn build_redemption_calls(
    condition_id: Bytes32,
    negative_risk: bool,
    approval_required: bool,
) -> Result<Vec<WalletCall>, BotError> {
    let adapter = EvmAddress::from_str(if negative_risk {
        SETTLEMENT_NEG_RISK_ADDRESS
    } else {
        SETTLEMENT_STANDARD_ADDRESS
    })?;
    let pusd = EvmAddress::from_str(PUSD_ADDRESS)?;
    let ctf = EvmAddress::from_str(CTF_ADDRESS)?;

    let selector = &keccak256(b"redeemPositions(address,bytes32,bytes32,uint256[])")[0..4];
    let mut data = Vec::with_capacity(4 + 7 * 32);
    data.extend_from_slice(selector);
    data.extend_from_slice(&abi_word_address(pusd));
    data.extend_from_slice(&[0u8; 32]); // parentCollectionId = bytes32(0)
    data.extend_from_slice(condition_id.as_bytes());
    data.extend_from_slice(&abi_word_u64(128)); // dynamic array offset (4 * 32)
    data.extend_from_slice(&abi_word_u64(2)); // array length = 2
    data.extend_from_slice(&abi_word_u64(1)); // indexSet[0] = 1
    data.extend_from_slice(&abi_word_u64(2)); // indexSet[1] = 2

    let redeem_call = WalletCall {
        target: adapter,
        value_wei: 0,
        data,
    };

    if !approval_required {
        return Ok(vec![redeem_call]);
    }
    Ok(vec![
        encode_erc1155_set_approval_for_all(ctf, adapter, true),
        redeem_call,
        encode_erc1155_set_approval_for_all(ctf, adapter, false),
    ])
}
