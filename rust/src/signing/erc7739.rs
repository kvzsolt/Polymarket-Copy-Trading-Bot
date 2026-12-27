//! ERC-7739 `TypedDataSign` 317-byte Deposit Wallet (`signatureType == 3`) signature
//! wrapping, verification, and owner recovery.

use crate::domain::orders::CanonicalOrderPayload;
use crate::error::BotError;
use crate::math::units::EvmAddress;
use crate::signing::eip712::{
    LocalEoaSigner, ORDER_TYPE_STRING, PrecomputedExchangeDomain, normalize_signature_65,
    recover_eoa_from_digest,
};

/// Exact byte length of a wrapped ERC-7739 Deposit Wallet order signature:
/// `65B inner_sig + 32B app_domain_sep + 32B contents_hash + 186B ORDER_TYPE_STRING + 2B 0x00ba = 317B`.
pub const WRAPPED_ERC7739_SIGNATURE_BYTES: usize = 317;

/// Wrap a normalized 65-byte inner EOA signature with the deterministic ERC-7739 Deposit Wallet
/// suffix (`317` raw bytes -> `636`-char `0x` lowercase hex string).
pub fn wrap_erc7739_signature_bytes(
    domain: &PrecomputedExchangeDomain,
    contents_hash: &[u8; 32],
    inner_sig_65: &[u8; 65],
) -> [u8; WRAPPED_ERC7739_SIGNATURE_BYTES] {
    let mut out = [0u8; WRAPPED_ERC7739_SIGNATURE_BYTES];
    out[0..65].copy_from_slice(inner_sig_65);
    out[65..97].copy_from_slice(&domain.app_domain_separator);
    out[97..129].copy_from_slice(contents_hash);
    out[129..315].copy_from_slice(ORDER_TYPE_STRING.as_bytes());
    let len_be = (ORDER_TYPE_STRING.len() as u16).to_be_bytes(); // 0x00ba (186)
    out[315..317].copy_from_slice(&len_be);
    out
}

/// Wrap an inner `0x` + 130-hex signature string for `payload` into a `0x` + 634-hex ERC-7739 signature.
pub fn wrap_erc7739_signature(
    payload: &CanonicalOrderPayload,
    inner_signature_hex: &str,
) -> Result<String, BotError> {
    payload.validate()?;
    let inner = normalize_signature_65(inner_signature_hex)?;
    let domain = PrecomputedExchangeDomain::new(
        payload.chain_id,
        payload.exchange_address,
        &payload.domain_version,
    );
    let contents_hash = domain.hash_order_contents(payload)?;
    let wrapped = wrap_erc7739_signature_bytes(&domain, &contents_hash, &inner);
    Ok(format!("0x{}", hex::encode(wrapped)))
}

/// Recover the EOA owner address that produced `inner_signature_hex` over `payload`.
pub fn recover_inner_owner(
    payload: &CanonicalOrderPayload,
    inner_signature_hex: &str,
) -> Result<EvmAddress, BotError> {
    let inner = normalize_signature_65(inner_signature_hex)?;
    let domain = PrecomputedExchangeDomain::new(
        payload.chain_id,
        payload.exchange_address,
        &payload.domain_version,
    );
    let (digest, _) = domain.typed_data_sign_digest(payload)?;
    recover_eoa_from_digest(&digest, &inner)
}

/// Sign `payload` locally using a `PrecomputedExchangeDomain` and `LocalEoaSigner`, returning
/// the 317-byte wrapped ERC-7739 hex string with zero intermediate heap allocations during hashing.
pub fn sign_order_local_erc7739(
    signer: &LocalEoaSigner,
    domain: &PrecomputedExchangeDomain,
    payload: &CanonicalOrderPayload,
) -> Result<String, BotError> {
    let (digest, contents_hash) = domain.typed_data_sign_digest(payload)?;
    let inner = signer.sign_digest_65(&digest)?;
    let wrapped = wrap_erc7739_signature_bytes(domain, &contents_hash, &inner);
    Ok(format!("0x{}", hex::encode(wrapped)))
}

/// Returns `true` when `signature_hex` is a valid `0x`-prefixed hex string longer than 65 bytes.
pub fn is_wrapped_signature(signature_hex: &str) -> bool {
    let Some(rest) = signature_hex
        .strip_prefix("0x")
        .or_else(|| signature_hex.strip_prefix("0X"))
    else {
        return false;
    };
    rest.len() == WRAPPED_ERC7739_SIGNATURE_BYTES * 2 && rest.bytes().all(|b| b.is_ascii_hexdigit())
}
