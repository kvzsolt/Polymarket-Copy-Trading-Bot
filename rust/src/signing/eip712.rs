//! Zero-allocation EIP-712 hashing & ECDSA recoverable signing for:
//! - Polymarket V2 & V3 `Order` (11 fields, `186` bytes) + ERC-7739 `TypedDataSign`
//! - Polymarket `ClobAuthDomain` L1 authentication
//! - Polymarket `DepositWallet` `Batch` relayer execution

use std::fmt;

use k256::ecdsa::{RecoveryId, Signature, SigningKey, VerifyingKey};
use sha3::{Digest, Keccak256};
use zeroize::Zeroizing;

use crate::domain::orders::CanonicalOrderPayload;
use crate::domain::secrets::REDACTED_MASK;
use crate::error::BotError;
use crate::math::units::EvmAddress;

/// Exact 186-byte EIP-712 `Order` struct definition (`0x00ba` bytes).
pub const ORDER_TYPE_STRING: &str = "Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)";

pub const DOMAIN_4_TYPE_STRING: &str =
    "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)";

pub const DOMAIN_3_TYPE_STRING: &str = "EIP712Domain(string name,string version,uint256 chainId)";

pub const TYPED_DATA_SIGN_TYPE_STRING: &str = "TypedDataSign(Order contents,string name,string version,uint256 chainId,address verifyingContract,bytes32 salt)Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)";

pub const CLOB_AUTH_TYPE_STRING: &str =
    "ClobAuth(address address,string timestamp,uint256 nonce,string message)";

pub const WALLET_CALL_TYPE_STRING: &str = "Call(address target,uint256 value,bytes data)";

pub const WALLET_BATCH_TYPE_STRING: &str = "Batch(address wallet,uint256 nonce,uint256 deadline,Call[] calls)Call(address target,uint256 value,bytes data)";

pub const CLOB_AUTH_ATTESTATION_MESSAGE: &str =
    "This message attests that I control the given wallet";

#[inline]
pub fn keccak256(bytes: &[u8]) -> [u8; 32] {
    Keccak256::digest(bytes).into()
}

#[inline]
pub fn abi_word_u64(val: u64) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[24..32].copy_from_slice(&val.to_be_bytes());
    out
}

#[inline]
pub fn abi_word_u128(val: u128) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[16..32].copy_from_slice(&val.to_be_bytes());
    out
}

#[inline]
pub fn abi_word_address(addr: EvmAddress) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[12..32].copy_from_slice(addr.as_bytes());
    out
}

/// Compute 4-field EIP-712 domain separator `(name, version, chainId, verifyingContract)`.
pub fn compute_domain_separator_4(
    name: &str,
    version: &str,
    chain_id: u64,
    verifying_contract: EvmAddress,
) -> [u8; 32] {
    let mut buf = [0u8; 160];
    buf[0..32].copy_from_slice(&keccak256(DOMAIN_4_TYPE_STRING.as_bytes()));
    buf[32..64].copy_from_slice(&keccak256(name.as_bytes()));
    buf[64..96].copy_from_slice(&keccak256(version.as_bytes()));
    buf[96..128].copy_from_slice(&abi_word_u64(chain_id));
    buf[128..160].copy_from_slice(&abi_word_address(verifying_contract));
    keccak256(&buf)
}

/// Compute 3-field EIP-712 domain separator `(name, version, chainId)` (`ClobAuthDomain`).
pub fn compute_domain_separator_3(name: &str, version: &str, chain_id: u64) -> [u8; 32] {
    let mut buf = [0u8; 128];
    buf[0..32].copy_from_slice(&keccak256(DOMAIN_3_TYPE_STRING.as_bytes()));
    buf[32..64].copy_from_slice(&keccak256(name.as_bytes()));
    buf[64..96].copy_from_slice(&keccak256(version.as_bytes()));
    buf[96..128].copy_from_slice(&abi_word_u64(chain_id));
    keccak256(&buf)
}

/// Compute `\x19\x01 || domain_separator || struct_hash` EIP-712 signing digest.
#[inline]
pub fn eip712_signing_digest(domain_separator: &[u8; 32], struct_hash: &[u8; 32]) -> [u8; 32] {
    let mut buf = [0u8; 66];
    buf[0] = 0x19;
    buf[1] = 0x01;
    buf[2..34].copy_from_slice(domain_separator);
    buf[34..66].copy_from_slice(struct_hash);
    keccak256(&buf)
}

/// Precomputed constants for zero-allocation hot-path `Order` + ERC-7739 hashing.
#[derive(Clone, Copy)]
pub struct PrecomputedExchangeDomain {
    pub chain_id: u64,
    pub exchange_address: EvmAddress,
    pub app_domain_separator: [u8; 32],
    pub order_type_hash: [u8; 32],
    pub typed_data_sign_type_hash: [u8; 32],
    pub deposit_wallet_name_hash: [u8; 32],
    pub deposit_wallet_version_hash: [u8; 32],
}

impl PrecomputedExchangeDomain {
    pub fn new(chain_id: u64, exchange_address: EvmAddress, domain_version: &str) -> Self {
        Self {
            chain_id,
            exchange_address,
            app_domain_separator: compute_domain_separator_4(
                "Polymarket CTF Exchange",
                domain_version,
                chain_id,
                exchange_address,
            ),
            order_type_hash: keccak256(ORDER_TYPE_STRING.as_bytes()),
            typed_data_sign_type_hash: keccak256(TYPED_DATA_SIGN_TYPE_STRING.as_bytes()),
            deposit_wallet_name_hash: keccak256(b"DepositWallet"),
            deposit_wallet_version_hash: keccak256(b"1"),
        }
    }

    /// Compute `contents_hash` (`keccak256(encodeData(Order))`) on a stack-allocated 384-byte buffer.
    pub fn hash_order_contents(
        &self,
        payload: &CanonicalOrderPayload,
    ) -> Result<[u8; 32], BotError> {
        let token_word = payload.token_id.to_be_bytes32()?;
        let mut buf = [0u8; 384];
        buf[0..32].copy_from_slice(&self.order_type_hash);
        buf[32..64].copy_from_slice(&abi_word_u64(payload.salt));
        buf[64..96].copy_from_slice(&abi_word_address(payload.maker));
        buf[96..128].copy_from_slice(&abi_word_address(payload.signer));
        buf[128..160].copy_from_slice(&token_word);
        buf[160..192].copy_from_slice(&abi_word_u64(payload.maker_amount_micro));
        buf[192..224].copy_from_slice(&abi_word_u64(payload.taker_amount_micro));
        buf[224..256].copy_from_slice(&abi_word_u64(u64::from(payload.side.as_eip712_u8())));
        buf[256..288].copy_from_slice(&abi_word_u64(u64::from(payload.signature_type)));
        buf[288..320].copy_from_slice(&abi_word_u64(payload.timestamp_ms));
        buf[320..352].copy_from_slice(payload.metadata_bytes32.as_bytes());
        buf[352..384].copy_from_slice(payload.builder_bytes32.as_bytes());
        Ok(keccak256(&buf))
    }

    /// Compute `(signing_digest, contents_hash)` for a type-3 Deposit Wallet `TypedDataSign` envelope.
    pub fn typed_data_sign_digest(
        &self,
        payload: &CanonicalOrderPayload,
    ) -> Result<([u8; 32], [u8; 32]), BotError> {
        payload.validate()?;
        if payload.chain_id != self.chain_id || payload.exchange_address != self.exchange_address {
            return Err(BotError::Signer("exchange domain mismatch".to_owned()));
        }
        let contents_hash = self.hash_order_contents(payload)?;
        let mut tds_buf = [0u8; 224];
        tds_buf[0..32].copy_from_slice(&self.typed_data_sign_type_hash);
        tds_buf[32..64].copy_from_slice(&contents_hash);
        tds_buf[64..96].copy_from_slice(&self.deposit_wallet_name_hash);
        tds_buf[96..128].copy_from_slice(&self.deposit_wallet_version_hash);
        tds_buf[128..160].copy_from_slice(&abi_word_u64(payload.chain_id));
        tds_buf[160..192].copy_from_slice(&abi_word_address(payload.signer));
        // tds_buf[192..224] is already zero (salt = 0x00..00)
        let tds_struct_hash = keccak256(&tds_buf);
        let digest = eip712_signing_digest(&self.app_domain_separator, &tds_struct_hash);
        Ok((digest, contents_hash))
    }
}

/// Compute `ClobAuth` L1 EIP-712 signing digest (`domain = ClobAuthDomain v1`).
pub fn clob_auth_digest(owner: EvmAddress, timestamp: &str, nonce: u64, chain_id: u64) -> [u8; 32] {
    let domain_sep = compute_domain_separator_3("ClobAuthDomain", "1", chain_id);
    let mut struct_buf = [0u8; 160];
    struct_buf[0..32].copy_from_slice(&keccak256(CLOB_AUTH_TYPE_STRING.as_bytes()));
    struct_buf[32..64].copy_from_slice(&abi_word_address(owner));
    struct_buf[64..96].copy_from_slice(&keccak256(timestamp.as_bytes()));
    struct_buf[96..128].copy_from_slice(&abi_word_u64(nonce));
    struct_buf[128..160].copy_from_slice(&keccak256(CLOB_AUTH_ATTESTATION_MESSAGE.as_bytes()));
    let struct_hash = keccak256(&struct_buf);
    eip712_signing_digest(&domain_sep, &struct_hash)
}

/// Ordered contract call inside a `DepositWallet` `Batch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalletCall {
    pub target: EvmAddress,
    pub value_wei: u128,
    pub data: Vec<u8>,
}

/// Signed/unsignable `DepositWallet` `Batch` (`1..=16` calls).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalletBatch {
    pub owner: EvmAddress,
    pub wallet: EvmAddress,
    pub nonce: u64,
    pub deadline: u64,
    pub calls: Vec<WalletCall>,
}

impl WalletBatch {
    pub fn validate(&self) -> Result<(), BotError> {
        if self.owner.is_zero() || self.wallet.is_zero() || self.owner == self.wallet {
            return Err(BotError::Signer(
                "invalid owner/wallet on WalletBatch".to_owned(),
            ));
        }
        if self.deadline == 0 || self.calls.is_empty() || self.calls.len() > 16 {
            return Err(BotError::Signer(
                "invalid deadline or call count".to_owned(),
            ));
        }
        if self.calls.iter().any(|c| c.data.len() > 4096) {
            return Err(BotError::Signer("call data exceeds 4096 bytes".to_owned()));
        }
        Ok(())
    }

    pub fn eip712_digest(&self, chain_id: u64) -> Result<[u8; 32], BotError> {
        self.validate()?;
        let domain_sep = compute_domain_separator_4("DepositWallet", "1", chain_id, self.wallet);
        let call_type_hash = keccak256(WALLET_CALL_TYPE_STRING.as_bytes());
        let mut call_hashes = Vec::with_capacity(self.calls.len() * 32);
        for call in &self.calls {
            let mut cbuf = [0u8; 128];
            cbuf[0..32].copy_from_slice(&call_type_hash);
            cbuf[32..64].copy_from_slice(&abi_word_address(call.target));
            cbuf[64..96].copy_from_slice(&abi_word_u128(call.value_wei));
            cbuf[96..128].copy_from_slice(&keccak256(&call.data));
            call_hashes.extend_from_slice(&keccak256(&cbuf));
        }
        let calls_array_hash = keccak256(&call_hashes);
        let mut bbuf = [0u8; 160];
        bbuf[0..32].copy_from_slice(&keccak256(WALLET_BATCH_TYPE_STRING.as_bytes()));
        bbuf[32..64].copy_from_slice(&abi_word_address(self.wallet));
        bbuf[64..96].copy_from_slice(&abi_word_u64(self.nonce));
        bbuf[96..128].copy_from_slice(&abi_word_u64(self.deadline));
        bbuf[128..160].copy_from_slice(&calls_array_hash);
        let batch_hash = keccak256(&bbuf);
        Ok(eip712_signing_digest(&domain_sep, &batch_hash))
    }

    /// Encode exact Relayer v2 `POST /submit` JSON bytes matching `WalletBatch.submission`.
    pub fn submission_json_bytes(&self, signature_65_hex: &str) -> Result<Vec<u8>, BotError> {
        self.validate()?;
        let norm_sig = normalize_signature_65(signature_65_hex)?;
        let calls_json: Vec<serde_json::Value> = self
            .calls
            .iter()
            .map(|c| {
                serde_json::json!({
                    "target": c.target.to_lower_hex(),
                    "value": c.value_wei.to_string(),
                    "data": format!("0x{}", hex::encode(&c.data)),
                })
            })
            .collect();
        let body = serde_json::json!({
            "type": "WALLET",
            "from": self.owner.to_lower_hex(),
            "to": crate::domain::contracts::DEPOSIT_WALLET_FACTORY_ADDRESS,
            "nonce": self.nonce.to_string(),
            "signature": format!("0x{}", hex::encode(norm_sig)),
            "metadata": "pmcopy deposit wallet batch",
            "depositWalletParams": {
                "depositWallet": self.wallet.to_lower_hex(),
                "deadline": self.deadline.to_string(),
                "calls": calls_json,
            }
        });
        let encoded = serde_json::to_vec(&body)
            .map_err(|_| BotError::Signer("batch json failed".to_owned()))?;
        if encoded.len() > 32768 {
            return Err(BotError::Signer(
                "batch submission exceeds 32 KiB".to_owned(),
            ));
        }
        Ok(encoded)
    }
}

/// Normalize a `0x` + 130-hex ECDSA signature so recovery byte `v` is in `{27, 28}`.
pub fn normalize_signature_65(signature_hex: &str) -> Result<[u8; 65], BotError> {
    let rest = signature_hex
        .strip_prefix("0x")
        .or_else(|| signature_hex.strip_prefix("0X"))
        .ok_or_else(|| BotError::Signer("signer_signature_malformed".to_owned()))?;
    if rest.len() != 130 {
        return Err(BotError::Signer("signer_signature_malformed".to_owned()));
    }
    let mut raw = [0u8; 65];
    hex::decode_to_slice(rest, &mut raw)
        .map_err(|_| BotError::Signer("signer_signature_malformed".to_owned()))?;
    if raw[64] == 0 || raw[64] == 1 {
        raw[64] += 27;
    }
    if raw[64] != 27 && raw[64] != 28 {
        return Err(BotError::Signer("signer_signature_malformed".to_owned()));
    }
    Ok(raw)
}

/// Recover the EOA address from a 32-byte EIP-712 digest and a 65-byte `(r, s, v)` signature.
pub fn recover_eoa_from_digest(
    digest: &[u8; 32],
    sig65: &[u8; 65],
) -> Result<EvmAddress, BotError> {
    let v = match sig65[64] {
        27 | 0 => 0u8,
        28 | 1 => 1u8,
        _ => return Err(BotError::Signer("signer_signature_unverifiable".to_owned())),
    };
    let recid = RecoveryId::from_byte(v)
        .ok_or_else(|| BotError::Signer("signer_signature_unverifiable".to_owned()))?;
    let sig = Signature::from_slice(&sig65[0..64])
        .map_err(|_| BotError::Signer("signer_signature_unverifiable".to_owned()))?;
    let vk = VerifyingKey::recover_from_prehash(digest, &sig, recid)
        .map_err(|_| BotError::Signer("signer_signature_unverifiable".to_owned()))?;
    Ok(verifying_key_to_address(&vk))
}

#[inline]
pub fn verifying_key_to_address(vk: &VerifyingKey) -> EvmAddress {
    let encoded = vk.to_encoded_point(false);
    let pubkey_bytes = &encoded.as_bytes()[1..]; // strip 0x04 uncompressed prefix (64 bytes remain)
    let hash = keccak256(pubkey_bytes);
    let mut addr = [0u8; 20];
    addr.copy_from_slice(&hash[12..32]);
    EvmAddress::from_bytes(addr)
}

/// Redaction-safe local secp256k1 EOA signer (`Zeroizing` key material).
#[derive(Clone)]
pub struct LocalEoaSigner {
    signing_key: SigningKey,
    address: EvmAddress,
}

impl LocalEoaSigner {
    pub fn from_hex_private_key(hex_key: &str) -> Result<Self, BotError> {
        let rest = hex_key
            .strip_prefix("0x")
            .or_else(|| hex_key.strip_prefix("0X"))
            .unwrap_or(hex_key);
        if rest.len() != 64 {
            return Err(BotError::Signer(
                "invalid EOA private key length".to_owned(),
            ));
        }
        let mut key_bytes = Zeroizing::new([0u8; 32]);
        hex::decode_to_slice(rest, &mut *key_bytes)
            .map_err(|_| BotError::Signer("invalid EOA private key hex".to_owned()))?;
        let signing_key = SigningKey::from_slice(&*key_bytes)
            .map_err(|_| BotError::Signer("invalid secp256k1 scalar".to_owned()))?;
        let address = verifying_key_to_address(signing_key.verifying_key());
        Ok(Self {
            signing_key,
            address,
        })
    }

    #[inline]
    pub const fn address(&self) -> EvmAddress {
        self.address
    }

    /// Sign a 32-byte EIP-712 digest and return canonical 65-byte `(r, s, v in {27, 28})` bytes.
    pub fn sign_digest_65(&self, digest: &[u8; 32]) -> Result<[u8; 65], BotError> {
        let (sig, recid) = self
            .signing_key
            .sign_prehash_recoverable(digest)
            .map_err(|_| BotError::Signer("ecdsa_sign_failed".to_owned()))?;
        let mut out = [0u8; 65];
        out[0..64].copy_from_slice(&sig.to_bytes());
        out[64] = recid.to_byte() + 27;
        Ok(out)
    }

    pub fn sign_digest_hex(&self, digest: &[u8; 32]) -> Result<String, BotError> {
        let raw = self.sign_digest_65(digest)?;
        Ok(format!("0x{}", hex::encode(raw)))
    }
}

impl fmt::Debug for LocalEoaSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalEoaSigner")
            .field("address", &self.address)
            .field("private_key", &REDACTED_MASK)
            .finish()
    }
}
