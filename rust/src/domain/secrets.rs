//! Zeroizing, redaction-safe secret wrappers and JSON/log key sanitizers.

use std::fmt;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use subtle::ConstantTimeEq;
use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::error::BotError;

/// Canonical masked placeholder matching `config print --redacted` in Python.
pub const REDACTED_MASK: &str = "***REDACTED***";

/// Secret string wrapper that zeroizes memory on drop, performs constant-time equality checks,
/// and unconditionally renders `"***REDACTED***"` in `Debug`, `Display`, and `Serialize`.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct RedactedSecret(String);

impl RedactedSecret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    #[inline]
    pub fn expose_secret(&self) -> &str {
        &self.0
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Constant-time byte comparison against a candidate bearer/webhook token.
    pub fn ct_eq(&self, candidate: &str) -> bool {
        let a = self.0.as_bytes();
        let b = candidate.as_bytes();
        a.len() == b.len() && bool::from(a.ct_eq(b))
    }
}

impl fmt::Debug for RedactedSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED_MASK)
    }
}

impl fmt::Display for RedactedSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED_MASK)
    }
}

impl PartialEq for RedactedSecret {
    fn eq(&self, other: &Self) -> bool {
        self.ct_eq(&other.0)
    }
}

impl Eq for RedactedSecret {}

impl Serialize for RedactedSecret {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(REDACTED_MASK)
    }
}

impl<'de> Deserialize<'de> for RedactedSecret {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Ok(Self(s))
    }
}

/// Zeroizing pre-decoded byte secret (`32` bytes for AES-256 or variable-length HMAC key).
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct SecretBytes(Vec<u8>);

impl SecretBytes {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    #[inline]
    pub fn expose_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for SecretBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED_MASK)
    }
}

/// Decode Polymarket base64url HMAC secret (accepting padded or unpadded URL-safe base64).
pub fn decode_polymarket_b64url_secret(raw: &str) -> Result<SecretBytes, BotError> {
    validate_ascii_header_material(raw, 512)?;
    if looks_like_raw_eoa_private_key(raw) {
        return Err(BotError::CredentialUnavailable(
            "raw_eoa_key_rejected_as_api_credential".to_owned(),
        ));
    }
    let trimmed = raw.trim_end_matches('=');
    let decoded = URL_SAFE_NO_PAD
        .decode(trimmed)
        .or_else(|_| URL_SAFE.decode(raw))
        .map_err(|_| BotError::CredentialUnavailable("invalid_base64url_secret".to_owned()))?;
    if decoded.is_empty() {
        return Err(BotError::CredentialUnavailable(
            "empty_decoded_hmac_secret".to_owned(),
        ));
    }
    Ok(SecretBytes::new(decoded))
}

fn validate_ascii_header_material(raw: &str, max_len: usize) -> Result<(), BotError> {
    if raw.is_empty()
        || raw.len() > max_len
        || !raw.is_ascii()
        || raw.bytes().any(|b| b <= 32 || b == 127)
    {
        return Err(BotError::CredentialUnavailable(
            "invalid_credential_header_material".to_owned(),
        ));
    }
    Ok(())
}

/// Reject accidental passing of a `0x` + 64-hex EOA private key where API credentials belong.
pub fn looks_like_raw_eoa_private_key(value: &str) -> bool {
    let Some(rest) = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
    else {
        return false;
    };
    rest.len() == 64 && rest.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Polymarket CLOB L2 owner credentials (`apiKey`, `secret`, `passphrase`) with pre-decoded
/// HMAC key bytes so hot-path order signing never re-decodes base64url per request.
#[derive(Clone)]
pub struct ClobOwnerCredentials {
    api_key: RedactedSecret,
    secret: RedactedSecret,
    passphrase: RedactedSecret,
    decoded_secret: SecretBytes,
}

impl ClobOwnerCredentials {
    pub fn new(
        api_key: impl Into<String>,
        secret: impl Into<String>,
        passphrase: impl Into<String>,
    ) -> Result<Self, BotError> {
        let api_key_s = api_key.into();
        let secret_s = secret.into();
        let passphrase_s = passphrase.into();
        for item in [&api_key_s, &secret_s, &passphrase_s] {
            validate_ascii_header_material(item, 512)?;
            if looks_like_raw_eoa_private_key(item) {
                return Err(BotError::CredentialUnavailable(
                    "raw_eoa_key_rejected_as_clob_credential".to_owned(),
                ));
            }
        }
        let decoded_secret = decode_polymarket_b64url_secret(&secret_s)?;
        Ok(Self {
            api_key: RedactedSecret::new(api_key_s),
            secret: RedactedSecret::new(secret_s),
            passphrase: RedactedSecret::new(passphrase_s),
            decoded_secret,
        })
    }

    #[inline]
    pub fn api_key(&self) -> &str {
        self.api_key.expose_secret()
    }

    #[inline]
    pub fn raw_secret(&self) -> &str {
        self.secret.expose_secret()
    }

    #[inline]
    pub fn passphrase(&self) -> &str {
        self.passphrase.expose_secret()
    }

    #[inline]
    pub fn decoded_secret_bytes(&self) -> &[u8] {
        self.decoded_secret.expose_bytes()
    }
}

impl fmt::Debug for ClobOwnerCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClobOwnerCredentials")
            .field("api_key", &REDACTED_MASK)
            .field("secret", &REDACTED_MASK)
            .field("passphrase", &REDACTED_MASK)
            .finish()
    }
}

/// Polymarket Relayer v2 builder credentials (`POLY_BUILDER_*`), pre-decoded and redacted.
#[derive(Clone)]
pub struct RelayerBuilderCredentials {
    inner: ClobOwnerCredentials,
}

impl RelayerBuilderCredentials {
    pub fn new(
        api_key: impl Into<String>,
        secret: impl Into<String>,
        passphrase: impl Into<String>,
    ) -> Result<Self, BotError> {
        Ok(Self {
            inner: ClobOwnerCredentials::new(api_key, secret, passphrase)?,
        })
    }

    #[inline]
    pub fn api_key(&self) -> &str {
        self.inner.api_key()
    }

    #[inline]
    pub fn passphrase(&self) -> &str {
        self.inner.passphrase()
    }

    #[inline]
    pub fn decoded_secret_bytes(&self) -> &[u8] {
        self.inner.decoded_secret_bytes()
    }
}

impl fmt::Debug for RelayerBuilderCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RelayerBuilderCredentials")
            .field("credentials", &REDACTED_MASK)
            .finish()
    }
}

/// Public identifier keys explicitly exempted from generic `"*token*"` / `"*key*"` redaction.
const PUBLIC_IDENTIFIER_KEYS: &[&str] = &[
    "token_id",
    "token_ids",
    "clob_token_id",
    "clob_token_ids",
    "token_address",
    "token_symbol",
    "tokens",
    "max_tokens",
    "token_count",
    "asset_id",
    "condition_id",
    "order_id",
    "question_id",
    "idempotency_key",
    "order_intent_key",
    "intent_key",
    "dispatch_key",
    "dedup_key",
    "cache_key",
    "partition_key",
    "primary_key",
    "foreign_key",
    "sort_key",
    "economic_key",
];

/// Returns `true` when `key` names secret-bearing config/wire data that must never be serialized
/// unredacted into logs, or `config print`.
pub fn is_secret_key_name(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    if PUBLIC_IDENTIFIER_KEYS.contains(&lower.as_str()) {
        return false;
    }
    const FORBIDDEN_SUBSTRINGS: &[&str] = &[
        "private_key",
        "privatekey",
        "api_key",
        "apikey",
        "api_secret",
        "passphrase",
        "password",
        "secret",
        "authorization",
        "bearer_token",
        "credential",
        "dsn",
        "token",
        "reference_key",
    ];
    FORBIDDEN_SUBSTRINGS
        .iter()
        .any(|needle| lower.contains(needle))
}

/// Recursively redact secret-named fields in a `serde_json::Value` tree.
pub fn redact_json_value(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if is_secret_key_name(k) {
                    *v = serde_json::Value::String(REDACTED_MASK.to_owned());
                } else {
                    redact_json_value(v);
                }
            }
        }
        serde_json::Value::Array(items) => {
            for item in items.iter_mut() {
                redact_json_value(item);
            }
        }
        serde_json::Value::String(s) if looks_like_raw_eoa_private_key(s) => {
            *s = REDACTED_MASK.to_owned();
        }
        _ => {}
    }
}
