//! Fast pre-decoded HMAC-SHA256 authenticators for:
//! - Polymarket CLOB L2 (`POLY_ADDRESS`, `POLY_API_KEY`, `POLY_PASSPHRASE`, `POLY_TIMESTAMP`, `POLY_SIGNATURE`)
//! - Polymarket Relayer v2 (`POLY_BUILDER_*`)
//! - Partner Fiat On-Ramp Webhooks (`x-fiat-onramp-signature: t=<unix>,v1=<64hex>`)

use std::fmt;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE;
use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::domain::secrets::{ClobOwnerCredentials, REDACTED_MASK, RelayerBuilderCredentials};
use crate::error::BotError;
use crate::math::units::EvmAddress;

type HmacSha256 = Hmac<Sha256>;

/// Compute base64url (padded, matching Python `base64.urlsafe_b64encode`) HMAC-SHA256 over
/// `timestamp || method || path || body` using pre-decoded secret bytes.
pub fn compute_polymarket_hmac_b64url(
    decoded_secret: &[u8],
    timestamp_unix_str: &str,
    method: &str,
    path: &str,
    body: &[u8],
) -> Result<String, BotError> {
    let mut mac = HmacSha256::new_from_slice(decoded_secret)
        .map_err(|_| BotError::CredentialUnavailable("invalid_hmac_key_length".to_owned()))?;
    mac.update(timestamp_unix_str.as_bytes());
    mac.update(method.as_bytes());
    mac.update(path.as_bytes());
    mac.update(body);
    let digest = mac.finalize().into_bytes();
    Ok(URL_SAFE.encode(digest))
}

/// Validated CLOB L2 header set with redacted `Debug`.
#[derive(Clone)]
pub struct ClobL2Headers {
    pub poly_address: String,
    pub poly_api_key: String,
    pub poly_passphrase: String,
    pub poly_timestamp: String,
    pub poly_signature: String,
}

impl fmt::Debug for ClobL2Headers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClobL2Headers")
            .field("poly_address", &self.poly_address)
            .field("poly_timestamp", &self.poly_timestamp)
            .field("credentials", &REDACTED_MASK)
            .finish()
    }
}

/// Build CLOB L2 headers over exact request wire bytes (`path` excludes query string per CLOB spec).
pub fn build_clob_l2_headers(
    owner_address: EvmAddress,
    credentials: &ClobOwnerCredentials,
    timestamp_unix_secs: i64,
    method: &str,
    path: &str,
    body: &[u8],
) -> Result<ClobL2Headers, BotError> {
    if timestamp_unix_secs <= 0 {
        return Err(BotError::CredentialUnavailable(
            "invalid_clob_timestamp".to_owned(),
        ));
    }
    let ts_str = timestamp_unix_secs.to_string();
    let sig = compute_polymarket_hmac_b64url(
        credentials.decoded_secret_bytes(),
        &ts_str,
        method,
        path,
        body,
    )?;
    Ok(ClobL2Headers {
        poly_address: owner_address.to_lower_hex(),
        poly_api_key: credentials.api_key().to_owned(),
        poly_passphrase: credentials.passphrase().to_owned(),
        poly_timestamp: ts_str,
        poly_signature: sig,
    })
}

/// Validated Relayer v2 Builder HMAC header set with redacted `Debug`.
#[derive(Clone)]
pub struct BuilderHmacHeaders {
    pub poly_builder_api_key: String,
    pub poly_builder_passphrase: String,
    pub poly_builder_timestamp: String,
    pub poly_builder_signature: String,
}

impl fmt::Debug for BuilderHmacHeaders {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BuilderHmacHeaders")
            .field("poly_builder_timestamp", &self.poly_builder_timestamp)
            .field("credentials", &REDACTED_MASK)
            .finish()
    }
}

/// Build Relayer v2 `POLY_BUILDER_*` headers over exact HTTP wire bytes.
pub fn build_builder_hmac_headers(
    credentials: &RelayerBuilderCredentials,
    timestamp_unix_secs: i64,
    method: &str,
    path: &str,
    body: &[u8],
) -> Result<BuilderHmacHeaders, BotError> {
    if timestamp_unix_secs <= 0 {
        return Err(BotError::CredentialUnavailable(
            "invalid_builder_timestamp".to_owned(),
        ));
    }
    let ts_str = timestamp_unix_secs.to_string();
    let sig = compute_polymarket_hmac_b64url(
        credentials.decoded_secret_bytes(),
        &ts_str,
        method,
        path,
        body,
    )?;
    Ok(BuilderHmacHeaders {
        poly_builder_api_key: credentials.api_key().to_owned(),
        poly_builder_passphrase: credentials.passphrase().to_owned(),
        poly_builder_timestamp: ts_str,
        poly_builder_signature: sig,
    })
}

#[cfg(test)]
mod tests {}
