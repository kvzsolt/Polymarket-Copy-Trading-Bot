//! Direct Polymarket Relayer v2 client (`https://relayer-v2.polymarket.com`) for Deposit Wallet
//! (`WALLET-CREATE` & `WALLET` `Batch`) gasless submission, nonce reads, deployment checks, and
//! transaction observation.
//!
//! Supports both `POLY_BUILDER_*` HMAC credentials and `RELAYER_API_KEY` +
//! `RELAYER_API_KEY_ADDRESS` header authentication.

use std::fmt;

use chrono::Utc;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::adapters::polymarket::transport::{
    PolymarketHttpTransport, PolymarketService, RequestAuth,
};
use crate::adapters::polymarket::wire::{Wire, api_err};
use crate::domain::contracts::DEPOSIT_WALLET_FACTORY_ADDRESS;
use crate::domain::secrets::{
    REDACTED_MASK, RedactedSecret, RelayerBuilderCredentials, looks_like_raw_eoa_private_key,
};
use crate::error::BotError;
use crate::math::units::EvmAddress;
use crate::signing::eip712::WalletBatch;
use crate::signing::hmac::build_builder_hmac_headers;

pub const RELAYER_TX_STATES: &[&str] = &[
    "STATE_NEW",
    "STATE_EXECUTED",
    "STATE_MINED",
    "STATE_CONFIRMED",
    "STATE_INVALID",
    "STATE_FAILED",
];

/// Direct Relayer API key credentials (`RELAYER_API_KEY` + `RELAYER_API_KEY_ADDRESS`) used by
/// `PolymarketSettlementGateway`.
#[derive(Clone)]
pub struct RelayerApiKeyCredentials {
    api_key: RedactedSecret,
    address: EvmAddress,
}

impl RelayerApiKeyCredentials {
    pub fn new(api_key: impl Into<String>, address: EvmAddress) -> Result<Self, BotError> {
        let key_s = api_key.into();
        let validated = Wire::header(&key_s, 512)
            .map_err(|_| BotError::CredentialUnavailable("invalid_relayer_api_key".to_owned()))?;
        if looks_like_raw_eoa_private_key(&validated) || address.is_zero() {
            return Err(BotError::CredentialUnavailable(
                "invalid_relayer_api_key_or_address".to_owned(),
            ));
        }
        Ok(Self {
            api_key: RedactedSecret::new(validated),
            address,
        })
    }

    #[inline]
    pub fn api_key_secret(&self) -> &RedactedSecret {
        &self.api_key
    }

    #[inline]
    pub const fn address(&self) -> EvmAddress {
        self.address
    }
}

impl fmt::Debug for RelayerApiKeyCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RelayerApiKeyCredentials")
            .field("address", &self.address)
            .field("api_key", &REDACTED_MASK)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayerWalletTransaction {
    pub transaction_id: Uuid,
    pub state: String,
    pub transaction_hash: Option<String>,
    pub from_owner: Option<String>,
    pub to_target: Option<String>,
    pub proxy_address: Option<String>,
    pub tx_type: Option<String>,
}

#[derive(Clone)]
pub struct DepositWalletRelayerClient {
    transport: PolymarketHttpTransport,
    credentials: Option<RelayerBuilderCredentials>,
    api_key_credentials: Option<RelayerApiKeyCredentials>,
}

impl DepositWalletRelayerClient {
    pub fn new(
        transport: PolymarketHttpTransport,
        credentials: Option<RelayerBuilderCredentials>,
    ) -> Self {
        Self {
            transport,
            credentials,
            api_key_credentials: None,
        }
    }

    pub fn with_relayer_api_key(
        transport: PolymarketHttpTransport,
        api_key_credentials: RelayerApiKeyCredentials,
    ) -> Self {
        Self {
            transport,
            credentials: None,
            api_key_credentials: Some(api_key_credentials),
        }
    }

    pub fn set_relayer_api_key(mut self, api_key_credentials: RelayerApiKeyCredentials) -> Self {
        self.api_key_credentials = Some(api_key_credentials);
        self
    }

    #[inline]
    pub fn api_key_credentials(&self) -> Option<&RelayerApiKeyCredentials> {
        self.api_key_credentials.as_ref()
    }

    fn build_auth(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        now_unix_secs: i64,
        require: bool,
    ) -> Result<RequestAuth, BotError> {
        if let Some(ref creds) = self.credentials {
            let headers = build_builder_hmac_headers(creds, now_unix_secs, method, path, body)?;
            return Ok(RequestAuth::RelayerBuilder(headers));
        }
        if let Some(ref ak) = self.api_key_credentials {
            return Ok(RequestAuth::RelayerApiKey {
                api_key: ak.api_key.clone(),
                address: ak.address.to_checksum_hex(),
            });
        }
        if require {
            Err(api_err("auth"))
        } else {
            Ok(RequestAuth::None)
        }
    }

    /// Read Deposit Wallet `WALLET` nonce (`GET /v1/account/transactions/params?address=<owner>&type=WALLET`).
    /// Sends `POLY_BUILDER_*` or `RELAYER_API_KEY` headers when configured.
    pub async fn wallet_nonce(&self, owner: EvmAddress) -> Result<u64, BotError> {
        self.wallet_nonce_at(owner, Utc::now().timestamp()).await
    }

    pub async fn wallet_nonce_at(
        &self,
        owner: EvmAddress,
        now_unix_secs: i64,
    ) -> Result<u64, BotError> {
        if owner.is_zero() {
            return Err(api_err("input"));
        }
        let path = "/v1/account/transactions/params";
        let auth = self.build_auth("GET", path, b"", now_unix_secs, false)?;
        let owner_s = owner.to_lower_hex();
        let val = self
            .transport
            .get_json(
                PolymarketService::Relayer,
                path,
                &[("address", &owner_s), ("type", "WALLET")],
                auth,
                false,
            )
            .await?;
        let row = Wire::mapping(Some(&val))?;
        let relayer_worker = Wire::hex_sized(row.get("address"), 20)?;
        if relayer_worker == EvmAddress::ZERO.to_lower_hex() {
            return Err(api_err("schema"));
        }
        let nonce_s = Wire::uint_str(row.get("nonce"))?;
        nonce_s.parse::<u64>().map_err(|_| api_err("schema"))
    }

    /// Read legacy `SAFE` / `PROXY` nonce (`GET /nonce?address=<signer>&type=<SAFE|PROXY>`).
    pub async fn get_proxy_nonce(
        &self,
        signer: EvmAddress,
        wallet_type: &str,
    ) -> Result<u64, BotError> {
        if signer.is_zero() {
            return Err(api_err("input"));
        }
        let wt = Wire::choice(
            Some(&Value::String(wallet_type.to_owned())),
            &["SAFE", "PROXY"],
        )?;
        let signer_s = signer.to_lower_hex();
        let val = self
            .transport
            .get_json(
                PolymarketService::Relayer,
                "/nonce",
                &[("address", &signer_s), ("type", wt)],
                RequestAuth::None,
                false,
            )
            .await?;
        let row = Wire::mapping(Some(&val))?;
        let nonce_s = Wire::uint_str(row.get("nonce"))?;
        nonce_s.parse::<u64>().map_err(|_| api_err("schema"))
    }

    /// Check whether `wallet` is deployed on-chain (`GET /deployed?address=<wallet>&type=<SAFE|WALLET>`).
    pub async fn get_deployed(
        &self,
        wallet: EvmAddress,
        wallet_type: Option<&str>,
    ) -> Result<bool, BotError> {
        if wallet.is_zero() {
            return Err(api_err("input"));
        }
        let wallet_s = wallet.to_lower_hex();
        let mut q = vec![("address", wallet_s.as_str())];
        let validated_wt = match wallet_type {
            None => None,
            Some(wt) => Some(Wire::choice(
                Some(&Value::String(wt.to_owned())),
                &["SAFE", "WALLET"],
            )?),
        };
        if let Some(wt) = validated_wt {
            q.push(("type", wt));
        }
        let val = self
            .transport
            .get_json(
                PolymarketService::Relayer,
                "/deployed",
                &q,
                RequestAuth::None,
                false,
            )
            .await?;
        let row = Wire::mapping(Some(&val))?;
        Wire::boolean(row.get("deployed"))
    }

    /// Deploy a Deposit Wallet once via `POST /submit` (`type == "WALLET-CREATE"`).
    /// Never retries; any timeout/5xx/malformed reply surfaces `ambiguous = true`.
    pub async fn create_wallet(
        &self,
        owner: EvmAddress,
        now_unix_secs: i64,
    ) -> Result<RelayerWalletTransaction, BotError> {
        if owner.is_zero() {
            return Err(api_err("input"));
        }
        let body = serde_json::to_vec(&serde_json::json!({
            "type": "WALLET-CREATE",
            "from": owner.to_lower_hex(),
            "to": DEPOSIT_WALLET_FACTORY_ADDRESS,
            "metadata": "Deploy Deposit Wallet",
        }))
        .map_err(|_| api_err("input"))?;
        let auth = self.build_auth("POST", "/submit", &body, now_unix_secs, true)?;
        let val = self
            .transport
            .mutate_json(
                PolymarketService::Relayer,
                Method::POST,
                "/submit",
                body,
                auth,
                None,
            )
            .await?;
        parse_submit_response(&val)
    }

    /// Submit a signed `WalletBatch` (`type == "WALLET"`) once via `POST /submit`,
    /// rejecting expired batches locally (`now_unix_secs >= batch.deadline`) before network I/O.
    pub async fn submit_batch(
        &self,
        batch: &WalletBatch,
        signature_65_hex: &str,
        now_unix_secs: i64,
    ) -> Result<RelayerWalletTransaction, BotError> {
        let body = batch.submission_json_bytes(signature_65_hex)?;
        if now_unix_secs < 0 || (now_unix_secs as u64) >= batch.deadline {
            return Err(api_err("input"));
        }
        let auth = self.build_auth("POST", "/submit", &body, now_unix_secs, true)?;
        let val = self
            .transport
            .mutate_json(
                PolymarketService::Relayer,
                Method::POST,
                "/submit",
                body,
                auth,
                None,
            )
            .await?;
        parse_submit_response(&val)
    }

    /// Observe a relayer transaction (`GET /transaction?id=<uuid>`).
    /// Sends `POLY_BUILDER_*` or `RELAYER_API_KEY` headers when configured.
    /// Empty array returns `Ok(None)`; `STATE_CONFIRMED` requires `transactionHash.is_some()`.
    pub async fn get_transaction(
        &self,
        transaction_id: Uuid,
    ) -> Result<Option<RelayerWalletTransaction>, BotError> {
        self.get_transaction_at(transaction_id, Utc::now().timestamp())
            .await
    }

    pub async fn get_transaction_at(
        &self,
        transaction_id: Uuid,
        now_unix_secs: i64,
    ) -> Result<Option<RelayerWalletTransaction>, BotError> {
        if transaction_id.is_nil() {
            return Err(api_err("input"));
        }
        let path = "/transaction";
        let auth = self.build_auth("GET", path, b"", now_unix_secs, false)?;
        let id_s = transaction_id.to_string();
        let val = self
            .transport
            .get_json(
                PolymarketService::Relayer,
                path,
                &[("id", &id_s)],
                auth,
                false,
            )
            .await?;
        let rows = Wire::array(Some(&val), 1)?;
        if rows.is_empty() {
            return Ok(None);
        }
        let row = Wire::mapping(Some(&rows[0]))?;
        parse_transaction_row(row, transaction_id, "transactionID", "transactionHash").map(Some)
    }

    /// Read a retained account transaction via `GET /v1/account/transactions/{id}`
    ///.
    pub async fn get_account_transaction(
        &self,
        transaction_id: Uuid,
    ) -> Result<RelayerWalletTransaction, BotError> {
        self.get_account_transaction_at(transaction_id, Utc::now().timestamp())
            .await
    }

    pub async fn get_account_transaction_at(
        &self,
        transaction_id: Uuid,
        now_unix_secs: i64,
    ) -> Result<RelayerWalletTransaction, BotError> {
        if transaction_id.is_nil() {
            return Err(api_err("input"));
        }
        let path = format!("/v1/account/transactions/{transaction_id}");
        let auth = self.build_auth("GET", &path, b"", now_unix_secs, false)?;
        let val = self
            .transport
            .get_json(PolymarketService::Relayer, &path, &[], auth, false)
            .await?;
        let row = Wire::mapping(Some(&val))?;
        let id_key = if row.contains_key("transaction_id") {
            "transaction_id"
        } else {
            "transactionID"
        };
        let hash_key = if row.contains_key("transaction_hash") {
            "transaction_hash"
        } else {
            "transactionHash"
        };
        parse_transaction_row(row, transaction_id, id_key, hash_key)
    }
}

fn parse_transaction_row(
    row: &serde_json::Map<String, Value>,
    expected_id: Uuid,
    id_field: &str,
    hash_field: &str,
) -> Result<RelayerWalletTransaction, BotError> {
    let returned_id_str = Wire::text(row.get(id_field), 36, false)?;
    let parsed_id = Uuid::parse_str(&returned_id_str).map_err(|_| api_err("schema"))?;
    if parsed_id != expected_id || parsed_id.is_nil() || returned_id_str != expected_id.to_string()
    {
        return Err(api_err("schema"));
    }
    let state = Wire::choice(row.get("state"), RELAYER_TX_STATES)?.to_owned();
    let tx_hash = match row.get(hash_field) {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(v) => Some(Wire::hex_sized(Some(v), 32)?),
    };
    if state == "STATE_CONFIRMED" && tx_hash.is_none() {
        return Err(api_err("schema"));
    }
    let proxy_address = match row.get("proxyAddress").or_else(|| row.get("proxy_address")) {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(v) => Some(Wire::hex_sized(Some(v), 20)?),
    };
    if state == "STATE_CONFIRMED"
        && row.get("type").and_then(Value::as_str) == Some("WALLET-CREATE")
        && proxy_address.is_none()
    {
        return Err(api_err("schema"));
    }
    let from_owner = row
        .get("from")
        .and_then(|v| Wire::hex_sized(Some(v), 20).ok());
    let to_target = row
        .get("to")
        .and_then(|v| Wire::hex_sized(Some(v), 20).ok());
    let tx_type = row.get("type").and_then(Value::as_str).map(str::to_owned);

    Ok(RelayerWalletTransaction {
        transaction_id: expected_id,
        state,
        transaction_hash: tx_hash,
        from_owner,
        to_target,
        proxy_address,
        tx_type,
    })
}

fn parse_submit_response(val: &Value) -> Result<RelayerWalletTransaction, BotError> {
    let row = Wire::mapping(Some(val)).map_err(|_| api_err("ambiguous"))?;
    let id_str =
        Wire::text(row.get("transactionID"), 36, false).map_err(|_| api_err("ambiguous"))?;
    let tx_id = Uuid::parse_str(&id_str).map_err(|_| api_err("ambiguous"))?;
    if tx_id.is_nil() {
        return Err(api_err("ambiguous"));
    }
    let state = row
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or("STATE_NEW");
    if !RELAYER_TX_STATES.contains(&state) {
        return Err(api_err("ambiguous"));
    }
    let tx_hash = match row.get("transactionHash") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(v) => Some(Wire::hex_sized(Some(v), 32).map_err(|_| api_err("ambiguous"))?),
    };
    if state == "STATE_CONFIRMED" && tx_hash.is_none() {
        return Err(api_err("ambiguous"));
    }
    let proxy_address = match row.get("proxyAddress") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(v) => Some(Wire::hex_sized(Some(v), 20).map_err(|_| api_err("ambiguous"))?),
    };
    Ok(RelayerWalletTransaction {
        transaction_id: tx_id,
        state: state.to_owned(),
        transaction_hash: tx_hash,
        from_owner: None,
        to_target: None,
        proxy_address,
        tx_type: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::get;
    use std::str::FromStr;
    use tokio::net::TcpListener;

    use crate::adapters::polymarket::transport::{PolymarketOrigins, RequestBudget};
    use crate::signing::eip712::{LocalEoaSigner, WalletCall};

    #[tokio::test]
    async fn relayer_sends_builder_headers_rejects_expired_deadline_and_requires_confirmed_tx_hash()
    {
        let tx_id = Uuid::parse_str("12345678-1234-4234-8234-1234567890ab").expect("uuid");
        let tx_id_str = tx_id.to_string();
        let tx_id_acct = tx_id_str.clone();

        let app = Router::new()
            .route(
                "/v1/account/transactions/params",
                get(|headers: HeaderMap| async move {
                    assert!(headers.contains_key("poly_builder_api_key"));
                    assert!(headers.contains_key("poly_builder_signature"));
                    (
                        StatusCode::OK,
                        [("content-type", "application/json")],
                        r#"{"address":"0x9999999999999999999999999999999999999999","nonce":"12"}"#
                            .to_owned(),
                    )
                }),
            )
            .route(
                "/deployed",
                get(|| async move {
                    (
                        StatusCode::OK,
                        [("content-type", "application/json")],
                        r#"{"deployed":true}"#.to_owned(),
                    )
                }),
            )
            .route(
                "/transaction",
                get(move |headers: HeaderMap| {
                    let id_s = tx_id_str.clone();
                    async move {
                        assert!(headers.contains_key("poly_builder_api_key"));
                        // STATE_CONFIRMED without transactionHash MUST fail schema validation!
                        (
                            StatusCode::OK,
                            [("content-type", "application/json")],
                            serde_json::json!([{
                                "transactionID": id_s,
                                "state": "STATE_CONFIRMED",
                                "transactionHash": null
                            }])
                            .to_string(),
                        )
                    }
                }),
            )
            .route(
                "/v1/account/transactions/12345678-1234-4234-8234-1234567890ab",
                get(move |headers: HeaderMap| {
                    let id_s = tx_id_acct.clone();
                    async move {
                        assert!(headers.contains_key("poly_builder_api_key"));
                        (
                            StatusCode::OK,
                            [("content-type", "application/json")],
                            serde_json::json!({
                                "transactionID": id_s,
                                "state": "STATE_CONFIRMED",
                                "transactionHash": "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                            })
                            .to_string(),
                        )
                    }
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let origins = PolymarketOrigins {
            relayer: format!("http://{addr}"),
            ..PolymarketOrigins::default()
        };
        let transport =
            PolymarketHttpTransport::new(origins, RequestBudget::default()).expect("transport");
        let builder_creds = RelayerBuilderCredentials::new(
            "bldr-key",
            "c2VjcmV0X2h5ZHJhdGVkX2tleV8xMjM0NTY=",
            "bldr-pass",
        )
        .expect("bldr");
        let client = DepositWalletRelayerClient::new(transport, Some(builder_creds));

        let eoa =
            LocalEoaSigner::from_hex_private_key(&format!("0x{}", "44".repeat(32))).expect("eoa");
        let owner = eoa.address();
        let wallet =
            EvmAddress::from_str("0x2222222222222222222222222222222222222222").expect("wal");

        assert_eq!(
            client
                .wallet_nonce_at(owner, 1_765_000_000)
                .await
                .expect("nonce"),
            12
        );
        assert!(client.get_deployed(wallet, None).await.expect("deployed"));

        // Missing transactionHash on STATE_CONFIRMED MUST error!
        assert!(
            client
                .get_transaction_at(tx_id, 1_765_000_000)
                .await
                .is_err()
        );

        // Valid STATE_CONFIRMED with transactionHash succeeds on /v1/account/transactions/{id}
        let acct_tx = client
            .get_account_transaction_at(tx_id, 1_765_000_000)
            .await
            .expect("acct tx");
        assert!(acct_tx.transaction_hash.is_some());

        // Expired batch (now_unix_secs >= batch.deadline) MUST reject pre-flight before network send!
        let batch = WalletBatch {
            owner,
            wallet,
            nonce: 12,
            deadline: 1_765_000_000,
            calls: vec![WalletCall {
                target: wallet,
                value_wei: 0,
                data: vec![0x01],
            }],
        };
        let digest = batch.eip712_digest(137).expect("digest");
        let sig = eoa.sign_digest_hex(&digest).expect("sig");
        let err = client
            .submit_batch(&batch, &sig, 1_765_000_000)
            .await
            .expect_err("expired deadline must fail pre-flight");
        assert!(format!("{err}").contains("input"));
    }
}
