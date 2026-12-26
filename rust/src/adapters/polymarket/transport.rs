//! Bounded Polymarket HTTP transport with split execution vs read pools, zero redirects,
//! `no_proxy()`, streaming byte caps, duplicate-key rejection, safe HTTP 400 field extraction,
//! and 1-attempt mutation ambiguity preservation.

use std::time::{Duration, Instant};

use futures_util::StreamExt;
use reqwest::Method;
use reqwest::redirect::Policy;
use serde_json::Value;

use crate::adapters::polymarket::wire::Wire;
use crate::domain::secrets::{RedactedSecret, looks_like_raw_eoa_private_key};
use crate::error::BotError;
use crate::math::units::{DecimalRounding, ExactDecimal};
use crate::signing::hmac::{BuilderHmacHeaders, ClobL2Headers};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PolymarketService {
    Clob,
    Gamma,
    Data,
    Relayer,
    Bridge,
    Geoblock,
}

#[derive(Debug, Clone)]
pub struct PolymarketOrigins {
    pub clob: String,
    pub gamma: String,
    pub data: String,
    pub relayer: String,
    pub bridge: String,
    pub geoblock_url: String,
}

impl Default for PolymarketOrigins {
    fn default() -> Self {
        Self {
            clob: "https://clob.polymarket.com".to_owned(),
            gamma: "https://gamma-api.polymarket.com".to_owned(),
            data: "https://data-api.polymarket.com".to_owned(),
            relayer: "https://relayer-v2.polymarket.com".to_owned(),
            bridge: "https://bridge.polymarket.com".to_owned(),
            geoblock_url: "https://polymarket.com/api/geoblock".to_owned(),
        }
    }
}

impl PolymarketOrigins {
    pub fn origin_for(&self, svc: PolymarketService) -> &str {
        match svc {
            PolymarketService::Clob => &self.clob,
            PolymarketService::Gamma => &self.gamma,
            PolymarketService::Data => &self.data,
            PolymarketService::Relayer => &self.relayer,
            PolymarketService::Bridge => &self.bridge,
            PolymarketService::Geoblock => &self.geoblock_url,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RequestBudget {
    pub total: Duration,
    pub connect: Duration,
    pub max_response_bytes: usize,
    pub read_attempts: usize,
}

impl Default for RequestBudget {
    fn default() -> Self {
        Self {
            total: Duration::from_secs(5),
            connect: Duration::from_secs(1),
            max_response_bytes: 1024 * 1024,
            read_attempts: 2,
        }
    }
}

#[derive(Clone)]
pub enum RequestAuth {
    None,
    ClobL1 {
        address: String,
        signature: String,
        timestamp: String,
        nonce: String,
    },
    ClobL2(ClobL2Headers),
    RelayerBuilder(BuilderHmacHeaders),
    RelayerApiKey {
        api_key: RedactedSecret,
        address: String,
    },
    BridgeBuilderCode(String),
}

/// Redacted, non-secret diagnostic fields extracted from bounded HTTP 4xx error responses
/// (for example rotated `heartbeat_id` on `POST /v1/heartbeats` HTTP `400`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SafeHttpErrorFields {
    pub status: u16,
    pub error: Option<String>,
    pub error_code: Option<String>,
    pub heartbeat_id: Option<String>,
}

/// Transport error carrying the secret-safe `BotError` alongside optional allowlisted HTTP 4xx fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolymarketTransportFailure {
    pub error: BotError,
    pub safe_fields: Option<Box<SafeHttpErrorFields>>,
}

impl From<BotError> for PolymarketTransportFailure {
    fn from(error: BotError) -> Self {
        Self {
            error,
            safe_fields: None,
        }
    }
}

/// Shared Polymarket HTTP transport owning dedicated low-latency execution and bulk-read pools.
#[derive(Clone)]
pub struct PolymarketHttpTransport {
    origins: PolymarketOrigins,
    exec_client: reqwest::Client,
    read_client: reqwest::Client,
    budget: RequestBudget,
}

impl PolymarketHttpTransport {
    pub fn new(origins: PolymarketOrigins, budget: RequestBudget) -> Result<Self, BotError> {
        if budget.total.is_zero()
            || budget.total > Duration::from_secs(60)
            || !(128..=1_048_576).contains(&budget.max_response_bytes)
            || !(1..=3).contains(&budget.read_attempts)
        {
            return Err(BotError::PolymarketApi {
                code: "input".to_owned(),
                status: None,
                ambiguous: false,
            });
        }
        let exec_client = reqwest::Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .tcp_nodelay(true)
            .connect_timeout(budget.connect)
            .pool_max_idle_per_host(16)
            .pool_idle_timeout(Duration::from_secs(90))
            .build()
            .map_err(|_| BotError::PolymarketApi {
                code: "transport_init".to_owned(),
                status: None,
                ambiguous: false,
            })?;

        let read_client = reqwest::Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .tcp_nodelay(true)
            .connect_timeout(budget.connect)
            .pool_max_idle_per_host(16)
            .pool_idle_timeout(Duration::from_secs(60))
            .build()
            .map_err(|_| BotError::PolymarketApi {
                code: "transport_init".to_owned(),
                status: None,
                ambiguous: false,
            })?;

        Ok(Self {
            origins,
            exec_client,
            read_client,
            budget,
        })
    }

    #[inline]
    pub fn origins(&self) -> &PolymarketOrigins {
        &self.origins
    }

    /// Execute a bounded read (`GET`) request with shared deadline and bounded transient retry.
    pub async fn get_json(
        &self,
        service: PolymarketService,
        path: &str,
        query: &[(&str, &str)],
        auth: RequestAuth,
        allow_empty_ok: bool,
    ) -> Result<Value, BotError> {
        self.send_json_detailed(
            service,
            Method::GET,
            path,
            query,
            None,
            auth,
            false,
            allow_empty_ok,
            false,
            None,
        )
        .await
        .map_err(|f| f.error)
    }

    /// Execute a bounded public read (`POST`, e.g. `/midpoints`, `/spreads`, `/prices`, `/books`)
    /// on the read pool with transient retry and non-ambiguous error semantics.
    pub async fn post_public_read_json(
        &self,
        service: PolymarketService,
        path: &str,
        body: Vec<u8>,
    ) -> Result<Value, BotError> {
        self.send_json_detailed(
            service,
            Method::POST,
            path,
            &[],
            Some(body),
            RequestAuth::None,
            false,
            false,
            false,
            None,
        )
        .await
        .map_err(|f| f.error)
    }

    /// Execute a single-attempt mutation (`POST` / `DELETE`) with exact wire `body` bytes.
    /// Never retries! Any timeout, connection drop after dispatch, HTTP 408/429/5xx, redirect,
    /// or malformed response returns `ambiguous = true` (`ErrorCode::AMBIGUOUS`).
    pub async fn mutate_json(
        &self,
        service: PolymarketService,
        method: Method,
        path: &str,
        body: Vec<u8>,
        auth: RequestAuth,
        expected_status: Option<u16>,
    ) -> Result<Value, BotError> {
        self.send_json_detailed(
            service,
            method,
            path,
            &[],
            Some(body),
            auth,
            true,
            false,
            false,
            expected_status,
        )
        .await
        .map_err(|f| f.error)
    }

    /// Execute a single-attempt mutation returning allowlisted non-secret HTTP `400` JSON fields
    /// (such as rotated `heartbeat_id` on `POST /v1/heartbeats`) alongside `BotError`.
    #[allow(clippy::too_many_arguments)]
    pub async fn mutate_json_detailed(
        &self,
        service: PolymarketService,
        method: Method,
        path: &str,
        body: Option<Vec<u8>>,
        auth: RequestAuth,
        allow_empty_ok: bool,
        allow_text_ok: bool,
        expected_status: Option<u16>,
    ) -> Result<Value, PolymarketTransportFailure> {
        self.send_json_detailed(
            service,
            method,
            path,
            &[],
            body,
            auth,
            true,
            allow_empty_ok,
            allow_text_ok,
            expected_status,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_json_detailed(
        &self,
        service: PolymarketService,
        method: Method,
        path: &str,
        query: &[(&str, &str)],
        body: Option<Vec<u8>>,
        auth: RequestAuth,
        mutation: bool,
        allow_empty_ok: bool,
        allow_text_ok: bool,
        expected_status: Option<u16>,
    ) -> Result<Value, PolymarketTransportFailure> {
        if service != PolymarketService::Geoblock && (!path.starts_with('/') || path.contains("//"))
        {
            return Err(BotError::PolymarketApi {
                code: "input".to_owned(),
                status: None,
                ambiguous: false,
            }
            .into());
        }
        let full_url = if service == PolymarketService::Geoblock {
            self.origins.geoblock_url.clone()
        } else {
            format!(
                "{}{}",
                self.origins.origin_for(service).trim_end_matches('/'),
                path
            )
        };

        let client = if mutation {
            &self.exec_client
        } else {
            &self.read_client
        };
        let deadline = Instant::now() + self.budget.total;
        let max_attempts = if mutation {
            1
        } else {
            self.budget.read_attempts
        };

        for attempt in 0..max_attempts {
            let now = Instant::now();
            if now >= deadline {
                return Err(BotError::PolymarketApi {
                    code: if mutation && attempt > 0 {
                        "ambiguous"
                    } else {
                        "deadline"
                    }
                    .to_owned(),
                    status: None,
                    ambiguous: mutation && attempt > 0,
                }
                .into());
            }
            let remaining = deadline - now;

            // Omit manual `Accept-Encoding` so reqwest's built-in gzip/deflate middleware
            // transparently negotiates and decompresses Cloudflare responses into `bytes_stream()`.
            let mut req = client
                .request(method.clone(), &full_url)
                .timeout(remaining)
                .header("Accept", "application/json");

            if !query.is_empty() {
                req = req.query(query);
            }
            match &auth {
                RequestAuth::None => {}
                RequestAuth::ClobL1 {
                    address,
                    signature,
                    timestamp,
                    nonce,
                } => {
                    req = req
                        .header("POLY_ADDRESS", address)
                        .header("POLY_SIGNATURE", signature)
                        .header("POLY_TIMESTAMP", timestamp)
                        .header("POLY_NONCE", nonce);
                }
                RequestAuth::ClobL2(h) => {
                    req = req
                        .header("POLY_ADDRESS", &h.poly_address)
                        .header("POLY_API_KEY", &h.poly_api_key)
                        .header("POLY_PASSPHRASE", &h.poly_passphrase)
                        .header("POLY_TIMESTAMP", &h.poly_timestamp)
                        .header("POLY_SIGNATURE", &h.poly_signature);
                }
                RequestAuth::RelayerBuilder(h) => {
                    req = req
                        .header("POLY_BUILDER_API_KEY", &h.poly_builder_api_key)
                        .header("POLY_BUILDER_PASSPHRASE", &h.poly_builder_passphrase)
                        .header("POLY_BUILDER_TIMESTAMP", &h.poly_builder_timestamp)
                        .header("POLY_BUILDER_SIGNATURE", &h.poly_builder_signature);
                }
                RequestAuth::RelayerApiKey { api_key, address } => {
                    req = req
                        .header("RELAYER_API_KEY", api_key.expose_secret())
                        .header("RELAYER_API_KEY_ADDRESS", address);
                }
                RequestAuth::BridgeBuilderCode(code) => {
                    req = req.header("X-Builder-Code", code);
                }
            }

            if let Some(ref raw_body) = body {
                req = req
                    .header("Content-Type", "application/json")
                    .body(raw_body.clone());
            }

            let send_res = tokio::time::timeout(remaining, req.send()).await;
            let resp = match send_res {
                Ok(Ok(r)) => r,
                Ok(Err(_)) => {
                    if mutation {
                        return Err(BotError::PolymarketApi {
                            code: "ambiguous".to_owned(),
                            status: None,
                            ambiguous: true,
                        }
                        .into());
                    }
                    if attempt + 1 == max_attempts {
                        return Err(BotError::PolymarketApi {
                            code: "unavailable".to_owned(),
                            status: None,
                            ambiguous: false,
                        }
                        .into());
                    }
                    let backoff = Duration::from_millis(250 * (1u64 << attempt));
                    if Instant::now() + backoff >= deadline {
                        return Err(BotError::PolymarketApi {
                            code: "deadline".to_owned(),
                            status: None,
                            ambiguous: false,
                        }
                        .into());
                    }
                    tokio::time::sleep(backoff).await;
                    continue;
                }
                Err(_) => {
                    return Err(BotError::PolymarketApi {
                        code: if mutation { "ambiguous" } else { "deadline" }.to_owned(),
                        status: None,
                        ambiguous: mutation,
                    }
                    .into());
                }
            };

            let status = resp.status().as_u16();
            if (300..400).contains(&status) {
                return Err(BotError::PolymarketApi {
                    code: if mutation { "ambiguous" } else { "redirect" }.to_owned(),
                    status: Some(status),
                    ambiguous: mutation,
                }
                .into());
            }
            if status == 401 || status == 403 {
                return Err(BotError::PolymarketApi {
                    code: "auth".to_owned(),
                    status: Some(status),
                    ambiguous: false,
                }
                .into());
            }

            let ce = resp
                .headers()
                .get("content-encoding")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("identity")
                .to_ascii_lowercase();
            let ct = resp
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();

            let status_ok = match expected_status {
                Some(exp) => status == exp,
                None => (200..300).contains(&status),
            };
            if !status_ok {
                if mutation && (status >= 500 || status == 408 || status == 429) {
                    return Err(BotError::PolymarketApi {
                        code: "ambiguous".to_owned(),
                        status: Some(status),
                        ambiguous: true,
                    }
                    .into());
                }
                let retryable = !mutation && matches!(status, 429 | 502..=504);
                if retryable && attempt + 1 < max_attempts {
                    let backoff = parse_retry_after_duration(&resp)
                        .unwrap_or_else(|| Duration::from_millis(250 * (1u64 << attempt)));
                    if Instant::now() + backoff >= deadline {
                        return Err(BotError::PolymarketApi {
                            code: "deadline".to_owned(),
                            status: Some(status),
                            ambiguous: false,
                        }
                        .into());
                    }
                    tokio::time::sleep(backoff).await;
                    continue;
                }
                let code = if status == 429 {
                    "throttled"
                } else if matches!(status, 502..=504) {
                    "unavailable"
                } else {
                    "http"
                };

                // Preserve allowlisted non-secret diagnostic JSON fields without leaking raw bodies.
                let safe_fields = if matches!(status, 400 | 401 | 403 | 422)
                    && (ce.is_empty() || ce == "identity" || ce == "gzip" || ce == "deflate")
                    && ct == "application/json"
                {
                    let cap = self.budget.max_response_bytes.min(16_384);
                    read_error_fields_bounded(resp, status, cap, deadline)
                        .await
                        .map(Box::new)
                } else {
                    None
                };

                if let Some(reason) = safe_fields.as_ref().and_then(|f| f.error.as_deref()) {
                    tracing::warn!(path, status, reason, "Polymarket refused a request");
                }
                return Err(PolymarketTransportFailure {
                    error: BotError::PolymarketApi {
                        code: code.to_owned(),
                        status: Some(status),
                        ambiguous: false,
                    },
                    safe_fields,
                });
            }

            // `reqwest` with `gzip` + `deflate` features transparently decompresses those
            // encodings while streaming `bytes_stream()` (and strips `content-encoding`).
            // Only reject truly unsupported residual encodings (e.g. unrequested `br`/`zstd`).
            if !ce.is_empty() && ce != "identity" && ce != "gzip" && ce != "deflate" {
                return Err(BotError::PolymarketApi {
                    code: if mutation { "ambiguous" } else { "unsupported" }.to_owned(),
                    status: Some(status),
                    ambiguous: mutation,
                }
                .into());
            }

            let mut raw = Vec::with_capacity(512);
            let mut stream = resp.bytes_stream();
            while let Some(chunk_res) = stream.next().await {
                if Instant::now() >= deadline {
                    return Err(BotError::PolymarketApi {
                        code: if mutation { "ambiguous" } else { "deadline" }.to_owned(),
                        status: Some(status),
                        ambiguous: mutation,
                    }
                    .into());
                }
                let chunk = chunk_res.map_err(|_| BotError::PolymarketApi {
                    code: if mutation { "ambiguous" } else { "unavailable" }.to_owned(),
                    status: Some(status),
                    ambiguous: mutation,
                })?;
                if raw.len() + chunk.len() > self.budget.max_response_bytes {
                    return Err(BotError::PolymarketApi {
                        code: if mutation { "ambiguous" } else { "size" }.to_owned(),
                        status: Some(status),
                        ambiguous: mutation,
                    }
                    .into());
                }
                raw.extend_from_slice(&chunk);
            }

            if allow_empty_ok && raw.is_empty() {
                return Ok(Value::Null);
            }
            if ct != "application/json" {
                if allow_text_ok
                    && let Ok(s) = std::str::from_utf8(&raw)
                    && s.len() <= 256
                    && !looks_like_raw_eoa_private_key(s.trim())
                {
                    return Ok(Value::String(s.trim().to_owned()));
                }
                if allow_empty_ok {
                    return Ok(serde_json::json!({ "ok": true }));
                }
                return Err(BotError::PolymarketApi {
                    code: if mutation { "ambiguous" } else { "schema" }.to_owned(),
                    status: Some(status),
                    ambiguous: mutation,
                }
                .into());
            }
            return Wire::decode(&raw, self.budget.max_response_bytes).map_err(|e| {
                if mutation {
                    BotError::PolymarketApi {
                        code: "ambiguous".to_owned(),
                        status: Some(status),
                        ambiguous: true,
                    }
                    .into()
                } else {
                    e.into()
                }
            });
        }

        Err(BotError::PolymarketApi {
            code: "deadline".to_owned(),
            status: None,
            ambiguous: false,
        }
        .into())
    }
}

async fn read_error_fields_bounded(
    resp: reqwest::Response,
    status: u16,
    max_bytes: usize,
    deadline: Instant,
) -> Option<SafeHttpErrorFields> {
    let mut raw = Vec::with_capacity(256);
    let mut stream = resp.bytes_stream();
    while let Some(chunk_res) = stream.next().await {
        if Instant::now() >= deadline {
            return None;
        }
        let chunk = chunk_res.ok()?;
        if raw.len() + chunk.len() > max_bytes {
            return None;
        }
        raw.extend_from_slice(&chunk);
    }
    let val = Wire::decode(&raw, max_bytes).ok()?;
    let row = val.as_object()?;

    let heartbeat_id = row
        .get("heartbeat_id")
        .or_else(|| row.get("heartbeatId"))
        .and_then(|v| Wire::text(Some(v), 128, true).ok())
        .filter(|s| !looks_like_raw_eoa_private_key(s));

    let error = row
        .get("error")
        .or_else(|| row.get("error_msg"))
        .or_else(|| row.get("errorMsg"))
        .and_then(|v| Wire::text(Some(v), 256, false).ok())
        .filter(|s| !looks_like_raw_eoa_private_key(s));

    let error_code = row
        .get("code")
        .and_then(|v| Wire::text(Some(v), 128, false).ok())
        .filter(|s| !looks_like_raw_eoa_private_key(s));

    if heartbeat_id.is_none() && error.is_none() && error_code.is_none() {
        return None;
    }

    Some(SafeHttpErrorFields {
        status,
        error,
        error_code,
        heartbeat_id,
    })
}

fn parse_retry_after_duration(resp: &reqwest::Response) -> Option<Duration> {
    let val = resp.headers().get("retry-after")?.to_str().ok()?.trim();
    if val.is_empty() || val.len() > 64 {
        return None;
    }
    let ex = ExactDecimal::parse_str(val).ok()?;
    if ex.is_negative() {
        return None;
    }
    let millis_ex = ex
        .mul_exact(&ExactDecimal::from_u64(1_000))
        .quantize(0, DecimalRounding::Ceiling);
    let millis = millis_ex
        .to_normalized_string()
        .parse::<u64>()
        .unwrap_or(10_000)
        .min(10_000);
    Some(Duration::from_millis(millis))
}
