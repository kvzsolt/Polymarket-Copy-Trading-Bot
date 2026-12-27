//! Typed error hierarchy with secret-safe `Display` and `Debug` semantics.

use thiserror::Error;

/// Top-level error returned across domain, math, transport, persistence, and CLI boundaries.
///
/// Error variants carry stable snake_case machine codes and non-secret structural details.
/// Raw HTTP bodies, headers, tokens, DSNs, and key material are never stored inside error values.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum BotError {
    #[error("invalid_tick_size: {0}")]
    InvalidTickSize(String),

    #[error("tick_size_unavailable: {0}")]
    TickSizeUnavailable(String),

    #[error("precision_error: {0}")]
    Precision(String),

    #[error("amount_invalid: {0}")]
    InvalidAmount(String),

    #[error("builder_fee_unavailable: {code}")]
    BuilderFeeUnavailable { code: String, detail: String },

    #[error("fee_reservation_error: {0}")]
    FeeReservation(String),

    #[error("venue_fee_curve_error: {0}")]
    VenueFeeCurve(String),

    #[error("invalid_state_transition: from={from} to={to}")]
    InvalidStateTransition { from: String, to: String },

    #[error("signer_error: {0}")]
    Signer(String),

    #[error("credential_unavailable: {0}")]
    CredentialUnavailable(String),

    #[error("polymarket_api_error: {code}")]
    PolymarketApi {
        code: String,
        status: Option<u16>,
        ambiguous: bool,
    },

    #[error("config_error: {0}")]
    Config(String),

    #[error("storage_error: {0}")]
    Storage(String),

    #[error("reconciliation_required: {0}")]
    ReconciliationRequired(String),

    #[error("policy_error: {0}")]
    Policy(String),

    #[error("risk_error: {0}")]
    Risk(String),

    #[error("validation_error: {0}")]
    Validation(String),

    #[error("conflict_error: {0}")]
    Conflict(String),

    #[error("unauthorized: {0}")]
    Unauthorized(String),

    #[error("transport_error: {0}")]
    Transport(String),

    #[error("internal_error: {0}")]
    Internal(String),
}

/// Convenience alias for fallible bot operations.
pub type BotResult<T> = Result<T, BotError>;
