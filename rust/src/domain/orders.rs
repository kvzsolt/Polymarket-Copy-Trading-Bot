//! Order signing payloads, intent identities, `IntentState` DAG, `OrderLifecycleStatus`
//! (14 non-terminal + 7 terminal states), and `Reservation` conservation invariants.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::BotError;
use crate::math::units::{Bytes32, EvmAddress, MAX_ORDER_MICRO_AMOUNT, OrderSide, TokenId};

/// Supported Polymarket CLOB order execution types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum VenueOrderType {
    GTC,
    GTD,
    FOK,
    FAK,
}

impl VenueOrderType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::GTC => "GTC",
            Self::GTD => "GTD",
            Self::FOK => "FOK",
            Self::FAK => "FAK",
        }
    }
}

/// Canonical order payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalOrderPayload {
    pub venue_id: String,
    pub chain_id: u64,
    pub exchange_address: EvmAddress,
    pub domain_version: String,
    pub token_id: TokenId,
    pub side: OrderSide,
    pub maker: EvmAddress,
    pub signer: EvmAddress,
    pub maker_amount_micro: u64,
    pub taker_amount_micro: u64,
    pub signature_type: u8,
    pub salt: u64,
    pub timestamp_ms: u64,
    pub expiration_unix: u64,
    pub order_type: VenueOrderType,
    pub post_only: bool,
    pub metadata_bytes32: Bytes32,
    pub builder_bytes32: Bytes32,
    pub price_limit: Decimal,
    pub order_expires_at: DateTime<Utc>,
}

impl CanonicalOrderPayload {
    pub fn validate(&self) -> Result<(), BotError> {
        if self.venue_id != "polymarket" {
            return Err(BotError::Signer("unsupported venue_id".to_owned()));
        }
        if self.chain_id != 137 && self.chain_id != 80002 {
            return Err(BotError::Signer("unsupported chain_id".to_owned()));
        }
        if self.domain_version != "2" && self.domain_version != "3" {
            return Err(BotError::Signer("unsupported domain_version".to_owned()));
        }
        if self.signature_type != 3 {
            return Err(BotError::Signer(
                "signature_type must equal 3 (DepositWallet)".to_owned(),
            ));
        }
        if self.maker.is_zero() || self.maker != self.signer {
            return Err(BotError::Signer(
                "DepositWallet maker and signer must be identical nonzero address".to_owned(),
            ));
        }
        if self.maker_amount_micro == 0
            || self.maker_amount_micro > MAX_ORDER_MICRO_AMOUNT
            || self.taker_amount_micro == 0
            || self.taker_amount_micro > MAX_ORDER_MICRO_AMOUNT
        {
            return Err(BotError::Signer("micro amounts out of bounds".to_owned()));
        }
        if self.price_limit <= Decimal::ZERO || self.price_limit >= Decimal::ONE {
            return Err(BotError::Signer("price_limit must be in (0, 1)".to_owned()));
        }
        Ok(())
    }

    /// Deterministic SHA-256 hex digest over canonical payload fields for dispatch fencing.
    pub fn payload_sha256_hex(&self) -> String {
        let canonical = format!(
            "{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
            self.venue_id,
            self.chain_id,
            self.exchange_address.to_lower_hex(),
            self.domain_version,
            self.token_id.as_str(),
            self.side.as_lower_str(),
            self.maker.to_lower_hex(),
            self.signer.to_lower_hex(),
            self.maker_amount_micro,
            self.taker_amount_micro,
            self.signature_type,
            self.salt,
            self.timestamp_ms,
            self.expiration_unix,
            self.order_type.as_str(),
            self.post_only,
            self.metadata_bytes32.to_lower_hex(),
            self.builder_bytes32.to_lower_hex(),
            self.price_limit.normalize(),
            self.order_expires_at.to_rfc3339(),
        );
        hex::encode(Sha256::digest(canonical.as_bytes()))
    }
}

/// Reason classification for an `OrderIntent`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IntentReason {
    CopyBuy,
    CopySell,
    RiskExit,
    CloseAll,
    ManualCopy,
    ConditionalBuy,
}

impl IntentReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CopyBuy => "COPY_BUY",
            Self::CopySell => "COPY_SELL",
            Self::RiskExit => "RISK_EXIT",
            Self::CloseAll => "CLOSE_ALL",
            Self::ManualCopy => "MANUAL_COPY",
            Self::ConditionalBuy => "CONDITIONAL_BUY",
        }
    }
}

/// 8-part stable idempotency key for reservations (`OrderIntentKey.stable_key()`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct OrderIntentKey {
    pub user_id: String,
    pub leader_wallet: String,
    pub condition_id: String,
    pub token_id: String,
    pub side: OrderSide,
    pub reason: IntentReason,
    pub source_event_id: String,
    /// Two traders of the user may follow the same leader. Each of them copies the trade.
    pub task_id: String,
}

impl OrderIntentKey {
    /// Canonical 8-part key:
    /// `user_id|leader_wallet|condition_id|token_id|side|reason|source_event_id|task_id`.
    pub fn stable_key(&self) -> String {
        format!(
            "{}|{}|{}|{}|{}|{}|{}|{}",
            self.user_id,
            self.leader_wallet,
            self.condition_id,
            self.token_id,
            self.side.as_wire_str(),
            self.reason.as_str(),
            self.source_event_id,
            self.task_id
        )
    }

    /// Fixed-length key of the order row and its dispatch record.
    ///
    /// Both must carry the same key and a dispatch record holds at most 256 characters, which
    /// [`Self::stable_key`].
    #[must_use]
    pub fn submission_key(&self) -> String {
        hex::encode(Sha256::digest(self.stable_key().as_bytes()))
    }

    /// The two keys of the same order from before the key named the task: the hash and the full
    /// identity. `intent_key` is a [`Self::stable_key`] of `task_id`.
    #[must_use]
    pub fn keys_without_task(intent_key: &str, task_id: &str) -> Vec<String> {
        intent_key
            .strip_suffix(task_id)
            .and_then(|key| key.strip_suffix('|'))
            .map(|key| vec![hex::encode(Sha256::digest(key.as_bytes())), key.to_owned()])
            .unwrap_or_default()
    }

    /// Transitional 6-part key (`legacy_stable_key()` without `reason`) checked for backwards-compat dedup.
    pub fn legacy_stable_key(&self) -> String {
        format!(
            "{}|{}|{}|{}|{}|{}",
            self.user_id,
            self.leader_wallet,
            self.condition_id,
            self.token_id,
            self.side.as_wire_str(),
            self.source_event_id
        )
    }
}

/// Process-local `IntentState` machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IntentState {
    Idle,
    IntentPending,
    Submitted,
    AckLive,
    Partial,
    Filled,
    Confirming,
    Done,
    Error,
    Cancelled,
}

impl IntentState {
    #[inline]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Done | Self::Error | Self::Cancelled)
    }

    /// Non-terminal forward DAG allowed on the submitter thread (`IntentRegistry.transition`).
    pub fn can_submitter_transition_to(self, next: Self) -> bool {
        match self {
            Self::Idle | Self::IntentPending | Self::Submitted => {
                matches!(
                    next,
                    Self::IntentPending
                        | Self::Submitted
                        | Self::AckLive
                        | Self::Partial
                        | Self::Filled
                        | Self::Confirming
                ) && next != Self::Idle
            }
            Self::AckLive => matches!(next, Self::Partial | Self::Filled | Self::Confirming),
            Self::Partial => matches!(next, Self::Partial | Self::Filled | Self::Confirming),
            Self::Filled => matches!(next, Self::Confirming),
            Self::Confirming | Self::Done | Self::Error | Self::Cancelled => false,
        }
    }

    pub fn transition_submitter(self, next: Self) -> Result<Self, BotError> {
        if self == IntentState::Idle && next == IntentState::IntentPending
            || (self != next && self.can_submitter_transition_to(next))
            || (self == IntentState::Partial && next == IntentState::Partial)
        {
            Ok(next)
        } else {
            Err(BotError::InvalidStateTransition {
                from: format!("{self:?}"),
                to: format!("{next:?}"),
            })
        }
    }

    /// Reconciler-exclusive terminal transition (`finalize_intent(..., by_reconciler=True)`).
    pub fn finalize_by_reconciler(self, terminal: Self) -> Result<Self, BotError> {
        if !terminal.is_terminal() || self.is_terminal() {
            return Err(BotError::InvalidStateTransition {
                from: format!("{self:?}"),
                to: format!("{terminal:?}"),
            });
        }
        Ok(terminal)
    }
}

/// Authoritative 21-state `OrderLifecycleStatus` machine (`domain/order_lifecycle.py`,
/// `services/execution/state_machine.py`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderLifecycleStatus {
    // 14 Non-terminal states
    Created,
    Reserved,
    Submitting,
    SubmittedUnconfirmed,
    SubmittedDelayed,
    OrderLive,
    PartiallyFilled,
    MatchedPendingConfirmation,
    TradeMined,
    TradeRetrying,
    ReconciliationRequired,
    UnknownUnconfirmed,
    AmbiguousTimeout,
    // Note: Filled and TradeConfirmed are terminal in `OrderLifecycleStatus` (persisted as `filled_reconciled`).
    // 7 Terminal states (zero outgoing transitions)
    Filled,
    TradeConfirmed,
    AutoReleasedAmbiguous,
    Cancelled,
    Expired,
    Rejected,
    TerminalFailed,
}

impl OrderLifecycleStatus {
    #[inline]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Filled
                | Self::TradeConfirmed
                | Self::AutoReleasedAmbiguous
                | Self::Cancelled
                | Self::Expired
                | Self::Rejected
                | Self::TerminalFailed
        )
    }

    /// Whether the underlying financial reservation MUST remain `active` in PostgreSQL.
    #[inline]
    pub const fn requires_reservation_hold(self) -> bool {
        !self.is_terminal()
    }

    /// Map Polymarket CLOB venue order status string onto `OrderLifecycleStatus`.
    /// Notably, `"unmatched"` (delayed marketable order resting on book) maps to `OrderLive`, never terminal!
    pub fn from_venue_status(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "live" | "open" | "unmatched" => Some(Self::OrderLive),
            "delayed" => Some(Self::SubmittedDelayed),
            "matched" => Some(Self::MatchedPendingConfirmation),
            "mined" => Some(Self::TradeMined),
            "retrying" => Some(Self::TradeRetrying),
            "confirmed" => Some(Self::TradeConfirmed),
            "filled" | "filled_reconciled" => Some(Self::Filled),
            "canceled" | "cancelled" => Some(Self::Cancelled),
            "expired" => Some(Self::Expired),
            "rejected" => Some(Self::Rejected),
            _ => None,
        }
    }

    pub fn can_transition_to(self, next: Self) -> bool {
        use OrderLifecycleStatus::*;
        if self.is_terminal() {
            return false;
        }
        match self {
            Created => matches!(next, Reserved | Rejected | Cancelled | TerminalFailed),
            Reserved => matches!(
                next,
                Submitting | Cancelled | Expired | Rejected | TerminalFailed
            ),
            Submitting => matches!(
                next,
                SubmittedUnconfirmed
                    | SubmittedDelayed
                    | OrderLive
                    | PartiallyFilled
                    | Filled
                    | MatchedPendingConfirmation
                    | TradeMined
                    | TradeConfirmed
                    | TradeRetrying
                    | Cancelled
                    | Expired
                    | Rejected
                    | ReconciliationRequired
                    | UnknownUnconfirmed
                    | TerminalFailed
            ),
            SubmittedUnconfirmed => matches!(
                next,
                SubmittedDelayed
                    | OrderLive
                    | PartiallyFilled
                    | Filled
                    | MatchedPendingConfirmation
                    | TradeMined
                    | TradeConfirmed
                    | TradeRetrying
                    | Cancelled
                    | Expired
                    | Rejected
                    | ReconciliationRequired
                    | UnknownUnconfirmed
                    | AmbiguousTimeout
                    | TerminalFailed
            ),
            SubmittedDelayed | OrderLive => matches!(
                next,
                OrderLive
                    | PartiallyFilled
                    | Filled
                    | MatchedPendingConfirmation
                    | TradeMined
                    | TradeConfirmed
                    | TradeRetrying
                    | Cancelled
                    | Expired
                    | Rejected
                    | ReconciliationRequired
                    | AmbiguousTimeout
                    | TerminalFailed
            ),
            PartiallyFilled => matches!(
                next,
                PartiallyFilled
                    | Filled
                    | MatchedPendingConfirmation
                    | TradeMined
                    | TradeConfirmed
                    | TradeRetrying
                    | Cancelled
                    | Expired
                    | ReconciliationRequired
                    | AmbiguousTimeout
                    | TerminalFailed
            ),
            MatchedPendingConfirmation => matches!(
                next,
                TradeMined
                    | TradeConfirmed
                    | TradeRetrying
                    | PartiallyFilled
                    | Filled
                    | Cancelled
                    | ReconciliationRequired
                    | AmbiguousTimeout
                    | TerminalFailed
            ),
            TradeMined => matches!(
                next,
                TradeConfirmed
                    | TradeRetrying
                    | Filled
                    | ReconciliationRequired
                    | AmbiguousTimeout
                    | TerminalFailed
            ),
            TradeRetrying => matches!(
                next,
                MatchedPendingConfirmation
                    | TradeMined
                    | TradeConfirmed
                    | Filled
                    | Cancelled
                    | ReconciliationRequired
                    | AmbiguousTimeout
                    | TerminalFailed
            ),
            ReconciliationRequired | UnknownUnconfirmed => matches!(
                next,
                OrderLive
                    | PartiallyFilled
                    | Filled
                    | MatchedPendingConfirmation
                    | TradeMined
                    | TradeConfirmed
                    | TradeRetrying
                    | Cancelled
                    | Expired
                    | Rejected
                    | AmbiguousTimeout
                    | TerminalFailed
            ),
            AmbiguousTimeout => matches!(
                next,
                OrderLive
                    | PartiallyFilled
                    | Filled
                    | TradeConfirmed
                    | Cancelled
                    | Expired
                    | Rejected
                    | AutoReleasedAmbiguous
                    | TerminalFailed
            ),
            Filled
            | TradeConfirmed
            | AutoReleasedAmbiguous
            | Cancelled
            | Expired
            | Rejected
            | TerminalFailed => false,
        }
    }

    pub fn transition(self, next: Self) -> Result<Self, BotError> {
        if self.can_transition_to(next) {
            Ok(next)
        } else {
            Err(BotError::InvalidStateTransition {
                from: format!("{self:?}"),
                to: format!("{next:?}"),
            })
        }
    }
}

/// Conservation check for accounted reservations (`ordered == settled + reserved + released`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObligationAccounting {
    pub ordered_usdc: Decimal,
    pub settled_usdc: Decimal,
    pub reserved_usdc: Decimal,
    pub released_usdc: Decimal,
    pub ordered_shares: Decimal,
    pub settled_shares: Decimal,
    pub reserved_shares: Decimal,
    pub released_shares: Decimal,
}

impl ObligationAccounting {
    pub fn verify_conservation(&self) -> Result<(), BotError> {
        let vals = [
            self.ordered_usdc,
            self.settled_usdc,
            self.reserved_usdc,
            self.released_usdc,
            self.ordered_shares,
            self.settled_shares,
            self.reserved_shares,
            self.released_shares,
        ];
        if vals.iter().any(|v| v.is_sign_negative()) {
            return Err(BotError::InvalidAmount(
                "negative obligation accounting component".to_owned(),
            ));
        }
        if self.ordered_usdc != self.settled_usdc + self.reserved_usdc + self.released_usdc {
            return Err(BotError::InvalidAmount(
                "usdc_obligation_conservation_violated".to_owned(),
            ));
        }
        if self.ordered_shares != self.settled_shares + self.reserved_shares + self.released_shares
        {
            return Err(BotError::InvalidAmount(
                "share_obligation_conservation_violated".to_owned(),
            ));
        }
        Ok(())
    }
}
