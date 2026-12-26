//! Polymarket `bytes32` builder fee packing (`uint96` bps || `address`) and policy bindings.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::BotError;
use crate::math::units::{Bytes32, EvmAddress};

/// Maximum `uint96` basis-point value representable in the upper 12 bytes of `Order.builder`.
pub const MAX_BUILDER_UINT96_BPS: u128 = (1u128 << 96) - 1;

/// Canonical zero `bytes32` (`0x00..00`) authorized only by an explicit `VerifiedFeeFree` policy.
#[inline]
pub const fn zero_builder_bytes32() -> Bytes32 {
    Bytes32::ZERO
}

/// Pack `(builder_wallet, fee_bps)` into Polymarket's 32-byte `builder` field:
/// upper 12 bytes = big-endian `uint96` `fee_bps`, lower 20 bytes = `builder_wallet`.
pub fn pack_builder_bytes32(wallet: EvmAddress, fee_bps: u128) -> Result<Bytes32, BotError> {
    if wallet.is_zero() {
        return Err(BotError::BuilderFeeUnavailable {
            code: "builder_wallet_zero".to_owned(),
            detail: "verified external builder wallet must be nonzero".to_owned(),
        });
    }
    if fee_bps > MAX_BUILDER_UINT96_BPS {
        return Err(BotError::BuilderFeeUnavailable {
            code: "builder_fee_bps_overflow".to_owned(),
            detail: "fee_bps exceeds uint96".to_owned(),
        });
    }
    let mut out = [0u8; 32];
    let bps_be = fee_bps.to_be_bytes(); // 16 bytes; lower 12 bytes are uint96
    out[0..12].copy_from_slice(&bps_be[4..16]);
    out[12..32].copy_from_slice(wallet.as_bytes());
    Ok(Bytes32::from_bytes(out))
}

/// Unpack a 32-byte `Order.builder` field into `(EvmAddress, fee_bps_u128)`.
pub fn unpack_builder_bytes32(packed: Bytes32) -> (EvmAddress, u128) {
    let raw = packed.as_bytes();
    let mut bps_buf = [0u8; 16];
    bps_buf[4..16].copy_from_slice(&raw[0..12]);
    let fee_bps = u128::from_be_bytes(bps_buf);
    let mut addr = [0u8; 20];
    addr.copy_from_slice(&raw[12..32]);
    (EvmAddress::from_bytes(addr), fee_bps)
}

/// Explicit builder entitlement evidence state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuilderFeeEvidenceClass {
    VerifiedExternal,
    VerifiedFeeFree,
    Unconfigured,
    Unknown,
}

impl BuilderFeeEvidenceClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::VerifiedExternal => "verified_external",
            Self::VerifiedFeeFree => "verified_fee_free",
            Self::Unconfigured => "unconfigured",
            Self::Unknown => "unknown",
        }
    }
}

/// Server-owned account/chain policy bound to a builder fee decision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuilderFeePolicyBinding {
    pub canonical_account_id: Uuid,
    pub chain_id: u64,
    pub policy_version: String,
    pub revision: u64,
    pub authority_reference: String,
    pub issued_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

impl BuilderFeePolicyBinding {
    pub fn new(
        canonical_account_id: Uuid,
        chain_id: u64,
        policy_version: impl Into<String>,
        revision: u64,
        authority_reference: impl Into<String>,
        issued_at: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<Self, BotError> {
        let policy_version = policy_version.into();
        let authority_reference = authority_reference.into();
        if canonical_account_id.is_nil() || chain_id == 0 || revision == 0 {
            return Err(BotError::BuilderFeeUnavailable {
                code: "builder_fee_policy_invalid".to_owned(),
                detail: "invalid account, chain_id, or revision".to_owned(),
            });
        }
        for s in [&policy_version, &authority_reference] {
            if s.is_empty() || s.len() > 256 || s.trim() != s {
                return Err(BotError::BuilderFeeUnavailable {
                    code: "builder_fee_policy_identity_invalid".to_owned(),
                    detail: "bounded non-whitespace policy identity required".to_owned(),
                });
            }
        }
        if expires_at <= issued_at {
            return Err(BotError::BuilderFeeUnavailable {
                code: "builder_fee_policy_interval_invalid".to_owned(),
                detail: "expires_at must be strictly after issued_at".to_owned(),
            });
        }
        Ok(Self {
            canonical_account_id,
            chain_id,
            policy_version,
            revision,
            authority_reference,
            issued_at,
            expires_at,
        })
    }

    pub fn require_current(
        &self,
        account_id: Uuid,
        chain_id: u64,
        now: DateTime<Utc>,
    ) -> Result<(), BotError> {
        if self.canonical_account_id != account_id || self.chain_id != chain_id {
            return Err(BotError::BuilderFeeUnavailable {
                code: "builder_fee_policy_scope_mismatch".to_owned(),
                detail: "account or chain mismatch".to_owned(),
            });
        }
        if !(self.issued_at <= now && now < self.expires_at) {
            return Err(BotError::BuilderFeeUnavailable {
                code: "builder_fee_policy_expired".to_owned(),
                detail: "builder policy outside active validity interval".to_owned(),
            });
        }
        Ok(())
    }
}

/// Verified attachable builder attribution (`bytes32`, `fee_bps`, `source_reference`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuilderAttribution {
    pub builder_bytes32: Bytes32,
    pub fee_bps: u32,
    pub source_reference: String,
}

/// Builder attribution evidence recorded alongside a signed order or fee quote.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuilderFeeEvidence {
    pub evidence_class: BuilderFeeEvidenceClass,
    pub builder_bytes32: Option<Bytes32>,
    pub fee_bps: Option<u32>,
    pub source_reference: Option<String>,
    pub policy: Option<BuilderFeePolicyBinding>,
}

impl BuilderFeeEvidence {
    pub fn unconfigured() -> Self {
        Self {
            evidence_class: BuilderFeeEvidenceClass::Unconfigured,
            builder_bytes32: None,
            fee_bps: None,
            source_reference: None,
            policy: None,
        }
    }

    pub fn unknown() -> Self {
        Self {
            evidence_class: BuilderFeeEvidenceClass::Unknown,
            builder_bytes32: None,
            fee_bps: None,
            source_reference: None,
            policy: None,
        }
    }

    pub fn verified_fee_free(policy: BuilderFeePolicyBinding) -> Self {
        let auth_ref = policy.authority_reference.clone();
        Self {
            evidence_class: BuilderFeeEvidenceClass::VerifiedFeeFree,
            builder_bytes32: Some(Bytes32::ZERO),
            fee_bps: Some(0),
            source_reference: Some(auth_ref),
            policy: Some(policy),
        }
    }

    pub fn verified_external(
        wallet: EvmAddress,
        fee_bps: u32,
        max_fee_bps: u32,
        source_reference: impl Into<String>,
        policy: Option<BuilderFeePolicyBinding>,
    ) -> Result<Self, BotError> {
        let source_reference = source_reference.into();
        if fee_bps > max_fee_bps || max_fee_bps > 10_000 {
            return Err(BotError::BuilderFeeUnavailable {
                code: "builder_fee_exceeds_maximum".to_owned(),
                detail: "fee_bps exceeds verified max_fee_bps".to_owned(),
            });
        }
        if source_reference.is_empty() || source_reference.len() > 256 {
            return Err(BotError::BuilderFeeUnavailable {
                code: "builder_fee_source_invalid".to_owned(),
                detail: "invalid source_reference".to_owned(),
            });
        }
        let packed = pack_builder_bytes32(wallet, u128::from(fee_bps))?;
        Ok(Self {
            evidence_class: BuilderFeeEvidenceClass::VerifiedExternal,
            builder_bytes32: Some(packed),
            fee_bps: Some(fee_bps),
            source_reference: Some(source_reference),
            policy,
        })
    }

    #[inline]
    pub fn requires_builder(&self) -> bool {
        self.evidence_class == BuilderFeeEvidenceClass::VerifiedExternal
    }

    #[inline]
    pub fn expected_builder_bytes32(&self) -> Bytes32 {
        self.builder_bytes32.unwrap_or(Bytes32::ZERO)
    }

    pub fn require_current(
        &self,
        account_id: Uuid,
        chain_id: u64,
        now: DateTime<Utc>,
    ) -> Result<&BuilderFeePolicyBinding, BotError> {
        if !matches!(
            self.evidence_class,
            BuilderFeeEvidenceClass::VerifiedExternal | BuilderFeeEvidenceClass::VerifiedFeeFree
        ) {
            return Err(BotError::BuilderFeeUnavailable {
                code: format!("builder_fee_{}", self.evidence_class.as_str()),
                detail: "live execution requires affirmative verified builder policy".to_owned(),
            });
        }
        let Some(policy) = &self.policy else {
            return Err(BotError::BuilderFeeUnavailable {
                code: "builder_fee_policy_required".to_owned(),
                detail: "missing builder policy binding".to_owned(),
            });
        };
        policy.require_current(account_id, chain_id, now)?;
        Ok(policy)
    }
}
