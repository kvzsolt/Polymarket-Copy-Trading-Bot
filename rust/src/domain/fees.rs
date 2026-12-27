//! Venue fee curve (`r * p * (1 - p)`, peak `0.25 * r`), `BuyFeeAmounts`, `FeeReservationEngine`
//! (`160`-digit exactness), unknown-fee reconciliation retention, and `FillCashEvidence`.

use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::domain::builder_fee::{BuilderFeeEvidence, BuilderFeeEvidenceClass};
use crate::error::BotError;
use crate::math::units::{DecimalRounding, ExactDecimal, OrderSide, TokenId};

/// Versioned provisional reservation policy identity.
pub const FEE_RESERVATION_POLICY_VERSION: &str = "entry_fee_reservation.v1";

/// Documented 0.5% (`50 bps`) provisional fee buffer used exclusively in non-live/paper mode.
pub const PROVISIONAL_RESERVATION_RATE_STR: &str = "0.005";

/// Peak of `p * (1 - p)` on `(0, 1)` achieved at `p = 0.50` (`0.25`).
pub const SELL_FEE_CURVE_PEAK_STR: &str = "0.25";

/// Fresh `BUY` entry venue fee curve observation (`0 < valid_until - observed_at <= 30s`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueFeeCurveEvidence {
    pub canonical_account_id: Uuid,
    pub token_id: TokenId,
    pub market_id: String,
    pub fee_asset: String,
    pub fee_rate: Decimal,
    pub observed_at: DateTime<Utc>,
    pub valid_until: DateTime<Utc>,
    pub revision: u64,
}

impl VenueFeeCurveEvidence {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        canonical_account_id: Uuid,
        token_id: TokenId,
        market_id: impl Into<String>,
        fee_asset: impl Into<String>,
        fee_rate: Decimal,
        observed_at: DateTime<Utc>,
        valid_until: DateTime<Utc>,
        revision: u64,
    ) -> Result<Self, BotError> {
        let market_id = market_id.into();
        let fee_asset = fee_asset.into();
        if canonical_account_id.is_nil()
            || revision == 0
            || market_id.is_empty()
            || fee_asset.is_empty()
        {
            return Err(BotError::VenueFeeCurve(
                "venue_fee_curve_identity_invalid".to_owned(),
            ));
        }
        if fee_rate < Decimal::ZERO || fee_rate > Decimal::ONE {
            return Err(BotError::VenueFeeCurve(
                "venue_fee_curve_rate_out_of_range".to_owned(),
            ));
        }
        let span = valid_until - observed_at;
        if span <= Duration::zero() || span > Duration::seconds(30) {
            return Err(BotError::VenueFeeCurve(
                "venue_fee_curve_validity_window_invalid".to_owned(),
            ));
        }
        Ok(Self {
            canonical_account_id,
            token_id,
            market_id,
            fee_asset,
            fee_rate,
            observed_at,
            valid_until,
            revision,
        })
    }

    /// Exact worst-case taker fee per share (`fee_rate * 0.25`) over `p in (0, 1)`.
    pub fn maximum_fee_per_share(&self) -> Result<Decimal, BotError> {
        let peak = ExactDecimal::parse_str(SELL_FEE_CURVE_PEAK_STR)?;
        ExactDecimal::from_decimal(self.fee_rate)
            .mul_exact(&peak)
            .to_decimal()
    }

    /// Exact exponent-1 Polymarket taker fee per share at executable price `p` (`r * p * (1 - p)`).
    pub fn fee_per_share_at_price(&self, price: Decimal) -> Result<Decimal, BotError> {
        if price <= Decimal::ZERO || price >= Decimal::ONE {
            return Err(BotError::VenueFeeCurve(
                "price must be in (0, 1)".to_owned(),
            ));
        }
        let r = ExactDecimal::from_decimal(self.fee_rate);
        let p = ExactDecimal::from_decimal(price);
        let one_minus_p = ExactDecimal::from_decimal(Decimal::ONE - price);
        r.mul_exact(&p).mul_exact(&one_minus_p).to_decimal()
    }

    pub fn is_fresh_for(
        &self,
        account_id: Option<Uuid>,
        token_id: Option<&TokenId>,
        now: DateTime<Utc>,
    ) -> bool {
        if let Some(acct) = account_id
            && self.canonical_account_id != acct
        {
            return false;
        }
        if let Some(tok) = token_id
            && &self.token_id != tok
        {
            return false;
        }
        self.observed_at <= now && now < self.valid_until
    }
}

/// Exact `BUY` share-ceiling derivation.
pub struct BuyFeeAmounts;

impl BuyFeeAmounts {
    /// Smallest 6-decimal (`0.000001`) share ceiling covering `notional` at `price` (`ROUND_CEILING`).
    pub fn share_ceiling(notional: Decimal, price: Decimal) -> Result<Decimal, BotError> {
        let n = ExactDecimal::from_decimal(notional);
        let p = ExactDecimal::from_decimal(price);
        n.validate_risk_amount(true)?;
        p.validate_risk_amount(true)?;
        n.div_quantize(&p, 6, DecimalRounding::Ceiling)?
            .to_decimal()
    }
}

/// How the BUY fee reservation amount was derived.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FeeEvidenceClass {
    ExactVenueCeiling,
    ConservativePolicy,
}

/// Terminal or partial reconciliation result for a `FeeReservationQuote`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeeReconciliation {
    pub realized_fee: Option<Decimal>,
    pub filled_notional: Decimal,
    pub released_cash: Decimal,
    pub retained_cash: Decimal,
    pub terminal: bool,
    pub resolved: bool,
}

/// All-in cash reservation quote for a `BUY` order (`notional + venue_fee + builder_fee`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeeReservationQuote {
    pub fee_asset: String,
    pub notional: Decimal,
    pub shares: Decimal,
    pub price: Decimal,
    pub venue_fee: Decimal,
    pub builder_fee: Decimal,
    pub reserved_cash: Decimal,
    pub evidence_class: FeeEvidenceClass,
    pub policy_version: String,
    pub fee_rate: Option<Decimal>,
    pub maximum_fee_per_share: Option<Decimal>,
    pub policy_rate: Option<Decimal>,
    pub valid_until: Option<DateTime<Utc>>,
    pub canonical_account_id: Option<Uuid>,
    pub chain_id: Option<u64>,
}

impl FeeReservationQuote {
    /// Reconcile reserved cash against filled notional and optional realized fee evidence.
    ///
    /// Critical safety invariant: when `terminal == true` and `realized_fee.is_none()`, the
    /// unspent principal `notional - filled_notional` is released while the **entire** fee buffer
    /// `reserved_cash - notional` stays retained (`resolved = false`) — unknown fee is never
    /// treated as zero!
    pub fn reconcile(
        &self,
        filled_shares: Decimal,
        filled_notional: Decimal,
        realized_fee: Option<Decimal>,
        terminal: bool,
    ) -> Result<FeeReconciliation, BotError> {
        if filled_shares < Decimal::ZERO
            || filled_notional < Decimal::ZERO
            || filled_notional > self.notional
        {
            return Err(BotError::FeeReservation(
                "fee_reconciliation_bounds_invalid".to_owned(),
            ));
        }
        if let Some(fee) = realized_fee
            && fee < Decimal::ZERO
        {
            return Err(BotError::FeeReservation(
                "fee_reconciliation_negative_fee".to_owned(),
            ));
        }

        let r_cash = ExactDecimal::from_decimal(self.reserved_cash);
        let n_cash = ExactDecimal::from_decimal(self.notional);
        let f_notional = ExactDecimal::from_decimal(filled_notional);

        if !terminal {
            let fee_part = ExactDecimal::from_decimal(realized_fee.unwrap_or(Decimal::ZERO));
            let retained = r_cash.sub_exact(&f_notional).sub_exact(&fee_part);
            let retained_clamped = if retained.is_negative() {
                Decimal::ZERO
            } else {
                retained.to_decimal()?
            };
            return Ok(FeeReconciliation {
                realized_fee,
                filled_notional,
                released_cash: Decimal::ZERO,
                retained_cash: retained_clamped,
                terminal: false,
                resolved: false,
            });
        }

        match realized_fee {
            Some(known_fee) => {
                let fee_ex = ExactDecimal::from_decimal(known_fee);
                let surplus = r_cash.sub_exact(&f_notional).sub_exact(&fee_ex);
                let released = if surplus.is_negative() {
                    Decimal::ZERO
                } else {
                    surplus.to_decimal()?
                };
                Ok(FeeReconciliation {
                    realized_fee: Some(known_fee),
                    filled_notional,
                    released_cash: released,
                    retained_cash: Decimal::ZERO,
                    terminal: true,
                    resolved: true,
                })
            }
            None => {
                let unspent_principal = n_cash.sub_exact(&f_notional).to_decimal()?;
                let retained_fee_buffer = r_cash.sub_exact(&n_cash).to_decimal()?;
                Ok(FeeReconciliation {
                    realized_fee: None,
                    filled_notional,
                    released_cash: unspent_principal,
                    retained_cash: retained_fee_buffer,
                    terminal: true,
                    resolved: false,
                })
            }
        }
    }
}

/// Exact-or-provisional BUY fee reservation engine.
#[derive(Debug, Clone)]
pub struct FeeReservationEngine {
    pub policy_version: String,
    pub provisional_rate: Decimal,
}

impl Default for FeeReservationEngine {
    fn default() -> Self {
        Self {
            policy_version: FEE_RESERVATION_POLICY_VERSION.to_owned(),
            provisional_rate: Decimal::new(5, 3), // 0.005
        }
    }
}

pub struct QuoteBuyInput<'a> {
    pub notional: Decimal,
    pub shares: Decimal,
    pub price: Decimal,
    pub fee_asset: &'a str,
    pub now: DateTime<Utc>,
    pub live: bool,
    pub venue_evidence: Option<&'a VenueFeeCurveEvidence>,
    pub builder_evidence: Option<&'a BuilderFeeEvidence>,
    pub canonical_account_id: Option<Uuid>,
    pub chain_id: Option<u64>,
    pub token_id: Option<&'a TokenId>,
}

impl FeeReservationEngine {
    pub fn quote_buy(&self, input: QuoteBuyInput<'_>) -> Result<FeeReservationQuote, BotError> {
        let n_ex = ExactDecimal::from_decimal(input.notional);
        let s_ex = ExactDecimal::from_decimal(input.shares);
        let p_ex = ExactDecimal::from_decimal(input.price);
        n_ex.validate_risk_amount(true)?;
        s_ex.validate_risk_amount(true)?;
        p_ex.validate_risk_amount(true)?;
        if input.price >= Decimal::ONE {
            return Err(BotError::FeeReservation(
                "fee_reservation_price_invalid".to_owned(),
            ));
        }

        // Verify `notional == shares * price` OR `shares == share_ceiling(notional, price)`
        let exact_product = s_ex.mul_exact(&p_ex);
        let ceiling = BuyFeeAmounts::share_ceiling(input.notional, input.price)?;
        if n_ex != exact_product && input.shares != ceiling {
            return Err(BotError::FeeReservation(
                "fee_reservation_notional_conflict".to_owned(),
            ));
        }

        // Compute builder fee (`notional * fee_bps / 10000`)
        let (builder_fee_ex, builder_expiry) = match input.builder_evidence {
            Some(b) => {
                if input.live {
                    let acct = input.canonical_account_id.ok_or_else(|| {
                        BotError::FeeReservation("fee_reservation_account_required".to_owned())
                    })?;
                    let chain = input.chain_id.ok_or_else(|| {
                        BotError::FeeReservation("fee_reservation_chain_required".to_owned())
                    })?;
                    let pol = b.require_current(acct, chain, input.now)?;
                    let bps = u64::from(b.fee_bps.unwrap_or(0));
                    let fee = n_ex.mul_exact(&ExactDecimal::from_u64(bps)).div_quantize(
                        &ExactDecimal::from_u64(10_000),
                        18,
                        DecimalRounding::Ceiling,
                    )?;
                    (fee.normalized(), Some(pol.expires_at))
                } else if matches!(
                    b.evidence_class,
                    BuilderFeeEvidenceClass::VerifiedExternal
                        | BuilderFeeEvidenceClass::VerifiedFeeFree
                ) {
                    let bps = u64::from(b.fee_bps.unwrap_or(0));
                    let fee = n_ex.mul_exact(&ExactDecimal::from_u64(bps)).div_quantize(
                        &ExactDecimal::from_u64(10_000),
                        18,
                        DecimalRounding::Ceiling,
                    )?;
                    (fee.normalized(), b.policy.as_ref().map(|p| p.expires_at))
                } else {
                    (ExactDecimal::zero(), None)
                }
            }
            None => {
                if input.live {
                    return Err(BotError::FeeReservation(
                        "fee_reservation_live_builder_evidence_required".to_owned(),
                    ));
                }
                (ExactDecimal::zero(), None)
            }
        };

        if let Some(ev) = input.venue_evidence
            && ev.is_fresh_for(input.canonical_account_id, input.token_id, input.now)
        {
            let max_per_share = ev.maximum_fee_per_share()?;
            let venue_fee_ex = s_ex.mul_exact(&ExactDecimal::from_decimal(max_per_share));
            let reserved_ex = n_ex.add_exact(&venue_fee_ex).add_exact(&builder_fee_ex);
            let valid_until = match builder_expiry {
                Some(b_exp) => Some(ev.valid_until.min(b_exp)),
                None => Some(ev.valid_until),
            };
            return Ok(FeeReservationQuote {
                fee_asset: input.fee_asset.to_owned(),
                notional: input.notional,
                shares: input.shares,
                price: input.price,
                venue_fee: venue_fee_ex.to_decimal()?,
                builder_fee: builder_fee_ex.to_decimal()?,
                reserved_cash: reserved_ex.to_decimal()?,
                evidence_class: FeeEvidenceClass::ExactVenueCeiling,
                policy_version: self.policy_version.clone(),
                fee_rate: Some(ev.fee_rate),
                maximum_fee_per_share: Some(max_per_share),
                policy_rate: None,
                valid_until,
                canonical_account_id: input.canonical_account_id,
                chain_id: input.chain_id,
            });
        }

        if input.live {
            return Err(BotError::FeeReservation(
                "fee_reservation_live_venue_evidence_required".to_owned(),
            ));
        }

        let venue_fee_ex = n_ex.mul_exact(&ExactDecimal::from_decimal(self.provisional_rate));
        let reserved_ex = n_ex.add_exact(&venue_fee_ex).add_exact(&builder_fee_ex);
        Ok(FeeReservationQuote {
            fee_asset: input.fee_asset.to_owned(),
            notional: input.notional,
            shares: input.shares,
            price: input.price,
            venue_fee: venue_fee_ex.to_decimal()?,
            builder_fee: builder_fee_ex.to_decimal()?,
            reserved_cash: reserved_ex.to_decimal()?,
            evidence_class: FeeEvidenceClass::ConservativePolicy,
            policy_version: self.policy_version.clone(),
            fee_rate: None,
            maximum_fee_per_share: None,
            policy_rate: Some(self.provisional_rate),
            valid_until: None,
            canonical_account_id: input.canonical_account_id,
            chain_id: input.chain_id,
        })
    }
}

/// How SELL fees are funded (`SaleProceeds` vs conservative `Cash` reservation on Close-All).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountFeeFunding {
    SaleProceeds,
    Cash,
}

/// Realized wallet cash evidence for a confirmed fill.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FillCashEvidence {
    pub side: OrderSide,
    pub shares: Decimal,
    pub price: Decimal,
    pub gross_collateral: Decimal,
    pub fee_cash_debit: Decimal,
}

impl FillCashEvidence {
    /// Net wallet cash delta (`-gross - fee` on BUY; `+gross - fee` on SELL).
    pub fn cash_change(&self) -> Result<Decimal, BotError> {
        let s = ExactDecimal::from_decimal(self.shares);
        let p = ExactDecimal::from_decimal(self.price);
        let g = ExactDecimal::from_decimal(self.gross_collateral);
        let f = ExactDecimal::from_decimal(self.fee_cash_debit);
        if s.mul_exact(&p) != g {
            return Err(BotError::InvalidAmount(
                "fill_cash_gross_collateral_mismatch".to_owned(),
            ));
        }
        let delta = match self.side {
            OrderSide::Buy => ExactDecimal::zero().sub_exact(&g).sub_exact(&f),
            OrderSide::Sell => g.sub_exact(&f),
        };
        delta.to_decimal()
    }
}
