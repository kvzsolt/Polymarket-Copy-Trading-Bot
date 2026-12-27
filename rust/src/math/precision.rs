//! Exact Polymarket CLOB `makerAmount` / `takerAmount` construction and venue min-order sizing.

use num_traits::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::error::BotError;
use crate::math::tick::{TickRounding, quantize_price_to_tick};
use crate::math::units::{DecimalRounding, ExactDecimal, MICRO_SCALE, OrderSide};

/// Integer micro-unit `makerAmount` and `takerAmount` ready for EIP-712 `Order` signing and
/// REST `POST /order` wire serialization.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawOrderAmounts {
    pub maker_amount: u64,
    pub taker_amount: u64,
}

impl RawOrderAmounts {
    #[inline]
    pub fn maker_amount_str(self) -> String {
        self.maker_amount.to_string()
    }

    #[inline]
    pub fn taker_amount_str(self) -> String {
        self.taker_amount.to_string()
    }
}

/// Construct integer `makerAmount` and `takerAmount` matching
/// `integrations/polymarket/ccxt_compat/precision.py::polymarket_raw_amounts` byte-for-byte.
///
/// - `size` must always be `> 0` (even when `cost` is supplied on a marketable `BUY`).
/// - `cost = Some(spend)` is valid exclusively for `OrderSide::Buy` (marketable FAK/FOK spend):
///   `maker = trunc_2dp(spend)`, `taker = trunc_amount_dp(maker / px)`.
/// - `cost = None` on `OrderSide::Buy` (resting limit):
///   `taker = trunc_2dp(size)`, `maker = trunc_amount_dp(taker * px)`.
/// - `cost = None` on `OrderSide::Sell`:
///   `maker = trunc_2dp(size)`, `taker = round_up_amount_dp(maker * px)`.
pub fn polymarket_raw_amounts(
    side: OrderSide,
    size: Decimal,
    price: Decimal,
    tick_size: Decimal,
    cost: Option<Decimal>,
) -> Result<RawOrderAmounts, BotError> {
    if tick_size <= Decimal::ZERO {
        return Err(BotError::Precision("tick_size must be positive".to_owned()));
    }
    let px = quantize_price_to_tick(price, tick_size, side, TickRounding::Conservative)
        .map_err(|e| BotError::Precision(e.to_string()))?;
    if size <= Decimal::ZERO {
        return Err(BotError::Precision("size must be positive".to_owned()));
    }

    let price_decimals = tick_size.normalize().scale();
    let amount_decimals = (price_decimals + 2).min(6);

    let px_ex = ExactDecimal::from_decimal(px);
    let (maker_ex, taker_ex) = match cost {
        Some(spend) => {
            if side != OrderSide::Buy {
                return Err(BotError::Precision(
                    "cost sizing is supported only for BUY orders".to_owned(),
                ));
            }
            if spend <= Decimal::ZERO {
                return Err(BotError::Precision("cost must be positive".to_owned()));
            }
            let maker = ExactDecimal::from_decimal(spend).quantize(2, DecimalRounding::Down);
            let taker = maker.div_quantize(&px_ex, amount_decimals, DecimalRounding::Down)?;
            (maker, taker)
        }
        None if side == OrderSide::Buy => {
            let taker = ExactDecimal::from_decimal(size).quantize(2, DecimalRounding::Down);
            let maker = taker
                .mul_exact(&px_ex)
                .quantize(amount_decimals, DecimalRounding::Down);
            (maker, taker)
        }
        None => {
            let maker = ExactDecimal::from_decimal(size).quantize(2, DecimalRounding::Down);
            let taker = maker
                .mul_exact(&px_ex)
                .quantize(amount_decimals, DecimalRounding::Up);
            (maker, taker)
        }
    };

    let scale_ex = ExactDecimal::from_u64(MICRO_SCALE);
    let maker_micro_dec = maker_ex
        .mul_exact(&scale_ex)
        .quantize(0, DecimalRounding::Down)
        .to_decimal()?;
    let taker_micro_dec = taker_ex
        .mul_exact(&scale_ex)
        .quantize(0, DecimalRounding::Down)
        .to_decimal()?;

    let maker_amount = maker_micro_dec
        .trunc()
        .to_u64()
        .ok_or_else(|| BotError::Precision("maker_amount overflow".to_owned()))?;
    let taker_amount = taker_micro_dec
        .trunc()
        .to_u64()
        .ok_or_else(|| BotError::Precision("taker_amount overflow".to_owned()))?;

    if maker_amount == 0 || taker_amount == 0 {
        return Err(BotError::Precision(
            "maker and taker amounts must be greater than zero".to_owned(),
        ));
    }

    Ok(RawOrderAmounts {
        maker_amount,
        taker_amount,
    })
}

/// Venue minimum-order policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MinimumOrderPolicy {
    pub minimum_notional_usdc: Decimal,
    pub lot_scale_decimals: u32,
}

impl Default for MinimumOrderPolicy {
    fn default() -> Self {
        Self {
            minimum_notional_usdc: Decimal::ONE,
            lot_scale_decimals: 4, // 0.0001 lot quantum
        }
    }
}

impl MinimumOrderPolicy {
    /// Minimum executable share count `ceil_lot(max(market_min_size, min_notional / price))`.
    pub fn required_shares(
        &self,
        market_min_size: Decimal,
        price: Decimal,
    ) -> Result<Decimal, BotError> {
        if market_min_size <= Decimal::ZERO || price <= Decimal::ZERO || price >= Decimal::ONE {
            return Err(BotError::InvalidAmount(
                "invalid market_min_size or price for minimum order".to_owned(),
            ));
        }
        let by_notional = ExactDecimal::from_decimal(self.minimum_notional_usdc).div_quantize(
            &ExactDecimal::from_decimal(price),
            self.lot_scale_decimals,
            DecimalRounding::Ceiling,
        )?;
        let by_market = ExactDecimal::from_decimal(market_min_size)
            .quantize(self.lot_scale_decimals, DecimalRounding::Ceiling);
        let chosen = if by_notional >= by_market {
            by_notional
        } else {
            by_market
        };
        chosen.to_decimal()
    }
}

/// Result of venue lot & minimum-order sizing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SizedOrder {
    pub accepted: bool,
    pub shares: Decimal,
    pub notional_usdc: Decimal,
    pub upsized_to_minimum: bool,
    pub reject_reason: Option<&'static str>,
}

/// Size a `BUY` order in shares without ever exceeding `max_notional_usdc`.
pub fn size_buy_order(
    desired_notional_usdc: Decimal,
    max_notional_usdc: Decimal,
    execution_price: Decimal,
    market_min_size: Decimal,
    allow_upsize_to_minimum: bool,
    policy: MinimumOrderPolicy,
) -> Result<SizedOrder, BotError> {
    if execution_price <= Decimal::ZERO || execution_price >= Decimal::ONE {
        return Err(BotError::InvalidAmount(
            "invalid execution_price".to_owned(),
        ));
    }
    let px = ExactDecimal::from_decimal(execution_price);
    let min_shares = policy.required_shares(market_min_size, execution_price)?;
    let capped_notional = desired_notional_usdc.min(max_notional_usdc);
    if capped_notional <= Decimal::ZERO {
        return Ok(SizedOrder {
            accepted: false,
            shares: Decimal::ZERO,
            notional_usdc: Decimal::ZERO,
            upsized_to_minimum: false,
            reject_reason: Some("size_below_min"),
        });
    }
    let desired_shares = ExactDecimal::from_decimal(capped_notional)
        .div_quantize(&px, policy.lot_scale_decimals, DecimalRounding::Floor)?
        .to_decimal()?;

    if desired_shares >= min_shares {
        let notional = ExactDecimal::from_decimal(desired_shares)
            .mul_exact(&px)
            .quantize(6, DecimalRounding::Ceiling)
            .to_decimal()?;
        return Ok(SizedOrder {
            accepted: true,
            shares: desired_shares,
            notional_usdc: notional,
            upsized_to_minimum: false,
            reject_reason: None,
        });
    }

    if !allow_upsize_to_minimum {
        return Ok(SizedOrder {
            accepted: false,
            shares: Decimal::ZERO,
            notional_usdc: Decimal::ZERO,
            upsized_to_minimum: false,
            reject_reason: Some("size_below_min"),
        });
    }

    let min_notional = ExactDecimal::from_decimal(min_shares)
        .mul_exact(&px)
        .quantize(6, DecimalRounding::Ceiling)
        .to_decimal()?;
    if min_notional > max_notional_usdc {
        return Ok(SizedOrder {
            accepted: false,
            shares: Decimal::ZERO,
            notional_usdc: Decimal::ZERO,
            upsized_to_minimum: false,
            reject_reason: Some("size_below_min"),
        });
    }

    Ok(SizedOrder {
        accepted: true,
        shares: min_shares,
        notional_usdc: min_notional,
        upsized_to_minimum: true,
        reject_reason: None,
    })
}

/// Size a `SELL` order in shares without ever exceeding `held_shares`.
pub fn size_sell_order(
    desired_shares: Decimal,
    held_shares: Decimal,
    execution_price: Decimal,
    market_min_size: Decimal,
    allow_upsize_to_minimum: bool,
    policy: MinimumOrderPolicy,
) -> Result<SizedOrder, BotError> {
    if execution_price <= Decimal::ZERO || execution_price >= Decimal::ONE {
        return Err(BotError::InvalidAmount(
            "invalid execution_price".to_owned(),
        ));
    }
    if held_shares <= Decimal::ZERO || desired_shares <= Decimal::ZERO {
        return Ok(SizedOrder {
            accepted: false,
            shares: Decimal::ZERO,
            notional_usdc: Decimal::ZERO,
            upsized_to_minimum: false,
            reject_reason: Some("size_below_min"),
        });
    }
    let clamped = ExactDecimal::from_decimal(desired_shares.min(held_shares))
        .quantize(policy.lot_scale_decimals, DecimalRounding::Floor)
        .to_decimal()?;
    if clamped >= market_min_size {
        let notional = ExactDecimal::from_decimal(clamped)
            .mul_exact(&ExactDecimal::from_decimal(execution_price))
            .quantize(6, DecimalRounding::Floor)
            .to_decimal()?;
        return Ok(SizedOrder {
            accepted: true,
            shares: clamped,
            notional_usdc: notional,
            upsized_to_minimum: false,
            reject_reason: None,
        });
    }
    if !allow_upsize_to_minimum || held_shares < market_min_size {
        return Ok(SizedOrder {
            accepted: false,
            shares: Decimal::ZERO,
            notional_usdc: Decimal::ZERO,
            upsized_to_minimum: false,
            reject_reason: Some("size_below_min"),
        });
    }
    let upsized = ExactDecimal::from_decimal(market_min_size)
        .quantize(policy.lot_scale_decimals, DecimalRounding::Ceiling)
        .to_decimal()?;
    if upsized > held_shares {
        return Ok(SizedOrder {
            accepted: false,
            shares: Decimal::ZERO,
            notional_usdc: Decimal::ZERO,
            upsized_to_minimum: false,
            reject_reason: Some("size_below_min"),
        });
    }
    let notional = ExactDecimal::from_decimal(upsized)
        .mul_exact(&ExactDecimal::from_decimal(execution_price))
        .quantize(6, DecimalRounding::Floor)
        .to_decimal()?;
    Ok(SizedOrder {
        accepted: true,
        shares: upsized,
        notional_usdc: notional,
        upsized_to_minimum: true,
        reject_reason: None,
    })
}
