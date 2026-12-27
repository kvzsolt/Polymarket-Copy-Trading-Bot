//! Arbitrary tick-size quantization (`0.1`, `0.01`, `0.005`, `0.0025`, `0.001`, `0.0001`),
//! hard price bounds, leader drift bands, and conservative book-spread metrics.

use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};

use crate::error::BotError;
use crate::math::units::{DecimalRounding, ExactDecimal, OrderSide};

/// Direction in which a price moves when snapped onto the venue tick grid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TickRounding {
    /// Round away from crossing (`BUY` -> floor, `SELL` -> ceiling) so a resting limit or
    /// hard price bound never breaches the caller's cap or floor.
    Conservative,
    /// Round toward crossing (`BUY` -> ceiling, `SELL` -> floor) so quantization does not
    /// cost a marketable order its fillability.
    Marketable,
}

/// Validated positive venue tick increment (`0 < tick < 1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TickSize(Decimal);

impl TickSize {
    pub fn new(value: Decimal) -> Result<Self, BotError> {
        if value <= Decimal::ZERO || value >= Decimal::ONE {
            return Err(BotError::InvalidTickSize(
                "tick_size must be in (0, 1)".to_owned(),
            ));
        }
        Ok(Self(value.normalize()))
    }

    #[inline]
    pub const fn value(self) -> Decimal {
        self.0
    }

    /// Number of fractional decimal places in the normalized tick size (`0.0025` -> `4`, `0.1` -> `1`).
    #[inline]
    pub fn decimal_places(self) -> u32 {
        self.0.normalize().scale()
    }
}

/// Snap `price` onto an exact integer multiple of `tick_size` in `(0, 1)`.
///
/// Mirrors `integrations/polymarket/ccxt_compat/tick_size.py::quantize_price_to_tick` with zero
/// intermediate rounding drift across power-of-10 and non-power-of-10 ticks (`0.005`, `0.0025`).
pub fn quantize_price_to_tick(
    price: Decimal,
    tick_size: Decimal,
    side: OrderSide,
    rounding: TickRounding,
) -> Result<Decimal, BotError> {
    if tick_size <= Decimal::ZERO {
        return Err(BotError::InvalidTickSize(
            "tick_size must be finite and greater than zero".to_owned(),
        ));
    }

    let rounds_up = (side == OrderSide::Buy) == (rounding == TickRounding::Marketable);

    // Fast exact integer-scaled path on i128 whenever scales fit (all standard Decimal values do).
    let max_scale = price.scale().max(tick_size.scale());
    let quantized = if max_scale <= 28 {
        let p_exact = ExactDecimal::from_decimal(price);
        let t_exact = ExactDecimal::from_decimal(tick_size);
        let mode = if rounds_up {
            DecimalRounding::Ceiling
        } else {
            DecimalRounding::Floor
        };
        let units = p_exact.div_quantize(&t_exact, 0, mode)?;
        units.mul_exact(&t_exact).to_decimal()?
    } else {
        return Err(BotError::InvalidTickSize(
            "excessive decimal scale".to_owned(),
        ));
    };

    if quantized <= Decimal::ZERO || quantized >= Decimal::ONE {
        return Err(BotError::InvalidTickSize(
            "tick-quantized price is outside the tradable (0, 1) range".to_owned(),
        ));
    }
    // Preserve exact tick trailing scale (e.g. `0.50` on `0.01` tick -> `0.50` / normalized equality).
    let tick_scale = tick_size.normalize().scale();
    Ok(quantized.round_dp_with_strategy(tick_scale, RoundingStrategy::ToZero))
}

/// Immutable hard price cap (`BUY`) or floor (`SELL`) snapped conservatively onto the tick grid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HardPriceBound {
    pub side: OrderSide,
    pub bound: Decimal,
}

impl HardPriceBound {
    pub fn new(side: OrderSide, bound: Decimal) -> Result<Self, BotError> {
        if bound <= Decimal::ZERO || bound >= Decimal::ONE {
            return Err(BotError::InvalidAmount(
                "hard price bound must be in (0, 1)".to_owned(),
            ));
        }
        Ok(Self { side, bound })
    }

    pub fn on_tick(&self, tick_size: Decimal) -> Result<Decimal, BotError> {
        quantize_price_to_tick(self.bound, tick_size, self.side, TickRounding::Conservative)
    }
}

/// Outer worst-case price band around `leader_price`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaderPriceBand {
    pub drift_pct: Decimal,
}

impl LeaderPriceBand {
    pub fn limit_for(&self, leader_price: Decimal, side: OrderSide) -> Result<Decimal, BotError> {
        if leader_price <= Decimal::ZERO
            || leader_price >= Decimal::ONE
            || self.drift_pct < Decimal::ZERO
        {
            return Err(BotError::InvalidAmount(
                "invalid leader price band input".to_owned(),
            ));
        }
        let hundred = Decimal::from(100u32);
        let raw = match side {
            OrderSide::Buy => leader_price * (hundred + self.drift_pct) / hundred,
            OrderSide::Sell => leader_price * (hundred - self.drift_pct) / hundred,
        };
        let rounded = match side {
            OrderSide::Buy => ExactDecimal::from_decimal(raw)
                .quantize(4, DecimalRounding::Up)
                .to_decimal()?,
            OrderSide::Sell => ExactDecimal::from_decimal(raw)
                .quantize(4, DecimalRounding::Down)
                .to_decimal()?,
        };
        let min_px = Decimal::new(1, 4); // 0.0001
        let max_px = Decimal::new(9999, 4); // 0.9999
        Ok(rounded.clamp(min_px, max_px))
    }
}

/// Spread gate evaluation mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpreadMode {
    AbsoluteBps,
    RelativeBps,
    Ticks,
}

/// Ceiling-rounded integer spread metrics so spread gates never understate wide books.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BookSpreadMetrics {
    pub absolute_bps: u64,
    pub relative_bps: u64,
    pub ticks: u64,
}

impl BookSpreadMetrics {
    pub fn compute(
        best_bid: Decimal,
        best_ask: Decimal,
        tick_size: Decimal,
    ) -> Result<Self, BotError> {
        if best_bid <= Decimal::ZERO
            || best_ask <= Decimal::ZERO
            || best_bid >= best_ask
            || best_ask >= Decimal::ONE
            || tick_size <= Decimal::ZERO
        {
            return Err(BotError::InvalidAmount(
                "invalidexecutable quote for spread".to_owned(),
            ));
        }
        let spread = ExactDecimal::from_decimal(best_ask - best_bid);
        let bps_scale = ExactDecimal::from_u64(10_000);
        let abs_bps = spread
            .mul_exact(&bps_scale)
            .quantize(0, DecimalRounding::Ceiling)
            .to_decimal()?;
        let midpoint = ExactDecimal::from_decimal(best_bid + best_ask).div_quantize(
            &ExactDecimal::from_u64(2),
            18,
            DecimalRounding::HalfEven,
        )?;
        let rel_bps = spread
            .mul_exact(&bps_scale)
            .div_quantize(&midpoint, 0, DecimalRounding::Ceiling)?
            .to_decimal()?;
        let ticks = spread
            .div_quantize(
                &ExactDecimal::from_decimal(tick_size),
                0,
                DecimalRounding::Ceiling,
            )?
            .to_decimal()?;

        Ok(Self {
            absolute_bps: u64::try_from(abs_bps.mantissa() / 10i128.pow(abs_bps.scale()))
                .map_err(|_| BotError::Precision("spread abs_bps overflow".to_owned()))?,
            relative_bps: u64::try_from(rel_bps.mantissa() / 10i128.pow(rel_bps.scale()))
                .map_err(|_| BotError::Precision("spread rel_bps overflow".to_owned()))?,
            ticks: u64::try_from(ticks.mantissa() / 10i128.pow(ticks.scale()))
                .map_err(|_| BotError::Precision("spread ticks overflow".to_owned()))?,
        })
    }
}
