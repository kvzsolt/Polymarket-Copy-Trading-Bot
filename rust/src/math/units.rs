//! Canonical units, validated identifiers, and arbitrary-precision base-10 arithmetic.

use std::fmt;
use std::str::FromStr;

use num_bigint::{BigInt, Sign};
use num_integer::Integer;
use num_traits::{Signed, ToPrimitive, Zero};
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha3::{Digest, Keccak256};

use crate::error::BotError;

/// On-chain 6-decimal scale (`10^6`) shared by Polygon `pUSD` collateral and CTF outcome shares.
pub const MICRO_SCALE: u64 = 1_000_000;

/// Basis-point denominator (`10,000` bps = `100%`).
pub const BASIS_POINTS_PER_UNIT: Decimal = Decimal::from_parts(10_000, 0, 0, false, 0);

/// Maximum signed 63-bit micro-amount accepted by `CanonicalOrderPayload` (`2^63 - 1`).
pub const MAX_ORDER_MICRO_AMOUNT: u64 = i64::MAX as u64;

/// Rounding modes matching Python `decimal` (`ROUND_FLOOR`, `ROUND_CEILING`, `ROUND_DOWN`,
/// `ROUND_UP`, `ROUND_HALF_UP`, `ROUND_HALF_EVEN`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecimalRounding {
    Floor,
    Ceiling,
    Down,
    Up,
    HalfUp,
    HalfEven,
}

/// Order side (`BUY` = `0`, `SELL` = `1` in Polymarket EIP-712 `Order`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OrderSide {
    Buy,
    Sell,
}

impl OrderSide {
    #[inline]
    pub const fn as_eip712_u8(self) -> u8 {
        match self {
            Self::Buy => 0,
            Self::Sell => 1,
        }
    }

    #[inline]
    pub const fn as_wire_str(self) -> &'static str {
        match self {
            Self::Buy => "BUY",
            Self::Sell => "SELL",
        }
    }

    #[inline]
    pub const fn as_lower_str(self) -> &'static str {
        match self {
            Self::Buy => "buy",
            Self::Sell => "sell",
        }
    }

    #[inline]
    pub const fn opposite(self) -> Self {
        match self {
            Self::Buy => Self::Sell,
            Self::Sell => Self::Buy,
        }
    }
}

impl fmt::Display for OrderSide {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_wire_str())
    }
}

impl FromStr for OrderSide {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.eq_ignore_ascii_case("BUY") {
            Ok(Self::Buy)
        } else if s.eq_ignore_ascii_case("SELL") {
            Ok(Self::Sell)
        } else {
            Err(BotError::InvalidAmount(format!(
                "unsupported order side: {s}"
            )))
        }
    }
}

impl Serialize for OrderSide {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_wire_str())
    }
}

impl<'de> Deserialize<'de> for OrderSide {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::from_str(&raw).map_err(serde::de::Error::custom)
    }
}

/// Micro-USDC (`10^-6` pUSD) integer amount.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct MicroUsdc(pub u64);

impl MicroUsdc {
    pub const ZERO: Self = Self(0);

    pub fn new_order_leg(value: u64) -> Result<Self, BotError> {
        if value == 0 || value > MAX_ORDER_MICRO_AMOUNT {
            return Err(BotError::InvalidAmount(
                "maker/taker micro USDC must be in 1..=i64::MAX".to_owned(),
            ));
        }
        Ok(Self(value))
    }

    pub fn to_decimal(self) -> Decimal {
        Decimal::from(self.0) / Decimal::from(MICRO_SCALE)
    }

    pub fn from_decimal_trunc(value: Decimal) -> Result<Self, BotError> {
        if value.is_sign_negative() {
            return Err(BotError::InvalidAmount("negative USDC amount".to_owned()));
        }
        let scaled = (value * Decimal::from(MICRO_SCALE)).trunc();
        let units = scaled
            .to_u64()
            .ok_or_else(|| BotError::InvalidAmount("USDC micro overflow".to_owned()))?;
        Ok(Self(units))
    }
}

/// Micro-shares (`10^-6` CTF outcome token units) integer amount.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct MicroShares(pub u64);

impl MicroShares {
    pub const ZERO: Self = Self(0);

    pub fn new_order_leg(value: u64) -> Result<Self, BotError> {
        if value == 0 || value > MAX_ORDER_MICRO_AMOUNT {
            return Err(BotError::InvalidAmount(
                "maker/taker micro shares must be in 1..=i64::MAX".to_owned(),
            ));
        }
        Ok(Self(value))
    }

    pub fn to_decimal(self) -> Decimal {
        Decimal::from(self.0) / Decimal::from(MICRO_SCALE)
    }

    pub fn from_decimal_trunc(value: Decimal) -> Result<Self, BotError> {
        if value.is_sign_negative() {
            return Err(BotError::InvalidAmount("negative share amount".to_owned()));
        }
        let scaled = (value * Decimal::from(MICRO_SCALE)).trunc();
        let units = scaled
            .to_u64()
            .ok_or_else(|| BotError::InvalidAmount("share micro overflow".to_owned()))?;
        Ok(Self(units))
    }
}

/// Basis-point fee rate (`0..=10_000` for bounded rates, or up to `u128` for `uint96` builder field).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct FeeBps(pub u32);

impl FeeBps {
    pub const ZERO: Self = Self(0);

    pub fn new_bounded(bps: u32) -> Result<Self, BotError> {
        if bps > 10_000 {
            return Err(BotError::InvalidAmount("fee_bps exceeds 10_000".to_owned()));
        }
        Ok(Self(bps))
    }
}

/// Validated 20-byte EVM address with zero-allocation lowercase and EIP-55 checksum formatting.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EvmAddress([u8; 20]);

impl EvmAddress {
    pub const ZERO: Self = Self([0u8; 20]);

    #[inline]
    pub const fn from_bytes(bytes: [u8; 20]) -> Self {
        Self(bytes)
    }

    #[inline]
    pub const fn as_bytes(&self) -> &[u8; 20] {
        &self.0
    }

    #[inline]
    pub fn is_zero(&self) -> bool {
        self.0 == [0u8; 20]
    }

    pub fn to_lower_hex(&self) -> String {
        let mut out = String::with_capacity(42);
        out.push_str("0x");
        out.push_str(&hex::encode(self.0));
        out
    }

    /// Render EIP-55 mixed-case checksum address matching `Web3.to_checksum_address`.
    pub fn to_checksum_hex(&self) -> String {
        let lower = hex::encode(self.0);
        let digest = Keccak256::digest(lower.as_bytes());
        let mut out = String::with_capacity(42);
        out.push_str("0x");
        for (i, ch) in lower.bytes().enumerate() {
            let nibble = if i % 2 == 0 {
                digest[i / 2] >> 4
            } else {
                digest[i / 2] & 0x0f
            };
            if ch.is_ascii_alphabetic() && nibble >= 8 {
                out.push((ch - b'a' + b'A') as char);
            } else {
                out.push(ch as char);
            }
        }
        out
    }
}

impl fmt::Debug for EvmAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_lower_hex())
    }
}

impl fmt::Display for EvmAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_lower_hex())
    }
}

impl FromStr for EvmAddress {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let rest = s
            .strip_prefix("0x")
            .or_else(|| s.strip_prefix("0X"))
            .ok_or_else(|| BotError::InvalidAmount("evm address missing 0x prefix".to_owned()))?;
        if rest.len() != 40 {
            return Err(BotError::InvalidAmount(
                "evm address must have 40 hex chars".to_owned(),
            ));
        }
        let mut bytes = [0u8; 20];
        hex::decode_to_slice(rest, &mut bytes)
            .map_err(|_| BotError::InvalidAmount("evm address invalid hex".to_owned()))?;
        Ok(Self(bytes))
    }
}

impl Serialize for EvmAddress {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_lower_hex())
    }
}

impl<'de> Deserialize<'de> for EvmAddress {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::from_str(&raw).map_err(serde::de::Error::custom)
    }
}

/// Validated 32-byte value (`bytes32` order hash, condition ID, builder field, metadata).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Bytes32([u8; 32]);

impl Bytes32 {
    pub const ZERO: Self = Self([0u8; 32]);

    #[inline]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    #[inline]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    #[inline]
    pub fn is_zero(&self) -> bool {
        self.0 == [0u8; 32]
    }

    pub fn to_lower_hex(&self) -> String {
        let mut out = String::with_capacity(66);
        out.push_str("0x");
        out.push_str(&hex::encode(self.0));
        out
    }
}

impl fmt::Debug for Bytes32 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_lower_hex())
    }
}

impl fmt::Display for Bytes32 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_lower_hex())
    }
}

impl FromStr for Bytes32 {
    type Err = BotError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let rest = s
            .strip_prefix("0x")
            .or_else(|| s.strip_prefix("0X"))
            .ok_or_else(|| BotError::InvalidAmount("bytes32 missing 0x prefix".to_owned()))?;
        if rest.len() != 64 {
            return Err(BotError::InvalidAmount(
                "bytes32 must have 64 hex chars".to_owned(),
            ));
        }
        let mut bytes = [0u8; 32];
        hex::decode_to_slice(rest, &mut bytes)
            .map_err(|_| BotError::InvalidAmount("bytes32 invalid hex".to_owned()))?;
        Ok(Self(bytes))
    }
}

impl Serialize for Bytes32 {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_lower_hex())
    }
}

impl<'de> Deserialize<'de> for Bytes32 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::from_str(&raw).map_err(serde::de::Error::custom)
    }
}

/// Polymarket CTF market condition ID (`0x` + 64 hex).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ConditionId(pub Bytes32);

/// Polymarket `uint256` outcome token ID stored in canonical base-10 text (`0 | [1-9][0-9]*`, `< 2^256`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TokenId(String);

impl TokenId {
    pub fn parse(raw: &str) -> Result<Self, BotError> {
        if raw.is_empty() || raw.len() > 78 {
            return Err(BotError::InvalidAmount(
                "token_id length invalid".to_owned(),
            ));
        }
        if raw != "0" && (raw.starts_with('0') || !raw.bytes().all(|b| b.is_ascii_digit())) {
            return Err(BotError::InvalidAmount(
                "token_id must be canonical uint256 decimal text".to_owned(),
            ));
        }
        let val = BigInt::parse_bytes(raw.as_bytes(), 10)
            .ok_or_else(|| BotError::InvalidAmount("token_id invalid integer".to_owned()))?;
        let limit = BigInt::from(1u8) << 256;
        if val.is_negative() || val >= limit {
            return Err(BotError::InvalidAmount(
                "token_id exceeds uint256".to_owned(),
            ));
        }
        Ok(Self(raw.to_owned()))
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Encode token ID as big-endian 32-byte `uint256` word for EIP-712 / ABI hashing.
    pub fn to_be_bytes32(&self) -> Result<[u8; 32], BotError> {
        let val = BigInt::parse_bytes(self.0.as_bytes(), 10)
            .ok_or_else(|| BotError::InvalidAmount("token_id invalid integer".to_owned()))?;
        let (_, mag) = val.to_bytes_be();
        if mag.len() > 32 {
            return Err(BotError::InvalidAmount(
                "token_id exceeds 32 bytes".to_owned(),
            ));
        }
        let mut out = [0u8; 32];
        out[32 - mag.len()..].copy_from_slice(&mag);
        Ok(out)
    }
}

impl fmt::Display for TokenId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Arbitrary-precision base-10 decimal (`unscaled * 10^-scale`) used where Python switches to
/// `decimal.localcontext(prec=160)` / `prec=180` (`FeeReservationEngine`, `BuyFeeAmounts`,
/// `AccountRiskAdmission`, `NUMERIC(78, 38)` validation).
#[derive(Clone, Debug)]
pub struct ExactDecimal {
    unscaled: BigInt,
    scale: u32,
}

impl ExactDecimal {
    pub fn zero() -> Self {
        Self {
            unscaled: BigInt::zero(),
            scale: 0,
        }
    }

    pub fn from_decimal(value: Decimal) -> Self {
        Self {
            unscaled: BigInt::from(value.mantissa()),
            scale: value.scale(),
        }
    }

    pub fn from_u64(value: u64) -> Self {
        Self {
            unscaled: BigInt::from(value),
            scale: 0,
        }
    }

    /// Parse exact decimal string, rejecting `NaN`, `Inf`, empty strings, or `abs(exponent) > 100`.
    pub fn parse_str(raw: &str) -> Result<Self, BotError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed != raw || raw.len() > 160 {
            return Err(BotError::InvalidAmount("invalid decimal string".to_owned()));
        }
        let (neg, body) = if let Some(rest) = raw.strip_prefix('-') {
            (true, rest)
        } else if let Some(rest) = raw.strip_prefix('+') {
            (false, rest)
        } else {
            (false, raw)
        };
        let (mant_part, exp_part) = match body.split_once(['e', 'E']) {
            Some((m, e)) => (m, Some(e)),
            None => (body, None),
        };
        let exp: i32 = match exp_part {
            Some(e) => e
                .parse::<i32>()
                .map_err(|_| BotError::InvalidAmount("invalid decimal exponent".to_owned()))?,
            None => 0,
        };
        if exp.abs() > 100 {
            return Err(BotError::InvalidAmount(
                "decimal exponent out of bounds".to_owned(),
            ));
        }
        let (int_str, frac_str) = match mant_part.split_once('.') {
            Some((i, f)) => (i, f),
            None => (mant_part, ""),
        };
        if (int_str.is_empty() && frac_str.is_empty())
            || !int_str.bytes().all(|b| b.is_ascii_digit())
            || !frac_str.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(BotError::InvalidAmount(
                "malformed decimal digits".to_owned(),
            ));
        }
        let digits = format!("{int_str}{frac_str}");
        let mut unscaled = BigInt::parse_bytes(digits.as_bytes(), 10)
            .ok_or_else(|| BotError::InvalidAmount("decimal parse failed".to_owned()))?;
        if neg && !unscaled.is_zero() {
            unscaled = -unscaled;
        }
        let net_scale = (frac_str.len() as i32) - exp;
        if net_scale >= 0 {
            Ok(Self {
                unscaled,
                scale: net_scale as u32,
            })
        } else {
            let factor = BigInt::from(10u8).pow((-net_scale) as u32);
            Ok(Self {
                unscaled: unscaled * factor,
                scale: 0,
            })
        }
    }

    /// Validate Python `AccountRiskValues.amount` bounds (`abs <= 1e38`, `<= 78` significant digits,
    /// normalized scale <= 38, finite, non-negative or strictly positive).
    pub fn validate_risk_amount(&self, positive: bool) -> Result<(), BotError> {
        if self.unscaled.is_negative() || (positive && self.unscaled.is_zero()) {
            return Err(BotError::InvalidAmount(
                "risk amount sign/positivity check failed".to_owned(),
            ));
        }
        let norm = self.normalized();
        if norm.scale > 38 {
            return Err(BotError::InvalidAmount(
                "risk amount exceeds 38 fractional places".to_owned(),
            ));
        }
        let sig_digits = if norm.unscaled.is_zero() {
            1
        } else {
            norm.unscaled.magnitude().to_str_radix(10).len()
        };
        if sig_digits > 78 {
            return Err(BotError::InvalidAmount(
                "risk amount exceeds 78 significant digits".to_owned(),
            ));
        }
        let max_val = Self {
            unscaled: BigInt::from(10u8).pow(38),
            scale: 0,
        };
        if norm.abs().cmp_exact(&max_val).is_gt() {
            return Err(BotError::InvalidAmount(
                "risk amount exceeds 1e38".to_owned(),
            ));
        }
        Ok(())
    }

    pub fn is_zero(&self) -> bool {
        self.unscaled.is_zero()
    }

    pub fn is_negative(&self) -> bool {
        self.unscaled.is_negative()
    }

    pub fn is_positive(&self) -> bool {
        self.unscaled.is_positive()
    }

    pub fn abs(&self) -> Self {
        Self {
            unscaled: self.unscaled.abs(),
            scale: self.scale,
        }
    }

    pub fn normalized(&self) -> Self {
        if self.unscaled.is_zero() {
            return Self::zero();
        }
        let mut u = self.unscaled.clone();
        let mut s = self.scale;
        let ten = BigInt::from(10u8);
        while s > 0 {
            let (q, r) = u.div_rem(&ten);
            if r.is_zero() {
                u = q;
                s -= 1;
            } else {
                break;
            }
        }
        Self {
            unscaled: u,
            scale: s,
        }
    }

    fn align<'a>(&'a self, other: &'a Self) -> (BigInt, BigInt, u32) {
        if self.scale == other.scale {
            (self.unscaled.clone(), other.unscaled.clone(), self.scale)
        } else if self.scale > other.scale {
            let diff = self.scale - other.scale;
            (
                self.unscaled.clone(),
                &other.unscaled * BigInt::from(10u8).pow(diff),
                self.scale,
            )
        } else {
            let diff = other.scale - self.scale;
            (
                &self.unscaled * BigInt::from(10u8).pow(diff),
                other.unscaled.clone(),
                other.scale,
            )
        }
    }

    pub fn cmp_exact(&self, other: &Self) -> std::cmp::Ordering {
        let (a, b, _) = self.align(other);
        a.cmp(&b)
    }

    pub fn add_exact(&self, other: &Self) -> Self {
        let (a, b, scale) = self.align(other);
        Self {
            unscaled: a + b,
            scale,
        }
    }

    pub fn sub_exact(&self, other: &Self) -> Self {
        let (a, b, scale) = self.align(other);
        Self {
            unscaled: a - b,
            scale,
        }
    }

    pub fn mul_exact(&self, other: &Self) -> Self {
        Self {
            unscaled: &self.unscaled * &other.unscaled,
            scale: self.scale + other.scale,
        }
    }

    /// Exact rational division quantized to `decimals` fractional places using `rounding`.
    pub fn div_quantize(
        &self,
        rhs: &Self,
        decimals: u32,
        rounding: DecimalRounding,
    ) -> Result<Self, BotError> {
        if rhs.is_zero() {
            return Err(BotError::Precision("division by zero".to_owned()));
        }
        // We want (self.unscaled * 10^-self.scale) / (rhs.unscaled * 10^-rhs.scale) at 10^-decimals:
        // scaled_ratio = (self.unscaled * 10^(decimals + rhs.scale)) / (rhs.unscaled * 10^self.scale)
        let num_pow = decimals + rhs.scale;
        let den_pow = self.scale;
        let (num, den) = if num_pow >= den_pow {
            (
                &self.unscaled * BigInt::from(10u8).pow(num_pow - den_pow),
                rhs.unscaled.clone(),
            )
        } else {
            (
                self.unscaled.clone(),
                &rhs.unscaled * BigInt::from(10u8).pow(den_pow - num_pow),
            )
        };
        let q = div_round_bigint(&num, &den, rounding);
        Ok(Self {
            unscaled: q,
            scale: decimals,
        })
    }

    /// Quantize `self` to `decimals` fractional places using `rounding`.
    pub fn quantize(&self, decimals: u32, rounding: DecimalRounding) -> Self {
        if self.scale <= decimals {
            let diff = decimals - self.scale;
            return Self {
                unscaled: &self.unscaled * BigInt::from(10u8).pow(diff),
                scale: decimals,
            };
        }
        let drop = self.scale - decimals;
        let den = BigInt::from(10u8).pow(drop);
        Self {
            unscaled: div_round_bigint(&self.unscaled, &den, rounding),
            scale: decimals,
        }
    }

    /// Convert to `rust_decimal::Decimal` when representable within 96-bit mantissa & scale <= 28.
    pub fn to_decimal(&self) -> Result<Decimal, BotError> {
        let norm = self.normalized();
        if norm.scale <= 28
            && let Some(m) = norm.unscaled.to_i128()
            && let Ok(d) = Decimal::try_from_i128_with_scale(m, norm.scale)
        {
            return Ok(d);
        }
        Decimal::from_str_exact(&self.to_plain_string())
            .map_err(|_| BotError::Precision("value exceeds Decimal representation".to_owned()))
    }

    /// Format as canonical plain decimal string (`format(d, "f")` in Python, preserving scale).
    pub fn to_plain_string(&self) -> String {
        if self.unscaled.is_zero() {
            if self.scale == 0 {
                return "0".to_owned();
            }
            return format!("0.{}", "0".repeat(self.scale as usize));
        }
        let neg = self.unscaled.is_negative();
        let digits = self.unscaled.magnitude().to_str_radix(10);
        let scale = self.scale as usize;
        let body = if scale == 0 {
            digits
        } else if digits.len() <= scale {
            format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
        } else {
            let split = digits.len() - scale;
            format!("{}.{}", &digits[..split], &digits[split..])
        };
        if neg { format!("-{body}") } else { body }
    }

    /// Format normalized (stripping insignificant trailing fractional zeros, `"0"` for zero).
    pub fn to_normalized_string(&self) -> String {
        self.normalized().to_plain_string()
    }
}

impl PartialEq for ExactDecimal {
    fn eq(&self, other: &Self) -> bool {
        self.cmp_exact(other).is_eq()
    }
}

impl Eq for ExactDecimal {}

impl PartialOrd for ExactDecimal {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ExactDecimal {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.cmp_exact(other)
    }
}

impl fmt::Display for ExactDecimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_plain_string())
    }
}

/// Exact integer quotient `num / den` rounded according to `rounding`.
pub fn div_round_bigint(num: &BigInt, den: &BigInt, rounding: DecimalRounding) -> BigInt {
    if num.is_zero() {
        return BigInt::zero();
    }
    let result_neg = (num.sign() == Sign::Minus) ^ (den.sign() == Sign::Minus);
    let abs_num = num.abs();
    let abs_den = den.abs();
    let (mut q, r) = abs_num.div_rem(&abs_den);
    if !r.is_zero() {
        let twice_r: BigInt = &r << 1usize;
        let cmp_half = twice_r.cmp(&abs_den);
        let inc_mag = match rounding {
            DecimalRounding::Down => false,
            DecimalRounding::Up => true,
            DecimalRounding::Floor => result_neg,
            DecimalRounding::Ceiling => !result_neg,
            DecimalRounding::HalfUp => cmp_half.is_ge(),
            DecimalRounding::HalfEven => cmp_half.is_gt() || (cmp_half.is_eq() && q.is_odd()),
        };
        if inc_mag {
            q += 1u8;
        }
    }
    if result_neg && !q.is_zero() { -q } else { q }
}
