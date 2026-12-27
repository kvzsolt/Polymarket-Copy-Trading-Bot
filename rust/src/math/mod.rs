//! Exact financial arithmetic, micro-unit newtypes, arbitrary-tick quantization,
//! and Polymarket CLOB order amount construction.

pub mod precision;
pub mod tick;
pub mod units;

pub use precision::{
    MinimumOrderPolicy, RawOrderAmounts, SizedOrder, polymarket_raw_amounts, size_buy_order,
    size_sell_order,
};
pub use tick::{
    BookSpreadMetrics, HardPriceBound, LeaderPriceBand, SpreadMode, TickRounding, TickSize,
    quantize_price_to_tick,
};
pub use units::{
    BASIS_POINTS_PER_UNIT, Bytes32, ConditionId, DecimalRounding, EvmAddress, ExactDecimal, FeeBps,
    MICRO_SCALE, MicroShares, MicroUsdc, OrderSide, TokenId,
};
