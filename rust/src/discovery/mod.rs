//! Leader profile for `pmcopy profile-leader`: 18 strategy features and 8 archetype rules.

use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Canonical decimal formatting:
/// strips exponents and trailing zeros; every zero renders as `"0"`.
#[must_use]
pub fn canonical_decimal(value: Decimal) -> String {
    if value.is_zero() {
        return "0".to_owned();
    }
    let normalized = value.normalize();
    let s = normalized.to_string();
    if s.contains('.') {
        s.trim_end_matches('0').trim_end_matches('.').to_owned()
    } else {
        s
    }
}

/// Canonical 18 feature keys computed by `StrategyProfiler` (`profile-leader`).
pub const STRATEGY_FEATURE_KEYS: [&str; 18] = [
    "trade_count_7d",
    "trade_count_30d",
    "median_notional_usdc",
    "avg_entry_price",
    "low_price_entry_ratio",
    "near_certainty_entry_ratio",
    "near_resolution_ratio",
    "crypto_fast_signal_ratio",
    "grouped_signal_ratio",
    "avg_hold_time_minutes",
    "maker_fill_ratio",
    "taker_fill_ratio",
    "win_rate_7d",
    "roi_7d",
    "pnl_30d_usdc",
    "max_drawdown_30d",
    "market_concentration_hhi",
    "near_max_exit_ratio",
];

/// Leader strategy archetype.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum StrategyArchetype {
    NoisyUncopyable,
    FastCryptoScalper,
    LowPriceLottery,
    NearCertaintySweeper,
    BalancedSwing,
    EventSpecialist,
}

impl StrategyArchetype {
    #[must_use]
    pub const fn is_copyable(self) -> bool {
        !matches!(self, Self::NoisyUncopyable)
    }
}

/// Historical trade row normalized for `StrategyProfiler`.
#[derive(Debug, Clone)]
pub struct ProfileTradeRow {
    pub timestamp_ms: i64,
    pub side: String, // "BUY" or "SELL"
    pub price: Decimal,
    pub notional_usdc: Decimal,
    pub condition_id: String,
    pub is_maker: Option<bool>,
}

/// Historical closed position row normalized for `StrategyProfiler`.
#[derive(Debug, Clone)]
pub struct ProfileClosedPositionRow {
    pub opened_at_ms: Option<i64>,
    pub closed_at_ms: i64,
    pub realized_pnl_usdc: Option<Decimal>,
    pub cost_basis_usdc: Option<Decimal>,
    pub exit_avg_price: Option<Decimal>,
}

/// Complete `profile-leader` result (`StrategyProfile`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaderStrategyProfile {
    pub wallet: String,
    pub lookback_days: u32,
    pub archetype: StrategyArchetype,
    pub copyable: bool,
    pub features: BTreeMap<String, Option<Decimal>>,
    pub notes: Vec<String>,
}

/// Computes all 18 canonical strategy features and classifies the leader into one of 6 archetypes (8 ordered rules).
#[derive(Debug, Clone, Copy, Default)]
pub struct StrategyProfiler;

impl StrategyProfiler {
    #[must_use]
    pub fn evaluate(
        &self,
        wallet: &str,
        now_ms: i64,
        trades: &[ProfileTradeRow],
        closed_positions: &[ProfileClosedPositionRow],
    ) -> LeaderStrategyProfile {
        self.evaluate_with_lookback(wallet, now_ms, 30, trades, closed_positions)
    }

    #[must_use]
    pub fn evaluate_with_lookback(
        &self,
        wallet: &str,
        now_ms: i64,
        lookback_days: u32,
        trades: &[ProfileTradeRow],
        closed_positions: &[ProfileClosedPositionRow],
    ) -> LeaderStrategyProfile {
        let effective_lookback = lookback_days.max(1);
        let cutoff_7d = now_ms - 7 * 86_400_000;
        let cutoff_30d = now_ms - 30 * 86_400_000;
        let cutoff_window = cutoff_30d.max(now_ms - i64::from(effective_lookback) * 86_400_000);

        let trades_30d: Vec<&ProfileTradeRow> = trades
            .iter()
            .filter(|t| t.timestamp_ms >= cutoff_window && t.timestamp_ms <= now_ms)
            .collect();
        let trades_7d_count = trades_30d
            .iter()
            .filter(|t| t.timestamp_ms >= cutoff_7d)
            .count();
        let trades_30d_count = trades_30d.len();

        let pos_notionals: Vec<Decimal> = trades_30d
            .iter()
            .map(|t| t.notional_usdc)
            .filter(|&n| n > Decimal::ZERO)
            .collect();
        let median_notional = median_decimal(&pos_notionals);

        let buy_prices: Vec<Decimal> = trades_30d
            .iter()
            .filter(|t| {
                is_buy_trade_side(&t.side) && t.price > Decimal::ZERO && t.price <= Decimal::ONE
            })
            .map(|t| t.price)
            .collect();
        let buy_total = Decimal::from(buy_prices.len());
        let avg_entry_price = if buy_prices.is_empty() {
            None
        } else {
            Some(buy_prices.iter().copied().sum::<Decimal>() / buy_total)
        };
        let low_price_entry_ratio = if buy_prices.is_empty() {
            Some(Decimal::ZERO)
        } else {
            let cnt = buy_prices
                .iter()
                .filter(|&&p| p < Decimal::new(10, 2))
                .count();
            Some(Decimal::from(cnt) / buy_total)
        };
        let near_certainty_entry_ratio = if buy_prices.is_empty() {
            Some(Decimal::ZERO)
        } else {
            let cnt = buy_prices
                .iter()
                .filter(|&&p| p >= Decimal::new(75, 2))
                .count();
            Some(Decimal::from(cnt) / buy_total)
        };
        let near_resolution_ratio = if buy_prices.is_empty() {
            Some(Decimal::ZERO)
        } else {
            let cnt = buy_prices
                .iter()
                .filter(|&&p| p >= Decimal::new(90, 2))
                .count();
            Some(Decimal::from(cnt) / buy_total)
        };

        let mut sorted_ts: Vec<i64> = trades_30d.iter().map(|t| t.timestamp_ms).collect();
        sorted_ts.sort_unstable();
        let (crypto_fast_signal_ratio, grouped_signal_ratio) = if sorted_ts.len() < 2 {
            (Some(Decimal::ZERO), Some(Decimal::ZERO))
        } else {
            let mut fast = 0_usize;
            let mut grouped = 0_usize;
            for idx in 0..sorted_ts.len() {
                let prev_gap = idx
                    .checked_sub(1)
                    .map(|p| sorted_ts[idx] - sorted_ts[p])
                    .unwrap_or(i64::MAX);
                let next_gap = sorted_ts
                    .get(idx + 1)
                    .map(|&n| n - sorted_ts[idx])
                    .unwrap_or(i64::MAX);
                let min_gap = prev_gap.min(next_gap);
                if min_gap <= 60_000 {
                    fast += 1;
                }
                if min_gap <= 5_000 {
                    grouped += 1;
                }
            }
            let denom = Decimal::from(sorted_ts.len());
            (
                Some(Decimal::from(fast) / denom),
                Some(Decimal::from(grouped) / denom),
            )
        };

        let resolved_makers: Vec<Option<bool>> =
            trades_30d.iter().map(|t| resolve_is_maker(t)).collect();
        let (maker_fill_ratio, taker_fill_ratio) = if trades_30d.is_empty() {
            (None, None)
        } else if resolved_makers.iter().all(Option::is_some) {
            let makers = resolved_makers.iter().filter(|&&m| m == Some(true)).count();
            let total = Decimal::from(trades_30d.len());
            let m_ratio = Decimal::from(makers) / total;
            (Some(m_ratio), Some(Decimal::ONE - m_ratio))
        } else {
            (None, None)
        };

        let hhi = if trades_30d.is_empty() {
            Some(Decimal::ZERO)
        } else {
            let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
            for t in &trades_30d {
                *counts.entry(t.condition_id.as_str()).or_insert(0) += 1;
            }
            let total = Decimal::from(trades_30d.len());
            let sum_sq: Decimal = counts
                .values()
                .map(|&c| {
                    let share = Decimal::from(c) / total;
                    share * share
                })
                .sum();
            Some(sum_sq)
        };

        let closed_30d: Vec<&ProfileClosedPositionRow> = closed_positions
            .iter()
            .filter(|c| c.closed_at_ms >= cutoff_window && c.closed_at_ms <= now_ms)
            .collect();
        let closed_7d: Vec<&ProfileClosedPositionRow> = closed_30d
            .iter()
            .copied()
            .filter(|c| c.closed_at_ms >= cutoff_7d)
            .collect();

        let hold_mins: Vec<Decimal> = closed_30d
            .iter()
            .filter_map(|c| {
                let opened = c.opened_at_ms?;
                if c.closed_at_ms >= opened {
                    Some(Decimal::from(c.closed_at_ms - opened) / Decimal::from(60_000))
                } else {
                    None
                }
            })
            .collect();
        let avg_hold_time_minutes = if hold_mins.is_empty() {
            None
        } else {
            Some(hold_mins.iter().copied().sum::<Decimal>() / Decimal::from(hold_mins.len()))
        };

        let win_rate_7d =
            if !closed_7d.is_empty() && closed_7d.iter().all(|c| c.realized_pnl_usdc.is_some()) {
                let wins = closed_7d
                    .iter()
                    .filter(|c| c.realized_pnl_usdc.unwrap_or(Decimal::ZERO) > Decimal::ZERO)
                    .count();
                Some(Decimal::from(wins) / Decimal::from(closed_7d.len()))
            } else {
                None
            };

        let roi_7d = if !closed_7d.is_empty()
            && closed_7d.iter().all(|c| {
                c.realized_pnl_usdc.is_some()
                    && c.cost_basis_usdc.is_some_and(|cb| cb > Decimal::ZERO)
            }) {
            let pnl_sum: Decimal = closed_7d.iter().filter_map(|c| c.realized_pnl_usdc).sum();
            let cost_sum: Decimal = closed_7d.iter().filter_map(|c| c.cost_basis_usdc).sum();
            Some(pnl_sum / cost_sum)
        } else {
            None
        };

        let all_30d_pnl_known =
            !closed_30d.is_empty() && closed_30d.iter().all(|c| c.realized_pnl_usdc.is_some());
        let pnl_30d_usdc = if all_30d_pnl_known {
            Some(closed_30d.iter().filter_map(|c| c.realized_pnl_usdc).sum())
        } else {
            None
        };

        let mut notes = Vec::new();
        // `max_drawdown_30d` returns `None` unless 100% of PnLs are known AND all close timestamps are strictly unique!
        let unique_close_ts: BTreeSet<i64> = closed_30d.iter().map(|c| c.closed_at_ms).collect();
        let max_drawdown_30d = if all_30d_pnl_known && unique_close_ts.len() == closed_30d.len() {
            let mut chronological = closed_30d.clone();
            chronological.sort_by_key(|c| c.closed_at_ms);
            let mut cum = Decimal::ZERO;
            let mut peak = Decimal::ZERO;
            let mut max_dd = Decimal::ZERO;
            for row in chronological {
                cum += row.realized_pnl_usdc.unwrap_or(Decimal::ZERO);
                if cum > peak {
                    peak = cum;
                }
                let dd = peak - cum;
                if dd > max_dd {
                    max_dd = dd;
                }
            }
            Some(max_dd)
        } else {
            if !closed_30d.is_empty() && unique_close_ts.len() != closed_30d.len() {
                notes
                    .push("max_drawdown_30d omitted due to non-unique close timestamps".to_owned());
            }
            None
        };

        // Divide `near_max_exit_ratio` by `exit_prices_count` (positive exit_avg_price rows), never `closed_30d.len()`!
        let mut exit_prices_count = 0_usize;
        let mut near_max_exits = 0_usize;
        for c in &closed_30d {
            if let Some(px) = c.exit_avg_price
                && px > Decimal::ZERO
            {
                exit_prices_count += 1;
                if px >= Decimal::new(95, 2) {
                    near_max_exits += 1;
                }
            }
        }
        let near_max_exit_ratio = if exit_prices_count == 0 {
            None
        } else {
            Some(Decimal::from(near_max_exits) / Decimal::from(exit_prices_count))
        };

        let mut features = BTreeMap::new();
        features.insert(
            "trade_count_7d".into(),
            Some(Decimal::from(trades_7d_count)),
        );
        features.insert(
            "trade_count_30d".into(),
            Some(Decimal::from(trades_30d_count)),
        );
        features.insert("median_notional_usdc".into(), median_notional);
        features.insert("avg_entry_price".into(), avg_entry_price);
        features.insert("low_price_entry_ratio".into(), low_price_entry_ratio);
        features.insert(
            "near_certainty_entry_ratio".into(),
            near_certainty_entry_ratio,
        );
        features.insert("near_resolution_ratio".into(), near_resolution_ratio);
        features.insert("crypto_fast_signal_ratio".into(), crypto_fast_signal_ratio);
        features.insert("grouped_signal_ratio".into(), grouped_signal_ratio);
        features.insert("avg_hold_time_minutes".into(), avg_hold_time_minutes);
        features.insert("maker_fill_ratio".into(), maker_fill_ratio);
        features.insert("taker_fill_ratio".into(), taker_fill_ratio);
        features.insert("win_rate_7d".into(), win_rate_7d);
        features.insert("roi_7d".into(), roi_7d);
        features.insert("pnl_30d_usdc".into(), pnl_30d_usdc);
        features.insert("max_drawdown_30d".into(), max_drawdown_30d);
        features.insert("market_concentration_hhi".into(), hhi);
        features.insert("near_max_exit_ratio".into(), near_max_exit_ratio);

        let (archetype, rationale) = Self::classify_archetype(
            trades_7d_count,
            trades_30d_count,
            hhi.unwrap_or(Decimal::ONE),
            avg_hold_time_minutes,
            crypto_fast_signal_ratio,
            grouped_signal_ratio,
            low_price_entry_ratio,
            near_certainty_entry_ratio,
            near_max_exit_ratio,
            win_rate_7d,
            roi_7d,
        );
        notes.insert(0, rationale.to_owned());

        LeaderStrategyProfile {
            wallet: wallet.to_ascii_lowercase(),
            lookback_days: effective_lookback,
            archetype,
            copyable: archetype.is_copyable(),
            features,
            notes,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn classify_archetype(
        trade_count_7d: usize,
        trade_count_30d: usize,
        hhi: Decimal,
        avg_hold: Option<Decimal>,
        crypto_fast_ratio: Option<Decimal>,
        grouped_ratio: Option<Decimal>,
        low_price_ratio: Option<Decimal>,
        near_certainty_ratio: Option<Decimal>,
        near_max_exit_ratio: Option<Decimal>,
        win_rate_7d: Option<Decimal>,
        roi_7d: Option<Decimal>,
    ) -> (StrategyArchetype, &'static str) {
        // Strict ordered rules 1..=8.
        if trade_count_30d < 5 {
            return (
                StrategyArchetype::NoisyUncopyable,
                "too few trades in lookback (<5) for reliable profiling",
            );
        }
        if hhi >= Decimal::new(80, 2) && trade_count_30d < 15 {
            return (
                StrategyArchetype::NoisyUncopyable,
                "extreme single-market concentration with low trade count",
            );
        }
        if let Some(hold) = avg_hold
            && hold >= Decimal::ZERO
            && hold <= Decimal::from(30)
            && crypto_fast_ratio.is_some_and(|r| r >= Decimal::new(40, 2))
            && trade_count_7d >= 10
            && grouped_ratio.is_some_and(|r| r >= Decimal::new(30, 2))
        {
            return (
                StrategyArchetype::FastCryptoScalper,
                "sub-30min holds + tight trade clusters + high 7d trade count",
            );
        }
        if low_price_ratio.is_some_and(|r| r >= Decimal::new(60, 2)) {
            return (
                StrategyArchetype::LowPriceLottery,
                "majority of entries at price < 0.10 (lottery-style)",
            );
        }
        if near_certainty_ratio.is_some_and(|r| r >= Decimal::new(55, 2))
            && near_max_exit_ratio.is_some_and(|r| r >= Decimal::new(30, 2))
        {
            return (
                StrategyArchetype::NearCertaintySweeper,
                "entries clustered near certainty with near-max exits",
            );
        }
        if trade_count_30d >= 10
            && hhi >= Decimal::new(35, 2)
            && hhi <= Decimal::new(75, 2)
            && win_rate_7d.is_some_and(|w| w >= Decimal::new(45, 2))
            && roi_7d.is_some_and(|r| r >= Decimal::new(-5, 2))
        {
            return (
                StrategyArchetype::BalancedSwing,
                "balanced activity with positive recent edge",
            );
        }
        if hhi >= Decimal::new(25, 2)
            && hhi <= Decimal::new(70, 2)
            && trade_count_30d >= 10
            && avg_hold.is_some_and(|h| h > Decimal::from(60))
        {
            return (
                StrategyArchetype::EventSpecialist,
                "moderate market concentration with multi-hour holds",
            );
        }
        (
            StrategyArchetype::NoisyUncopyable,
            "no clear archetype signature; recommend manual review",
        )
    }
}

fn is_buy_trade_side(side: &str) -> bool {
    let norm = side.trim();
    norm.eq_ignore_ascii_case("BUY")
        || norm.eq_ignore_ascii_case("MAKER_BUY")
        || norm.eq_ignore_ascii_case("TAKER_BUY")
}

fn resolve_is_maker(row: &ProfileTradeRow) -> Option<bool> {
    if let Some(explicit) = row.is_maker {
        return Some(explicit);
    }
    let norm = row.side.trim();
    if norm.eq_ignore_ascii_case("MAKER_BUY")
        || norm.eq_ignore_ascii_case("MAKER_SELL")
        || norm.eq_ignore_ascii_case("MAKER")
    {
        return Some(true);
    }
    if norm.eq_ignore_ascii_case("TAKER_BUY")
        || norm.eq_ignore_ascii_case("TAKER_SELL")
        || norm.eq_ignore_ascii_case("TAKER")
    {
        return Some(false);
    }
    None
}

fn median_decimal(values: &[Decimal]) -> Option<Decimal> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort();
    let mid = sorted.len() / 2;
    if sorted.len() % 2 == 1 {
        Some(sorted[mid])
    } else {
        Some((sorted[mid - 1] + sorted[mid]) / Decimal::from(2))
    }
}
