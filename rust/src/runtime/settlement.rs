//! Closes the positions of resolved markets.
//!
//! Without this a market that ended keeps its lots open for good: they count against every limit,
//! have no price any more, and a position that lost everything is never seen as a loss.

use std::sync::Arc;

use rust_decimal::Decimal;
use serde_json::json;
use sqlx::postgres::PgPool;

use crate::adapters::polymarket::gamma::PolymarketGammaClient;
use crate::error::BotResult;
use crate::storage::postgres::position_ledger::PositionLedger;
use crate::telemetry::{TelemetryEventType, TelemetryHub};

/// Settle every position of `user_id` whose market is resolved and return how many there were.
///
/// `credited` is true for a paper account, where the payout is cash at once.
///
/// # Errors
/// Returns an error when the market catalogue or the database does not answer. What was settled
/// before stays settled, and the next call goes on with the rest.
pub async fn settle_resolved_positions(
    pool: &PgPool,
    gamma: &PolymarketGammaClient,
    telemetry: &Arc<TelemetryHub>,
    user_id: &str,
    credited: bool,
) -> BotResult<usize> {
    let markets = PositionLedger::unsettled_markets(pool, user_id).await?;
    if markets.is_empty() {
        return Ok(0);
    }
    let mut settled = 0;
    for outcome in gamma.resolved_payouts(&markets).await? {
        let (condition_id, token_id) = (&outcome.condition_id, &outcome.token_id);
        let Some(settlement) = PositionLedger::settle(
            pool,
            user_id,
            condition_id,
            token_id,
            outcome.payout,
            credited,
        )
        .await?
        else {
            continue;
        };
        settled += 1;
        let to_redeem = !credited && outcome.payout > Decimal::ZERO;
        tracing::info!(
            condition_id, token_id, payout = %outcome.payout, shares = %settlement.shares,
            realized_usdc = %settlement.realized_usdc, to_redeem,
            "market resolved, position closed"
        );
        telemetry.emit(
            TelemetryEventType::PositionClosed,
            "settlement",
            json!({
                "condition_id": condition_id,
                "token_id": token_id,
                "payout": outcome.payout.to_string(),
                "shares": settlement.shares.to_string(),
                "realized_usdc": settlement.realized_usdc.to_string(),
                "to_redeem": to_redeem,
            }),
        );
    }
    Ok(settled)
}
