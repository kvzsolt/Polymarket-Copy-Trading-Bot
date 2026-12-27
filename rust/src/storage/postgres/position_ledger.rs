//! What the bot bought for whom, and what happened to it: settlement of resolved markets, the
//! shares each task still owns, its spending, and the cash of a paper account.
//!
//! `copy_task_risk_lots` has one row for every filled copy buy. It is the only record of which
//! task a share belongs to, so everything here that concerns a task is read from it.

use std::str::FromStr;

use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use sqlx::postgres::{PgConnection, PgPool, PgRow};
use sqlx::{Connection, Row};
use uuid::Uuid;

use crate::error::{BotError, BotResult};
use crate::storage::postgres::locks_and_repos::PostgresAccountFinancialLock;

fn storage(context: &'static str) -> impl Fn(sqlx::Error) -> BotError {
    move |error| BotError::Storage(format!("{context}: {error}"))
}

/// Read a `numeric` column that the query rounded and cast to text.
fn decimal(row: &PgRow, column: &str) -> BotResult<Decimal> {
    let text: String = row.try_get(column).map_err(storage("read amount"))?;
    Decimal::from_str(&text)
        .map_err(|error| BotError::Storage(format!("{column} is not an amount: {error}")))
}

/// A position whose market paid out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settlement {
    pub shares: Decimal,
    pub realized_usdc: Decimal,
}

/// What a task has spent so far, buys in flight included.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskSpending {
    pub total_usdc: Decimal,
    /// Within the last 24 hours.
    pub daily_usdc: Decimal,
    pub market_usdc: Decimal,
    pub entered_market: bool,
    /// Any task of the account entered the market, or the wallet holds a position in it.
    pub account_in_market: bool,
    pub last_entry_at: Option<DateTime<Utc>>,
    pub last_market_entry_at: Option<DateTime<Utc>>,
}

/// What a task holds in one market.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskHoldings {
    /// Token, shares and what they cost.
    pub outcomes: Vec<(String, Decimal, Decimal)>,
    pub open_buys_usdc: Decimal,
}

/// Add `realized_usdc` to the profit and loss of today and to the fill it comes from.
pub async fn record_realized_pnl(
    conn: &mut PgConnection,
    user_id: &str,
    fill_id: i64,
    realized_usdc: Decimal,
) -> BotResult<()> {
    sqlx::query(
        "UPDATE fills
         SET fill_json = COALESCE(fill_json, '{}'::jsonb)
                         || jsonb_build_object('realized_pnl_usdc', $2::text)
         WHERE id = $1",
    )
    .bind(fill_id)
    .bind(realized_usdc.to_string())
    .execute(&mut *conn)
    .await
    .map_err(storage("record realized profit of a fill"))?;

    let account: Option<Uuid> = sqlx::query_scalar(
        "SELECT canonical_account_id FROM trade_accounts WHERE financial_scope = $1 LIMIT 1",
    )
    .bind(user_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(storage("look up account of a fill"))?;
    let Some(account) = account else {
        return Ok(());
    };
    let revision: i64 = sqlx::query_scalar(
        "SELECT COALESCE((SELECT revision FROM trade_account_financial_state
                          WHERE canonical_account_id = $1), 1)",
    )
    .bind(account)
    .fetch_one(&mut *conn)
    .await
    .map_err(storage("read financial revision"))?;
    sqlx::query(
        "INSERT INTO trade_account_loss_days (
             canonical_account_id, recognition_day, realized_net, financial_revision
         ) VALUES ($1, CURRENT_DATE, $2::numeric, $3)
         ON CONFLICT (canonical_account_id, recognition_day) DO UPDATE
            SET realized_net = trade_account_loss_days.realized_net + EXCLUDED.realized_net,
                financial_revision = GREATEST(trade_account_loss_days.financial_revision, EXCLUDED.financial_revision)",
    )
    .bind(account)
    .bind(realized_usdc.to_string())
    .bind(revision.max(1))
    .execute(&mut *conn)
    .await
    .map_err(storage("record realized profit of the day"))?;
    Ok(())
}

/// Whether an order of `user_id` can still change its position or cash: in one outcome, or in any.
pub async fn has_open_orders(
    conn: &mut PgConnection,
    user_id: &str,
    token_id: Option<&str>,
) -> BotResult<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM orders
             WHERE LOWER(user_id) = LOWER($1)
               AND ($2::text IS NULL OR request_json->>'token_id' = $2)
               AND status NOT IN (
                   'filled', 'filled_reconciled', 'trade_confirmed', 'confirmed',
                   'cancelled', 'canceled', 'expired', 'rejected',
                   'confirmed_absent', 'auto_released_ambiguous',
                   'terminal_failed', 'submission_failed'
               )
         ) OR EXISTS (
             SELECT 1 FROM order_reservations
             WHERE user_id = $1 AND status = 'active' AND ($2::text IS NULL OR token_id = $2)
         )",
    )
    .bind(user_id)
    .bind(token_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(storage("look for open orders"))
}

/// Close the oldest lots of an outcome until no more than the shares of the position are left.
///
/// A position also shrinks outside this bot: the user sells or redeems it on the website.
pub async fn trim_lots_to_positions(conn: &mut PgConnection, user_id: &str) -> BotResult<u64> {
    sqlx::query(
        "WITH open_lots AS (
             SELECT l.lot_id, l.remaining_shares,
                    COALESCE(SUM(l.remaining_shares) OVER (
                        PARTITION BY l.market_id, l.outcome_id
                        ORDER BY l.opened_at DESC, l.lot_id DESC
                        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                    ), 0) AS newer_shares,
                    COALESCE((
                        SELECT ABS(p.size_tokens::numeric) FROM positions p
                        WHERE p.user_id = $1 AND p.condition_id = l.market_id
                          AND p.token_id = l.outcome_id
                    ), 0) AS held
             FROM copy_task_risk_lots l
             WHERE l.follower_account = $1 AND l.status = 'open'
         ), kept AS (
             SELECT lot_id, remaining_shares,
                    LEAST(remaining_shares, GREATEST(held - newer_shares, 0)) AS keep
             FROM open_lots
         )
         UPDATE copy_task_risk_lots l
         SET remaining_shares = CASE WHEN k.keep > 0.01 THEN k.keep ELSE 0 END,
             status = CASE WHEN k.keep > 0.01 THEN 'open' ELSE 'closed' END,
             closed_at = CASE WHEN k.keep > 0.01 THEN NULL ELSE NOW() END,
             updated_at = NOW(),
             version = l.version + 1
         FROM kept k
         WHERE l.lot_id = k.lot_id AND k.remaining_shares - k.keep > 0.01",
    )
    .bind(user_id)
    .execute(&mut *conn)
    .await
    .map(|done| done.rows_affected())
    .map_err(storage("trim lots to the positions"))
}

/// Settlement, spending and ownership of copied positions.
#[derive(Debug, Clone, Copy, Default)]
pub struct PositionLedger;

impl PositionLedger {
    /// Markets in which the account still has an unsettled position or an open lot.
    pub async fn unsettled_markets(pool: &PgPool, user_id: &str) -> BotResult<Vec<String>> {
        sqlx::query_scalar(
            "SELECT condition_id FROM positions
             WHERE user_id = $1 AND ABS(size_tokens::numeric) > 0.000001
               AND lifecycle <> 'settled'
             UNION
             SELECT market_id FROM copy_task_risk_lots
             WHERE follower_account = $1 AND status = 'open'",
        )
        .bind(user_id)
        .fetch_all(pool)
        .await
        .map_err(storage("list unsettled markets"))
    }

    /// Close a position whose market resolved: its lots end, and the profit or loss counts today.
    ///
    /// `credited` says that the payout is cash from now on, as in a paper account. In a live one
    /// the shares stay in the wallet at their final value until they are redeemed. Returns `None`
    /// when there is nothing to settle, it was settled before, or an order in the outcome has no
    /// final result yet: an outcome is paid out once, so all its fills have to be booked first.
    pub async fn settle(
        pool: &PgPool,
        user_id: &str,
        condition_id: &str,
        token_id: &str,
        payout: Decimal,
        credited: bool,
    ) -> BotResult<Option<Settlement>> {
        let mut conn = pool.acquire().await.map_err(storage("settle position"))?;
        let mut tx = conn.begin().await.map_err(storage("settle position"))?;
        PostgresAccountFinancialLock::acquire(&mut tx, user_id).await?;
        if has_open_orders(&mut tx, user_id, Some(token_id)).await? {
            return Ok(None);
        }
        // A position redeemed elsewhere is already gone; then its lots tell size and price.
        let row = sqlx::query(
            "WITH held AS (
                 SELECT ABS(size_tokens::numeric) AS shares,
                        COALESCE(NULLIF(avg_entry_price, '')::numeric, 0) AS entry, leader_id
                 FROM positions
                 WHERE user_id = $1 AND condition_id = $2 AND token_id = $3
                   AND lifecycle <> 'settled' AND ABS(size_tokens::numeric) > 0.000001
             ), lots AS (
                 SELECT SUM(remaining_shares) AS shares,
                        SUM(remaining_shares * entry_price) / SUM(remaining_shares) AS entry,
                        MAX(leader_wallet) AS leader_id
                 FROM copy_task_risk_lots
                 WHERE follower_account = $1 AND market_id = $2 AND outcome_id = $3
                   AND status = 'open'
                 HAVING SUM(remaining_shares) > 0
             )
             SELECT ROUND(shares, 12)::text AS shares, ROUND(entry, 12)::text AS entry, leader_id
             FROM (
                 SELECT shares, entry, leader_id FROM held
                 UNION ALL
                 SELECT shares, entry, leader_id FROM lots
                 WHERE NOT EXISTS (SELECT 1 FROM held)
             ) position",
        )
        .bind(user_id)
        .bind(condition_id)
        .bind(token_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(storage("read position to settle"))?;
        let Some(row) = row else {
            return Ok(None);
        };
        let shares = decimal(&row, "shares")?;
        let entry = decimal(&row, "entry")?;
        let leader: Option<String> = row.get("leader_id");
        let realized_usdc = (shares * (payout - entry)).round_dp(6);

        let fill_id: Option<i64> = sqlx::query_scalar(
            "INSERT INTO fills (
                 user_id, leader_id, order_id, condition_id, token_id, side,
                 size_tokens, price, fee, fill_ts, fill_json, dedup_key, fee_evidence_known, fee_currency
             ) VALUES ($1, $2, 'settlement', $3, $4, 'SETTLEMENT', $5, $6, '0', $7, '{}'::jsonb, $4, true, 'pUSD')
             ON CONFLICT (user_id, order_id, condition_id, side, dedup_key) WHERE dedup_key IS NOT NULL
             DO NOTHING
             RETURNING id",
        )
        .bind(user_id)
        .bind(leader)
        .bind(condition_id)
        .bind(token_id)
        .bind(shares.normalize().to_string())
        .bind(payout.normalize().to_string())
        .bind(Utc::now().timestamp())
        .fetch_optional(&mut *tx)
        .await
        .map_err(storage("record settlement"))?;
        if let Some(fill_id) = fill_id {
            record_realized_pnl(&mut tx, user_id, fill_id, realized_usdc).await?;
        }
        sqlx::query(
            "UPDATE positions
             SET lifecycle = 'settled', settlement_price = $4, updated_at = NOW(),
                 size_tokens = CASE WHEN $5 THEN '0' ELSE size_tokens END
             WHERE user_id = $1 AND condition_id = $2 AND token_id = $3",
        )
        .bind(user_id)
        .bind(condition_id)
        .bind(token_id)
        .bind(payout.normalize().to_string())
        .bind(credited)
        .execute(&mut *tx)
        .await
        .map_err(storage("mark position settled"))?;
        sqlx::query(
            "UPDATE copy_task_risk_lots
             SET remaining_shares = 0, status = 'closed', closed_at = NOW(), updated_at = NOW(),
                 pending_exits = '[]'::jsonb, version = version + 1
             WHERE follower_account = $1 AND market_id = $2 AND outcome_id = $3
               AND status = 'open'",
        )
        .bind(user_id)
        .bind(condition_id)
        .bind(token_id)
        .execute(&mut *tx)
        .await
        .map_err(storage("close lots of a settled position"))?;
        tx.commit().await.map_err(storage("settle position"))?;
        Ok(fill_id.map(|_| Settlement {
            shares,
            realized_usdc,
        }))
    }

    /// Shares of an outcome that `task_id` bought and did not sell yet.
    pub async fn task_shares(
        pool: &PgPool,
        user_id: &str,
        task_id: &str,
        condition_id: &str,
        token_id: &str,
    ) -> BotResult<Decimal> {
        let row = sqlx::query(
            "SELECT ROUND(COALESCE(SUM(remaining_shares), 0), 12)::text AS shares
             FROM copy_task_risk_lots
             WHERE follower_account = $1 AND task_id = $2 AND market_id = $3 AND outcome_id = $4
               AND status = 'open'",
        )
        .bind(user_id)
        .bind(task_id)
        .bind(condition_id)
        .bind(token_id)
        .fetch_one(pool)
        .await
        .map_err(storage("read shares of a task"))?;
        decimal(&row, "shares")
    }

    /// What `task_id` holds in a market: shares and cost per outcome, and the money in open buys.
    pub async fn task_holdings(
        pool: &PgPool,
        user_id: &str,
        task_id: &str,
        condition_id: &str,
    ) -> BotResult<TaskHoldings> {
        let rows = sqlx::query(
            "SELECT outcome_id, ROUND(SUM(remaining_shares), 12)::text AS shares,
                    ROUND(SUM(remaining_shares * entry_price), 12)::text AS cost
             FROM copy_task_risk_lots
             WHERE follower_account = $1 AND task_id = $2 AND market_id = $3 AND status = 'open'
             GROUP BY outcome_id
             UNION ALL
             SELECT NULL, '0', ROUND(COALESCE(SUM(reserved_usdc::numeric), 0), 12)::text
             FROM order_reservations
             WHERE user_id = $1 AND metadata_json->>'task_id' = $2 AND condition_id = $3
               AND side = 'BUY' AND status = 'active'",
        )
        .bind(user_id)
        .bind(task_id)
        .bind(condition_id)
        .fetch_all(pool)
        .await
        .map_err(storage("read holdings of a task"))?;
        let mut holdings = TaskHoldings::default();
        for row in rows {
            let cost = decimal(&row, "cost")?;
            match row.get::<Option<String>, _>("outcome_id") {
                Some(token_id) => {
                    let shares = decimal(&row, "shares")?;
                    holdings.outcomes.push((token_id, shares, cost));
                }
                None => holdings.open_buys_usdc = cost,
            }
        }
        Ok(holdings)
    }

    /// What `task_id` spent in total, in the last 24 hours and in one market.
    pub async fn task_spending(
        pool: &PgPool,
        user_id: &str,
        task_id: &str,
        condition_id: &str,
        now: DateTime<Utc>,
    ) -> BotResult<TaskSpending> {
        let row = sqlx::query(
            "WITH buys AS (
                 SELECT task_id, market_id, original_shares * entry_price AS usdc, opened_at AS at
                 FROM copy_task_risk_lots
                 WHERE follower_account = $1
                 UNION ALL
                 SELECT metadata_json->>'task_id', condition_id, reserved_usdc::numeric,
                        to_timestamp(created_at)
                 FROM order_reservations
                 WHERE user_id = $1 AND side = 'BUY' AND status = 'active'
             )
             SELECT
                 ROUND(COALESCE(SUM(usdc) FILTER (WHERE task_id = $2), 0), 12)::text AS total,
                 ROUND(COALESCE(SUM(usdc) FILTER (WHERE task_id = $2 AND at >= $4), 0), 12)::text AS daily,
                 ROUND(COALESCE(SUM(usdc) FILTER (WHERE task_id = $2 AND market_id = $3), 0), 12)::text AS market,
                 COALESCE(BOOL_OR(task_id = $2 AND market_id = $3), false) AS entered_market,
                 COALESCE(BOOL_OR(market_id = $3), false) OR EXISTS (
                     SELECT 1 FROM positions
                     WHERE user_id = $1 AND condition_id = $3
                       AND ABS(size_tokens::numeric) > 0.000001
                 ) AS account_in_market,
                 MAX(at) FILTER (WHERE task_id = $2) AS last_entry_at,
                 MAX(at) FILTER (WHERE task_id = $2 AND market_id = $3) AS last_market_entry_at
             FROM buys",
        )
        .bind(user_id)
        .bind(task_id)
        .bind(condition_id)
        .bind(now - Duration::hours(24))
        .fetch_one(pool)
        .await
        .map_err(storage("read spending of a task"))?;
        Ok(TaskSpending {
            total_usdc: decimal(&row, "total")?,
            daily_usdc: decimal(&row, "daily")?,
            market_usdc: decimal(&row, "market")?,
            entered_market: row.get("entered_market"),
            account_in_market: row.get("account_in_market"),
            last_entry_at: row.get("last_entry_at"),
            last_market_entry_at: row.get("last_market_entry_at"),
        })
    }

    /// Cash of a paper account: what it started with, its trades and the payouts of its markets.
    pub async fn paper_cash(pool: &PgPool, user_id: &str, bankroll: Decimal) -> BotResult<Decimal> {
        let row = sqlx::query(
            "SELECT ROUND(COALESCE(SUM(
                 CASE WHEN UPPER(side) = 'BUY' THEN -1 ELSE 1 END
                     * ABS(size_tokens::numeric) * COALESCE(NULLIF(price, '')::numeric, 0)
                 - COALESCE(NULLIF(fee, '')::numeric, 0)
             ), 0), 12)::text AS traded
             FROM fills WHERE user_id = $1",
        )
        .bind(user_id)
        .fetch_one(pool)
        .await
        .map_err(storage("read paper cash"))?;
        Ok((bankroll + decimal(&row, "traded")?).max(Decimal::ZERO))
    }
}
