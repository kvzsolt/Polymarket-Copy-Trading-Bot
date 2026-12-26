//! Durable PostgreSQL repositories for financial safety gates:
//! - `TradingAccountControlRepo` (`trading_account_control` per-account live enable/pause)
//! - `AccountLossStateRepo` (`trade_account_loss_state`, `trade_account_loss_resets`, `NewBuyLossAuthority`)
//! - `RiskLotsRepo` (`copy_task_risk_lots`, `copy_task_protective_exit_fill_ledger`)
//! - `ReentryLocksRepo` (`market_reentry_locks`)
//! - `AccountExposureRepo` (live positions, cash observations, exposure sums, daily realized PnL)

use std::str::FromStr;

use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgConnection, PgPool};
use sqlx::{Acquire, Row};
use uuid::Uuid;

use crate::error::{BotError, BotResult};
use crate::policy::protective::{FillRiskLot, ProtectiveRiskPolicy};
use crate::risk::{AccountLossPolicy, AccountLossState, NewBuyLossAuthority};
use crate::storage::postgres::locks_and_repos::PostgresAccountFinancialLock;
use crate::storage::postgres::position_ledger::has_open_orders;

fn parse_dec(raw: &str) -> Decimal {
    Decimal::from_str_exact(raw.trim())
        .or_else(|_| Decimal::from_str(raw.trim()))
        .unwrap_or(Decimal::ZERO)
}

/// Persisted `trading_account_control` row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TradingAccountControlRow {
    pub follower_account: String,
    pub enabled: bool,
    pub generation: i64,
    pub reason: String,
    pub updated_by: String,
}

/// Repository for per-account `trading_account_control` enable/pause gates.
#[derive(Debug, Clone, Copy, Default)]
pub struct TradingAccountControlRepo;

impl TradingAccountControlRepo {
    /// Ensure a `trading_account_control` row exists (paused by default).
    pub async fn provision_paused(
        pool: &PgPool,
        follower_account: &str,
        updated_by: &str,
    ) -> BotResult<()> {
        let acct = follower_account.trim();
        if acct.is_empty() {
            return Err(BotError::Validation(
                "follower_account must be non-empty".into(),
            ));
        }
        sqlx::query(
            "INSERT INTO trading_account_control (follower_account, enabled, generation, reason, updated_at, updated_by)
             VALUES ($1, false, 1, 'initially_paused', NOW(), $2)
             ON CONFLICT (follower_account) DO NOTHING",
        )
        .bind(acct)
        .bind(updated_by)
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("provision_paused account control failed: {e}")))?;
        Ok(())
    }

    pub async fn get(
        pool: &PgPool,
        follower_account: &str,
    ) -> BotResult<Option<TradingAccountControlRow>> {
        let row_opt = sqlx::query(
            "SELECT follower_account, enabled, generation, reason, updated_by
             FROM trading_account_control
             WHERE follower_account = $1",
        )
        .bind(follower_account.trim())
        .fetch_optional(pool)
        .await
        .map_err(|e| BotError::Storage(format!("get trading_account_control failed: {e}")))?;

        Ok(row_opt.map(|r| TradingAccountControlRow {
            follower_account: r.get("follower_account"),
            enabled: r.get("enabled"),
            generation: r.get("generation"),
            reason: r.get("reason"),
            updated_by: r.get("updated_by"),
        }))
    }

    /// Returns `true` strictly when a `trading_account_control` row exists AND `enabled == true`.
    pub async fn is_enabled(pool: &PgPool, follower_account: &str) -> BotResult<bool> {
        let enabled_opt: Option<bool> = sqlx::query_scalar(
            "SELECT enabled FROM trading_account_control WHERE follower_account = $1",
        )
        .bind(follower_account.trim())
        .fetch_optional(pool)
        .await
        .map_err(|e| BotError::Storage(format!("check trading_account_control failed: {e}")))?;
        Ok(enabled_opt.unwrap_or(false))
    }

    /// Enable or pause `follower_account`, advancing `generation = generation + 1`.
    pub async fn set_enabled(
        pool: &PgPool,
        follower_account: &str,
        enabled: bool,
        reason: &str,
        updated_by: &str,
    ) -> BotResult<TradingAccountControlRow> {
        let acct = follower_account.trim();
        if acct.is_empty() {
            return Err(BotError::Validation(
                "follower_account must be non-empty".into(),
            ));
        }
        let safe_reason = if reason.trim().is_empty() {
            if enabled { "enabled" } else { "paused" }
        } else {
            reason.trim()
        };
        let row = sqlx::query(
            "INSERT INTO trading_account_control (follower_account, enabled, generation, reason, updated_at, updated_by)
             VALUES ($1, $2, 1, $3, NOW(), $4)
             ON CONFLICT (follower_account) DO UPDATE SET
                 enabled = EXCLUDED.enabled,
                 generation = trading_account_control.generation + 1,
                 reason = EXCLUDED.reason,
                 updated_at = NOW(),
                 updated_by = EXCLUDED.updated_by
             RETURNING follower_account, enabled, generation, reason, updated_by",
        )
        .bind(acct)
        .bind(enabled)
        .bind(safe_reason)
        .bind(updated_by)
        .fetch_one(pool)
        .await
        .map_err(|e| BotError::Storage(format!("set trading_account_control failed: {e}")))?;

        Ok(TradingAccountControlRow {
            follower_account: row.get("follower_account"),
            enabled: row.get("enabled"),
            generation: row.get("generation"),
            reason: row.get("reason"),
            updated_by: row.get("updated_by"),
        })
    }
}

/// Snapshot of account loss authority state stored in `trade_account_loss_state`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DurableAccountLossState {
    pub canonical_account_id: Uuid,
    pub state: AccountLossState,
    pub complete: bool,
    pub observed_at: DateTime<Utc>,
    pub valid_until: DateTime<Utc>,
    pub daily_net: Option<Decimal>,
    pub equity: Option<Decimal>,
    pub contributions: Option<Decimal>,
    pub drawdown: Option<Decimal>,
    pub cash_anchor: Option<Decimal>,
}

/// Repository over `trade_account_loss_state` & `trade_account_loss_resets`.
#[derive(Debug, Clone, Copy, Default)]
pub struct AccountLossStateRepo;

impl AccountLossStateRepo {
    pub async fn get(
        pool: &PgPool,
        canonical_account_id: Uuid,
    ) -> BotResult<Option<DurableAccountLossState>> {
        let row_opt = sqlx::query(
            "SELECT canonical_account_id, revision, epoch, high_water::text AS high_water,
                    latched, reason, complete, observed_at, valid_until,
                    daily_net::text AS daily_net, equity::text AS equity,
                    contributions::text AS contributions, drawdown::text AS drawdown,
                    cash_anchor::text AS cash_anchor
             FROM trade_account_loss_state
             WHERE canonical_account_id = $1",
        )
        .bind(canonical_account_id)
        .fetch_optional(pool)
        .await
        .map_err(|e| BotError::Storage(format!("get trade_account_loss_state failed: {e}")))?;

        let Some(r) = row_opt else {
            return Ok(None);
        };
        let rev: i64 = r.get("revision");
        let epoch: i64 = r.get("epoch");
        let hw_opt: Option<String> = r.get("high_water");
        let latched: bool = r.get("latched");
        let reason: String = r.get("reason");
        Ok(Some(DurableAccountLossState {
            canonical_account_id: r.get("canonical_account_id"),
            state: AccountLossState {
                epoch: epoch.max(1) as u64,
                revision: rev.max(1) as u64,
                high_water_neutral_equity: hw_opt
                    .as_deref()
                    .map(parse_dec)
                    .unwrap_or(Decimal::ZERO),
                latched,
                latch_reason: if latched { Some(reason) } else { None },
            },
            complete: r.get("complete"),
            observed_at: r.get("observed_at"),
            valid_until: r.get("valid_until"),
            daily_net: r
                .get::<Option<String>, _>("daily_net")
                .as_deref()
                .map(parse_dec),
            equity: r
                .get::<Option<String>, _>("equity")
                .as_deref()
                .map(parse_dec),
            contributions: r
                .get::<Option<String>, _>("contributions")
                .as_deref()
                .map(parse_dec),
            drawdown: r
                .get::<Option<String>, _>("drawdown")
                .as_deref()
                .map(parse_dec),
            cash_anchor: r
                .get::<Option<String>, _>("cash_anchor")
                .as_deref()
                .map(parse_dec),
        }))
    }

    /// Evaluate `NewBuyLossAuthority::evaluate_and_transition` against live evidence and persist
    /// updated state inside a single serialized transaction (`PostgresAccountFinancialLock` +
    /// `FOR UPDATE`) so concurrent BUY evaluations can never overwrite a committed latch.
    #[allow(clippy::too_many_arguments)]
    pub async fn evaluate_and_persist(
        pool: &PgPool,
        canonical_account_id: Uuid,
        policy: &AccountLossPolicy,
        settled_equity_usdc: Decimal,
        net_contributions_usdc: Decimal,
        daily_realized_net_loss_usdc: Decimal,
        cash_anchor_usdc: Decimal,
        evidence_age_seconds: i64,
        owner_epoch: i64,
        now: DateTime<Utc>,
    ) -> BotResult<(bool, AccountLossState)> {
        let mut conn = pool.acquire().await.map_err(|e| {
            BotError::Storage(format!("acquire loss_state evaluate conn failed: {e}"))
        })?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin loss_state evaluate tx failed: {e}")))?;

        let lock_scope: String = sqlx::query_scalar(
            "SELECT financial_scope FROM trade_accounts WHERE canonical_account_id = $1",
        )
        .bind(canonical_account_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("lookup loss_state account scope failed: {e}")))?
        .unwrap_or_else(|| canonical_account_id.to_string());
        PostgresAccountFinancialLock::acquire(&mut tx, &lock_scope).await?;

        let out = Self::evaluate_and_persist_in_tx(
            &mut tx,
            canonical_account_id,
            policy,
            settled_equity_usdc,
            net_contributions_usdc,
            daily_realized_net_loss_usdc,
            cash_anchor_usdc,
            evidence_age_seconds,
            owner_epoch,
            now,
        )
        .await?;

        tx.commit().await.map_err(|e| {
            BotError::Storage(format!("commit trade_account_loss_state failed: {e}"))
        })?;

        Ok(out)
    }

    /// Evaluate and persist `trade_account_loss_state` inside an already-locked transaction
    /// holding `PostgresAccountFinancialLock` (serializing exposure admission + loss latch +
    /// BUY reservation creation).
    #[allow(clippy::too_many_arguments)]
    pub async fn evaluate_and_persist_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        canonical_account_id: Uuid,
        policy: &AccountLossPolicy,
        settled_equity_usdc: Decimal,
        net_contributions_usdc: Decimal,
        daily_realized_net_loss_usdc: Decimal,
        cash_anchor_usdc: Decimal,
        evidence_age_seconds: i64,
        owner_epoch: i64,
        now: DateTime<Utc>,
    ) -> BotResult<(bool, AccountLossState)> {
        let existing_row = sqlx::query(
            "SELECT revision, epoch, high_water::text AS high_water, latched, reason
             FROM trade_account_loss_state
             WHERE canonical_account_id = $1
             FOR UPDATE",
        )
        .bind(canonical_account_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| BotError::Storage(format!("lock trade_account_loss_state failed: {e}")))?;

        let current = existing_row
            .map(|r| {
                let rev: i64 = r.get("revision");
                let epoch: i64 = r.get("epoch");
                let hw_opt: Option<String> = r.get("high_water");
                let latched: bool = r.get("latched");
                let reason: String = r.get("reason");
                AccountLossState {
                    epoch: epoch.max(1) as u64,
                    revision: rev.max(1) as u64,
                    high_water_neutral_equity: hw_opt
                        .as_deref()
                        .map(parse_dec)
                        .unwrap_or(Decimal::ZERO),
                    latched,
                    latch_reason: if latched { Some(reason) } else { None },
                }
            })
            .unwrap_or_default();

        let (allowed, next) = NewBuyLossAuthority::evaluate_and_transition(
            policy,
            &current,
            settled_equity_usdc,
            net_contributions_usdc,
            daily_realized_net_loss_usdc,
            evidence_age_seconds,
        );

        let policy_hash = hex::encode(Sha256::digest(
            format!(
                "settled_net_liquidation.v1|{}|{}|{}",
                policy.daily_realized_net_loss_cap,
                policy.mark_drawdown_cap,
                policy.maximum_age_seconds
            )
            .as_bytes(),
        ));
        let fin_rev: i64 = sqlx::query_scalar(
            "SELECT COALESCE((SELECT revision FROM trade_account_financial_state WHERE canonical_account_id = $1), 1)",
        )
        .bind(canonical_account_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| {
            BotError::Storage(format!("read trade_account_financial_state failed: {e}"))
        })?;
        let acct_rev: i64 = sqlx::query_scalar(
            "SELECT COALESCE((SELECT revision FROM trade_accounts WHERE canonical_account_id = $1), 1)",
        )
        .bind(canonical_account_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| BotError::Storage(format!("read trade_accounts revision failed: {e}")))?;

        let neutral = settled_equity_usdc - net_contributions_usdc;
        let drawdown = (next.high_water_neutral_equity - neutral).max(Decimal::ZERO);
        let reason_str = next.latch_reason.clone().unwrap_or_else(|| {
            if allowed {
                "ok".into()
            } else {
                "evidence_stale".into()
            }
        });
        let valid_until = now + Duration::seconds(policy.maximum_age_seconds.clamp(10, 290));
        let daily_cap_safe = policy.daily_realized_net_loss_cap.max(Decimal::new(1, 2));
        let drawdown_cap_safe = policy.mark_drawdown_cap.max(Decimal::new(1, 2));
        let rec_day = now.date_naive();

        sqlx::query(
            "INSERT INTO trade_account_loss_state (
                 canonical_account_id, revision, epoch, high_water, latched, reason,
                 policy_sha256, daily_cap, drawdown_cap, financial_revision, account_revision,
                 owner_epoch, recognition_day, daily_net, equity, contributions, drawdown,
                 complete, observed_at, valid_until, builder_evidence, mark_evidence, cash_anchor
             ) VALUES (
                 $1, $2, $3, $4::numeric, $5, $6,
                 $7, $8::numeric, $9::numeric, $10, $11,
                 $12, $13, $14::numeric, $15::numeric, $16::numeric, $17::numeric,
                 true, $18, $19, '{}'::jsonb, '{}'::jsonb, $20::numeric
             )
             ON CONFLICT (canonical_account_id) DO UPDATE SET
                 revision = EXCLUDED.revision,
                 epoch = EXCLUDED.epoch,
                 high_water = EXCLUDED.high_water,
                 latched = trade_account_loss_state.latched OR EXCLUDED.latched,
                 reason = CASE
                     WHEN trade_account_loss_state.latched THEN trade_account_loss_state.reason
                     ELSE EXCLUDED.reason
                 END,
                 policy_sha256 = EXCLUDED.policy_sha256,
                 daily_cap = EXCLUDED.daily_cap,
                 drawdown_cap = EXCLUDED.drawdown_cap,
                 financial_revision = EXCLUDED.financial_revision,
                 account_revision = EXCLUDED.account_revision,
                 owner_epoch = EXCLUDED.owner_epoch,
                 recognition_day = EXCLUDED.recognition_day,
                 daily_net = EXCLUDED.daily_net,
                 equity = EXCLUDED.equity,
                 contributions = EXCLUDED.contributions,
                 drawdown = EXCLUDED.drawdown,
                 complete = EXCLUDED.complete,
                 observed_at = EXCLUDED.observed_at,
                 valid_until = EXCLUDED.valid_until,
                 cash_anchor = EXCLUDED.cash_anchor",
        )
        .bind(canonical_account_id)
        .bind(next.revision.max(1) as i64)
        .bind(next.epoch.max(1) as i64)
        .bind(next.high_water_neutral_equity.to_string())
        .bind(next.latched)
        .bind(&reason_str)
        .bind(&policy_hash)
        .bind(daily_cap_safe.to_string())
        .bind(drawdown_cap_safe.to_string())
        .bind(fin_rev.max(1))
        .bind(acct_rev.max(1))
        .bind(owner_epoch.max(1))
        .bind(rec_day)
        .bind((-daily_realized_net_loss_usdc).to_string())
        .bind(settled_equity_usdc.to_string())
        .bind(net_contributions_usdc.to_string())
        .bind(drawdown.to_string())
        .bind(now)
        .bind(valid_until)
        .bind(cash_anchor_usdc.to_string())
        .execute(&mut **tx)
        .await
        .map_err(|e| BotError::Storage(format!("persist trade_account_loss_state failed: {e}")))?;

        Ok((allowed, next))
    }

    /// Clear the tripped loss stop of an account and record why.
    ///
    /// # Errors
    /// Returns why the stop has to stay, or a conflict when it changed at the same time.
    #[allow(clippy::too_many_arguments)]
    pub async fn reset_and_persist(
        pool: &PgPool,
        canonical_account_id: Uuid,
        expected_revision: u64,
        reason: &str,
        rebase: bool,
        policy: &AccountLossPolicy,
        settled_equity_usdc: Decimal,
        net_contributions_usdc: Decimal,
        daily_realized_net_loss_usdc: Decimal,
        now: DateTime<Utc>,
    ) -> BotResult<AccountLossState> {
        let existing = Self::get(pool, canonical_account_id)
            .await?
            .ok_or_else(|| BotError::Validation("trade_account_loss_state not found".into()))?;

        let next = NewBuyLossAuthority::reset_loss_stop(
            policy,
            &existing.state,
            expected_revision,
            rebase,
            settled_equity_usdc,
            net_contributions_usdc,
            daily_realized_net_loss_usdc,
        )?;

        let command_id = Uuid::new_v4();
        let payload_sha256 = hex::encode(Sha256::digest(
            format!("{canonical_account_id}|{command_id}|{expected_revision}|{rebase}|{reason}")
                .as_bytes(),
        ));
        let prev_reason = existing
            .state
            .latch_reason
            .unwrap_or_else(|| "latched".into());

        let mut tx = pool
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin loss reset tx failed: {e}")))?;

        let updated = sqlx::query(
            "UPDATE trade_account_loss_state
             SET revision = $2,
                 epoch = $3,
                 high_water = $4::numeric,
                 latched = false,
                 reason = 'operator_reset',
                 observed_at = $5,
                 valid_until = $6
             WHERE canonical_account_id = $1 AND revision = $7",
        )
        .bind(canonical_account_id)
        .bind(next.revision as i64)
        .bind(next.epoch as i64)
        .bind(next.high_water_neutral_equity.to_string())
        .bind(now)
        .bind(now + Duration::seconds(policy.maximum_age_seconds.clamp(10, 290)))
        .bind(expected_revision as i64)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            BotError::Storage(format!("update trade_account_loss_state reset failed: {e}"))
        })?;

        if updated.rows_affected() != 1 {
            return Err(BotError::Conflict(
                "account loss state revision mismatch during reset".into(),
            ));
        }

        let safe_reason = if reason.trim().is_empty() {
            "operator_reset"
        } else {
            reason.trim()
        };
        sqlx::query(
            "INSERT INTO trade_account_loss_resets (
                 canonical_account_id, command_id, payload_sha256,
                 expected_revision, resulting_revision,
                 reason, rebase,
                 previous_epoch, previous_high_water, previous_reason,
                 resulting_epoch, resulting_high_water
             ) VALUES (
                 $1, $2, $3, $4, $5, $6, $7,
                 $8, $9::numeric, $10, $11, $12::numeric
             )
             ON CONFLICT (canonical_account_id, command_id) DO NOTHING",
        )
        .bind(canonical_account_id)
        .bind(command_id)
        .bind(&payload_sha256)
        .bind(expected_revision as i64)
        .bind(next.revision as i64)
        .bind(&safe_reason[..safe_reason.len().min(256)])
        .bind(rebase)
        .bind(existing.state.epoch as i64)
        .bind(existing.state.high_water_neutral_equity.to_string())
        .bind(&prev_reason)
        .bind(next.epoch as i64)
        .bind(next.high_water_neutral_equity.to_string())
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("insert trade_account_loss_resets failed: {e}")))?;

        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit loss reset tx failed: {e}")))?;
        Ok(next)
    }
}

/// Durable `copy_task_risk_lots` row hydrated for `ProtectiveExitEngine` + `FullRiskExitArbitrator`.
#[derive(Debug, Clone)]
pub struct DurableRiskLotRow {
    pub lot: FillRiskLot,
    pub follower_account: String,
    pub task_id: String,
    pub leader_wallet: String,
    pub market_id: String,
    pub outcome_id: String,
    pub policy: ProtectiveRiskPolicy,
    pub version: i32,
}

/// Repository over `copy_task_risk_lots` & `copy_task_protective_exit_fill_ledger`.
#[derive(Debug, Clone, Copy, Default)]
pub struct RiskLotsRepo;

impl RiskLotsRepo {
    /// Persist a new open protective risk lot when a BUY copy fill confirms.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_open_lot(
        pool: &PgPool,
        lot_id: &str,
        entry_fill_id: &str,
        follower_account: &str,
        task_id: &str,
        leader_wallet: &str,
        market_id: &str,
        outcome_id: &str,
        entry_price: Decimal,
        shares: Decimal,
        policy: &ProtectiveRiskPolicy,
        opened_at: DateTime<Utc>,
    ) -> BotResult<bool> {
        if shares <= Decimal::ZERO || entry_price <= Decimal::ZERO || entry_price > Decimal::ONE {
            return Ok(false);
        }
        let policy_json = serde_json::to_value(policy).unwrap_or_else(|_| json!({}));
        let res = sqlx::query(
            "INSERT INTO copy_task_risk_lots (
                 lot_id, entry_fill_id, follower_account, task_id, leader_wallet,
                 market_id, outcome_id, entry_price, original_shares, remaining_shares,
                 peak_price, policy_snapshot, triggered_levels, status, opened_at, updated_at, closed_at, version
             ) VALUES (
                 $1, $2, $3, $4, $5,
                 $6, $7, $8::numeric, $9::numeric, $9::numeric,
                 $8::numeric, $10, '[]'::jsonb, 'open', $11, NOW(), NULL, 1
             )
             ON CONFLICT (entry_fill_id) DO NOTHING",
        )
        .bind(lot_id)
        .bind(entry_fill_id)
        .bind(follower_account)
        .bind(task_id)
        .bind(leader_wallet.to_ascii_lowercase())
        .bind(market_id)
        .bind(outcome_id)
        .bind(entry_price.to_string())
        .bind(shares.to_string())
        .bind(policy_json)
        .bind(opened_at)
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("create_open_lot failed: {e}")))?;
        Ok(res.rows_affected() == 1)
    }

    pub async fn list_open_lots(
        pool: &PgPool,
        follower_account: Option<&str>,
    ) -> BotResult<Vec<DurableRiskLotRow>> {
        let rows = sqlx::query(
            "SELECT lot_id, follower_account, task_id, leader_wallet, market_id, outcome_id,
                    entry_price::text AS entry_price, original_shares::text AS original_shares,
                    remaining_shares::text AS remaining_shares, peak_price::text AS peak_price,
                    policy_snapshot, triggered_levels, opened_at, version
             FROM copy_task_risk_lots
             WHERE status = 'open'
               AND remaining_shares > 0
               AND ($1::text IS NULL OR follower_account = $1)
             ORDER BY opened_at ASC, lot_id ASC
             LIMIT 500",
        )
        .bind(follower_account)
        .fetch_all(pool)
        .await
        .map_err(|e| BotError::Storage(format!("list_open_lots failed: {e}")))?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let policy_val: Value = r.get("policy_snapshot");
            let policy: ProtectiveRiskPolicy =
                serde_json::from_value(policy_val).unwrap_or_default();
            let trig_val: Value = r.get("triggered_levels");
            let triggered_levels: Vec<String> = trig_val
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default();
            let ep = parse_dec(&r.get::<String, _>("entry_price"));
            let orig = parse_dec(&r.get::<String, _>("original_shares"));
            let rem = parse_dec(&r.get::<String, _>("remaining_shares"));
            let peak = parse_dec(&r.get::<String, _>("peak_price"));
            let task_id: String = r.get("task_id");
            let market_id: String = r.get("market_id");
            let outcome_id: String = r.get("outcome_id");
            let opened_at: DateTime<Utc> = r.get("opened_at");
            out.push(DurableRiskLotRow {
                lot: FillRiskLot {
                    lot_id: r.get("lot_id"),
                    task_id: task_id.clone(),
                    market_id: market_id.clone(),
                    outcome_id: outcome_id.clone(),
                    entry_price: ep,
                    original_shares: orig,
                    remaining_shares: rem,
                    opened_at,
                    peak_price: peak,
                    triggered_levels,
                    pending_exits: Vec::new(),
                    retired_exits: Vec::new(),
                },
                follower_account: r.get("follower_account"),
                task_id,
                leader_wallet: r.get("leader_wallet"),
                market_id,
                outcome_id,
                policy,
                version: r.get("version"),
            });
        }
        Ok(out)
    }

    pub async fn update_peak_price(
        pool: &PgPool,
        lot_id: &str,
        new_peak: Decimal,
    ) -> BotResult<()> {
        if new_peak <= Decimal::ZERO || new_peak > Decimal::ONE {
            return Ok(());
        }
        sqlx::query(
            "UPDATE copy_task_risk_lots
             SET peak_price = GREATEST(peak_price, $2::numeric),
                 updated_at = NOW(),
                 version = version + 1
             WHERE lot_id = $1 AND status = 'open' AND $2::numeric > peak_price",
        )
        .bind(lot_id)
        .bind(new_peak.to_string())
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("update_peak_price failed: {e}")))?;
        Ok(())
    }

    /// Record a protective exit fill against `lot_id`, decrementing `remaining_shares` and closing when zero.
    pub async fn record_exit_fill(
        pool: &PgPool,
        fill_id: &str,
        lot_id: &str,
        sold_shares: Decimal,
        price: Decimal,
        level_id: Option<&str>,
        occurred_at: DateTime<Utc>,
    ) -> BotResult<()> {
        if sold_shares <= Decimal::ZERO || price <= Decimal::ZERO || price > Decimal::ONE {
            return Ok(());
        }
        let mut tx = pool
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin record_exit_fill tx failed: {e}")))?;

        let ins = sqlx::query(
            "INSERT INTO copy_task_protective_exit_fill_ledger (
                 fill_id, lot_id, shares, price, level_id, occurred_at
             ) VALUES ($1, $2, $3::numeric, $4::numeric, $5, $6)
             ON CONFLICT (fill_id) DO NOTHING",
        )
        .bind(fill_id)
        .bind(lot_id)
        .bind(sold_shares.to_string())
        .bind(price.to_string())
        .bind(level_id)
        .bind(occurred_at)
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("insert exit fill failed: {e}")))?;

        if ins.rows_affected() == 1 {
            let level_arr_json = match level_id {
                Some(lid) => json!([lid]),
                None => json!([]),
            };
            sqlx::query(
                "UPDATE copy_task_risk_lots
                 SET remaining_shares = GREATEST(0::numeric, remaining_shares - $2::numeric),
                     status = CASE WHEN remaining_shares - $2::numeric <= 0 THEN 'closed' ELSE 'open' END,
                     closed_at = CASE WHEN remaining_shares - $2::numeric <= 0 THEN NOW() ELSE NULL END,
                     triggered_levels = CASE
                         WHEN jsonb_array_length($3::jsonb) > 0 THEN triggered_levels || $3::jsonb
                         ELSE triggered_levels
                     END,
                     updated_at = NOW(),
                     version = version + 1
                 WHERE lot_id = $1 AND status = 'open'",
            )
            .bind(lot_id)
            .bind(sold_shares.to_string())
            .bind(level_arr_json)
            .execute(&mut *tx)
            .await
            .map_err(|e| BotError::Storage(format!("update lot after exit fill failed: {e}")))?;
        }

        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit exit fill tx failed: {e}")))?;
        Ok(())
    }

    /// Persist a submitted protective exit order on `copy_task_risk_lots.pending_exits`
    /// without prematurely reducing `remaining_shares` before venue fills are confirmed.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_pending_exit(
        pool: &PgPool,
        lot_id: &str,
        venue_order_id: &str,
        idempotency_key: &str,
        requested_shares: Decimal,
        level_id: Option<&str>,
        reason: &str,
        terminal: bool,
        submitted_at: DateTime<Utc>,
    ) -> BotResult<()> {
        let entry = json!({
            "order_id": venue_order_id,
            "idempotency_key": idempotency_key,
            "requested_shares": requested_shares.to_string(),
            "level_id": level_id,
            "reason": reason,
            "terminal": terminal,
            "submitted_at": submitted_at.to_rfc3339(),
        });
        sqlx::query(
            "UPDATE copy_task_risk_lots
             SET pending_exits = COALESCE(pending_exits, '[]'::jsonb) || jsonb_build_array($2::jsonb),
                 updated_at = NOW(),
                 version = version + 1
             WHERE lot_id = $1
               AND status = 'open'
               AND NOT EXISTS (
                   SELECT 1 FROM jsonb_array_elements(COALESCE(pending_exits, '[]'::jsonb)) elem
                   WHERE ($3 <> '' AND elem->>'order_id' = $3) OR elem->>'idempotency_key' = $4
               )",
        )
        .bind(lot_id)
        .bind(entry)
        .bind(venue_order_id)
        .bind(idempotency_key)
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("record_pending_exit failed: {e}")))?;
        Ok(())
    }

    /// Bind the venue `order_id` onto an ALREADY-persisted `pending_exits` entry matched by
    /// `idempotency_key`. Never appends a new entry if reconciliation already cleared it.
    pub async fn bind_pending_exit_order_id(
        pool: &PgPool,
        lot_id: &str,
        idempotency_key: &str,
        venue_order_id: &str,
    ) -> BotResult<()> {
        if venue_order_id.trim().is_empty() {
            return Ok(());
        }
        sqlx::query(
            "UPDATE copy_task_risk_lots
             SET pending_exits = COALESCE(
                     (SELECT jsonb_agg(
                          CASE
                              WHEN elem->>'idempotency_key' = $2
                              THEN jsonb_set(elem, '{order_id}', to_jsonb($3::text), true)
                              ELSE elem
                          END
                      )
                      FROM jsonb_array_elements(COALESCE(pending_exits, '[]'::jsonb)) elem),
                     '[]'::jsonb
                 ),
                 updated_at = NOW(),
                 version = version + 1
             WHERE lot_id = $1
               AND EXISTS (
                   SELECT 1 FROM jsonb_array_elements(COALESCE(pending_exits, '[]'::jsonb)) elem
                   WHERE elem->>'idempotency_key' = $2
               )",
        )
        .bind(lot_id)
        .bind(idempotency_key)
        .bind(venue_order_id)
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("bind_pending_exit_order_id failed: {e}")))?;
        Ok(())
    }

    /// Look up an active pending protective exit entry matching `venue_order_id` or `idempotency_key`.
    pub async fn find_pending_exit_for_order(
        pool: &PgPool,
        follower_account: &str,
        venue_order_id: &str,
        idempotency_key: &str,
    ) -> BotResult<Option<PendingProtectiveExitMatch>> {
        let row_opt = sqlx::query(
            "SELECT l.lot_id, l.follower_account, l.task_id, l.leader_wallet, l.market_id,
                    elem->>'level_id' AS level_id,
                    COALESCE(elem->>'reason', 'stop_loss') AS reason,
                    COALESCE((elem->>'terminal')::boolean, false) AS terminal,
                    COALESCE(elem->>'requested_shares', '0') AS requested_shares
             FROM copy_task_risk_lots l
             CROSS JOIN LATERAL jsonb_array_elements(COALESCE(l.pending_exits, '[]'::jsonb)) elem
             WHERE l.follower_account = $1
               AND (($2 <> '' AND elem->>'order_id' = $2) OR elem->>'idempotency_key' = $3)
             LIMIT 1",
        )
        .bind(follower_account)
        .bind(venue_order_id)
        .bind(idempotency_key)
        .fetch_optional(pool)
        .await
        .map_err(|e| BotError::Storage(format!("find_pending_exit_for_order failed: {e}")))?;

        Ok(row_opt.map(|r| PendingProtectiveExitMatch {
            lot_id: r.get("lot_id"),
            follower_account: r.get("follower_account"),
            task_id: r.get("task_id"),
            leader_wallet: r.get("leader_wallet"),
            market_id: r.get("market_id"),
            level_id: r.get("level_id"),
            reason: r.get("reason"),
            terminal: r.get("terminal"),
            requested_shares: parse_dec(&r.get::<String, _>("requested_shares")),
        }))
    }

    /// Remove a settled/cancelled pending exit record from `copy_task_risk_lots.pending_exits`.
    pub async fn clear_pending_exit(
        pool: &PgPool,
        lot_id: &str,
        venue_order_id: &str,
        idempotency_key: &str,
    ) -> BotResult<()> {
        sqlx::query(
            "UPDATE copy_task_risk_lots
             SET pending_exits = COALESCE(
                     (SELECT jsonb_agg(elem)
                      FROM jsonb_array_elements(COALESCE(pending_exits, '[]'::jsonb)) elem
                      WHERE ($2 = '' OR COALESCE(elem->>'order_id', '') <> $2)
                        AND COALESCE(elem->>'idempotency_key', '') <> $3),
                     '[]'::jsonb
                 ),
                 updated_at = NOW(),
                 version = version + 1
             WHERE lot_id = $1",
        )
        .bind(lot_id)
        .bind(venue_order_id)
        .bind(idempotency_key)
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("clear_pending_exit failed: {e}")))?;
        Ok(())
    }
}

/// Matched durable pending protective exit linked to a submitted venue SELL order.
#[derive(Debug, Clone)]
pub struct PendingProtectiveExitMatch {
    pub lot_id: String,
    pub follower_account: String,
    pub task_id: String,
    pub leader_wallet: String,
    pub market_id: String,
    pub level_id: Option<String>,
    pub reason: String,
    pub terminal: bool,
    pub requested_shares: Decimal,
}

/// Durable `market_reentry_locks` row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReentryLockRow {
    pub follower_account: String,
    pub task_id: String,
    pub leader_wallet: String,
    pub market_id: String,
    pub reason: String,
    pub fill_id: String,
    pub locked_at: DateTime<Utc>,
}

/// Durable PostgreSQL repository over `market_reentry_locks`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ReentryLocksRepo;

impl ReentryLocksRepo {
    #[allow(clippy::too_many_arguments)]
    pub async fn record_lock(
        pool: &PgPool,
        follower_account: &str,
        task_id: &str,
        leader_wallet: &str,
        market_id: &str,
        reason: &str,
        fill_id: &str,
        locked_at: DateTime<Utc>,
    ) -> BotResult<()> {
        let canonical_reason = match reason {
            "stop_loss"
            | "take_profit"
            | "trailing_stop"
            | "layered_stop_loss"
            | "layered_take_profit" => reason,
            r if r.contains("trailing") => "trailing_stop",
            r if r.contains("take_profit") || r.contains("tp") => "take_profit",
            _ => "stop_loss",
        };
        sqlx::query(
            "INSERT INTO market_reentry_locks (
                 follower_account, task_id, leader_wallet, market_id, reason, fill_id, locked_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (follower_account, task_id, leader_wallet, market_id) DO NOTHING",
        )
        .bind(follower_account)
        .bind(task_id)
        .bind(leader_wallet.to_ascii_lowercase())
        .bind(market_id)
        .bind(canonical_reason)
        .bind(fill_id)
        .bind(locked_at)
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("record market_reentry_lock failed: {e}")))?;
        Ok(())
    }

    pub async fn list_all(
        pool: &PgPool,
        follower_account: Option<&str>,
    ) -> BotResult<Vec<ReentryLockRow>> {
        let rows = sqlx::query(
            "SELECT follower_account, task_id, leader_wallet, market_id, reason, fill_id, locked_at
             FROM market_reentry_locks
             WHERE ($1::text IS NULL OR follower_account = $1)
             ORDER BY locked_at DESC
             LIMIT 1000",
        )
        .bind(follower_account)
        .fetch_all(pool)
        .await
        .map_err(|e| BotError::Storage(format!("list market_reentry_locks failed: {e}")))?;

        Ok(rows
            .into_iter()
            .map(|r| ReentryLockRow {
                follower_account: r.get("follower_account"),
                task_id: r.get("task_id"),
                leader_wallet: r.get("leader_wallet"),
                market_id: r.get("market_id"),
                reason: r.get("reason"),
                fill_id: r.get("fill_id"),
                locked_at: r.get("locked_at"),
            })
            .collect())
    }

    pub async fn is_locked(
        pool: &PgPool,
        follower_account: &str,
        task_id: &str,
        leader_wallet: &str,
        market_id: &str,
    ) -> BotResult<bool> {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM market_reentry_locks
                 WHERE LOWER(follower_account) = LOWER($1)
                   AND task_id = $2
                   AND LOWER(leader_wallet) = LOWER($3)
                   AND market_id = $4
             )",
        )
        .bind(follower_account)
        .bind(task_id)
        .bind(leader_wallet.to_ascii_lowercase())
        .bind(market_id)
        .fetch_one(pool)
        .await
        .map_err(|e| BotError::Storage(format!("check market_reentry_lock failed: {e}")))?;
        Ok(exists)
    }

    /// List all `task_id`s currently locked in PostgreSQL `market_reentry_locks` for
    /// `(follower_account, leader_wallet, market_id)`.
    pub async fn list_locked_tasks_for_scope(
        pool: &PgPool,
        follower_account: &str,
        leader_wallet: &str,
        market_id: &str,
    ) -> BotResult<Vec<String>> {
        sqlx::query_scalar(
            "SELECT task_id
             FROM market_reentry_locks
             WHERE LOWER(follower_account) = LOWER($1)
               AND LOWER(leader_wallet) = LOWER($2)
               AND market_id = $3",
        )
        .bind(follower_account)
        .bind(leader_wallet.to_ascii_lowercase())
        .bind(market_id)
        .fetch_all(pool)
        .await
        .map_err(|e| BotError::Storage(format!("list scope market_reentry_locks failed: {e}")))
    }

    /// Check inside an already-locked `PostgresAccountFinancialLock` transaction whether ANY task
    /// (same task or account sibling) holds a durable re-entry lock on `(follower_account,
    /// leader_wallet, market_id)`.
    pub async fn is_scope_or_sibling_locked_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        follower_account: &str,
        leader_wallet: &str,
        market_id: &str,
    ) -> BotResult<bool> {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM market_reentry_locks
                 WHERE LOWER(follower_account) = LOWER($1)
                   AND LOWER(leader_wallet) = LOWER($2)
                   AND market_id = $3
             )",
        )
        .bind(follower_account)
        .bind(leader_wallet.to_ascii_lowercase())
        .bind(market_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| {
            BotError::Storage(format!("check scope market_reentry_lock in tx failed: {e}"))
        })?;
        Ok(exists)
    }

    pub async fn clear_lock(
        pool: &PgPool,
        follower_account: &str,
        task_id: &str,
        leader_wallet: &str,
        market_id: &str,
    ) -> BotResult<bool> {
        let res = sqlx::query(
            "DELETE FROM market_reentry_locks
             WHERE follower_account = $1
               AND task_id = $2
               AND leader_wallet = $3
               AND market_id = $4",
        )
        .bind(follower_account)
        .bind(task_id)
        .bind(leader_wallet.to_ascii_lowercase())
        .bind(market_id)
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("clear market_reentry_lock failed: {e}")))?;
        Ok(res.rows_affected() > 0)
    }
}

/// Aggregated live exposure & cash snapshot for one follower account from PostgreSQL.
#[derive(Debug, Clone, Default)]
pub struct AccountExposureSnapshot {
    pub open_positions_count: usize,
    pub total_position_cost_usdc: Decimal,
    /// Open holdings `(token_id, shares, avg_entry_price)` for mark-to-liquidation valuation.
    pub open_positions: Vec<(String, Decimal, Decimal)>,
    /// Payout of resolved positions that are still to be redeemed.
    pub unredeemed_usdc: Decimal,
    pub market_exposure_usdc: Decimal,
    pub event_exposure_usdc: Decimal,
    pub category_exposure_usdc: Decimal,
    pub exposure_coverage_complete: bool,
    pub leader_exposure_usdc: Decimal,
    pub active_reserved_cash_usdc: Decimal,
    pub daily_realized_loss_usdc: Decimal,
    pub net_contributions_usdc: Decimal,
    pub latest_observed_cash_usdc: Option<Decimal>,
    pub latest_cash_observed_at: Option<DateTime<Utc>>,
    pub latest_cash_covered_fill_id: Option<i64>,
    /// Confirmed cash delta from fills after `latest_cash_covered_fill_id` plus external cash
    /// movements after `latest_cash_observed_at`, reconciling observed cash to the current
    /// `positions` checkpoint inside the same locked transaction.
    pub cash_change_since_observation: Decimal,
    /// How much less the cash may be, see [`SettledCash::uncertain_usdc`].
    pub cash_uncertain_usdc: Decimal,
}

/// Cash of a live account: the last reading of the wallet plus everything booked since.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettledCash {
    pub observed_usdc: Decimal,
    pub change_since_usdc: Decimal,
    pub covered_fill_id: i64,
    pub collateral_asset: String,
    pub read_at: DateTime<Utc>,
    /// How much less it may be: the wallet was read while orders were open.
    pub uncertain_usdc: Decimal,
}

impl SettledCash {
    /// Read the cash of `account`, or `None` before the first reading.
    pub async fn read(conn: &mut PgConnection, account: Uuid) -> BotResult<Option<Self>> {
        let row = sqlx::query(
            "WITH base AS (
                 SELECT cash_amount, covered_fill_id, collateral_asset, observed_at, uncertain_usdc
                 FROM trade_account_cash_observations
                 WHERE canonical_account_id = $1 AND cash_amount IS NOT NULL
                 ORDER BY financial_revision DESC
                 LIMIT 1
             )
             SELECT b.cash_amount::text AS observed, b.covered_fill_id, b.collateral_asset, b.observed_at,
                    b.uncertain_usdc::text AS uncertain,
                    (COALESCE((
                         SELECT SUM(
                             CASE UPPER(f.side) WHEN 'SELL' THEN 1 WHEN 'BUY' THEN -1 ELSE 0 END
                                 * ABS(f.size_tokens::numeric) * COALESCE(NULLIF(f.price, '')::numeric, 0)
                             - CASE WHEN UPPER(f.side) IN ('BUY', 'SELL')
                                    THEN COALESCE(NULLIF(f.fee, '')::numeric, 0) ELSE 0 END
                         )
                         FROM fills f
                         JOIN trade_accounts a ON a.financial_scope = f.user_id
                         WHERE a.canonical_account_id = $1 AND f.id > b.covered_fill_id
                     ), 0)
                     + COALESCE((
                         SELECT SUM(
                             CASE WHEN m.movement_kind IN ('deposit', 'transfer_in')
                                  THEN m.amount ELSE -m.amount END
                         )
                         FROM trade_account_cash_movements m
                         WHERE m.canonical_account_id = $1 AND m.occurred_at > b.observed_at
                           AND LOWER(m.collateral_asset) = LOWER(b.collateral_asset)
                     ), 0))::text AS change
             FROM base b",
        )
        .bind(account)
        .fetch_optional(conn)
        .await
        .map_err(|e| BotError::Storage(format!("read account cash failed: {e}")))?;
        Ok(row.map(|r| Self {
            observed_usdc: parse_dec(&r.get::<String, _>("observed")),
            change_since_usdc: parse_dec(&r.get::<String, _>("change")),
            covered_fill_id: r.get("covered_fill_id"),
            collateral_asset: r.get("collateral_asset"),
            read_at: r.get("observed_at"),
            uncertain_usdc: parse_dec(&r.get::<String, _>("uncertain")),
        }))
    }

    /// The cash behind a wallet balance that was read while orders are open, and how much less it
    /// may be.
    ///
    /// Nobody can tell yet whether `balance_usdc` already contains them, and booking their fills
    /// would count the money twice. So the cash known before stays, as far as the open orders can
    /// explain the difference: at most what is reserved for the buys, and one dollar per share of
    /// the sells. The rest is a withdrawal, a deposit or a trade by hand and counts at once.
    async fn behind_open_orders(
        conn: &mut PgConnection,
        account: Uuid,
        user_id: &str,
        balance_usdc: Decimal,
    ) -> BotResult<(Decimal, Decimal)> {
        let known = Self::read(conn, account).await?;
        let row = sqlx::query(
            "SELECT COALESCE(SUM(reserved_usdc::numeric) FILTER (WHERE side = 'BUY'), 0)::text AS buys,
                    COALESCE(SUM(reserved_size::numeric) FILTER (WHERE side = 'SELL'), 0)::text AS sells
             FROM order_reservations
             WHERE user_id = $1 AND status = 'active'",
        )
        .bind(user_id)
        .fetch_one(conn)
        .await
        .map_err(|e| BotError::Storage(format!("read money in open orders failed: {e}")))?;
        let buys = parse_dec(&row.get::<String, _>("buys"));
        let sells = parse_dec(&row.get::<String, _>("sells"));
        let least = balance_usdc - sells;
        let cash = known
            .map_or(balance_usdc, |cash| cash.current_usdc())
            .min(balance_usdc + buys)
            .max(least);
        Ok((cash, cash - least))
    }

    #[must_use]
    pub fn current_usdc(&self) -> Decimal {
        (self.observed_usdc.max(Decimal::ZERO) + self.change_since_usdc).max(Decimal::ZERO)
    }
}

/// What an account was worth when its UTC day began, for the daily drawdown limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DayStartEquity {
    pub equity_usdc: Decimal,
    pub net_contributions_usdc: Decimal,
}

impl DayStartEquity {
    /// Return the first equity seen today. `now` becomes it when there is none yet.
    pub async fn of_today(
        conn: &mut PgConnection,
        user_id: &str,
        now: DateTime<Utc>,
        equity_usdc: Decimal,
        net_contributions_usdc: Decimal,
    ) -> BotResult<Self> {
        let row = sqlx::query(
            "INSERT INTO account_day_start_equity (user_id, day, equity, net_contributions)
             VALUES ($1, $2, $3::numeric, $4::numeric)
             ON CONFLICT (user_id, day) DO UPDATE SET equity = account_day_start_equity.equity
             RETURNING equity::text AS equity, net_contributions::text AS net_contributions",
        )
        .bind(user_id)
        .bind(now.date_naive())
        .bind(equity_usdc.to_string())
        .bind(net_contributions_usdc.to_string())
        .fetch_one(conn)
        .await
        .map_err(|e| BotError::Storage(format!("read day start equity failed: {e}")))?;
        Ok(Self {
            equity_usdc: parse_dec(&row.get::<String, _>("equity")),
            net_contributions_usdc: parse_dec(&row.get::<String, _>("net_contributions")),
        })
    }

    /// What was lost since, in open positions too. Deposits and withdrawals do not count.
    #[must_use]
    pub fn loss(&self, equity_usdc: Decimal, net_contributions_usdc: Decimal) -> Decimal {
        ((self.equity_usdc - self.net_contributions_usdc) - (equity_usdc - net_contributions_usdc))
            .max(Decimal::ZERO)
    }

    /// Let the day start again with the next buy, after money was taken out of the wallet.
    pub async fn forget_today(pool: &PgPool, user_id: &str, now: DateTime<Utc>) -> BotResult<()> {
        sqlx::query("DELETE FROM account_day_start_equity WHERE user_id = $1 AND day = $2")
            .bind(user_id)
            .bind(now.date_naive())
            .execute(pool)
            .await
            .map_err(|e| BotError::Storage(format!("forget day start equity failed: {e}")))?;
        Ok(())
    }
}

/// Repository computing live exposure and cash evidence from PostgreSQL for `AccountRiskCaps` & `AccountRiskAdmission`.
#[derive(Debug, Clone, Copy, Default)]
pub struct AccountExposureRepo;

impl AccountExposureRepo {
    pub async fn snapshot(
        pool: &PgPool,
        user_id: &str,
        canonical_account_id: Option<Uuid>,
        condition_id: &str,
        leader_wallet: &str,
    ) -> BotResult<AccountExposureSnapshot> {
        let mut tx = pool
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin exposure snapshot tx failed: {e}")))?;
        let snap = Self::snapshot_in_tx(
            &mut tx,
            user_id,
            canonical_account_id,
            condition_id,
            leader_wallet,
        )
        .await?;
        let _ = tx.rollback().await;
        Ok(snap)
    }

    /// Read an exposure and cash snapshot inside an existing PostgreSQL transaction (typically
    /// already holding `PostgresAccountFinancialLock` so exposure admission and BUY reservation
    /// insertion serialize atomically).
    pub async fn snapshot_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        user_id: &str,
        canonical_account_id: Option<Uuid>,
        condition_id: &str,
        leader_wallet: &str,
    ) -> BotResult<AccountExposureSnapshot> {
        let row = sqlx::query(
            "SELECT
                 (SELECT COUNT(*) FROM (
                      SELECT condition_id, token_id
                      FROM positions
                      WHERE user_id = $1 AND ABS(size_tokens::numeric) > 0.000001
                        AND lifecycle <> 'settled'
                      UNION
                      SELECT condition_id, token_id
                      FROM order_reservations
                      WHERE user_id = $1 AND side = 'BUY' AND status = 'active'
                  ) scopes)::bigint AS open_count,
                 COALESCE((
                     SELECT SUM(ABS(size_tokens::numeric) * COALESCE(NULLIF(avg_entry_price, '')::numeric, 0::numeric))
                     FROM positions WHERE user_id = $1 AND ABS(size_tokens::numeric) > 0.000001 AND lifecycle <> 'settled'
                 ), 0::numeric)::text AS total_cost,
                 (
                     COALESCE((
                         SELECT SUM(ABS(size_tokens::numeric) * COALESCE(NULLIF(avg_entry_price, '')::numeric, 0::numeric))
                         FROM positions WHERE user_id = $1 AND condition_id = $2 AND ABS(size_tokens::numeric) > 0.000001 AND lifecycle <> 'settled'
                     ), 0::numeric)
                     + COALESCE((
                         SELECT SUM(reserved_usdc::numeric)
                         FROM order_reservations
                         WHERE user_id = $1 AND condition_id = $2 AND side = 'BUY' AND status = 'active'
                     ), 0::numeric)
                 )::text AS market_exp,
                 COALESCE((
                     SELECT SUM(ABS(size_tokens::numeric) * settlement_price::numeric)
                     FROM positions
                     WHERE user_id = $1 AND lifecycle = 'settled'
                 ), 0::numeric)::text AS unredeemed,
                 COALESCE((
                     SELECT SUM(reserved_usdc::numeric)
                     FROM order_reservations
                     WHERE user_id = $1 AND side = 'BUY' AND status = 'active'
                 ), 0::numeric)::text AS reserved_cash,
                 (
                     COALESCE((
                         SELECT SUM(remaining_shares * entry_price)
                         FROM copy_task_risk_lots
                         WHERE follower_account = $1
                           AND LOWER(leader_wallet) = $3
                           AND status = 'open'
                           AND remaining_shares > 0
                     ), 0::numeric)
                     + COALESCE((
                         SELECT SUM(
                             GREATEST(
                                 LEAST(ABS(p.size_tokens::numeric), GREATEST(fl.net_shares, 0::numeric))
                                 - COALESCE(ls.lot_shares, 0::numeric),
                                 0::numeric
                             ) * COALESCE(NULLIF(p.avg_entry_price, '')::numeric, fl.avg_buy_px, 0::numeric)
                         )
                         FROM (
                             SELECT condition_id, token_id,
                                    SUM(CASE WHEN UPPER(side) = 'BUY' THEN ABS(size_tokens::numeric) ELSE -ABS(size_tokens::numeric) END) AS net_shares,
                                    CASE
                                        WHEN SUM(CASE WHEN UPPER(side) = 'BUY' THEN ABS(size_tokens::numeric) ELSE 0::numeric END) > 0
                                        THEN SUM(CASE WHEN UPPER(side) = 'BUY' THEN ABS(size_tokens::numeric) * COALESCE(NULLIF(price, '')::numeric, 0::numeric) ELSE 0::numeric END)
                                             / SUM(CASE WHEN UPPER(side) = 'BUY' THEN ABS(size_tokens::numeric) ELSE 0::numeric END)
                                        ELSE 0::numeric
                                    END AS avg_buy_px
                             FROM fills
                             WHERE user_id = $1 AND LOWER(COALESCE(leader_id, '')) = $3
                             GROUP BY condition_id, token_id
                         ) fl
                         JOIN positions p
                           ON p.user_id = $1
                          AND p.condition_id = fl.condition_id
                          AND p.token_id = fl.token_id
                          AND ABS(p.size_tokens::numeric) > 0.000001
                          AND p.lifecycle <> 'settled'
                         LEFT JOIN (
                             SELECT market_id, outcome_id, SUM(remaining_shares) AS lot_shares
                             FROM copy_task_risk_lots
                             WHERE follower_account = $1
                               AND LOWER(leader_wallet) = $3
                               AND status = 'open'
                               AND remaining_shares > 0
                             GROUP BY market_id, outcome_id
                         ) ls
                           ON ls.market_id = fl.condition_id AND ls.outcome_id = fl.token_id
                     ), 0::numeric)
                     + COALESCE((
                         SELECT SUM(r.reserved_usdc::numeric)
                         FROM order_reservations r
                         LEFT JOIN copy_tasks t ON t.task_id = r.metadata_json->>'task_id'
                         WHERE r.user_id = $1
                           AND r.side = 'BUY'
                           AND r.status = 'active'
                           AND LOWER(COALESCE(NULLIF(r.metadata_json->>'leader_wallet', ''), t.leader_wallet, '')) = $3
                     ), 0::numeric)
                 )::text AS leader_exp",
        )
        .bind(user_id)
        .bind(condition_id)
        .bind(leader_wallet.to_ascii_lowercase())
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| BotError::Storage(format!("account exposure snapshot query failed: {e}")))?;

        let open_count: i64 = row.get("open_count");
        let pos_rows = sqlx::query(
            "SELECT token_id, ABS(size_tokens::numeric)::text AS sz,
                    COALESCE(NULLIF(avg_entry_price, '')::numeric, 0::numeric)::text AS avg_px
             FROM positions
             WHERE user_id = $1 AND ABS(size_tokens::numeric) > 0.000001
               AND lifecycle <> 'settled'
             LIMIT 1000",
        )
        .bind(user_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(|e| BotError::Storage(format!("account open positions query failed: {e}")))?;
        let open_positions: Vec<(String, Decimal, Decimal)> = pos_rows
            .into_iter()
            .map(|r| {
                (
                    r.get::<String, _>("token_id"),
                    parse_dec(&r.get::<String, _>("sz")),
                    parse_dec(&r.get::<String, _>("avg_px")),
                )
            })
            .collect();

        let market_exp = parse_dec(&row.get::<String, _>("market_exp"));
        let total_cost = parse_dec(&row.get::<String, _>("total_cost"));
        let reserved_cash = parse_dec(&row.get::<String, _>("reserved_cash"));
        let total_account_exp = total_cost + reserved_cash;

        let mut snap = AccountExposureSnapshot {
            open_positions_count: open_count.max(0) as usize,
            total_position_cost_usdc: total_cost,
            open_positions,
            unredeemed_usdc: parse_dec(&row.get::<String, _>("unredeemed")),
            market_exposure_usdc: market_exp,
            event_exposure_usdc: total_account_exp,
            category_exposure_usdc: total_account_exp,
            exposure_coverage_complete: total_account_exp <= market_exp,
            leader_exposure_usdc: parse_dec(&row.get::<String, _>("leader_exp")),
            active_reserved_cash_usdc: reserved_cash,
            daily_realized_loss_usdc: Decimal::ZERO,
            net_contributions_usdc: Decimal::ZERO,
            latest_observed_cash_usdc: None,
            latest_cash_observed_at: None,
            latest_cash_covered_fill_id: None,
            cash_change_since_observation: Decimal::ZERO,
            cash_uncertain_usdc: Decimal::ZERO,
        };

        // Aggregate exact event & category exposure across ALL open positions + active BUY
        // reservations using `trade_account_outcome_metadata` when `canonical_account_id` is
        // known; conservatively include any unmapped other-market exposure and mark coverage
        // incomplete whenever holdings outside `condition_id` lack event/category metadata.
        if let Some(cid) = canonical_account_id
            && total_account_exp > market_exp
            && let Some(target_meta) = sqlx::query(
                "SELECT event_id, category_id
                 FROM trade_account_outcome_metadata
                 WHERE canonical_account_id = $1 AND market_id = $2
                 ORDER BY observed_at DESC
                 LIMIT 1",
            )
            .bind(cid)
            .bind(condition_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| BotError::Storage(format!("lookup target outcome metadata failed: {e}")))?
        {
            let target_event: String = target_meta.get("event_id");
            let target_category: String = target_meta.get("category_id");
            let agg_row = sqlx::query(
                "WITH all_exp AS (
                     SELECT condition_id,
                            SUM(ABS(size_tokens::numeric) * COALESCE(NULLIF(avg_entry_price, '')::numeric, 0::numeric)) AS exp
                     FROM positions
                     WHERE user_id = $1 AND ABS(size_tokens::numeric) > 0.000001
                       AND lifecycle <> 'settled'
                     GROUP BY condition_id
                     UNION ALL
                     SELECT condition_id,
                            SUM(reserved_usdc::numeric) AS exp
                     FROM order_reservations
                     WHERE user_id = $1 AND side = 'BUY' AND status = 'active'
                     GROUP BY condition_id
                 ),
                 per_market AS (
                     SELECT condition_id, SUM(exp) AS exp
                     FROM all_exp
                     GROUP BY condition_id
                 ),
                 latest_meta AS (
                     SELECT DISTINCT ON (market_id) market_id, event_id, category_id
                     FROM trade_account_outcome_metadata
                     WHERE canonical_account_id = $2
                     ORDER BY market_id, observed_at DESC
                 )
                 SELECT
                     COALESCE(SUM(CASE WHEN pm.condition_id = $3 OR lm.event_id = $4 OR lm.event_id IS NULL THEN pm.exp ELSE 0 END), 0::numeric)::text AS event_exp,
                     COALESCE(SUM(CASE WHEN pm.condition_id = $3 OR lm.category_id = $5 OR lm.category_id IS NULL THEN pm.exp ELSE 0 END), 0::numeric)::text AS cat_exp,
                     BOOL_AND(pm.condition_id = $3 OR (lm.event_id IS NOT NULL AND lm.category_id IS NOT NULL)) AS all_mapped
                 FROM per_market pm
                 LEFT JOIN latest_meta lm ON lm.market_id = pm.condition_id",
            )
            .bind(user_id)
            .bind(cid)
            .bind(condition_id)
            .bind(&target_event)
            .bind(&target_category)
            .fetch_one(&mut **tx)
            .await
            .map_err(|e| {
                BotError::Storage(format!("aggregate event/category exposure failed: {e}"))
            })?;
            snap.event_exposure_usdc = parse_dec(&agg_row.get::<String, _>("event_exp"));
            snap.category_exposure_usdc = parse_dec(&agg_row.get::<String, _>("cat_exp"));
            snap.exposure_coverage_complete = agg_row
                .get::<Option<bool>, _>("all_mapped")
                .unwrap_or(false);
        }

        let mut loss_day_found = false;
        if let Some(cid) = canonical_account_id {
            let cash = SettledCash::read(tx, cid).await?;
            let obs_collateral_asset = cash
                .as_ref()
                .map_or_else(|| "pUSD".to_owned(), |cash| cash.collateral_asset.clone());
            if let Some(cash) = cash {
                snap.latest_observed_cash_usdc = Some(cash.observed_usdc);
                snap.latest_cash_observed_at = Some(cash.read_at);
                snap.latest_cash_covered_fill_id = Some(cash.covered_fill_id);
                snap.cash_change_since_observation = cash.change_since_usdc;
                snap.cash_uncertain_usdc = cash.uncertain_usdc;
            }

            let net_contrib_s: String = sqlx::query_scalar(
                "SELECT COALESCE(
                     SUM(
                         CASE
                             WHEN movement_kind IN ('deposit', 'transfer_in') THEN amount
                             ELSE -amount
                         END
                     ),
                     0::numeric
                 )::text
                 FROM trade_account_cash_movements
                 WHERE canonical_account_id = $1
                   AND LOWER(collateral_asset) = LOWER($2)",
            )
            .bind(cid)
            .bind(&obs_collateral_asset)
            .fetch_one(&mut **tx)
            .await
            .map_err(|e| {
                BotError::Storage(format!("account net contributions query failed: {e}"))
            })?;
            snap.net_contributions_usdc = parse_dec(&net_contrib_s);

            if let Some(day_net) = sqlx::query_scalar::<_, String>(
                "SELECT realized_net::text
                 FROM trade_account_loss_days
                 WHERE canonical_account_id = $1 AND recognition_day = CURRENT_DATE",
            )
            .bind(cid)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| BotError::Storage(format!("account loss_days query failed: {e}")))?
            {
                loss_day_found = true;
                let net = parse_dec(&day_net);
                if net < Decimal::ZERO {
                    snap.daily_realized_loss_usdc = -net;
                }
            }
        }

        if !loss_day_found {
            let fills_net_s: String = sqlx::query_scalar(
                "SELECT COALESCE(
                     SUM((fill_json->>'realized_pnl_usdc')::numeric),
                     0::numeric
                 )::text
                 FROM fills
                 WHERE user_id = $1
                   AND created_at >= CURRENT_DATE
                   AND fill_json ? 'realized_pnl_usdc'",
            )
            .bind(user_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|e| {
                BotError::Storage(format!(
                    "account daily fills realized_pnl query failed: {e}"
                ))
            })?;
            let net = parse_dec(&fills_net_s);
            if net < Decimal::ZERO {
                snap.daily_realized_loss_usdc = -net;
            }
        }

        Ok(snap)
    }

    /// Persist append-only verified Gamma outcome/market/event/category metadata into
    /// `trade_account_outcome_metadata` so multi-market portfolios have complete event and
    /// category exposure coverage.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_outcome_metadata(
        pool: &PgPool,
        canonical_account_id: Uuid,
        token_id: &str,
        market_id: &str,
        event_id: &str,
        category_id: &str,
        tick_size: Decimal,
        minimum_shares: Decimal,
        negative_risk: bool,
        now: DateTime<Utc>,
    ) -> BotResult<()> {
        let token_clean = token_id.trim();
        let market_clean = market_id.trim();
        let event_clean = event_id.trim();
        let category_raw = category_id.trim();
        let category_clean = if category_raw.is_empty() {
            "uncategorized"
        } else {
            category_raw
        };
        if token_clean.is_empty()
            || market_clean.is_empty()
            || event_clean.is_empty()
            || token_clean.len() > 256
            || market_clean.len() > 256
            || event_clean.len() > 256
            || category_clean.len() > 256
        {
            return Err(BotError::Validation(
                "outcome metadata fields must be non-empty and <= 256 bytes".into(),
            ));
        }
        let tick_safe = if tick_size > Decimal::ZERO && tick_size < Decimal::ONE {
            tick_size
        } else {
            Decimal::new(1, 2)
        };
        let min_shares_safe = if minimum_shares > Decimal::ZERO {
            minimum_shares
        } else {
            Decimal::ONE
        };
        let payload_sha256 = hex::encode(Sha256::digest(
            format!(
                "gamma_outcome_metadata.v1|{token_clean}|{market_clean}|{event_clean}|{category_clean}|{tick_safe}|{min_shares_safe}|{negative_risk}"
            )
            .as_bytes(),
        ));
        let token_sha = hex::encode(Sha256::digest(token_clean.as_bytes()));
        let evidence_id = format!("gamma:{}:{}", &payload_sha256[..32], &token_sha[..16]);
        let evidence_sha256 = hex::encode(Sha256::digest(
            format!("{canonical_account_id}|{evidence_id}|{payload_sha256}").as_bytes(),
        ));
        let valid_until = now + Duration::seconds(290);

        sqlx::query(
            "INSERT INTO trade_account_outcome_metadata (
                 canonical_account_id, evidence_id, evidence_sha256, payload_sha256,
                 token_id, market_id, event_id, category_id, collateral_asset,
                 tick_size, minimum_shares, negative_risk, observed_at, valid_until
             ) VALUES (
                 $1, $2, $3, $4,
                 $5, $6, $7, $8, 'pUSD',
                 $9::numeric, $10::numeric, $11, $12, $13
             )
             ON CONFLICT (canonical_account_id, evidence_id) DO NOTHING",
        )
        .bind(canonical_account_id)
        .bind(&evidence_id)
        .bind(&evidence_sha256)
        .bind(&payload_sha256)
        .bind(token_clean)
        .bind(market_clean)
        .bind(event_clean)
        .bind(category_clean)
        .bind(tick_safe.to_string())
        .bind(min_shares_safe.to_string())
        .bind(negative_risk)
        .bind(now)
        .bind(valid_until)
        .execute(pool)
        .await
        .map_err(|e| {
            BotError::Storage(format!("insert trade_account_outcome_metadata failed: {e}"))
        })?;
        Ok(())
    }

    /// Read the current `(max_fill_id, max_movement_id)` cash checkpoint for `canonical_account_id`
    /// prior to an off-lock venue balance read so `record_cash_observation_checked` can reject any
    /// observation whose underlying fill or cash-movement watermark advanced mid-flight.
    pub async fn read_cash_checkpoint(
        pool: &PgPool,
        canonical_account_id: Uuid,
        collateral_asset: &str,
    ) -> BotResult<(i64, i64)> {
        let row = sqlx::query(
            "SELECT
                 COALESCE((
                     SELECT MAX(f.id)
                     FROM fills f
                     JOIN trade_accounts a ON a.financial_scope = f.user_id
                     WHERE a.canonical_account_id = $1
                 ), 0)::bigint AS max_fill_id,
                 COALESCE((
                     SELECT MAX(m.movement_id)
                     FROM trade_account_cash_movements m
                     WHERE m.canonical_account_id = $1
                       AND LOWER(m.collateral_asset) = LOWER($2)
                 ), 0)::bigint AS max_movement_id",
        )
        .bind(canonical_account_id)
        .bind(collateral_asset)
        .fetch_one(pool)
        .await
        .map_err(|e| BotError::Storage(format!("read_cash_checkpoint failed: {e}")))?;
        Ok((row.get("max_fill_id"), row.get("max_movement_id")))
    }

    /// Persist an append-only verified cash observation into `trade_account_cash_observations`
    /// and atomically advance `trade_account_financial_state.revision` so idle accounts can
    /// continuously refresh immutable cash evidence without hitting the `(canonical_account_id,
    /// financial_revision)` uniqueness constraint.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_cash_observation(
        pool: &PgPool,
        canonical_account_id: Uuid,
        owner_id: Uuid,
        owner_epoch: i64,
        cash_amount_usdc: Decimal,
        collateral_asset: &str,
        evidence_reference: &str,
        now: DateTime<Utc>,
    ) -> BotResult<()> {
        let _ = Self::record_cash_observation_checked(
            pool,
            canonical_account_id,
            owner_id,
            owner_epoch,
            cash_amount_usdc,
            collateral_asset,
            evidence_reference,
            now,
            None,
        )
        .await?;
        Ok(())
    }

    /// Persist a verified cash observation under `PostgresAccountFinancialLock`, optionally
    /// verifying that `(max_fill_id, max_movement_id)` has not changed since the pre-HTTP-fetch
    /// checkpoint. Returns `Ok(false)` without writing if a fill or cash movement landed while the
    /// off-lock venue balance read was in flight. While an order is open the cash is an
    /// estimate and stored as `incomplete`, see [`SettledCash::behind_open_orders`].
    #[allow(clippy::too_many_arguments)]
    pub async fn record_cash_observation_checked(
        pool: &PgPool,
        canonical_account_id: Uuid,
        owner_id: Uuid,
        owner_epoch: i64,
        cash_amount_usdc: Decimal,
        collateral_asset: &str,
        evidence_reference: &str,
        now: DateTime<Utc>,
        expected_checkpoint: Option<(i64, i64)>,
    ) -> BotResult<bool> {
        let mut tx = pool.begin().await.map_err(|e| {
            BotError::Storage(format!("begin record_cash_observation tx failed: {e}"))
        })?;

        let lock_scope: String = sqlx::query_scalar(
            "SELECT financial_scope FROM trade_accounts WHERE canonical_account_id = $1",
        )
        .bind(canonical_account_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("lookup cash obs account scope failed: {e}")))?
        .unwrap_or_else(|| canonical_account_id.to_string());
        PostgresAccountFinancialLock::acquire(&mut tx, &lock_scope).await?;

        sqlx::query(
            "INSERT INTO trade_account_financial_state (canonical_account_id, revision)
             VALUES ($1, 1)
             ON CONFLICT (canonical_account_id) DO NOTHING",
        )
        .bind(canonical_account_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("init financial_state failed: {e}")))?;

        let fin_rev: i64 = sqlx::query_scalar(
            "SELECT revision FROM trade_account_financial_state
             WHERE canonical_account_id = $1
             FOR UPDATE",
        )
        .bind(canonical_account_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("lock financial_state failed: {e}")))?;

        let acct_rev: i64 = sqlx::query_scalar(
            "SELECT COALESCE((SELECT revision FROM trade_accounts WHERE canonical_account_id = $1), 1)",
        )
        .bind(canonical_account_id)
        .fetch_one(&mut *tx)
        .await
        .unwrap_or(1);

        let max_fill: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(f.id), 0)
             FROM fills f
             JOIN trade_accounts a ON a.financial_scope = f.user_id
             WHERE a.canonical_account_id = $1",
        )
        .bind(canonical_account_id)
        .fetch_one(&mut *tx)
        .await
        .unwrap_or(0);

        if let Some((expected_fill, expected_move)) = expected_checkpoint {
            let max_move: i64 = sqlx::query_scalar(
                "SELECT COALESCE(MAX(movement_id), 0)
                 FROM trade_account_cash_movements
                 WHERE canonical_account_id = $1
                   AND LOWER(collateral_asset) = LOWER($2)",
            )
            .bind(canonical_account_id)
            .bind(collateral_asset)
            .fetch_one(&mut *tx)
            .await
            .unwrap_or(0);
            if max_fill != expected_fill || max_move != expected_move {
                let _ = tx.rollback().await;
                return Ok(false);
            }
        }

        let ((cash_amount_usdc, uncertain_usdc), coverage) =
            if has_open_orders(&mut tx, &lock_scope, None).await? {
                let cash = SettledCash::behind_open_orders(
                    &mut tx,
                    canonical_account_id,
                    &lock_scope,
                    cash_amount_usdc,
                )
                .await?;
                (cash, "incomplete")
            } else {
                ((cash_amount_usdc, Decimal::ZERO), "complete")
            };
        let payload_str = format!(
            "{canonical_account_id}|{fin_rev}|{max_fill}|{collateral_asset}|{cash_amount_usdc}"
        );
        let hash = hex::encode(Sha256::digest(payload_str.as_bytes()));

        sqlx::query(
            "INSERT INTO trade_account_cash_observations (
                 observation_id, canonical_account_id, account_revision,
                 owner_id, owner_epoch, financial_revision, covered_fill_id,
                 collateral_asset, cash_amount, coverage,
                 observed_at, valid_until, evidence_reference, evidence_sha256, payload_sha256,
                 uncertain_usdc
             ) VALUES (
                 $1, $2, $3, $4, $5, $6, $7, $8, $9::numeric, $14,
                 $10, $11, $12, $13, $13, $15::numeric
             )",
        )
        .bind(Uuid::new_v4())
        .bind(canonical_account_id)
        .bind(acct_rev.max(1))
        .bind(owner_id)
        .bind(owner_epoch.max(1))
        .bind(fin_rev.max(1))
        .bind(max_fill.max(0))
        .bind(collateral_asset)
        .bind(cash_amount_usdc.max(Decimal::ZERO).to_string())
        .bind(now)
        .bind(now + Duration::seconds(180))
        .bind(evidence_reference)
        .bind(&hash)
        .bind(coverage)
        .bind(uncertain_usdc.to_string())
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("record_cash_observation failed: {e}")))?;

        let advanced: Option<i64> = sqlx::query_scalar(
            "UPDATE trade_account_financial_state
             SET revision = revision + 1, updated_at = clock_timestamp()
             WHERE canonical_account_id = $1 AND revision = $2
             RETURNING revision",
        )
        .bind(canonical_account_id)
        .bind(fin_rev)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("advance financial_state revision failed: {e}")))?;

        if advanced.is_none() {
            return Err(BotError::Storage("financial_checkpoint_changed".into()));
        }

        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit cash observation tx failed: {e}")))?;
        Ok(true)
    }
}
