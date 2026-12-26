//! PostgreSQL repositories for copy tasks, stale submission locks, leader sell-safety scopes and
//! the history that `profile-leader` reads.

use std::collections::BTreeSet;
use std::str::FromStr;

use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sqlx::postgres::PgPool;
use sqlx::{Acquire, PgConnection, Row};

use crate::discovery::{ProfileClosedPositionRow, ProfileTradeRow};
use crate::error::{BotError, BotResult};
use crate::math::units::EvmAddress;
use crate::policy::codecs::CopyTaskCodec;
use crate::policy::domain::{CopyTask, CopyTaskStatus};
use crate::storage::postgres::locks_and_repos::{CopyTaskRepo, PostgresAccountFinancialLock};

fn parse_dec(raw: &str) -> Decimal {
    Decimal::from_str_exact(raw.trim())
        .or_else(|_| Decimal::from_str(raw.trim()))
        .unwrap_or(Decimal::ZERO)
}

fn parse_opt_dec(raw: Option<&str>) -> Option<Decimal> {
    raw.and_then(|s| {
        let t = s.trim();
        if t.is_empty() {
            None
        } else {
            Decimal::from_str_exact(t)
                .or_else(|_| Decimal::from_str(t))
                .ok()
        }
    })
}

fn decode_copy_task_row(r: &sqlx::postgres::PgRow) -> BotResult<CopyTask> {
    let mut map = Map::new();
    map.insert("task_id".into(), Value::String(r.get("task_id")));
    map.insert("name".into(), Value::String(r.get("name")));
    map.insert(
        "leader_wallet".into(),
        Value::String(r.get("leader_wallet")),
    );
    map.insert(
        "follower_account".into(),
        Value::String(r.get("follower_account")),
    );
    map.insert("status".into(), Value::String(r.get("status")));
    map.insert(
        "monitoring_mode".into(),
        Value::String(r.get("monitoring_mode")),
    );
    map.insert("sizing_mode".into(), Value::String(r.get("sizing_mode")));
    map.insert(
        "notifications_muted".into(),
        Value::Bool(r.get("notifications_muted")),
    );
    let ver: i32 = r.get("version");
    map.insert("version".into(), json!(ver));
    let cfg: Value = r.get("configuration");
    map.insert("configuration".into(), cfg);
    CopyTaskCodec.decode_row(&map)
}

/// Filter & pagination parameters for `ExtendedCopyTaskRepo::list_tasks`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskListFilter {
    pub follower_account: Option<String>,
    pub leader_wallet: Option<String>,
    pub status: Option<String>,
    pub include_deleted: bool,
    pub limit: i64,
    pub offset: i64,
}

impl Default for TaskListFilter {
    fn default() -> Self {
        Self {
            follower_account: None,
            leader_wallet: None,
            status: None,
            include_deleted: false,
            limit: 100,
            offset: 0,
        }
    }
}

/// Exact spend totals aggregated from `copy_task_fill_ledger` and active `copy_task_budget_reservations`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskSpendTotals {
    pub task_id: String,
    pub spent_total_usdc: Decimal,
    pub spent_daily_usdc: Decimal,
    pub spent_market_usdc: Decimal,
    pub has_task_market_entry: bool,
    pub has_global_market_entry: bool,
}

/// Extended repository operations over `copy_tasks`, `copy_task_fill_ledger`, and `copy_task_budget_reservations`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ExtendedCopyTaskRepo;

impl ExtendedCopyTaskRepo {
    pub async fn list_tasks(pool: &PgPool, filter: &TaskListFilter) -> BotResult<Vec<CopyTask>> {
        let limit = filter.limit.clamp(1, 1000);
        let offset = filter.offset.max(0);
        let leader_lc = filter
            .leader_wallet
            .as_ref()
            .map(|s| s.trim().to_ascii_lowercase());
        let follower_tr = filter
            .follower_account
            .as_ref()
            .map(|s| s.trim().to_owned());
        let status_tr = filter
            .status
            .as_ref()
            .map(|s| s.trim().to_ascii_lowercase());

        let rows = sqlx::query(
            "SELECT task_id, name, leader_wallet, follower_account, status, monitoring_mode,
                    sizing_mode, notifications_muted, version, configuration
             FROM copy_tasks
             WHERE ($1::text IS NULL OR follower_account = $1)
               AND ($2::text IS NULL OR leader_wallet = $2)
               AND ($3::text IS NULL OR status = $3)
               AND ($4::boolean OR status <> 'deleted')
             ORDER BY created_at DESC, task_id ASC
             LIMIT $5 OFFSET $6",
        )
        .bind(follower_tr.as_deref())
        .bind(leader_lc.as_deref())
        .bind(status_tr.as_deref())
        .bind(filter.include_deleted)
        .bind(limit)
        .bind(offset)
        .fetch_all(pool)
        .await
        .map_err(|e| BotError::Storage(format!("list_tasks failed: {e}")))?;

        let mut tasks = Vec::with_capacity(rows.len());
        for r in &rows {
            tasks.push(decode_copy_task_row(r)?);
        }
        Ok(tasks)
    }

    pub async fn list_active_tasks(pool: &PgPool) -> BotResult<Vec<CopyTask>> {
        let rows = sqlx::query(
            "SELECT task_id, name, leader_wallet, follower_account, status, monitoring_mode,
                    sizing_mode, notifications_muted, version, configuration
             FROM copy_tasks
             WHERE status = 'active' AND deleted_at IS NULL
             ORDER BY task_id ASC",
        )
        .fetch_all(pool)
        .await
        .map_err(|e| BotError::Storage(format!("list_active_tasks failed: {e}")))?;

        let mut tasks = Vec::with_capacity(rows.len());
        for r in &rows {
            tasks.push(decode_copy_task_row(r)?);
        }
        Ok(tasks)
    }

    /// Optimistic CAS task update (`WHERE task_id = $1 AND version = $2`), bumping `version = version + 1`.
    pub async fn update_task_cas(
        pool: &PgPool,
        task: &CopyTask,
        expected_version: i64,
    ) -> BotResult<CopyTask> {
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire update_task_cas failed: {e}")))?;
        Self::update_task_in_tx(&mut conn, task, expected_version).await
    }

    async fn update_task_in_tx(
        conn: &mut PgConnection,
        task: &CopyTask,
        expected_version: i64,
    ) -> BotResult<CopyTask> {
        if expected_version <= 0 {
            return Err(BotError::Validation(
                "expected_version must be positive".into(),
            ));
        }
        let mut updated = task.clone();
        updated.version = expected_version.saturating_add(1);
        updated.validate()?;

        let cfg = CopyTaskCodec.encode_configuration_value(&updated);
        let expected_i32 = i32::try_from(expected_version)
            .map_err(|_| BotError::Validation("expected_version overflow".into()))?;

        let new_ver_opt: Option<i32> = sqlx::query_scalar(
            "UPDATE copy_tasks
             SET name = $3,
                 leader_wallet = $4,
                 follower_account = $5,
                 status = $6,
                 monitoring_mode = $7,
                 sizing_mode = $8,
                 notifications_muted = $9,
                 version = version + 1,
                 configuration = $10,
                 updated_at = NOW()
             WHERE task_id = $1
               AND version = $2
               AND status <> 'deleted'
             RETURNING version",
        )
        .bind(&updated.task_id)
        .bind(expected_i32)
        .bind(&updated.name)
        .bind(updated.leader_wallet.to_ascii_lowercase())
        .bind(&updated.follower_account)
        .bind(updated.status.as_str())
        .bind(updated.monitoring_mode.as_str())
        .bind(&updated.sizing_mode)
        .bind(updated.notifications_muted)
        .bind(cfg)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|e| BotError::Storage(format!("update_task_cas failed: {e}")))?;

        let Some(new_ver) = new_ver_opt else {
            return Err(BotError::Conflict(
                "copy_task version conflict or task deleted/missing".into(),
            ));
        };
        updated.version = i64::from(new_ver);
        Ok(updated)
    }

    /// Bring a deleted task back with the definition of `task`, bumping `version = version + 1`.
    pub async fn restore_task_cas(
        pool: &PgPool,
        task: &CopyTask,
        expected_version: i64,
    ) -> BotResult<CopyTask> {
        let expected_i32 = i32::try_from(expected_version)
            .map_err(|_| BotError::Validation("expected_version overflow".into()))?;
        let mut tx = pool
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin restore_task_cas failed: {e}")))?;
        let restored = sqlx::query(
            "UPDATE copy_tasks SET status = 'paused', deleted_at = NULL
             WHERE task_id = $1 AND version = $2 AND status = 'deleted'",
        )
        .bind(&task.task_id)
        .bind(expected_i32)
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("restore_task_cas failed: {e}")))?;
        if restored.rows_affected() != 1 {
            return Err(BotError::Conflict(
                "copy_task changed while it was restored".into(),
            ));
        }
        let updated = Self::update_task_in_tx(&mut tx, task, expected_version).await?;
        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit restore_task_cas failed: {e}")))?;
        Ok(updated)
    }

    /// Optimistic CAS status toggle (`active` / `paused`), bumping `version = version + 1`.
    pub async fn set_task_status_cas(
        pool: &PgPool,
        task_id: &str,
        expected_version: i64,
        next_status: CopyTaskStatus,
    ) -> BotResult<CopyTask> {
        if !matches!(next_status, CopyTaskStatus::Active | CopyTaskStatus::Paused) {
            return Err(BotError::Validation(
                "set_task_status_cas only accepts active or paused; use delete_task for deletion"
                    .into(),
            ));
        }
        if expected_version <= 0 {
            return Err(BotError::Validation(
                "expected_version must be positive".into(),
            ));
        }
        let expected_i32 = i32::try_from(expected_version)
            .map_err(|_| BotError::Validation("expected_version overflow".into()))?;

        let row_opt = sqlx::query(
            "UPDATE copy_tasks
             SET status = $3,
                 version = version + 1,
                 updated_at = NOW()
             WHERE task_id = $1
               AND version = $2
               AND status <> 'deleted'
             RETURNING task_id, name, leader_wallet, follower_account, status, monitoring_mode,
                       sizing_mode, notifications_muted, version, configuration",
        )
        .bind(task_id)
        .bind(expected_i32)
        .bind(next_status.as_str())
        .fetch_optional(pool)
        .await
        .map_err(|e| BotError::Storage(format!("set_task_status_cas failed: {e}")))?;

        let Some(row) = row_opt else {
            return Err(BotError::Conflict(
                "copy_task status CAS failed: version mismatch or task missing/deleted".into(),
            ));
        };
        decode_copy_task_row(&row)
    }

    /// Soft-delete a `copy_tasks` row (`status = 'deleted'`, `deleted_at = NOW()`), respecting
    /// `ON DELETE RESTRICT` ledger references while enforcing optional `expected_version` CAS.
    pub async fn delete_task(
        pool: &PgPool,
        task_id: &str,
        expected_version: Option<i64>,
    ) -> BotResult<bool> {
        let res = if let Some(exp) = expected_version {
            let exp_i32 = i32::try_from(exp)
                .map_err(|_| BotError::Validation("expected_version overflow".into()))?;
            let r = sqlx::query(
                "UPDATE copy_tasks
                 SET status = 'deleted',
                     deleted_at = COALESCE(deleted_at, NOW()),
                     version = version + 1,
                     updated_at = NOW()
                 WHERE task_id = $1
                   AND version = $2
                   AND status <> 'deleted'",
            )
            .bind(task_id)
            .bind(exp_i32)
            .execute(pool)
            .await
            .map_err(|e| BotError::Storage(format!("delete_task CAS failed: {e}")))?;

            if r.rows_affected() == 0 {
                let exists: Option<String> =
                    sqlx::query_scalar("SELECT status FROM copy_tasks WHERE task_id = $1")
                        .bind(task_id)
                        .fetch_optional(pool)
                        .await
                        .map_err(|e| BotError::Storage(format!("check delete_task failed: {e}")))?;
                if let Some(st) = exists
                    && st != "deleted"
                {
                    return Err(BotError::Conflict(
                        "delete_task version mismatch on active/paused task".into(),
                    ));
                }
                return Ok(false);
            }
            r
        } else {
            sqlx::query(
                "UPDATE copy_tasks
                 SET status = 'deleted',
                     deleted_at = COALESCE(deleted_at, NOW()),
                     version = version + 1,
                     updated_at = NOW()
                 WHERE task_id = $1
                   AND status <> 'deleted'",
            )
            .bind(task_id)
            .execute(pool)
            .await
            .map_err(|e| BotError::Storage(format!("delete_task failed: {e}")))?
        };
        Ok(res.rows_affected() == 1)
    }

    /// Compute exact settled + active-reserved spend totals (`total`, rolling `24h`, and per-`market_id`).
    pub async fn get_task_spend_totals(
        pool: &PgPool,
        task_id: &str,
        follower_account: Option<&str>,
        market_id: Option<&str>,
        now: DateTime<Utc>,
    ) -> BotResult<TaskSpendTotals> {
        let cutoff_24h = now - Duration::hours(24);
        let row = sqlx::query(
            "SELECT
                 (
                     COALESCE((SELECT SUM(notional) FROM copy_task_fill_ledger WHERE task_id = $1), 0::numeric)
                     + COALESCE((
                         SELECT SUM(amount - settled_notional)
                         FROM copy_task_budget_reservations
                         WHERE task_id = $1
                           AND status = 'reserved'
                           AND (execution_state = 'retained' OR expires_at > $2)
                     ), 0::numeric)
                 )::text AS spent_total,
                 (
                     COALESCE((
                         SELECT SUM(notional) FROM copy_task_fill_ledger
                         WHERE task_id = $1 AND occurred_at >= $3
                     ), 0::numeric)
                     + COALESCE((
                         SELECT SUM(amount - settled_notional)
                         FROM copy_task_budget_reservations
                         WHERE task_id = $1
                           AND status = 'reserved'
                           AND reserved_at >= $3
                           AND (execution_state = 'retained' OR expires_at > $2)
                     ), 0::numeric)
                 )::text AS spent_daily,
                 (
                     CASE WHEN $4::text IS NULL THEN 0::numeric ELSE (
                         COALESCE((
                             SELECT SUM(notional) FROM copy_task_fill_ledger
                             WHERE task_id = $1 AND market_id = $4
                         ), 0::numeric)
                         + COALESCE((
                             SELECT SUM(amount - settled_notional)
                             FROM copy_task_budget_reservations
                             WHERE task_id = $1
                               AND market_id = $4
                               AND status = 'reserved'
                               AND (execution_state = 'retained' OR expires_at > $2)
                         ), 0::numeric)
                     ) END
                 )::text AS spent_market,
                 CASE WHEN $4::text IS NULL THEN false ELSE (
                     EXISTS (SELECT 1 FROM copy_task_fill_ledger WHERE task_id = $1 AND market_id = $4)
                     OR EXISTS (
                         SELECT 1 FROM copy_task_budget_reservations
                         WHERE task_id = $1 AND market_id = $4
                           AND status = 'reserved'
                           AND (execution_state = 'retained' OR expires_at > $2)
                     )
                 ) END AS has_task_market_entry,
                 CASE WHEN $4::text IS NULL OR $5::text IS NULL THEN false ELSE (
                     EXISTS (
                         SELECT 1 FROM copy_task_fill_ledger
                         WHERE follower_account = $5 AND market_id = $4
                     )
                     OR EXISTS (
                         SELECT 1 FROM positions
                         WHERE user_id = $5 AND condition_id = $4 AND ABS(size_tokens::numeric) > 0.000000000001
                     )
                 ) END AS has_global_market_entry",
        )
        .bind(task_id)
        .bind(now)
        .bind(cutoff_24h)
        .bind(market_id)
        .bind(follower_account)
        .fetch_one(pool)
        .await
        .map_err(|e| BotError::Storage(format!("get_task_spend_totals failed: {e}")))?;

        let total_s: String = row.get("spent_total");
        let daily_s: String = row.get("spent_daily");
        let market_s: String = row.get("spent_market");

        Ok(TaskSpendTotals {
            task_id: task_id.to_owned(),
            spent_total_usdc: parse_dec(&total_s),
            spent_daily_usdc: parse_dec(&daily_s),
            spent_market_usdc: parse_dec(&market_s),
            has_task_market_entry: row.get("has_task_market_entry"),
            has_global_market_entry: row.get("has_global_market_entry"),
        })
    }
}

/// Expose all extended `CopyTaskRepo` methods directly on `CopyTaskRepo` as well.
impl CopyTaskRepo {
    pub async fn list_tasks(pool: &PgPool, filter: &TaskListFilter) -> BotResult<Vec<CopyTask>> {
        ExtendedCopyTaskRepo::list_tasks(pool, filter).await
    }

    pub async fn list_active_tasks(pool: &PgPool) -> BotResult<Vec<CopyTask>> {
        ExtendedCopyTaskRepo::list_active_tasks(pool).await
    }

    pub async fn update_task_cas(
        pool: &PgPool,
        task: &CopyTask,
        expected_version: i64,
    ) -> BotResult<CopyTask> {
        ExtendedCopyTaskRepo::update_task_cas(pool, task, expected_version).await
    }

    pub async fn set_task_status_cas(
        pool: &PgPool,
        task_id: &str,
        expected_version: i64,
        next_status: CopyTaskStatus,
    ) -> BotResult<CopyTask> {
        ExtendedCopyTaskRepo::set_task_status_cas(pool, task_id, expected_version, next_status)
            .await
    }

    pub async fn delete_task(
        pool: &PgPool,
        task_id: &str,
        expected_version: Option<i64>,
    ) -> BotResult<bool> {
        ExtendedCopyTaskRepo::delete_task(pool, task_id, expected_version).await
    }

    pub async fn get_task_spend_totals(
        pool: &PgPool,
        task_id: &str,
        follower_account: Option<&str>,
        market_id: Option<&str>,
        now: DateTime<Utc>,
    ) -> BotResult<TaskSpendTotals> {
        ExtendedCopyTaskRepo::get_task_spend_totals(pool, task_id, follower_account, market_id, now)
            .await
    }
}

/// Stale pre-POST submission lock observation (`orders.status IN ('pending_lock', 'pending')`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StaleSubmissionLockRow {
    pub idempotency_key: String,
    pub user_id: String,
    pub status: String,
    pub reservation_id: Option<String>,
    pub age_seconds: i64,
    pub has_unresolved_dispatch: bool,
    pub has_venue_bound_reservation: bool,
    pub safe_to_expire: bool,
}

/// Summary of `StaleLocksRepo::resolve_stale_submission_locks`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StaleLocksResolutionReport {
    pub ttl_seconds: i64,
    pub applied: bool,
    pub expired_keys: Vec<String>,
    pub deferred_reconciliation_keys: Vec<String>,
}

/// Repository inspecting and safely resolving stale pre-POST submission locks (`orders` `pending_lock`
/// rows and any optional `order_submission_locks` table) after cross-checking `orders`,
/// `order_reservations`, and `trade_owner_dispatches`.
#[derive(Debug, Clone, Copy, Default)]
pub struct StaleLocksRepo;

impl StaleLocksRepo {
    pub async fn list_stale_submission_locks(
        pool: &PgPool,
        ttl_secs: i64,
        user_id_opt: Option<&str>,
    ) -> BotResult<Vec<StaleSubmissionLockRow>> {
        let effective_ttl = ttl_secs.max(1);
        let rows = sqlx::query(
            "SELECT
                 o.idempotency_key,
                 o.user_id,
                 o.status,
                 o.request_json->>'reservation_id' AS reservation_id,
                 GREATEST(0, EXTRACT(EPOCH FROM (clock_timestamp() - o.updated_at))::bigint) AS age_seconds,
                 EXISTS (
                     SELECT 1 FROM trade_owner_dispatches d
                     WHERE (
                         d.intent_key = o.idempotency_key
                         OR d.dispatch_key = o.idempotency_key
                         OR (
                             COALESCE(o.request_json->>'reservation_id', '') <> ''
                             AND d.reservation_id = o.request_json->>'reservation_id'
                         )
                     )
                     AND d.state IN ('admitted', 'unknown')
                 ) AS has_unresolved_dispatch,
                 EXISTS (
                     SELECT 1 FROM order_reservations r
                     WHERE (
                         r.order_id = o.idempotency_key
                         OR (
                             COALESCE(o.request_json->>'reservation_id', '') <> ''
                             AND r.id = o.request_json->>'reservation_id'
                         )
                     )
                     AND r.venue_order_id IS NOT NULL
                 ) AS has_venue_bound_reservation
             FROM orders o
             WHERE o.status IN ('pending_lock', 'pending')
               AND o.order_id IS NULL
               AND o.updated_at <= clock_timestamp() - ($1 * interval '1 second')
               AND ($2::text IS NULL OR o.user_id = $2)
             ORDER BY o.updated_at ASC, o.idempotency_key ASC",
        )
        .bind(effective_ttl)
        .bind(user_id_opt)
        .fetch_all(pool)
        .await
        .map_err(|e| BotError::Storage(format!("list_stale_submission_locks failed: {e}")))?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let has_disp: bool = r.get("has_unresolved_dispatch");
            let has_bound_res: bool = r.get("has_venue_bound_reservation");
            out.push(StaleSubmissionLockRow {
                idempotency_key: r.get("idempotency_key"),
                user_id: r.get("user_id"),
                status: r.get("status"),
                reservation_id: r.get("reservation_id"),
                age_seconds: r.get("age_seconds"),
                has_unresolved_dispatch: has_disp,
                has_venue_bound_reservation: has_bound_res,
                safe_to_expire: !has_disp && !has_bound_res,
            });
        }
        Ok(out)
    }

    pub async fn resolve_stale_submission_locks(
        pool: &PgPool,
        ttl_secs: i64,
        user_id_opt: Option<&str>,
        apply: bool,
    ) -> BotResult<StaleLocksResolutionReport> {
        let effective_ttl = ttl_secs.max(1);
        let candidates =
            Self::list_stale_submission_locks(pool, effective_ttl, user_id_opt).await?;
        let mut expired_keys = Vec::new();
        let mut deferred_keys = Vec::new();

        if !apply {
            for c in candidates {
                if c.safe_to_expire {
                    expired_keys.push(c.idempotency_key);
                } else {
                    deferred_keys.push(c.idempotency_key);
                }
            }
            return Ok(StaleLocksResolutionReport {
                ttl_seconds: effective_ttl,
                applied: false,
                expired_keys,
                deferred_reconciliation_keys: deferred_keys,
            });
        }

        for c in candidates {
            if !c.safe_to_expire {
                deferred_keys.push(c.idempotency_key);
                continue;
            }

            let mut conn = pool.acquire().await.map_err(|e| {
                BotError::Storage(format!("acquire stale lock resolve conn failed: {e}"))
            })?;
            let mut tx = conn.begin().await.map_err(|e| {
                BotError::Storage(format!("begin stale lock resolve tx failed: {e}"))
            })?;

            if !c.user_id.trim().is_empty() {
                PostgresAccountFinancialLock::acquire(&mut tx, &c.user_id).await?;
            }

            let locked = sqlx::query(
                "SELECT status, order_id, request_json->>'reservation_id' AS reservation_id
                 FROM orders
                 WHERE idempotency_key = $1
                   AND user_id = $2
                   AND updated_at <= clock_timestamp() - ($3 * interval '1 second')
                 FOR UPDATE",
            )
            .bind(&c.idempotency_key)
            .bind(&c.user_id)
            .bind(effective_ttl)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| BotError::Storage(format!("re-lock stale order failed: {e}")))?;

            let Some(ord_row) = locked else {
                continue;
            };
            let st: String = ord_row.get("status");
            let oid: Option<String> = ord_row.get("order_id");
            let res_id: Option<String> = ord_row.get("reservation_id");
            if (st != "pending_lock" && st != "pending") || oid.is_some() {
                deferred_keys.push(c.idempotency_key);
                continue;
            }

            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM trade_owner_dispatches d
                     WHERE (
                         d.intent_key = $1
                         OR d.dispatch_key = $1
                         OR ($2::text IS NOT NULL AND $2 <> '' AND d.reservation_id = $2)
                     )
                     AND d.state IN ('admitted', 'unknown')
                 ) OR EXISTS (
                     SELECT 1 FROM order_reservations r
                     WHERE (
                         r.order_id = $1
                         OR ($2::text IS NOT NULL AND $2 <> '' AND r.id = $2)
                     )
                     AND r.venue_order_id IS NOT NULL
                 )",
            )
            .bind(&c.idempotency_key)
            .bind(res_id.as_deref())
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| BotError::Storage(format!("verify stale lock safety failed: {e}")))?;

            if blocked {
                deferred_keys.push(c.idempotency_key);
                continue;
            }

            sqlx::query(
                "UPDATE orders
                 SET status = 'submission_failed',
                     last_error = 'stale_pre_post_submission_lock_expired',
                     updated_at = clock_timestamp()
                 WHERE idempotency_key = $1 AND user_id = $2 AND order_id IS NULL",
            )
            .bind(&c.idempotency_key)
            .bind(&c.user_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| BotError::Storage(format!("expire stale lock failed: {e}")))?;

            tx.commit()
                .await
                .map_err(|e| BotError::Storage(format!("commit stale lock expiry failed: {e}")))?;
            expired_keys.push(c.idempotency_key);
        }

        Ok(StaleLocksResolutionReport {
            ttl_seconds: effective_ttl,
            applied: true,
            expired_keys,
            deferred_reconciliation_keys: deferred_keys,
        })
    }
}

/// Stored row in `leader_sell_safety_scopes`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaderSellSafetyScopeRow {
    pub leader_wallet: String,
    pub token_id: String,
    pub reason: String,
    pub updated_at: DateTime<Utc>,
}

/// Durable PostgreSQL persistence for degraded `(leader_wallet, token_id)` BUY-pause scopes
/// (`leader_sell_safety_scopes`).
#[derive(Debug, Clone, Copy, Default)]
pub struct LeaderSellSafetyScopeRepo;

impl LeaderSellSafetyScopeRepo {
    pub async fn latch_degraded_scope(
        pool: &PgPool,
        leader_wallet: EvmAddress,
        token_id: &str,
        reason: &str,
    ) -> BotResult<()> {
        let tid = token_id.trim();
        if tid.is_empty() {
            return Err(BotError::Validation("token_id must be non-empty".into()));
        }
        sqlx::query(
            "INSERT INTO leader_sell_safety_scopes (leader_wallet, token_id, reason, updated_at)
             VALUES ($1, $2, $3, now())
             ON CONFLICT (leader_wallet, token_id) DO UPDATE
                 SET reason = EXCLUDED.reason,
                     updated_at = now()",
        )
        .bind(leader_wallet.to_lower_hex())
        .bind(tid)
        .bind(reason)
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("latch_degraded_scope failed: {e}")))?;
        Ok(())
    }

    pub async fn clear_degraded_scope(
        pool: &PgPool,
        leader_wallet: EvmAddress,
        token_id: &str,
    ) -> BotResult<bool> {
        let res = sqlx::query(
            "DELETE FROM leader_sell_safety_scopes
             WHERE leader_wallet = $1 AND token_id = $2",
        )
        .bind(leader_wallet.to_lower_hex())
        .bind(token_id.trim())
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("clear_degraded_scope failed: {e}")))?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn is_buy_paused(
        pool: &PgPool,
        leader_wallet: EvmAddress,
        token_id: &str,
    ) -> BotResult<bool> {
        let paused: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM leader_sell_safety_scopes
                 WHERE leader_wallet = $1 AND token_id = $2
             )",
        )
        .bind(leader_wallet.to_lower_hex())
        .bind(token_id.trim())
        .fetch_one(pool)
        .await
        .map_err(|e| BotError::Storage(format!("is_buy_paused failed: {e}")))?;
        Ok(paused)
    }

    pub async fn list_degraded_scopes(pool: &PgPool) -> BotResult<Vec<LeaderSellSafetyScopeRow>> {
        let rows = sqlx::query(
            "SELECT leader_wallet, token_id, reason, updated_at
             FROM leader_sell_safety_scopes
             ORDER BY updated_at DESC, leader_wallet ASC, token_id ASC",
        )
        .fetch_all(pool)
        .await
        .map_err(|e| BotError::Storage(format!("list_degraded_scopes failed: {e}")))?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(LeaderSellSafetyScopeRow {
                leader_wallet: r.get("leader_wallet"),
                token_id: r.get("token_id"),
                reason: r.get("reason"),
                updated_at: r.get("updated_at"),
            });
        }
        Ok(out)
    }
}

/// Stored trades and positions of a leader.
#[derive(Debug, Clone, Copy, Default)]
pub struct LeaderHistoryRepo;

impl LeaderHistoryRepo {
    /// Query normalized historical trades and closed positions for `StrategyProfiler` from
    /// `leader_signals`, `fills`,
    /// `user_positions`, and `positions`.
    pub async fn query_wallet_trades_and_closed_positions(
        pool: &PgPool,
        wallet: &str,
        since_ms: i64,
    ) -> BotResult<(Vec<ProfileTradeRow>, Vec<ProfileClosedPositionRow>)> {
        let wallet_lc = wallet.trim().to_ascii_lowercase();
        let since_secs = (since_ms / 1000).max(0);
        let mut trades = Vec::new();
        let mut seen_trade_keys = BTreeSet::new();

        // 1. Public leader signals (`leader_signals`)
        let sig_rows = sqlx::query(
            "SELECT condition_id, side, size::text AS sz, price::text AS px,
                    (EXTRACT(EPOCH FROM observed_at) * 1000)::bigint AS ts_ms
             FROM leader_signals
             WHERE leader_wallet = $1
               AND (EXTRACT(EPOCH FROM observed_at) * 1000)::bigint >= $2
             ORDER BY observed_at ASC",
        )
        .bind(&wallet_lc)
        .bind(since_ms)
        .fetch_all(pool)
        .await
        .map_err(|e| BotError::Storage(format!("query leader signals for profile failed: {e}")))?;

        for r in sig_rows {
            let ts_ms: i64 = r.get("ts_ms");
            let cid: String = r.get("condition_id");
            let side: String = r.get("side");
            let sz = parse_dec(&r.get::<String, _>("sz"));
            let px = parse_dec(&r.get::<String, _>("px"));
            let notional = (sz * px).normalize();
            let dedup = format!("{ts_ms}|{cid}|{side}|{}|{notional}", px.normalize());
            if seen_trade_keys.insert(dedup) {
                trades.push(ProfileTradeRow {
                    timestamp_ms: ts_ms,
                    side,
                    price: px,
                    notional_usdc: notional,
                    condition_id: cid,
                    is_maker: None,
                });
            }
        }

        // 3. `fills` rows attributed to `leader_id` or `user_id`
        let fill_rows = sqlx::query(
            "SELECT condition_id, side, size_tokens, price, fill_ts
             FROM fills
             WHERE (LOWER(COALESCE(leader_id, '')) = $1 OR LOWER(COALESCE(user_id, '')) = $1)
               AND COALESCE(fill_ts, 0) >= $2
             ORDER BY fill_ts ASC, id ASC",
        )
        .bind(&wallet_lc)
        .bind(since_secs)
        .fetch_all(pool)
        .await
        .map_err(|e| BotError::Storage(format!("query fills for profile failed: {e}")))?;

        for r in fill_rows {
            let cid: Option<String> = r.get("condition_id");
            let side_opt: Option<String> = r.get("side");
            let sz_opt: Option<String> = r.get("size_tokens");
            let px_opt: Option<String> = r.get("price");
            let fill_ts: Option<i64> = r.get("fill_ts");

            let ts_raw = fill_ts.unwrap_or(0);
            let ts_ms = if ts_raw > 0 && ts_raw < 10_000_000_000 {
                ts_raw * 1000
            } else {
                ts_raw
            };
            let px = parse_opt_dec(px_opt.as_deref()).unwrap_or(Decimal::ZERO);
            let sz = parse_opt_dec(sz_opt.as_deref()).unwrap_or(Decimal::ZERO);
            let notional = (sz * px).normalize();
            let cid_s = cid.unwrap_or_default();
            let side_s = side_opt.unwrap_or_else(|| "BUY".into());
            let dedup = format!("{ts_ms}|{cid_s}|{side_s}|{}|{notional}", px.normalize());
            if px > Decimal::ZERO && notional > Decimal::ZERO && seen_trade_keys.insert(dedup) {
                trades.push(ProfileTradeRow {
                    timestamp_ms: ts_ms,
                    side: side_s,
                    price: px,
                    notional_usdc: notional,
                    condition_id: cid_s,
                    is_maker: None,
                });
            }
        }

        // 4. Closed positions from `user_positions` JSON + settled `positions`
        let mut closed_positions = Vec::new();
        let upos_rows = sqlx::query(
            "SELECT data_json, (updated_at * 1000)::bigint AS upd_ms
             FROM user_positions
             WHERE LOWER(wallet_address) = $1
               AND (updated_at * 1000)::bigint >= $2",
        )
        .bind(&wallet_lc)
        .bind(since_ms)
        .fetch_all(pool)
        .await
        .map_err(|e| BotError::Storage(format!("query user_positions for profile failed: {e}")))?;

        for r in upos_rows {
            let data: Value = r.get("data_json");
            let upd_ms: i64 = r.get("upd_ms");
            let status = data
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_uppercase();
            let closed_ts = data
                .get("closed_at_ms")
                .and_then(Value::as_i64)
                .unwrap_or(upd_ms);
            if status == "CLOSED" || data.get("realized_pnl_usdc").is_some() {
                let opened_at_ms = data.get("opened_at_ms").and_then(Value::as_i64);
                let realized_pnl_usdc = data
                    .get("realized_pnl_usdc")
                    .and_then(Value::as_str)
                    .and_then(|s| parse_opt_dec(Some(s)));
                let cost_basis_usdc = data
                    .get("total_cost_usdc")
                    .or_else(|| data.get("cost_basis_usdc"))
                    .and_then(Value::as_str)
                    .and_then(|s| parse_opt_dec(Some(s)));
                let exit_avg_price = data
                    .get("exit_avg_price")
                    .and_then(Value::as_str)
                    .and_then(|s| parse_opt_dec(Some(s)));
                closed_positions.push(ProfileClosedPositionRow {
                    opened_at_ms,
                    closed_at_ms: closed_ts,
                    realized_pnl_usdc,
                    cost_basis_usdc,
                    exit_avg_price,
                });
            }
        }

        let settled_pos_rows = sqlx::query(
            "SELECT size_tokens, avg_entry_price, settlement_price,
                    (EXTRACT(EPOCH FROM updated_at) * 1000)::bigint AS closed_ms
             FROM positions
             WHERE LOWER(user_id) = $1
               AND lifecycle = 'settled'
               AND settlement_price IS NOT NULL
               AND (EXTRACT(EPOCH FROM updated_at) * 1000)::bigint >= $2",
        )
        .bind(&wallet_lc)
        .bind(since_ms)
        .fetch_all(pool)
        .await
        .map_err(|e| {
            BotError::Storage(format!("query settled positions for profile failed: {e}"))
        })?;

        for r in settled_pos_rows {
            let sz = parse_dec(&r.get::<String, _>("size_tokens"));
            let entry = parse_dec(&r.get::<String, _>("avg_entry_price"));
            let settle_s: Option<String> = r.get("settlement_price");
            let settle = parse_opt_dec(settle_s.as_deref()).unwrap_or(Decimal::ZERO);
            let closed_ms: i64 = r.get("closed_ms");
            if sz > Decimal::ZERO && entry > Decimal::ZERO {
                let cost = (sz * entry).normalize();
                let pnl = (sz * settle - cost).normalize();
                closed_positions.push(ProfileClosedPositionRow {
                    opened_at_ms: None,
                    closed_at_ms: closed_ms,
                    realized_pnl_usdc: Some(pnl),
                    cost_basis_usdc: Some(cost),
                    exit_avg_price: Some(settle),
                });
            }
        }

        Ok((trades, closed_positions))
    }
}
