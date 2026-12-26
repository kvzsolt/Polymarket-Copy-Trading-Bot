//! PostgreSQL lock hierarchy (`PostgresAccountFinancialLock`, narrower SHA-256 & `hashtextextended` locks),
//! owner epoch fencing (`trade_account_owners`), pre-POST dispatch admission (`trade_owner_dispatches`),
//! and transactional repositories (`ReservationsRepo`, `OrdersRepo`, `FillsRepo`, `PositionsRepo`,
//! `TradingControlRepo`, `AccountControlRepo`, `CopyTaskRepo`).

use std::str::FromStr;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgConnection, PgPool};
use sqlx::{Acquire, Row};
use uuid::Uuid;

use crate::error::{BotError, BotResult};
use crate::policy::codecs::CopyTaskCodec;
use crate::policy::domain::CopyTask;

/// Canonical per-account financial advisory lock (`account-financial:v1:<scope>`).
///
/// MUST be acquired FIRST inside every financial transaction before any narrower advisory lock
/// or row-level `FOR UPDATE` / `FOR SHARE` lock.
#[derive(Debug, Clone, Copy, Default)]
pub struct PostgresAccountFinancialLock;

impl PostgresAccountFinancialLock {
    /// Compute signed 64-bit big-endian SHA-256 truncation over `"account-financial:v1:" + trimmed_scope`.
    pub fn key(financial_scope: &str) -> BotResult<i64> {
        let scope = financial_scope.trim();
        if scope.is_empty() {
            return Err(BotError::Validation(
                "financial_scope must be non-empty".into(),
            ));
        }
        Ok(sha256_i64(&format!("account-financial:v1:{scope}")))
    }

    pub async fn acquire(conn: &mut PgConnection, financial_scope: &str) -> BotResult<i64> {
        let key = Self::key(financial_scope)?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(key)
            .execute(conn)
            .await
            .map_err(|e| {
                BotError::Storage(format!("acquire account financial lock failed: {e}"))
            })?;
        Ok(key)
    }
}

/// Compute narrower SHA-256 advisory lock key (`buy_reservation:<user>`, `sell_reservation:<user>:<cond>:<token>`,
/// `position:<user>:<cond>:<token>`).
#[must_use]
pub fn sha256_i64(material: &str) -> i64 {
    let mut hasher = Sha256::new();
    hasher.update(material.as_bytes());
    let digest = hasher.finalize();
    let mut first8 = [0_u8; 8];
    first8.copy_from_slice(&digest[..8]);
    i64::from_be_bytes(first8)
}

async fn acquire_narrow_lock(conn: &mut PgConnection, material: &str) -> BotResult<()> {
    let key = sha256_i64(material);
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(key)
        .execute(conn)
        .await
        .map_err(|e| BotError::Storage(format!("acquire narrow advisory lock failed: {e}")))?;
    Ok(())
}

/// Active owner lease token (`trade_account_owners`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountOwnerLease {
    pub canonical_account_id: Uuid,
    pub account_revision: i64,
    pub owner_id: Uuid,
    pub epoch: i64,
    pub phase: String,
    pub expires_at: DateTime<Utc>,
}

/// Durable pre-POST dispatch admission row (`trade_owner_dispatches`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerDispatchAdmission {
    pub admission_id: Uuid,
    pub canonical_account_id: Uuid,
    pub owner_id: Uuid,
    pub epoch: i64,
    pub dispatch_key: String,
    pub reservation_id: String,
    pub intent_key: String,
    pub payload_sha256: String,
    pub state: String,
    pub resolution: String,
}

/// Repository for `trade_accounts`, `trade_account_owners`, and `trade_owner_dispatches`.
#[derive(Debug, Clone, Copy, Default)]
pub struct AccountOwnershipRepo;

impl AccountOwnershipRepo {
    /// Seed or verify a canonical `ready` account (`trade_accounts`), triggering `trade_account_financial_state`.
    pub async fn ensure_ready_account(
        pool: &PgPool,
        canonical_account_id: Uuid,
        venue_id: &str,
        chain_id: i64,
        funding_address: &str,
        financial_scope: &str,
    ) -> BotResult<i64> {
        let funding_lc = funding_address.trim().to_ascii_lowercase();
        let revision: i64 = sqlx::query_scalar(
            "INSERT INTO trade_accounts (
                canonical_account_id, venue_id, chain_id, funding_address, financial_scope, state, revision
             ) VALUES ($1, $2, $3, $4, $5, 'ready', 1)
             ON CONFLICT (canonical_account_id) DO UPDATE
                SET state = 'ready'
             RETURNING revision",
        )
        .bind(canonical_account_id)
        .bind(venue_id)
        .bind(chain_id)
        .bind(funding_lc)
        .bind(financial_scope.trim())
        .fetch_one(pool)
        .await
        .map_err(|e| BotError::Storage(format!("ensure_ready_account failed: {e}")))?;
        Ok(revision)
    }

    /// Acquire or take over single-owner lease in `recovering` phase (`epoch = 1` or `epoch + 1` when expired/released).
    pub async fn acquire_lease(
        pool: &PgPool,
        canonical_account_id: Uuid,
        account_revision: i64,
        owner_id: Uuid,
        ttl_seconds: i64,
    ) -> BotResult<AccountOwnerLease> {
        if owner_id.is_nil() {
            return Err(BotError::Validation("owner_id cannot be nil".into()));
        }
        let row = sqlx::query(
            "INSERT INTO trade_account_owners (
                canonical_account_id, account_revision, owner_id, epoch, expires_at, phase, updated_at
             ) VALUES (
                $1, $2, $3, 1, clock_timestamp() + ($4 * interval '1 second'), 'recovering', clock_timestamp()
             )
             ON CONFLICT (canonical_account_id) DO UPDATE
                SET account_revision = EXCLUDED.account_revision,
                    owner_id = EXCLUDED.owner_id,
                    epoch = trade_account_owners.epoch + 1,
                    expires_at = EXCLUDED.expires_at,
                    phase = 'recovering',
                    updated_at = clock_timestamp()
             WHERE trade_account_owners.expires_at <= clock_timestamp()
                OR trade_account_owners.phase = 'released'
                OR trade_account_owners.owner_id = EXCLUDED.owner_id
             RETURNING epoch, phase, expires_at",
        )
        .bind(canonical_account_id)
        .bind(account_revision)
        .bind(owner_id)
        .bind(ttl_seconds)
        .fetch_optional(pool)
        .await
        .map_err(|e| BotError::Storage(format!("acquire_lease SQL failed: {e}")))?
        .ok_or_else(|| BotError::Conflict("account owner lease held by another live owner".into()))?;

        Ok(AccountOwnerLease {
            canonical_account_id,
            account_revision,
            owner_id,
            epoch: row.get("epoch"),
            phase: row.get("phase"),
            expires_at: row.get("expires_at"),
        })
    }

    /// Promote owner lease from `recovering` to `active` ONLY if zero unresolved `admitted` dispatches lack `order_id`.
    pub async fn activate_lease_after_recovery(
        pool: &PgPool,
        lease: &AccountOwnerLease,
    ) -> BotResult<AccountOwnerLease> {
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire conn failed: {e}")))?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin tx failed: {e}")))?;

        let blocking: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)
             FROM trade_owner_dispatches d
             LEFT JOIN orders o ON o.idempotency_key = d.intent_key
             WHERE d.canonical_account_id = $1
               AND d.resolution = 'unresolved'
               AND d.state IN ('admitted', 'unknown')
               AND o.order_id IS NULL",
        )
        .bind(lease.canonical_account_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("check unresolved dispatches failed: {e}")))?;

        if blocking > 0 {
            return Err(BotError::ReconciliationRequired(
                "dispatch_admitted_without_order_identity".into(),
            ));
        }

        let expires_at: Option<DateTime<Utc>> = sqlx::query_scalar(
            "UPDATE trade_account_owners
             SET phase = 'active', updated_at = clock_timestamp()
             WHERE canonical_account_id = $1
               AND owner_id = $2
               AND epoch = $3
               AND expires_at > clock_timestamp()
             RETURNING expires_at",
        )
        .bind(lease.canonical_account_id)
        .bind(lease.owner_id)
        .bind(lease.epoch)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("activate owner lease failed: {e}")))?;

        let Some(exp) = expires_at else {
            return Err(BotError::Conflict(
                "owner lease expired or superseded before activation".into(),
            ));
        };

        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit owner activation failed: {e}")))?;

        Ok(AccountOwnerLease {
            phase: "active".into(),
            expires_at: exp,
            ..lease.clone()
        })
    }

    /// Durable pre-transport dispatch fence (`PostgresOwnerDispatchRepository.admit`).
    #[allow(clippy::too_many_arguments)]
    pub async fn admit_dispatch(
        pool: &PgPool,
        financial_scope: &str,
        lease: &AccountOwnerLease,
        admission_id: Uuid,
        dispatch_key: &str,
        reservation_id: &str,
        intent_key: &str,
        dispatch_attempt_id: &str,
        payload_sha256: &str,
    ) -> BotResult<OwnerDispatchAdmission> {
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire dispatch conn failed: {e}")))?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin dispatch tx failed: {e}")))?;

        PostgresAccountFinancialLock::acquire(&mut tx, financial_scope).await?;

        // 1. Lock active owner lease `FOR UPDATE NOWAIT`.
        let owner_ok: Option<i32> = sqlx::query_scalar(
            "SELECT 1
             FROM trade_account_owners
             WHERE canonical_account_id = $1
               AND owner_id = $2
               AND epoch = $3
               AND account_revision = $4
               AND phase = 'active'
               AND expires_at > clock_timestamp()
             FOR UPDATE NOWAIT",
        )
        .bind(lease.canonical_account_id)
        .bind(lease.owner_id)
        .bind(lease.epoch)
        .bind(lease.account_revision)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Conflict(format!("owner epoch fence lock failed: {e}")))?;

        if owner_ok.is_none() {
            return Err(BotError::Conflict(
                "owner epoch lease inactive, expired, or superseded".into(),
            ));
        }

        // 2. Lock reservation and order intent `FOR SHARE NOWAIT` and verify unadmitted pre-POST invariants.
        let ready_ok: Option<i32> = sqlx::query_scalar(
            "SELECT 1
             FROM order_reservations r
             JOIN orders o ON o.idempotency_key = $2
             WHERE r.id = $1
               AND r.status = 'active'
               AND o.status IN ('pending_lock', 'pending')
               AND o.order_id IS NULL
               AND o.request_json->>'dispatch_attempt_id' = $3
             FOR SHARE OF r, o NOWAIT",
        )
        .bind(reservation_id)
        .bind(intent_key)
        .bind(dispatch_attempt_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Conflict(format!("reservation/order share lock failed: {e}")))?;

        if ready_ok.is_none() {
            return Err(BotError::Conflict(
                "reservation or order intent not in unadmitted pre-POST state".into(),
            ));
        }

        // 3. Insert durable `admitted` row BEFORE any network packet leaves the host.
        let inserted = sqlx::query(
            "INSERT INTO trade_owner_dispatches (
                admission_id, canonical_account_id, owner_id, epoch, dispatch_key,
                reservation_id, intent_key, payload_sha256, state, resolution
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'admitted', 'unresolved')
             ON CONFLICT DO NOTHING",
        )
        .bind(admission_id)
        .bind(lease.canonical_account_id)
        .bind(lease.owner_id)
        .bind(lease.epoch)
        .bind(dispatch_key)
        .bind(reservation_id)
        .bind(intent_key)
        .bind(payload_sha256)
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("insert trade_owner_dispatches failed: {e}")))?;

        if inserted.rows_affected() != 1 {
            return Err(BotError::Conflict(
                "duplicate dispatch_key or reservation_id already admitted".into(),
            ));
        }

        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit dispatch admission failed: {e}")))?;

        Ok(OwnerDispatchAdmission {
            admission_id,
            canonical_account_id: lease.canonical_account_id,
            owner_id: lease.owner_id,
            epoch: lease.epoch,
            dispatch_key: dispatch_key.to_owned(),
            reservation_id: reservation_id.to_owned(),
            intent_key: intent_key.to_owned(),
            payload_sha256: payload_sha256.to_owned(),
            state: "admitted".into(),
            resolution: "unresolved".into(),
        })
    }

    pub async fn mark_dispatch_unknown(pool: &PgPool, admission_id: Uuid) -> BotResult<()> {
        sqlx::query(
            "UPDATE trade_owner_dispatches
             SET state = 'unknown', updated_at = clock_timestamp()
             WHERE admission_id = $1 AND resolution = 'unresolved'",
        )
        .bind(admission_id)
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("mark_dispatch_unknown failed: {e}")))?;
        Ok(())
    }

    pub async fn resolve_dispatch(
        pool: &PgPool,
        admission_id: Uuid,
        resolved_order_id: Option<&str>,
        resolution_code: &str,
    ) -> BotResult<()> {
        sqlx::query(
            "UPDATE trade_owner_dispatches
             SET state = 'resolved',
                 resolution = 'resolved',
                 resolved_at = clock_timestamp(),
                 resolved_order_id = $2,
                 resolution_code = $3,
                 updated_at = clock_timestamp()
             WHERE admission_id = $1 AND resolution = 'unresolved'",
        )
        .bind(admission_id)
        .bind(resolved_order_id)
        .bind(resolution_code)
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("resolve_dispatch failed: {e}")))?;
        Ok(())
    }

    /// Extend `expires_at` on a live `'recovering'` or `'active'` owner lease (`trade_account_owners`).
    pub async fn renew_lease(
        pool: &PgPool,
        lease: &AccountOwnerLease,
        ttl_seconds: i64,
    ) -> BotResult<AccountOwnerLease> {
        if ttl_seconds <= 0 {
            return Err(BotError::Validation("ttl_seconds must be positive".into()));
        }
        let expires_at: Option<DateTime<Utc>> = sqlx::query_scalar(
            "UPDATE trade_account_owners
             SET expires_at = clock_timestamp() + ($4 * interval '1 second'),
                 updated_at = clock_timestamp()
             WHERE canonical_account_id = $1
               AND owner_id = $2
               AND epoch = $3
               AND phase IN ('recovering', 'active')
             RETURNING expires_at",
        )
        .bind(lease.canonical_account_id)
        .bind(lease.owner_id)
        .bind(lease.epoch)
        .bind(ttl_seconds)
        .fetch_optional(pool)
        .await
        .map_err(|e| BotError::Storage(format!("renew_lease failed: {e}")))?;

        let Some(exp) = expires_at else {
            return Err(BotError::Conflict(
                "owner lease superseded or already released".into(),
            ));
        };

        Ok(AccountOwnerLease {
            expires_at: exp,
            ..lease.clone()
        })
    }

    /// Explicitly release a held owner lease (`phase = 'released'`) on graceful shutdown.
    pub async fn release_lease(pool: &PgPool, lease: &AccountOwnerLease) -> BotResult<()> {
        sqlx::query(
            "UPDATE trade_account_owners
             SET phase = 'released', updated_at = clock_timestamp()
             WHERE canonical_account_id = $1 AND owner_id = $2 AND epoch = $3",
        )
        .bind(lease.canonical_account_id)
        .bind(lease.owner_id)
        .bind(lease.epoch)
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("release_lease failed: {e}")))?;
        Ok(())
    }

    /// List all unresolved (`state IN ('admitted', 'unknown')`) dispatches for `canonical_account_id`.
    pub async fn list_unresolved_dispatches(
        pool: &PgPool,
        canonical_account_id: Uuid,
    ) -> BotResult<Vec<OwnerDispatchAdmission>> {
        let rows = sqlx::query(
            "SELECT admission_id, canonical_account_id, owner_id, epoch, dispatch_key,
                    reservation_id, intent_key, payload_sha256, state, resolution
             FROM trade_owner_dispatches
             WHERE canonical_account_id = $1
               AND resolution = 'unresolved'
               AND state IN ('admitted', 'unknown')
             ORDER BY created_at ASC, admission_id ASC",
        )
        .bind(canonical_account_id)
        .fetch_all(pool)
        .await
        .map_err(|e| BotError::Storage(format!("list_unresolved_dispatches failed: {e}")))?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(OwnerDispatchAdmission {
                admission_id: r.get("admission_id"),
                canonical_account_id: r.get("canonical_account_id"),
                owner_id: r.get("owner_id"),
                epoch: r.get("epoch"),
                dispatch_key: r.get("dispatch_key"),
                reservation_id: r.get("reservation_id"),
                intent_key: r.get("intent_key"),
                payload_sha256: r.get("payload_sha256"),
                state: r.get("state"),
                resolution: r.get("resolution"),
            });
        }
        Ok(out)
    }
}

/// Stored `order_reservations` record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderReservationRow {
    pub id: String,
    pub user_id: String,
    pub order_intent_key: String,
    pub condition_id: String,
    pub token_id: String,
    pub side: String,
    pub reason: String,
    pub reserved_usdc: Decimal,
    pub reserved_size: Decimal,
    pub status: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub expires_at: i64,
    pub order_id: Option<String>,
    pub venue_order_id: Option<String>,
    pub metadata_json: Option<Value>,
}

/// Repository for `order_reservations` enforcing lock hierarchy and unresolved dispatch guards.
#[derive(Debug, Clone, Copy, Default)]
pub struct ReservationsRepo;

impl ReservationsRepo {
    #[allow(clippy::too_many_arguments)]
    pub async fn create_buy_reservation_checked(
        pool: &PgPool,
        reservation_id: &str,
        user_id: &str,
        order_intent_key: &str,
        condition_id: &str,
        token_id: &str,
        reason: &str,
        reserved_usdc: Decimal,
        reserved_size: Decimal,
        available_balance_usdc: Decimal,
        now_epoch: i64,
        ttl_secs: i64,
        metadata_json: Value,
    ) -> BotResult<OrderReservationRow> {
        if reserved_usdc <= Decimal::ZERO {
            return Err(BotError::Validation(
                "reserved_usdc must be positive".into(),
            ));
        }

        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire buy reservation conn failed: {e}")))?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin buy reservation tx failed: {e}")))?;

        PostgresAccountFinancialLock::acquire(&mut tx, user_id).await?;
        let row = Self::create_buy_reservation_in_tx(
            &mut tx,
            reservation_id,
            user_id,
            order_intent_key,
            condition_id,
            token_id,
            reason,
            reserved_usdc,
            reserved_size,
            available_balance_usdc,
            now_epoch,
            ttl_secs,
            metadata_json,
        )
        .await?;

        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit buy reservation failed: {e}")))?;
        Ok(row)
    }

    /// Create an advisory-locked BUY reservation inside an existing transaction that already holds
    /// `PostgresAccountFinancialLock` for `user_id` (serializing exposure admission + reservation).
    #[allow(clippy::too_many_arguments)]
    pub async fn create_buy_reservation_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        reservation_id: &str,
        user_id: &str,
        order_intent_key: &str,
        condition_id: &str,
        token_id: &str,
        reason: &str,
        reserved_usdc: Decimal,
        reserved_size: Decimal,
        available_balance_usdc: Decimal,
        now_epoch: i64,
        ttl_secs: i64,
        metadata_json: Value,
    ) -> BotResult<OrderReservationRow> {
        if reserved_usdc <= Decimal::ZERO {
            return Err(BotError::Validation(
                "reserved_usdc must be positive".into(),
            ));
        }
        let narrow_lock_key = sha256_i64(&format!("buy_reservation:{user_id}"));
        let expires_at = now_epoch.saturating_add(ttl_secs);
        let reserved_usdc_str = reserved_usdc.to_string();
        let reserved_size_str = reserved_size.to_string();
        let avail_str = available_balance_usdc.to_string();

        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(narrow_lock_key)
            .execute(&mut **tx)
            .await
            .map_err(|e| BotError::Storage(format!("acquire buy advisory lock failed: {e}")))?;

        let outcome = sqlx::query(
            "WITH chk AS MATERIALIZED (
                 SELECT
                     EXISTS (
                         SELECT 1 FROM order_reservations
                         WHERE user_id = $1 AND order_intent_key = $2 AND status = 'active'
                     ) AS dup_intent,
                     COALESCE((
                         SELECT SUM(reserved_usdc::numeric) FROM order_reservations
                         WHERE user_id = $1 AND status = 'active'
                     ), 0::numeric) AS active_sum
             ),
             ins AS (
                 INSERT INTO order_reservations (
                     id, user_id, order_intent_key, condition_id, token_id, side, reason,
                     reserved_usdc, reserved_size, status, created_at, updated_at, expires_at, metadata_json
                 )
                 SELECT $3, $1, $2, $4, $5, 'BUY', $6, $7, $8, 'active', $9, $9, $10, $11
                 FROM chk
                 WHERE NOT chk.dup_intent
                   AND ($12::numeric - chk.active_sum) >= $7::numeric
                 RETURNING id
             )
             SELECT chk.dup_intent AS dup_intent, (SELECT id FROM ins) AS inserted_id
             FROM chk",
        )
        .bind(user_id)
        .bind(order_intent_key)
        .bind(reservation_id)
        .bind(condition_id)
        .bind(token_id)
        .bind(reason)
        .bind(&reserved_usdc_str)
        .bind(&reserved_size_str)
        .bind(now_epoch)
        .bind(expires_at)
        .bind(&metadata_json)
        .bind(&avail_str)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| BotError::Storage(format!("buy reservation check+insert failed: {e}")))?;

        let dup_intent: bool = outcome.get("dup_intent");
        if dup_intent {
            return Err(BotError::Conflict(
                "active reservation already exists for order_intent_key".into(),
            ));
        }
        let inserted_id: Option<String> = outcome.get("inserted_id");
        if inserted_id.is_none() {
            return Err(BotError::Risk(
                "insufficient unreserved balance for BUY reservation".into(),
            ));
        }

        Ok(OrderReservationRow {
            id: reservation_id.to_owned(),
            user_id: user_id.to_owned(),
            order_intent_key: order_intent_key.to_owned(),
            condition_id: condition_id.to_owned(),
            token_id: token_id.to_owned(),
            side: "BUY".into(),
            reason: reason.to_owned(),
            reserved_usdc,
            reserved_size,
            status: "active".into(),
            created_at: now_epoch,
            updated_at: now_epoch,
            expires_at,
            order_id: None,
            venue_order_id: None,
            metadata_json: Some(metadata_json),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_sell_reservation_checked(
        pool: &PgPool,
        reservation_id: &str,
        user_id: &str,
        order_intent_key: &str,
        condition_id: &str,
        token_id: &str,
        reason: &str,
        reserved_size: Decimal,
        owned_shares: Decimal,
        now_epoch: i64,
        ttl_secs: i64,
        metadata_json: Value,
    ) -> BotResult<OrderReservationRow> {
        if reserved_size <= Decimal::ZERO {
            return Err(BotError::Validation(
                "reserved_size must be positive".into(),
            ));
        }
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire sell reservation conn failed: {e}")))?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin sell reservation tx failed: {e}")))?;

        PostgresAccountFinancialLock::acquire(&mut tx, user_id).await?;
        acquire_narrow_lock(
            &mut tx,
            &format!("sell_reservation:{user_id}:{condition_id}:{token_id}"),
        )
        .await?;

        let active_rows = sqlx::query(
            "SELECT reserved_size FROM order_reservations
             WHERE user_id = $1 AND condition_id = $2 AND token_id = $3
               AND side = 'SELL' AND status = 'active'
             FOR SHARE",
        )
        .bind(user_id)
        .bind(condition_id)
        .bind(token_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("sum active sell reservations failed: {e}")))?;

        let mut already_reserved_shares = Decimal::ZERO;
        for row in active_rows {
            let txt: String = row.get("reserved_size");
            let d = Decimal::from_str_exact(&txt)
                .or_else(|_| Decimal::from_str(&txt))
                .map_err(|_| BotError::Storage(format!("corrupt reserved_size: {txt}")))?;
            already_reserved_shares += d;
        }

        if owned_shares - already_reserved_shares < reserved_size {
            return Err(BotError::Risk(
                "insufficient unreserved shares for SELL reservation".into(),
            ));
        }

        let expires_at = now_epoch.saturating_add(ttl_secs);
        sqlx::query(
            "INSERT INTO order_reservations (
                id, user_id, order_intent_key, condition_id, token_id, side, reason,
                reserved_usdc, reserved_size, status, created_at, updated_at, expires_at, metadata_json
             ) VALUES ($1, $2, $3, $4, $5, 'SELL', $6, '0', $7, 'active', $8, $8, $9, $10)",
        )
        .bind(reservation_id)
        .bind(user_id)
        .bind(order_intent_key)
        .bind(condition_id)
        .bind(token_id)
        .bind(reason)
        .bind(reserved_size.to_string())
        .bind(now_epoch)
        .bind(expires_at)
        .bind(&metadata_json)
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("insert sell reservation failed: {e}")))?;

        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit sell reservation failed: {e}")))?;

        Ok(OrderReservationRow {
            id: reservation_id.to_owned(),
            user_id: user_id.to_owned(),
            order_intent_key: order_intent_key.to_owned(),
            condition_id: condition_id.to_owned(),
            token_id: token_id.to_owned(),
            side: "SELL".into(),
            reason: reason.to_owned(),
            reserved_usdc: Decimal::ZERO,
            reserved_size,
            status: "active".into(),
            created_at: now_epoch,
            updated_at: now_epoch,
            expires_at,
            order_id: None,
            venue_order_id: None,
            metadata_json: Some(metadata_json),
        })
    }

    /// Guarded venue order identity binding (`ClaimOrderBinder` parity):
    /// - Acquires `PostgresAccountFinancialLock` and locks the reservation row `FOR UPDATE`.
    /// - Refuses missing or non-`active` claims with `BotError::ReconciliationRequired("claim_not_active_for_order_binding")`.
    /// - Refuses conflicting `venue_order_id` rewrites with `BotError::Conflict("conflicting_venue_order_id_on_reservation")`.
    pub async fn bind_venue_order_id(
        pool: &PgPool,
        user_id: &str,
        reservation_id: &str,
        idem_key: &str,
        venue_order_id: &str,
        now_epoch: i64,
    ) -> BotResult<()> {
        if venue_order_id.trim().is_empty() {
            return Err(BotError::Validation(
                "venue_order_id must be non-empty".into(),
            ));
        }
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire bind conn failed: {e}")))?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin bind tx failed: {e}")))?;

        PostgresAccountFinancialLock::acquire(&mut tx, user_id).await?;

        let existing_row = sqlx::query(
            "SELECT status, order_id, venue_order_id
             FROM order_reservations
             WHERE id = $1 AND user_id = $2
             FOR UPDATE",
        )
        .bind(reservation_id)
        .bind(user_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("lock reservation for bind failed: {e}")))?;

        let Some(row) = existing_row else {
            return Err(BotError::ReconciliationRequired(
                "claim_not_active_for_order_binding".into(),
            ));
        };
        let status: String = row.get("status");
        if status != "active" {
            return Err(BotError::ReconciliationRequired(
                "claim_not_active_for_order_binding".into(),
            ));
        }
        let current_venue_oid: Option<String> = row.get("venue_order_id");
        if let Some(existing) = current_venue_oid.as_deref()
            && !existing.is_empty()
            && existing != venue_order_id
        {
            return Err(BotError::Conflict(
                "conflicting_venue_order_id_on_reservation".into(),
            ));
        }

        sqlx::query(
            "UPDATE order_reservations
             SET order_id = $2, venue_order_id = $3, updated_at = $4
             WHERE id = $1 AND user_id = $5 AND status = 'active'",
        )
        .bind(reservation_id)
        .bind(idem_key)
        .bind(venue_order_id)
        .bind(now_epoch)
        .bind(user_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("bind_venue_order_id failed: {e}")))?;

        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit bind_venue_order_id failed: {e}")))?;
        Ok(())
    }

    /// Cross-table linkage check verifying whether a reservation has any unresolved dispatch in
    /// `trade_owner_dispatches` (`state IN ('admitted', 'unknown')`) OR any linked row in `orders`.
    pub async fn has_linked_order_or_dispatch(
        pool: &PgPool,
        reservation_id: &str,
        order_intent_key: &str,
    ) -> BotResult<bool> {
        let linked: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM trade_owner_dispatches
                 WHERE (reservation_id = $1 OR intent_key = $2)
                   AND state IN ('admitted', 'unknown')
             ) OR EXISTS (
                 SELECT 1 FROM orders
                 WHERE idempotency_key = $2
                    OR request_json->>'reservation_id' = $1
             )",
        )
        .bind(reservation_id)
        .bind(order_intent_key)
        .fetch_one(pool)
        .await
        .map_err(|e| BotError::Storage(format!("has_linked_order_or_dispatch failed: {e}")))?;
        Ok(linked)
    }

    /// Release an `active` reservation ONLY if:
    /// 1. `NOT EXISTS (SELECT 1 FROM trade_owner_dispatches WHERE reservation_id = $1 AND state IN ('admitted', 'unknown'))`, AND
    /// 2. When `venue_order_id IS NOT NULL`, no linked `orders` row remains in a non-terminal state!
    pub async fn mark_released(
        pool: &PgPool,
        user_id: &str,
        reservation_id: &str,
        now_epoch: i64,
    ) -> BotResult<()> {
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire release conn failed: {e}")))?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin release tx failed: {e}")))?;

        PostgresAccountFinancialLock::acquire(&mut tx, user_id).await?;

        let row = sqlx::query(
            "SELECT side, condition_id, token_id, status, order_id, venue_order_id
             FROM order_reservations
             WHERE id = $1 AND user_id = $2
             FOR UPDATE",
        )
        .bind(reservation_id)
        .bind(user_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("lock reservation for release failed: {e}")))?
        .ok_or_else(|| BotError::Validation(format!("reservation not found: {reservation_id}")))?;

        let status: String = row.get("status");
        if status == "released" {
            return Ok(());
        }
        let side: String = row.get("side");
        let condition_id: String = row.get("condition_id");
        let token_id: String = row.get("token_id");
        let linked_idem_opt: Option<String> = row.get("order_id");
        let venue_oid_opt: Option<String> = row.get("venue_order_id");

        if side == "BUY" {
            acquire_narrow_lock(&mut tx, &format!("buy_reservation:{user_id}")).await?;
        } else {
            acquire_narrow_lock(
                &mut tx,
                &format!("sell_reservation:{user_id}:{condition_id}:{token_id}"),
            )
            .await?;
        }

        // CRITICAL SAFETY FENCE 1: refuse release if any owner dispatch is still `admitted` or `unknown`!
        let unresolved_dispatch: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM trade_owner_dispatches
             WHERE reservation_id = $1 AND state IN ('admitted', 'unknown')",
        )
        .bind(reservation_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("check unresolved owner dispatch failed: {e}")))?;

        if unresolved_dispatch.is_some() {
            return Err(BotError::ReconciliationRequired(
                "reservation_outcome_unproven".into(),
            ));
        }

        // CRITICAL SAFETY FENCE 2: when `venue_order_id IS NOT NULL`, refuse release if any linked
        // `orders` row is still active / non-terminal!
        if let Some(vid) = venue_oid_opt.as_deref().filter(|s| !s.is_empty()) {
            let idem_ref = linked_idem_opt.as_deref().unwrap_or("");
            let unsettled_order: Option<i32> = sqlx::query_scalar(
                "SELECT 1
                 FROM orders
                 WHERE user_id = $1
                   AND (
                       order_id = $2
                       OR ($3 <> '' AND idempotency_key = $3)
                       OR request_json->>'reservation_id' = $4
                   )
                   AND status NOT IN (
                       'filled', 'filled_reconciled', 'trade_confirmed', 'confirmed',
                       'cancelled', 'canceled', 'expired', 'rejected',
                       'confirmed_absent', 'auto_released_ambiguous',
                       'terminal_failed', 'settled', 'submission_failed'
                   )",
            )
            .bind(user_id)
            .bind(vid)
            .bind(idem_ref)
            .bind(reservation_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| BotError::Storage(format!("check linked order settlement failed: {e}")))?;

            if unsettled_order.is_some() {
                return Err(BotError::ReconciliationRequired(
                    "linked_order_not_terminal".into(),
                ));
            }
        }

        sqlx::query(
            "UPDATE order_reservations
             SET status = 'released', updated_at = $2
             WHERE id = $1 AND user_id = $3",
        )
        .bind(reservation_id)
        .bind(now_epoch)
        .bind(user_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("update reservation released failed: {e}")))?;

        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit reservation release failed: {e}")))?;
        Ok(())
    }

    pub async fn list_active(pool: &PgPool) -> BotResult<Vec<OrderReservationRow>> {
        let rows = sqlx::query(
            "SELECT id, user_id, order_intent_key, condition_id, token_id, side, reason,
                    reserved_usdc, reserved_size, status, created_at, updated_at, expires_at,
                    order_id, venue_order_id, metadata_json
             FROM order_reservations
             WHERE status = 'active'
             ORDER BY created_at ASC",
        )
        .fetch_all(pool)
        .await
        .map_err(|e| BotError::Storage(format!("list_active reservations failed: {e}")))?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let usdc_s: String = r.get("reserved_usdc");
            let size_s: String = r.get("reserved_size");
            out.push(OrderReservationRow {
                id: r.get("id"),
                user_id: r.get("user_id"),
                order_intent_key: r.get("order_intent_key"),
                condition_id: r.get("condition_id"),
                token_id: r.get("token_id"),
                side: r.get("side"),
                reason: r.get("reason"),
                reserved_usdc: Decimal::from_str(&usdc_s).unwrap_or(Decimal::ZERO),
                reserved_size: Decimal::from_str(&size_s).unwrap_or(Decimal::ZERO),
                status: r.get("status"),
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
                expires_at: r.get("expires_at"),
                order_id: r.get("order_id"),
                venue_order_id: r.get("venue_order_id"),
                metadata_json: r.get("metadata_json"),
            });
        }
        Ok(out)
    }
}

/// Stored `orders` row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderRow {
    pub idempotency_key: String,
    pub user_id: String,
    pub leader_id: Option<String>,
    pub order_id: Option<String>,
    pub status: String,
    pub matched_total: Decimal,
    pub attempt_count: i32,
    pub request_json: Value,
    pub response_json: Option<Value>,
}

/// Locally booked fill checkpoint used to verify that a remote Data API position projection
/// covers all locally confirmed fills before any destructive snapshot sync.
#[derive(Debug, Clone, Default)]
pub struct LocalFillCheckpoint {
    pub max_fill_id: i64,
    pub latest_fill_at: Option<DateTime<Utc>>,
    pub latest_tx_hashes: Vec<String>,
}

/// Cumulative accounted fill summary for incremental suffix accounting (`AccountedOrderFill`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccountedOrderFill {
    pub fill_count: usize,
    pub sum_shares: Decimal,
    pub sum_notional: Decimal,
    pub sum_known_fee: Decimal,
    pub all_fees_known: bool,
}

impl Default for AccountedOrderFill {
    fn default() -> Self {
        Self {
            fill_count: 0,
            sum_shares: Decimal::ZERO,
            sum_notional: Decimal::ZERO,
            sum_known_fee: Decimal::ZERO,
            all_fees_known: true,
        }
    }
}

/// Protective exit lot metadata committed atomically alongside `orders` submission lock.
#[derive(Debug, Clone, Copy)]
pub struct PendingExitRecord<'a> {
    pub lot_id: &'a str,
    pub requested_shares: Decimal,
    pub level_id: Option<&'a str>,
    pub reason: &'a str,
    pub terminal: bool,
    pub submitted_at: DateTime<Utc>,
}

/// Repository for `orders`, `fills`, and `positions`.
#[derive(Debug, Clone, Copy, Default)]
pub struct OrdersAndFillsRepo;

impl OrdersAndFillsRepo {
    /// Atomically acquire submission lock (`pending_lock`) with fresh `dispatch_attempt_id`.
    /// Note: `submitted_unconfirmed` rows NEVER expire by wall-clock TTL!
    pub async fn try_acquire_submission_lock(
        pool: &PgPool,
        idempotency_key: &str,
        user_id: &str,
        leader_id: Option<&str>,
        promotion_id: &str,
        dispatch_attempt_id: &str,
        request_json: Value,
    ) -> BotResult<bool> {
        Self::try_acquire_submission_lock_with_pending_exit(
            pool,
            idempotency_key,
            user_id,
            leader_id,
            promotion_id,
            dispatch_attempt_id,
            request_json,
            None,
        )
        .await
    }

    /// Atomically acquire submission lock (`orders.status = 'pending_lock'`) AND—when supplied—
    /// persist the linked `copy_task_risk_lots.pending_exits` entry in the EXACT SAME PostgreSQL
    /// transaction so neither an orphan `pending_exits` entry nor an unlinked `orders` row can
    /// ever survive a crash or race against `VenueReconciler`.
    #[allow(clippy::too_many_arguments)]
    pub async fn try_acquire_submission_lock_with_pending_exit(
        pool: &PgPool,
        idempotency_key: &str,
        user_id: &str,
        leader_id: Option<&str>,
        promotion_id: &str,
        dispatch_attempt_id: &str,
        mut request_json: Value,
        pending_exit: Option<PendingExitRecord<'_>>,
    ) -> BotResult<bool> {
        if let Some(obj) = request_json.as_object_mut() {
            obj.insert(
                "dispatch_attempt_id".into(),
                Value::String(dispatch_attempt_id.to_owned()),
            );
        }
        let lock_payload = json!([user_id, promotion_id]).to_string();

        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire order lock conn failed: {e}")))?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin order lock tx failed: {e}")))?;

        PostgresAccountFinancialLock::acquire(&mut tx, user_id).await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(&lock_payload)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                BotError::Storage(format!("acquire promotion hashtext lock failed: {e}"))
            })?;

        // Orders from before the fixed-length key are stored under their full identity.
        let existing = sqlx::query(
            "SELECT 1 FROM orders
             WHERE idempotency_key IN ($1, $2::jsonb->>'intent_key')
             LIMIT 1
             FOR UPDATE",
        )
        .bind(idempotency_key)
        .bind(&request_json)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("query existing order failed: {e}")))?;

        if existing.is_some() {
            return Ok(false);
        }

        sqlx::query(
            "INSERT INTO orders (
                idempotency_key, user_id, leader_id, status, request_json, attempt_count, matched_total
             ) VALUES ($1, $2, $3, 'pending_lock', $4, 1, '0')",
        )
        .bind(idempotency_key)
        .bind(user_id)
        .bind(leader_id)
        .bind(&request_json)
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("insert pending_lock order failed: {e}")))?;

        if let Some(pe) = pending_exit {
            let entry = json!({
                "order_id": "",
                "idempotency_key": idempotency_key,
                "requested_shares": pe.requested_shares.to_string(),
                "level_id": pe.level_id,
                "reason": pe.reason,
                "terminal": pe.terminal,
                "submitted_at": pe.submitted_at.to_rfc3339(),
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
                       WHERE elem->>'idempotency_key' = $3
                   )",
            )
            .bind(pe.lot_id)
            .bind(entry)
            .bind(idempotency_key)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                BotError::Storage(format!("atomic record_pending_exit in order lock failed: {e}"))
            })?;
        }

        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit pending_lock order failed: {e}")))?;
        Ok(true)
    }

    /// Persist `POST /order` attempt outcome using `dispatch_attempt_id` CAS:
    /// - Live accepted POSTs ALWAYS write `status = 'submitted_unconfirmed'` (never self-settling!).
    /// - Ambiguous POST failures write `status = 'submitted_unconfirmed'` with `order_id = NULL`.
    #[allow(clippy::too_many_arguments)]
    pub async fn save_attempt_outcome(
        pool: &PgPool,
        user_id: &str,
        idempotency_key: &str,
        dispatch_attempt_id: &str,
        venue_order_id: Option<&str>,
        status: &str,
        response_json: Value,
        last_error: Option<&str>,
    ) -> BotResult<bool> {
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire outcome conn failed: {e}")))?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin outcome tx failed: {e}")))?;

        PostgresAccountFinancialLock::acquire(&mut tx, user_id).await?;

        let res = sqlx::query(
            "UPDATE orders
             SET order_id = COALESCE($3, order_id),
                 status = $4,
                 response_json = $5,
                 last_error = $6,
                 updated_at = now()
             WHERE idempotency_key = $1
               AND request_json->>'dispatch_attempt_id' = $2
               AND status = 'pending_lock'",
        )
        .bind(idempotency_key)
        .bind(dispatch_attempt_id)
        .bind(venue_order_id)
        .bind(status)
        .bind(&response_json)
        .bind(last_error)
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("save_attempt_outcome failed: {e}")))?;

        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit save_attempt_outcome failed: {e}")))?;
        Ok(res.rows_affected() == 1)
    }

    /// Record push User-WS order evidence (`PLACEMENT`, `UPDATE`, `CANCELLATION`) inside `response_json`
    /// with terminal `CANCELLATION` precedence WITHOUT mutating `orders.status`!
    pub async fn record_user_wss_order_evidence(
        pool: &PgPool,
        user_id: &str,
        venue_order_id: &str,
        event_kind: &str,
        size_matched: Decimal,
        event_ts_ms: i64,
    ) -> BotResult<bool> {
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire user_wss conn failed: {e}")))?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin user_wss tx failed: {e}")))?;

        PostgresAccountFinancialLock::acquire(&mut tx, user_id).await?;

        let row = sqlx::query(
            "SELECT idempotency_key, response_json FROM orders WHERE order_id = $1 AND user_id = $2 FOR UPDATE",
        )
        .bind(venue_order_id)
        .bind(user_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("lock order for user_wss failed: {e}")))?;

        let Some(r) = row else {
            return Ok(false);
        };
        let idem_key: String = r.get("idempotency_key");
        let existing_resp: Option<Value> = r.get("response_json");
        let mut resp_obj = existing_resp
            .and_then(|v| v.as_object().cloned())
            .unwrap_or_default();

        // Enforce monotonic timestamp & terminal `CANCELLATION` precedence!
        if let Some(prev) = resp_obj.get("user_wss_order_evidence") {
            let prev_kind = prev.get("kind").and_then(Value::as_str).unwrap_or("");
            let prev_ts = prev.get("event_ts_ms").and_then(Value::as_i64).unwrap_or(0);
            if prev_kind == "CANCELLATION" && event_kind != "CANCELLATION" {
                return Ok(false);
            }
            if event_ts_ms < prev_ts && event_kind != "CANCELLATION" {
                return Ok(false);
            }
        }

        resp_obj.insert(
            "user_wss_order_evidence".into(),
            json!({
                "kind": event_kind,
                "size_matched": size_matched.to_string(),
                "event_ts_ms": event_ts_ms,
            }),
        );

        sqlx::query(
            "UPDATE orders SET response_json = $2, updated_at = now() WHERE idempotency_key = $1",
        )
        .bind(&idem_key)
        .bind(Value::Object(resp_obj))
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("update user_wss_order_evidence failed: {e}")))?;

        tx.commit().await.map_err(|e| {
            BotError::Storage(format!("commit user_wss_order_evidence failed: {e}"))
        })?;
        Ok(true)
    }

    /// Atomically book a reconciled suffix fill (`dedup_key` idempotent), advance `orders.matched_total`,
    /// and update `positions` (`size_tokens`, `avg_entry_price`) under full lock hierarchy!
    #[allow(clippy::too_many_arguments)]
    pub async fn book_reconciled_fill_and_position(
        pool: &PgPool,
        user_id: &str,
        leader_id: Option<&str>,
        idempotency_key: &str,
        venue_order_id: &str,
        condition_id: &str,
        token_id: &str,
        side: &str,
        delta_shares: Decimal,
        fill_price: Decimal,
        fee_known: Option<Decimal>,
        fill_ts_secs: i64,
        dedup_key: &str,
        terminal_status: Option<&str>,
    ) -> BotResult<bool> {
        if delta_shares <= Decimal::ZERO {
            return Err(BotError::Validation("delta_shares must be positive".into()));
        }
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire fill booking conn failed: {e}")))?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin fill booking tx failed: {e}")))?;

        // Strict Lock Hierarchy:
        // 1. Account financial lock
        // 2. `fill-accounting:<user>:<order>` hashtextextended lock
        // 3. `position:<user>:<cond>:<token>` narrow SHA-256 gap lock
        PostgresAccountFinancialLock::acquire(&mut tx, user_id).await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(format!("fill-accounting:{user_id}:{venue_order_id}"))
            .execute(&mut *tx)
            .await
            .map_err(|e| BotError::Storage(format!("acquire fill-accounting lock failed: {e}")))?;
        acquire_narrow_lock(
            &mut tx,
            &format!("position:{user_id}:{condition_id}:{token_id}"),
        )
        .await?;

        let (fee_txt, fee_ev_known, fee_curr): (Option<String>, bool, Option<&str>) =
            match fee_known {
                Some(f) => (Some(f.to_string()), true, Some("pUSD")),
                None => (None, false, None),
            };

        let fill_id_opt: Option<i64> = sqlx::query_scalar(
            "INSERT INTO fills (
                user_id, leader_id, order_id, condition_id, token_id, side,
                size_tokens, price, fee, fill_ts, fill_json, dedup_key, fee_evidence_known, fee_currency
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, '{}'::jsonb, $11, $12, $13)
             ON CONFLICT (user_id, order_id, condition_id, side, dedup_key) WHERE dedup_key IS NOT NULL
             DO NOTHING
             RETURNING id",
        )
        .bind(user_id)
        .bind(leader_id)
        .bind(venue_order_id)
        .bind(condition_id)
        .bind(token_id)
        .bind(side)
        .bind(delta_shares.to_string())
        .bind(fill_price.to_string())
        .bind(fee_txt)
        .bind(fill_ts_secs)
        .bind(dedup_key)
        .bind(fee_ev_known)
        .bind(fee_curr)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("insert fill failed: {e}")))?;

        let Some(fill_id) = fill_id_opt else {
            return Ok(false);
        };

        // Update `orders.matched_total` (and optional terminal status).
        let ord_row = sqlx::query(
            "SELECT matched_total, request_json FROM orders WHERE idempotency_key = $1 FOR UPDATE",
        )
        .bind(idempotency_key)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("lock order for matched_total failed: {e}")))?;
        let prev_matched_s: String = ord_row.get("matched_total");
        let ord_req_json: Option<Value> = ord_row.get("request_json");
        let prev_matched = Decimal::from_str(&prev_matched_s).unwrap_or(Decimal::ZERO);
        let new_matched = prev_matched + delta_shares;

        if let Some(term) = terminal_status {
            sqlx::query(
                "UPDATE orders SET matched_total = $2, status = $3, updated_at = now() WHERE idempotency_key = $1",
            )
            .bind(idempotency_key)
            .bind(new_matched.to_string())
            .bind(term)
            .execute(&mut *tx)
            .await
            .map_err(|e| BotError::Storage(format!("update order terminal matched_total failed: {e}")))?;
        } else {
            sqlx::query(
                "UPDATE orders SET matched_total = $2, status = 'partially_filled', updated_at = now() WHERE idempotency_key = $1",
            )
            .bind(idempotency_key)
            .bind(new_matched.to_string())
            .execute(&mut *tx)
            .await
            .map_err(|e| BotError::Storage(format!("update order partial matched_total failed: {e}")))?;
        }

        // Update `positions` (`BUY` weighted-average entry price; `SELL` reduces `size_tokens`).
        let pos_row = sqlx::query(
            "SELECT size_tokens, avg_entry_price FROM positions
             WHERE user_id = $1 AND condition_id = $2 AND token_id = $3
             FOR UPDATE",
        )
        .bind(user_id)
        .bind(condition_id)
        .bind(token_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("lock position row failed: {e}")))?;

        let (prev_size, prev_avg) = match pos_row {
            Some(pr) => {
                let sz_s: String = pr.get("size_tokens");
                let avg_s: String = pr.get("avg_entry_price");
                (
                    Decimal::from_str(&sz_s).unwrap_or(Decimal::ZERO),
                    Decimal::from_str(&avg_s).unwrap_or(Decimal::ZERO),
                )
            }
            None => (Decimal::ZERO, Decimal::ZERO),
        };

        let (next_size, next_avg) = if side == "BUY" {
            let total_sz = prev_size + delta_shares;
            let avg = if total_sz > Decimal::ZERO {
                (prev_size * prev_avg + delta_shares * fill_price) / total_sz
            } else {
                fill_price
            };
            (total_sz, avg)
        } else {
            let rem = Decimal::ZERO.max(prev_size - delta_shares);
            (
                rem,
                if rem.is_zero() {
                    Decimal::ZERO
                } else {
                    prev_avg
                },
            )
        };

        sqlx::query(
            "INSERT INTO positions (user_id, condition_id, token_id, leader_id, size_tokens, avg_entry_price, lifecycle, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, 'active', now())
             ON CONFLICT (user_id, condition_id, token_id) DO UPDATE
                SET size_tokens = EXCLUDED.size_tokens,
                    avg_entry_price = EXCLUDED.avg_entry_price,
                    lifecycle = 'active',
                    updated_at = now()",
        )
        .bind(user_id)
        .bind(condition_id)
        .bind(token_id)
        .bind(leader_id)
        .bind(next_size.to_string())
        .bind(next_avg.to_string())
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("upsert position failed: {e}")))?;

        // Atomically project confirmed BUY fills into protective `copy_task_risk_lots` inside
        // the same transaction so a crash or DB error never leaves confirmed holdings unprotected.
        if side.eq_ignore_ascii_case("BUY")
            && let Some(task_id_str) = ord_req_json
                .as_ref()
                .and_then(|v| v.get("task_id"))
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
            && let Some(leader_w) = leader_id.filter(|s| !s.trim().is_empty())
            && let Some(r) = sqlx::query(
                "SELECT task_id, name, leader_wallet, follower_account, status, monitoring_mode,
                        sizing_mode, notifications_muted, version, configuration
                 FROM copy_tasks WHERE task_id = $1",
            )
            .bind(task_id_str)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| BotError::Storage(format!("lookup copy_task for risk lot failed: {e}")))?
        {
            let mut task_map = serde_json::Map::new();
            task_map.insert("task_id".into(), Value::String(r.get("task_id")));
            task_map.insert("name".into(), Value::String(r.get("name")));
            task_map.insert(
                "leader_wallet".into(),
                Value::String(r.get("leader_wallet")),
            );
            task_map.insert(
                "follower_account".into(),
                Value::String(r.get("follower_account")),
            );
            task_map.insert("status".into(), Value::String(r.get("status")));
            task_map.insert(
                "monitoring_mode".into(),
                Value::String(r.get("monitoring_mode")),
            );
            task_map.insert("sizing_mode".into(), Value::String(r.get("sizing_mode")));
            task_map.insert(
                "notifications_muted".into(),
                Value::Bool(r.get("notifications_muted")),
            );
            let ver: i32 = r.get("version");
            task_map.insert("version".into(), json!(ver));
            let cfg: Value = r.get("configuration");
            task_map.insert("configuration".into(), cfg);
            let task_row = CopyTaskCodec.decode_row(&task_map)?;
            let policy_json =
                serde_json::to_value(&task_row.protective_risk).unwrap_or_else(|_| json!({}));
            let lot_entry_px = if fill_price > Decimal::ZERO && fill_price <= Decimal::ONE {
                fill_price
            } else {
                ord_req_json
                    .as_ref()
                    .and_then(|v| v.get("price_limit"))
                    .and_then(Value::as_str)
                    .and_then(|s| Decimal::from_str(s).ok())
                    .filter(|p| *p > Decimal::ZERO && *p <= Decimal::ONE)
                    .unwrap_or(Decimal::new(50, 2))
            };
            let lot_id = format!("lot:fill:{fill_id}");
            let entry_fill_id = format!("fill:{fill_id}");
            sqlx::query(
                "INSERT INTO copy_task_risk_lots (
                     lot_id, entry_fill_id, follower_account, task_id, leader_wallet,
                     market_id, outcome_id, entry_price, original_shares, remaining_shares,
                     peak_price, policy_snapshot, triggered_levels, status, opened_at, updated_at, closed_at, version
                 ) VALUES (
                     $1, $2, $3, $4, $5,
                     $6, $7, $8::numeric, $9::numeric, $9::numeric,
                     $8::numeric, $10, '[]'::jsonb, 'open', NOW(), NOW(), NULL, 1
                 )
                 ON CONFLICT (entry_fill_id) DO NOTHING",
            )
            .bind(&lot_id)
            .bind(&entry_fill_id)
            .bind(user_id)
            .bind(&task_row.task_id)
            .bind(leader_w.to_ascii_lowercase())
            .bind(condition_id)
            .bind(token_id)
            .bind(lot_entry_px.to_string())
            .bind(delta_shares.to_string())
            .bind(policy_json)
            .execute(&mut *tx)
            .await
            .map_err(|e| BotError::Storage(format!("atomic protective risk lot insert failed: {e}")))?;
        }

        // Atomically record daily realized P&L into BOTH `fills.fill_json` and
        // `trade_account_loss_days` so `AccountRiskCaps` & `NewBuyLossAuthority` enforce daily
        // net-loss caps accurately across both BUY entry fees and SELL round-trip realizations:
        // - Confirmed BUY with known positive entry fee recognizes `-buy_fee` immediately (without
        //   distorting `positions.avg_entry_price` for protective triggers or double-counting on SELL).
        // - Confirmed SELL recognizes `(delta_shares * (fill_price - prev_avg)) - sell_fee`.
        let realized_pnl_opt = if side.eq_ignore_ascii_case("SELL") {
            Some((delta_shares * (fill_price - prev_avg)) - fee_known.unwrap_or(Decimal::ZERO))
        } else if side.eq_ignore_ascii_case("BUY") {
            fee_known.filter(|f| *f > Decimal::ZERO).map(|f| -f)
        } else {
            None
        };
        if let Some(realized_pnl) = realized_pnl_opt {
            sqlx::query(
                "UPDATE fills
                 SET fill_json = COALESCE(fill_json, '{}'::jsonb)
                                 || jsonb_build_object('realized_pnl_usdc', $2::text)
                 WHERE id = $1",
            )
            .bind(fill_id)
            .bind(realized_pnl.to_string())
            .execute(&mut *tx)
            .await
            .map_err(|e| BotError::Storage(format!("record fill realized_pnl failed: {e}")))?;

            if let Some(cid) = sqlx::query_scalar::<_, Uuid>(
                "SELECT canonical_account_id FROM trade_accounts WHERE financial_scope = $1 LIMIT 1",
            )
            .bind(user_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| BotError::Storage(format!("lookup canonical account for loss_days failed: {e}")))?
            {
                let fin_rev: i64 = sqlx::query_scalar(
                    "SELECT COALESCE((SELECT revision FROM trade_account_financial_state WHERE canonical_account_id = $1), 1)",
                )
                .bind(cid)
                .fetch_one(&mut *tx)
                .await
                .unwrap_or(1);
                sqlx::query(
                    "INSERT INTO trade_account_loss_days (
                         canonical_account_id, recognition_day, realized_net, financial_revision
                     ) VALUES ($1, CURRENT_DATE, $2::numeric, $3)
                     ON CONFLICT (canonical_account_id, recognition_day) DO UPDATE
                        SET realized_net = trade_account_loss_days.realized_net + EXCLUDED.realized_net,
                            financial_revision = GREATEST(trade_account_loss_days.financial_revision, EXCLUDED.financial_revision)",
                )
                .bind(cid)
                .bind(realized_pnl.to_string())
                .bind(fin_rev.max(1))
                .execute(&mut *tx)
                .await
                .map_err(|e| BotError::Storage(format!("upsert trade_account_loss_days failed: {e}")))?;
            }
        }

        if side.eq_ignore_ascii_case("SELL") {
            // Atomically project confirmed protective SELL fills onto `copy_task_risk_lots`,
            // `copy_task_protective_exit_fill_ledger`, `pending_exits`, and `market_reentry_locks`
            // inside the same transaction; for ordinary non-protective SELLs (copied SELL, manual
            // SELL, close-all), allocate `delta_shares` FIFO across matching open risk lots so
            // leader exposure and protective monitoring stay exact after non-protective closes.
            if let Some(pe_row) = sqlx::query(
                "SELECT l.lot_id, l.follower_account, l.task_id, l.leader_wallet, l.market_id,
                        elem->>'level_id' AS level_id,
                        COALESCE(elem->>'reason', 'stop_loss') AS reason,
                        COALESCE((elem->>'terminal')::boolean, false) AS terminal,
                        COALESCE(elem->>'requested_shares', '0') AS requested_shares
                 FROM copy_task_risk_lots l
                 CROSS JOIN LATERAL jsonb_array_elements(COALESCE(l.pending_exits, '[]'::jsonb)) elem
                 WHERE l.follower_account = $1
                   AND (
                       ($2 <> '' AND elem->>'order_id' = $2)
                       OR elem->>'idempotency_key' = $3
                   )
                 LIMIT 1
                 FOR UPDATE OF l",
            )
            .bind(user_id)
            .bind(venue_order_id)
            .bind(idempotency_key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| {
                BotError::Storage(format!("lookup pending protective exit failed: {e}"))
            })? {
                let pe_lot_id: String = pe_row.get("lot_id");
                let pe_follower: String = pe_row.get("follower_account");
                let pe_task_id: String = pe_row.get("task_id");
                let pe_leader: String = pe_row.get("leader_wallet");
                let pe_market_id: String = pe_row.get("market_id");
                let pe_level_id: Option<String> = pe_row.get("level_id");
                let pe_reason: String = pe_row.get("reason");
                let pe_terminal: bool = pe_row.get("terminal");
                let pe_req_s: String = pe_row.get("requested_shares");
                let pe_req_shares = Decimal::from_str(&pe_req_s).unwrap_or(Decimal::ZERO);

                let exit_px = if fill_price > Decimal::ZERO && fill_price <= Decimal::ONE {
                    fill_price
                } else {
                    ord_req_json
                        .as_ref()
                        .and_then(|v| v.get("price_limit"))
                        .and_then(Value::as_str)
                        .and_then(|s| Decimal::from_str(s).ok())
                        .filter(|p| *p > Decimal::ZERO && *p <= Decimal::ONE)
                        .unwrap_or(Decimal::new(50, 2))
                };
                let level_completed =
                    terminal_status.is_some() && new_matched >= pe_req_shares;
                let applied_level = if level_completed {
                    pe_level_id.as_deref()
                } else {
                    None
                };
                let exit_fill_id = format!("exit:{pe_lot_id}:fill:{fill_id}");
                let ins_exit = sqlx::query(
                    "INSERT INTO copy_task_protective_exit_fill_ledger (
                         fill_id, lot_id, shares, price, level_id, occurred_at
                     ) VALUES ($1, $2, $3::numeric, $4::numeric, $5, NOW())
                     ON CONFLICT (fill_id) DO NOTHING",
                )
                .bind(&exit_fill_id)
                .bind(&pe_lot_id)
                .bind(delta_shares.to_string())
                .bind(exit_px.to_string())
                .bind(applied_level)
                .execute(&mut *tx)
                .await
                .map_err(|e| {
                    BotError::Storage(format!("atomic protective exit ledger insert failed: {e}"))
                })?;

                if ins_exit.rows_affected() == 1 {
                    let level_arr_json = match applied_level {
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
                    .bind(&pe_lot_id)
                    .bind(delta_shares.to_string())
                    .bind(level_arr_json)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| {
                        BotError::Storage(format!("atomic protective lot decrement failed: {e}"))
                    })?;
                }

                if terminal_status.is_some() {
                    sqlx::query(
                        "UPDATE copy_task_risk_lots
                         SET pending_exits = COALESCE(
                                 (SELECT jsonb_agg(elem)
                                  FROM jsonb_array_elements(COALESCE(pending_exits, '[]'::jsonb)) elem
                                  WHERE COALESCE(elem->>'order_id', '') <> $2
                                    AND COALESCE(elem->>'idempotency_key', '') <> $3),
                                 '[]'::jsonb
                             ),
                             updated_at = NOW(),
                             version = version + 1
                         WHERE lot_id = $1",
                    )
                    .bind(&pe_lot_id)
                    .bind(venue_order_id)
                    .bind(idempotency_key)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| {
                        BotError::Storage(format!("atomic clear_pending_exit failed: {e}"))
                    })?;

                    if pe_terminal && new_matched > Decimal::ZERO {
                        let canonical_reason = match pe_reason.as_str() {
                            "stop_loss"
                            | "take_profit"
                            | "trailing_stop"
                            | "layered_stop_loss"
                            | "layered_take_profit" => pe_reason.as_str(),
                            r if r.contains("trailing") => "trailing_stop",
                            r if r.contains("take_profit") || r.contains("tp") => "take_profit",
                            _ => "stop_loss",
                        };
                        sqlx::query(
                            "INSERT INTO market_reentry_locks (
                                 follower_account, task_id, leader_wallet, market_id, reason, fill_id, locked_at
                             ) VALUES ($1, $2, $3, $4, $5, $6, NOW())
                             ON CONFLICT (follower_account, task_id, leader_wallet, market_id) DO NOTHING",
                        )
                        .bind(&pe_follower)
                        .bind(&pe_task_id)
                        .bind(pe_leader.to_ascii_lowercase())
                        .bind(&pe_market_id)
                        .bind(canonical_reason)
                        .bind(&exit_fill_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| {
                            BotError::Storage(format!(
                                "atomic protective reentry lock insert failed: {e}"
                            ))
                        })?;
                    }
                }
            } else if delta_shares > Decimal::ZERO {
                // Ordinary confirmed SELL (copied SELL, manual SELL, or close-all): decrement
                // open `copy_task_risk_lots` FIFO (preferring lots matching `leader_id` first)
                // without creating protective-exit level or reentry-lock records.
                let prefer_leader = leader_id.unwrap_or("").trim().to_ascii_lowercase();
                let open_lots = sqlx::query(
                    "SELECT lot_id, remaining_shares::text AS rem_s
                     FROM copy_task_risk_lots
                     WHERE follower_account = $1
                       AND market_id = $2
                       AND outcome_id = $3
                       AND status = 'open'
                       AND remaining_shares > 0
                     ORDER BY
                         CASE WHEN $4 <> '' AND LOWER(leader_wallet) = $4 THEN 0 ELSE 1 END,
                         opened_at ASC,
                         lot_id ASC
                     FOR UPDATE",
                )
                .bind(user_id)
                .bind(condition_id)
                .bind(token_id)
                .bind(&prefer_leader)
                .fetch_all(&mut *tx)
                .await
                .map_err(|e| {
                    BotError::Storage(format!("lock open risk lots for ordinary SELL failed: {e}"))
                })?;

                let mut remaining_to_allocate = delta_shares;
                for lot_row in open_lots {
                    if remaining_to_allocate <= Decimal::ZERO {
                        break;
                    }
                    let lot_id_s: String = lot_row.get("lot_id");
                    let rem_s: String = lot_row.get("rem_s");
                    let lot_rem = Decimal::from_str(&rem_s).unwrap_or(Decimal::ZERO);
                    if lot_rem <= Decimal::ZERO {
                        continue;
                    }
                    let take = remaining_to_allocate.min(lot_rem);
                    let next_rem = (lot_rem - take).max(Decimal::ZERO);
                    sqlx::query(
                        "UPDATE copy_task_risk_lots
                         SET remaining_shares = $2::numeric,
                             status = CASE WHEN $2::numeric <= 0 THEN 'closed' ELSE 'open' END,
                             closed_at = CASE WHEN $2::numeric <= 0 THEN NOW() ELSE NULL END,
                             updated_at = NOW(),
                             version = version + 1
                         WHERE lot_id = $1 AND status = 'open'",
                    )
                    .bind(&lot_id_s)
                    .bind(next_rem.to_string())
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| {
                        BotError::Storage(format!(
                            "decrement risk lot for ordinary SELL failed: {e}"
                        ))
                    })?;
                    remaining_to_allocate -= take;
                }
            }
        }

        tx.commit().await.map_err(|e| {
            BotError::Storage(format!("commit fill & position booking failed: {e}"))
        })?;
        Ok(true)
    }

    pub async fn get_order(pool: &PgPool, idempotency_key: &str) -> BotResult<Option<OrderRow>> {
        let row = sqlx::query(
            "SELECT idempotency_key, user_id, leader_id, order_id, status, matched_total,
                    attempt_count, request_json, response_json
             FROM orders WHERE idempotency_key = $1",
        )
        .bind(idempotency_key)
        .fetch_optional(pool)
        .await
        .map_err(|e| BotError::Storage(format!("get_order failed: {e}")))?;

        Ok(row.map(|r| {
            let mt: String = r.get("matched_total");
            OrderRow {
                idempotency_key: r.get("idempotency_key"),
                user_id: r.get("user_id"),
                leader_id: r.get("leader_id"),
                order_id: r.get("order_id"),
                status: r.get("status"),
                matched_total: Decimal::from_str(&mt).unwrap_or(Decimal::ZERO),
                attempt_count: r.get("attempt_count"),
                request_json: r.get("request_json"),
                response_json: r.get("response_json"),
            }
        }))
    }

    pub async fn get_position_shares(
        pool: &PgPool,
        user_id: &str,
        condition_id: &str,
        token_id: &str,
    ) -> BotResult<Decimal> {
        let sz_opt: Option<String> = sqlx::query_scalar(
            "SELECT size_tokens FROM positions WHERE user_id = $1 AND condition_id = $2 AND token_id = $3",
        )
        .bind(user_id)
        .bind(condition_id)
        .bind(token_id)
        .fetch_optional(pool)
        .await
        .map_err(|e| BotError::Storage(format!("get_position_shares failed: {e}")))?;

        Ok(sz_opt
            .and_then(|s| Decimal::from_str(&s).ok())
            .unwrap_or(Decimal::ZERO))
    }

    /// Upsert an authoritative venue position snapshot into `positions` (used by `ManualSyncService`).
    pub async fn upsert_position_snapshot(
        pool: &PgPool,
        user_id: &str,
        condition_id: &str,
        token_id: &str,
        size_tokens: Decimal,
        avg_entry_price: Decimal,
    ) -> BotResult<()> {
        sqlx::query(
            "INSERT INTO positions (user_id, condition_id, token_id, size_tokens, avg_entry_price, updated_at)
             VALUES ($1, $2, $3, $4, $5, NOW())
             ON CONFLICT (user_id, condition_id, token_id) DO UPDATE SET
                 size_tokens = EXCLUDED.size_tokens,
                 avg_entry_price = EXCLUDED.avg_entry_price,
                 updated_at = NOW()",
        )
        .bind(user_id)
        .bind(condition_id)
        .bind(token_id)
        .bind(size_tokens.normalize().to_string())
        .bind(avg_entry_price.normalize().to_string())
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("upsert_position_snapshot failed: {e}")))?;
        Ok(())
    }

    /// Return the latest booked `fills.id` watermark for `user_id` (used to fence venue snapshots).
    pub async fn get_max_fill_id(pool: &PgPool, user_id: &str) -> BotResult<i64> {
        sqlx::query_scalar("SELECT COALESCE(MAX(id), 0) FROM fills WHERE user_id = $1")
            .bind(user_id)
            .fetch_one(pool)
            .await
            .map_err(|e| BotError::Storage(format!("get_max_fill_id failed: {e}")))
    }

    /// Return the local fill checkpoint (`max_fill_id`, latest fill timestamp, and known
    /// on-chain settlement tx hashes for the latest fill) used to prove that a remote Data API
    /// position projection covers all locally confirmed fills before any destructive sync.
    pub async fn get_fill_checkpoint(
        pool: &PgPool,
        user_id: &str,
    ) -> BotResult<LocalFillCheckpoint> {
        let row = sqlx::query(
            "SELECT COALESCE(MAX(id), 0) AS max_fill_id,
                    MAX(GREATEST(
                        created_at,
                        CASE
                            WHEN fill_ts IS NOT NULL AND fill_ts > 0 AND fill_ts < 100000000000
                            THEN to_timestamp(fill_ts::double precision)
                            WHEN fill_ts IS NOT NULL AND fill_ts >= 100000000000
                            THEN to_timestamp(fill_ts::double precision / 1000.0)
                            ELSE created_at
                        END
                    )) AS latest_fill_at
             FROM fills
             WHERE user_id = $1",
        )
        .bind(user_id)
        .fetch_one(pool)
        .await
        .map_err(|e| BotError::Storage(format!("get_fill_checkpoint failed: {e}")))?;

        let max_fill_id: i64 = row.get("max_fill_id");
        let latest_fill_at: Option<DateTime<Utc>> = row.get("latest_fill_at");
        let mut latest_tx_hashes = Vec::new();
        if max_fill_id > 0 {
            let tx_rows = sqlx::query(
                "SELECT DISTINCT LOWER(th) AS tx_hash
                 FROM (
                     SELECT f.fill_json->>'transaction_hash' AS th
                     FROM fills f
                     WHERE f.id = $1
                     UNION ALL
                     SELECT f.fill_json->>'transactionHash' AS th
                     FROM fills f
                     WHERE f.id = $1
                     UNION ALL
                     SELECT arr.th
                     FROM fills f
                     JOIN orders o
                       ON LOWER(o.user_id) = LOWER(f.user_id)
                      AND o.order_id = f.order_id
                     CROSS JOIN LATERAL jsonb_array_elements_text(
                         CASE
                             WHEN o.response_json IS NOT NULL
                              AND jsonb_typeof(o.response_json->'transactionsHashes') = 'array'
                             THEN o.response_json->'transactionsHashes'
                             ELSE '[]'::jsonb
                         END
                     ) AS arr(th)
                     WHERE f.id = $1
                 ) s
                 WHERE th IS NOT NULL AND th ~ '^0x[0-9a-fA-F]{64}$'",
            )
            .bind(max_fill_id)
            .fetch_all(pool)
            .await
            .map_err(|e| BotError::Storage(format!("get_fill_checkpoint tx_hashes failed: {e}")))?;
            for r in tx_rows {
                latest_tx_hashes.push(r.get::<String, _>("tx_hash"));
            }
        }

        Ok(LocalFillCheckpoint {
            max_fill_id,
            latest_fill_at,
            latest_tx_hashes,
        })
    }

    /// Reconcile a complete, non-truncated venue `OPEN` position snapshot against `positions`
    /// inside a serialized transaction (`PostgresAccountFinancialLock`). Fences against:
    /// 1. Any intervening fill booking (`expected_max_fill_id`),
    /// 2. Lagging remote Data API projections (`remote_projection_covered_through` MUST be `Some`
    ///    and, whenever local fills exist, strictly newer than the latest locally booked fill),
    /// 3. Any unresolved order state (including `partially_filled` and `reconciliation_required`),
    /// 4. Any active reservation.
    pub async fn sync_open_position_snapshots(
        pool: &PgPool,
        user_id: &str,
        expected_max_fill_id: Option<i64>,
        remote_projection_covered_through: Option<DateTime<Utc>>,
        open_positions: &[(String, String, Decimal, Decimal)],
    ) -> BotResult<usize> {
        let Some(covered_through) = remote_projection_covered_through else {
            return Ok(0);
        };

        let mut conn = pool.acquire().await.map_err(|e| {
            BotError::Storage(format!("acquire sync_open_positions conn failed: {e}"))
        })?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin sync_open_positions tx failed: {e}")))?;

        PostgresAccountFinancialLock::acquire(&mut tx, user_id).await?;

        let cp_row = sqlx::query(
            "SELECT COALESCE(MAX(id), 0) AS max_fill_id,
                    MAX(GREATEST(
                        created_at,
                        CASE
                            WHEN fill_ts IS NOT NULL AND fill_ts > 0 AND fill_ts < 100000000000
                            THEN to_timestamp(fill_ts::double precision)
                            WHEN fill_ts IS NOT NULL AND fill_ts >= 100000000000
                            THEN to_timestamp(fill_ts::double precision / 1000.0)
                            ELSE created_at
                        END
                    )) AS latest_fill_at
             FROM fills
             WHERE user_id = $1",
        )
        .bind(user_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("check fills watermark during sync failed: {e}")))?;
        let current_max_fill_id: i64 = cp_row.get("max_fill_id");
        let current_latest_fill_at: Option<DateTime<Utc>> = cp_row.get("latest_fill_at");

        if expected_max_fill_id.is_some_and(|exp| current_max_fill_id != exp) {
            tx.rollback().await.ok();
            return Ok(0);
        }

        // Fail closed if local fills exist and the remote Data API projection watermark does NOT
        // strictly cover the latest locally booked fill (preventing a lagging projection from
        // clobbering or zeroing a freshly filled position).
        if current_max_fill_id > 0
            && !current_latest_fill_at.is_some_and(|latest| covered_through > latest)
        {
            tx.rollback().await.ok();
            return Ok(0);
        }

        let has_unresolved_orders: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM orders
                 WHERE LOWER(user_id) = LOWER($1)
                   AND status NOT IN (
                       'filled', 'filled_reconciled', 'trade_confirmed', 'confirmed',
                       'cancelled', 'canceled', 'expired', 'rejected',
                       'confirmed_absent', 'auto_released_ambiguous',
                       'terminal_failed', 'submission_failed'
                   )
             ) OR EXISTS (
                 SELECT 1 FROM order_reservations
                 WHERE user_id = $1 AND status = 'active'
             )",
        )
        .bind(user_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("check unresolved orders failed: {e}")))?;

        if has_unresolved_orders {
            tx.rollback().await.ok();
            return Ok(0);
        }

        let mut open_tokens: Vec<String> = Vec::with_capacity(open_positions.len());
        for (condition_id, token_id, size_tokens, avg_entry_price) in open_positions {
            if *size_tokens <= Decimal::new(1, 3) {
                continue;
            }
            open_tokens.push(token_id.clone());
            sqlx::query(
                "INSERT INTO positions (user_id, condition_id, token_id, size_tokens, avg_entry_price, updated_at)
                 VALUES ($1, $2, $3, $4, $5, NOW())
                 ON CONFLICT (user_id, condition_id, token_id) DO UPDATE SET
                     size_tokens = EXCLUDED.size_tokens,
                     avg_entry_price = EXCLUDED.avg_entry_price,
                     updated_at = NOW()",
            )
            .bind(user_id)
            .bind(condition_id)
            .bind(token_id)
            .bind(size_tokens.normalize().to_string())
            .bind(avg_entry_price.normalize().to_string())
            .execute(&mut *tx)
            .await
            .map_err(|e| BotError::Storage(format!("sync upsert position failed: {e}")))?;
        }

        let cleared = sqlx::query(
            "UPDATE positions
             SET size_tokens = '0',
                 avg_entry_price = '0',
                 updated_at = NOW()
             WHERE user_id = $1
               AND ABS(size_tokens::numeric) > 0.000001
               AND NOT (token_id = ANY($2::text[]))
               AND NOT EXISTS (
                   SELECT 1 FROM order_reservations r
                   WHERE r.user_id = positions.user_id
                     AND r.token_id = positions.token_id
                     AND r.status = 'active'
               )",
        )
        .bind(user_id)
        .bind(&open_tokens)
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("clear absent positions failed: {e}")))?;

        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit sync_open_positions failed: {e}")))?;
        Ok(cleared.rows_affected() as usize)
    }

    pub async fn mark_order_confirmed_absent(
        pool: &PgPool,
        user_id: &str,
        idempotency_key: &str,
    ) -> BotResult<()> {
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire confirmed_absent conn failed: {e}")))?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin confirmed_absent tx failed: {e}")))?;

        PostgresAccountFinancialLock::acquire(&mut tx, user_id).await?;
        sqlx::query(
            "UPDATE orders
             SET status = 'confirmed_absent', updated_at = now()
             WHERE idempotency_key = $1 AND user_id = $2 AND order_id IS NULL",
        )
        .bind(idempotency_key)
        .bind(user_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("mark_order_confirmed_absent failed: {e}")))?;

        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit confirmed_absent failed: {e}")))?;
        Ok(())
    }

    /// Query prior accounted `(sum_shares, sum_notional, sum_known_fee, all_fees_known)` from `fills`
    /// for `(user_id, venue_order_id)` so multi-fill orders compute exact incremental notional, price, and fee deltas.
    pub async fn get_accounted_order_fills(
        pool: &PgPool,
        user_id: &str,
        venue_order_id: &str,
    ) -> BotResult<AccountedOrderFill> {
        let rows = sqlx::query(
            "SELECT size_tokens, price, fee, fee_evidence_known
             FROM fills
             WHERE user_id = $1 AND order_id = $2
             ORDER BY id ASC",
        )
        .bind(user_id)
        .bind(venue_order_id)
        .fetch_all(pool)
        .await
        .map_err(|e| BotError::Storage(format!("get_accounted_order_fills failed: {e}")))?;

        let mut summary = AccountedOrderFill::default();
        for r in rows {
            let sz_s: Option<String> = r.get("size_tokens");
            let px_s: Option<String> = r.get("price");
            let fee_s: Option<String> = r.get("fee");
            let fee_known: bool = r.get("fee_evidence_known");

            let sz = sz_s
                .as_deref()
                .and_then(|s| {
                    Decimal::from_str_exact(s)
                        .or_else(|_| Decimal::from_str(s))
                        .ok()
                })
                .unwrap_or(Decimal::ZERO);
            let px = px_s
                .as_deref()
                .and_then(|s| {
                    Decimal::from_str_exact(s)
                        .or_else(|_| Decimal::from_str(s))
                        .ok()
                })
                .unwrap_or(Decimal::ZERO);

            summary.fill_count += 1;
            summary.sum_shares += sz;
            summary.sum_notional += sz * px;
            if fee_known {
                let fee_val = fee_s
                    .as_deref()
                    .and_then(|s| {
                        Decimal::from_str_exact(s)
                            .or_else(|_| Decimal::from_str(s))
                            .ok()
                    })
                    .unwrap_or(Decimal::ZERO);
                summary.sum_known_fee += fee_val;
            } else {
                summary.all_fees_known = false;
            }
        }
        Ok(summary)
    }

    /// Read persisted consecutive clean absence scan count from `orders.response_json->>'ambiguous_clean_scans'`.
    pub async fn get_ambiguous_clean_scans(pool: &PgPool, idempotency_key: &str) -> BotResult<u32> {
        let resp: Option<Option<Value>> =
            sqlx::query_scalar("SELECT response_json FROM orders WHERE idempotency_key = $1")
                .bind(idempotency_key)
                .fetch_optional(pool)
                .await
                .map_err(|e| BotError::Storage(format!("get_ambiguous_clean_scans failed: {e}")))?;

        let count = resp
            .flatten()
            .and_then(|v| {
                v.get("ambiguous_clean_scans").and_then(|c| {
                    c.as_u64()
                        .or_else(|| c.as_str().and_then(|s| s.parse::<u64>().ok()))
                })
            })
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(0);
        Ok(count)
    }

    /// Durably persist consecutive clean absence scan count inside `orders.response_json["ambiguous_clean_scans"]`.
    pub async fn set_ambiguous_clean_scans(
        pool: &PgPool,
        user_id: &str,
        idempotency_key: &str,
        count: u32,
    ) -> BotResult<()> {
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire ambiguous_scans conn failed: {e}")))?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin ambiguous_scans tx failed: {e}")))?;

        PostgresAccountFinancialLock::acquire(&mut tx, user_id).await?;
        sqlx::query(
            "UPDATE orders
             SET response_json = jsonb_set(
                     COALESCE(response_json, '{}'::jsonb),
                     '{ambiguous_clean_scans}',
                     to_jsonb($3::integer),
                     true
                 ),
                 updated_at = now()
             WHERE idempotency_key = $1 AND user_id = $2",
        )
        .bind(idempotency_key)
        .bind(user_id)
        .bind(i32::try_from(count).unwrap_or(i32::MAX))
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("set_ambiguous_clean_scans failed: {e}")))?;

        tx.commit().await.map_err(|e| {
            BotError::Storage(format!("commit set_ambiguous_clean_scans failed: {e}"))
        })?;
        Ok(())
    }

    /// Attach a venue `order_id` recovered by `AmbiguousSubmissionRecoveryService` onto `orders`,
    /// guarding against conflicting venue order identities and resetting `ambiguous_clean_scans` to `0`.
    pub async fn attach_recovered_venue_order_id(
        pool: &PgPool,
        user_id: &str,
        idempotency_key: &str,
        venue_order_id: &str,
    ) -> BotResult<()> {
        if venue_order_id.trim().is_empty() {
            return Err(BotError::Validation(
                "venue_order_id must be non-empty".into(),
            ));
        }
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire attach_order_id conn failed: {e}")))?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin attach_order_id tx failed: {e}")))?;

        PostgresAccountFinancialLock::acquire(&mut tx, user_id).await?;

        let row = sqlx::query(
            "SELECT order_id FROM orders WHERE idempotency_key = $1 AND user_id = $2 FOR UPDATE",
        )
        .bind(idempotency_key)
        .bind(user_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("lock order for recovered id failed: {e}")))?
        .ok_or_else(|| BotError::Validation(format!("order not found: {idempotency_key}")))?;

        let current_oid: Option<String> = row.get("order_id");
        if let Some(existing) = current_oid.as_deref()
            && !existing.is_empty()
            && existing != venue_order_id
        {
            return Err(BotError::Conflict(
                "conflicting_venue_order_id_on_order".into(),
            ));
        }

        sqlx::query(
            "UPDATE orders
             SET order_id = $3,
                 status = CASE
                     WHEN status IN ('pending_lock', 'pending', 'unknown_unconfirmed', 'ambiguous_timeout')
                     THEN 'submitted_unconfirmed'
                     ELSE status
                 END,
                 response_json = jsonb_set(
                     COALESCE(response_json, '{}'::jsonb),
                     '{ambiguous_clean_scans}',
                     '0'::jsonb,
                     true
                 ),
                 updated_at = now()
             WHERE idempotency_key = $1 AND user_id = $2",
        )
        .bind(idempotency_key)
        .bind(user_id)
        .bind(venue_order_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("attach_recovered_venue_order_id failed: {e}")))?;

        tx.commit().await.map_err(|e| {
            BotError::Storage(format!(
                "commit attach_recovered_venue_order_id failed: {e}"
            ))
        })?;
        Ok(())
    }

    /// Update `orders.status` under `PostgresAccountFinancialLock` (e.g. `reconciliation_required` or `cancelled`).
    pub async fn set_order_status(
        pool: &PgPool,
        user_id: &str,
        idempotency_key: &str,
        next_status: &str,
    ) -> BotResult<()> {
        let mut conn = pool
            .acquire()
            .await
            .map_err(|e| BotError::Storage(format!("acquire set_order_status conn failed: {e}")))?;
        let mut tx = conn
            .begin()
            .await
            .map_err(|e| BotError::Storage(format!("begin set_order_status tx failed: {e}")))?;

        PostgresAccountFinancialLock::acquire(&mut tx, user_id).await?;
        let ord_row = sqlx::query(
            "UPDATE orders
             SET status = $3, updated_at = now()
             WHERE idempotency_key = $1 AND user_id = $2
             RETURNING order_id, matched_total",
        )
        .bind(idempotency_key)
        .bind(user_id)
        .bind(next_status)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| BotError::Storage(format!("set_order_status failed: {e}")))?;

        // When a protective SELL order reaches a terminal state with no new fill delta,
        // atomically clear its pending_exits record and finalize level/reentry state.
        if matches!(
            next_status,
            "cancelled"
                | "canceled"
                | "filled"
                | "filled_reconciled"
                | "expired"
                | "failed"
                | "rejected"
                | "confirmed_absent"
                | "submission_failed"
        ) && let Some(ord) = ord_row
        {
            let venue_oid: String = ord.get::<Option<String>, _>("order_id").unwrap_or_default();
            let matched_s: String = ord.get("matched_total");
            let matched_total = Decimal::from_str(&matched_s).unwrap_or(Decimal::ZERO);

            if let Some(pe_row) = sqlx::query(
                "SELECT l.lot_id, l.follower_account, l.task_id, l.leader_wallet, l.market_id,
                        elem->>'level_id' AS level_id,
                        COALESCE(elem->>'reason', 'stop_loss') AS reason,
                        COALESCE((elem->>'terminal')::boolean, false) AS terminal,
                        COALESCE(elem->>'requested_shares', '0') AS requested_shares
                 FROM copy_task_risk_lots l
                 CROSS JOIN LATERAL jsonb_array_elements(COALESCE(l.pending_exits, '[]'::jsonb)) elem
                 WHERE l.follower_account = $1
                   AND (
                       ($2 <> '' AND elem->>'order_id' = $2)
                       OR elem->>'idempotency_key' = $3
                   )
                 LIMIT 1
                 FOR UPDATE OF l",
            )
            .bind(user_id)
            .bind(&venue_oid)
            .bind(idempotency_key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| {
                BotError::Storage(format!("lookup pending exit on terminal status failed: {e}"))
            })? {
                let pe_lot_id: String = pe_row.get("lot_id");
                let pe_follower: String = pe_row.get("follower_account");
                let pe_task_id: String = pe_row.get("task_id");
                let pe_leader: String = pe_row.get("leader_wallet");
                let pe_market_id: String = pe_row.get("market_id");
                let pe_level_id: Option<String> = pe_row.get("level_id");
                let pe_reason: String = pe_row.get("reason");
                let pe_terminal: bool = pe_row.get("terminal");
                let pe_req_s: String = pe_row.get("requested_shares");
                let pe_req_shares = Decimal::from_str(&pe_req_s).unwrap_or(Decimal::ZERO);

                let level_arr_json = match pe_level_id.as_deref() {
                    Some(lid) if matched_total > Decimal::ZERO && matched_total >= pe_req_shares => {
                        json!([lid])
                    }
                    _ => json!([]),
                };
                sqlx::query(
                    "UPDATE copy_task_risk_lots
                     SET pending_exits = COALESCE(
                             (SELECT jsonb_agg(elem)
                              FROM jsonb_array_elements(COALESCE(pending_exits, '[]'::jsonb)) elem
                              WHERE ($2 = '' OR COALESCE(elem->>'order_id', '') <> $2)
                                AND COALESCE(elem->>'idempotency_key', '') <> $3),
                             '[]'::jsonb
                         ),
                         triggered_levels = CASE
                             WHEN jsonb_array_length($4::jsonb) > 0
                                  AND NOT (triggered_levels @> $4::jsonb)
                             THEN triggered_levels || $4::jsonb
                             ELSE triggered_levels
                         END,
                         updated_at = NOW(),
                         version = version + 1
                     WHERE lot_id = $1",
                )
                .bind(&pe_lot_id)
                .bind(&venue_oid)
                .bind(idempotency_key)
                .bind(level_arr_json)
                .execute(&mut *tx)
                .await
                .map_err(|e| {
                    BotError::Storage(format!("clear pending exit on terminal status failed: {e}"))
                })?;

                if pe_terminal && matched_total > Decimal::ZERO {
                    let canonical_reason = match pe_reason.as_str() {
                        "stop_loss"
                        | "take_profit"
                        | "trailing_stop"
                        | "layered_stop_loss"
                        | "layered_take_profit" => pe_reason.as_str(),
                        r if r.contains("trailing") => "trailing_stop",
                        r if r.contains("take_profit") || r.contains("tp") => "take_profit",
                        _ => "stop_loss",
                    };
                    let lock_fill_id = format!("exit:{pe_lot_id}:{idempotency_key}");
                    sqlx::query(
                        "INSERT INTO market_reentry_locks (
                             follower_account, task_id, leader_wallet, market_id, reason, fill_id, locked_at
                         ) VALUES ($1, $2, $3, $4, $5, $6, NOW())
                         ON CONFLICT (follower_account, task_id, leader_wallet, market_id) DO NOTHING",
                    )
                    .bind(&pe_follower)
                    .bind(&pe_task_id)
                    .bind(pe_leader.to_ascii_lowercase())
                    .bind(&pe_market_id)
                    .bind(canonical_reason)
                    .bind(&lock_fill_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| {
                        BotError::Storage(format!(
                            "reentry lock on terminal protective exit failed: {e}"
                        ))
                    })?;
                }
            }
        }

        tx.commit()
            .await
            .map_err(|e| BotError::Storage(format!("commit set_order_status failed: {e}")))?;
        Ok(())
    }
}

/// Platform & per-account trading control repository (`trading_control` & `trading_account_control`).
#[derive(Debug, Clone, Copy, Default)]
pub struct TradingControlRepo;

impl TradingControlRepo {
    pub async fn get_platform_state(pool: &PgPool) -> BotResult<(bool, i64, String)> {
        let row = sqlx::query(
            "SELECT enabled, generation, reason FROM trading_control WHERE singleton_id = 1",
        )
        .fetch_one(pool)
        .await
        .map_err(|e| BotError::Storage(format!("get_platform_state failed: {e}")))?;
        Ok((row.get("enabled"), row.get("generation"), row.get("reason")))
    }

    pub async fn set_platform_state(
        pool: &PgPool,
        enabled: bool,
        reason: &str,
        updated_by: &str,
    ) -> BotResult<i64> {
        let generation: i64 = sqlx::query_scalar(
            "UPDATE trading_control
             SET enabled = $1,
                 generation = generation + 1,
                 reason = $2,
                 updated_by = $3,
                 updated_at = now()
             WHERE singleton_id = 1
             RETURNING generation",
        )
        .bind(enabled)
        .bind(reason)
        .bind(updated_by)
        .fetch_one(pool)
        .await
        .map_err(|e| BotError::Storage(format!("set_platform_state failed: {e}")))?;
        Ok(generation)
    }

    pub async fn upsert_account_control(
        pool: &PgPool,
        follower_account: &str,
        enabled: bool,
        desired_running: bool,
        reason: &str,
        updated_by: &str,
    ) -> BotResult<i64> {
        let generation: i64 = sqlx::query_scalar(
            "INSERT INTO trading_account_control (
                follower_account, enabled, generation, reason, updated_by, desired_running, lifecycle_managed
             ) VALUES ($1, $2, 1, $3, $4, $5, true)
             ON CONFLICT (follower_account) DO UPDATE
                SET enabled = EXCLUDED.enabled,
                    generation = trading_account_control.generation + 1,
                    reason = EXCLUDED.reason,
                    updated_by = EXCLUDED.updated_by,
                    desired_running = EXCLUDED.desired_running,
                    lifecycle_managed = true,
                    updated_at = now()
             RETURNING generation",
        )
        .bind(follower_account.trim())
        .bind(enabled)
        .bind(reason)
        .bind(updated_by)
        .bind(desired_running)
        .fetch_one(pool)
        .await
        .map_err(|e| BotError::Storage(format!("upsert_account_control failed: {e}")))?;
        Ok(generation)
    }

    /// Atomically enable account entries ONLY if the account is NOT currently latched in
    /// `runtime.full_stop`. Returns `Ok(None)` when a durable full-stop latch is preserved,
    /// requiring the explicit `clear_full_stop` workflow to resume entries.
    pub async fn enable_account_unless_full_stop(
        pool: &PgPool,
        follower_account: &str,
        reason: &str,
        updated_by: &str,
    ) -> BotResult<Option<i64>> {
        let mut conn = pool.acquire().await.map_err(|e| {
            BotError::Storage(format!(
                "acquire enable_account_unless_full_stop conn failed: {e}"
            ))
        })?;
        Self::enable_account_unless_full_stop_in_tx(&mut conn, follower_account, reason, updated_by)
            .await
    }

    pub async fn enable_account_unless_full_stop_in_tx(
        conn: &mut PgConnection,
        follower_account: &str,
        reason: &str,
        updated_by: &str,
    ) -> BotResult<Option<i64>> {
        let generation: Option<i64> = sqlx::query_scalar(
            "INSERT INTO trading_account_control (
                follower_account, enabled, generation, reason, updated_by, desired_running, lifecycle_managed
             ) VALUES ($1, true, 1, $2, $3, true, true)
             ON CONFLICT (follower_account) DO UPDATE
                SET enabled = true,
                    generation = trading_account_control.generation + 1,
                    reason = EXCLUDED.reason,
                    updated_by = EXCLUDED.updated_by,
                    desired_running = true,
                    lifecycle_managed = true,
                    updated_at = now()
             WHERE NOT (
                 trading_account_control.enabled = false
                 AND trading_account_control.reason = 'runtime.full_stop'
             )
             RETURNING generation",
        )
        .bind(follower_account.trim())
        .bind(reason)
        .bind(updated_by)
        .fetch_optional(conn)
        .await
        .map_err(|e| BotError::Storage(format!("enable_account_unless_full_stop failed: {e}")))?;
        Ok(generation)
    }
}

/// Repository for `copy_tasks` enforcing optimistic `version` CAS.
#[derive(Debug, Clone, Copy, Default)]
pub struct CopyTaskRepo;

impl CopyTaskRepo {
    pub async fn create_task(pool: &PgPool, task: &CopyTask) -> BotResult<()> {
        task.validate()?;
        let cfg = CopyTaskCodec.encode_configuration_value(task);
        sqlx::query(
            "INSERT INTO copy_tasks (
                task_id, name, leader_wallet, follower_account, status, monitoring_mode,
                sizing_mode, notifications_muted, version, configuration
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        )
        .bind(&task.task_id)
        .bind(&task.name)
        .bind(task.leader_wallet.to_ascii_lowercase())
        .bind(&task.follower_account)
        .bind(task.status.as_str())
        .bind(task.monitoring_mode.as_str())
        .bind(&task.sizing_mode)
        .bind(task.notifications_muted)
        .bind(i32::try_from(task.version).unwrap_or(1))
        .bind(cfg)
        .execute(pool)
        .await
        .map_err(|e| BotError::Storage(format!("create_task failed: {e}")))?;
        Ok(())
    }

    pub async fn get_task(pool: &PgPool, task_id: &str) -> BotResult<Option<CopyTask>> {
        let row = sqlx::query(
            "SELECT task_id, name, leader_wallet, follower_account, status, monitoring_mode,
                    sizing_mode, notifications_muted, version, configuration
             FROM copy_tasks WHERE task_id = $1",
        )
        .bind(task_id)
        .fetch_optional(pool)
        .await
        .map_err(|e| BotError::Storage(format!("get_task failed: {e}")))?;

        let Some(r) = row else {
            return Ok(None);
        };
        let mut map = serde_json::Map::new();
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

        Ok(Some(CopyTaskCodec.decode_row(&map)?))
    }
}
