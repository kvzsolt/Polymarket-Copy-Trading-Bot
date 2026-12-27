//! SQLite WAL `SqliteDetectionState` (`native_actions`, `native_inclusions`, `source_corrections`)
//! and `SourceBarrier` post-commit replay fencing.

use std::path::Path;

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};

use crate::detection::order_filled::OnchainTradeSignal;
use crate::error::BotError;

/// Exact disposition returned by `SqliteDetectionState::observe`:
/// ONLY `ObservationDisposition::New` is forwarded to live copy execution!
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationDisposition {
    New,
    Duplicate,
    Removed,
    Reincluded,
    Recovered,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MinedActionObservation<'a> {
    pub action_id: &'a str,
    pub fingerprint: &'a str,
    pub tx_hash: &'a str,
    pub block_number: u64,
    pub block_hash: &'a str,
    pub removed: bool,
    pub recovered: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockCheckpoint {
    pub stream_id: String,
    pub block_number: u64,
    pub block_hash: String,
    pub updated_ms: i64,
}

/// Lineage rows older than this are dropped. A settlement is mined or replaced within minutes.
const LINEAGE_RETENTION_MS: i64 = 6 * 60 * 60 * 1_000;

impl ObservationDisposition {
    /// Whether the observation is the first one, and therefore reaches copy execution.
    #[must_use]
    pub const fn is_forwarded(self) -> bool {
        matches!(self, Self::New | Self::Recovered)
    }
}

fn storage(code: &'static str) -> impl Fn(rusqlite::Error) -> BotError {
    move |e| BotError::Storage(format!("{code}: {e}"))
}

fn commit(tx: Transaction<'_>) -> Result<(), BotError> {
    tx.commit().map_err(storage("sqlite_commit_failed"))
}

/// Blocks before the last one read that stay in the journal, about five hours. The logs are only
/// read again from shortly before that block, so nothing older can come back.
const JOURNALED_BLOCKS: i64 = 10_000;

/// Drop fills that no source can report again. A signal that is still on its way keeps its fill.
fn forget_old_actions(tx: &Transaction<'_>) -> Result<(), BotError> {
    let failed = storage("sqlite_prune_journal_failed");
    tx.execute(
        "DELETE FROM native_inclusions
         WHERE block_number < ?1 + COALESCE(
                   (SELECT MAX(block_number) FROM block_checkpoints),
                   (SELECT MAX(block_number) FROM native_inclusions))
           AND action_id NOT IN (SELECT action_id FROM undelivered_signals)",
        params![-JOURNALED_BLOCKS],
    )
    .map_err(&failed)?;
    tx.execute(
        "DELETE FROM native_actions
         WHERE action_id NOT IN (SELECT action_id FROM native_inclusions)",
        [],
    )
    .map_err(&failed)?;
    Ok(())
}

fn observe_in(
    tx: &Transaction<'_>,
    max_inclusions: usize,
    obs: MinedActionObservation<'_>,
) -> Result<ObservationDisposition, BotError> {
    // 1. Fingerprint immutability check (`DetectionEvidenceConflict`)
    let existing_fp: Option<String> = tx
        .query_row(
            "SELECT fingerprint FROM native_actions WHERE action_id = ?1",
            params![obs.action_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| BotError::Storage(format!("sqlite_query_failed: {e}")))?;

    if let Some(fp) = existing_fp {
        if fp != obs.fingerprint {
            return Err(BotError::Storage("detection_evidence_conflict".to_owned()));
        }
    } else {
        let total: i64 = tx
            .query_row("SELECT COUNT(*) FROM native_inclusions", [], |r| r.get(0))
            .map_err(|e| BotError::Storage(format!("sqlite_count_failed: {e}")))?;
        if total as usize >= max_inclusions {
            forget_old_actions(tx)?;
        }
        tx.execute(
            "INSERT INTO native_actions (action_id, fingerprint, tx_hash) VALUES (?1, ?2, ?3)",
            params![obs.action_id, obs.fingerprint, obs.tx_hash],
        )
        .map_err(|e| BotError::Storage(format!("sqlite_insert_action_failed: {e}")))?;
    }

    let obs_block_hash = obs.block_hash.trim();
    let effective_block_hash: String = if obs_block_hash.is_empty() && !obs.removed {
        // If a provider without `block_hash` observes an action that already
        // has an active inclusion under any block hash, treat as Duplicate immediately without
        // inserting a bogus empty-hash row that would look like a reorg to other fills.
        let already_active: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM native_inclusions
                     WHERE action_id = ?1 AND removed = 0
                     LIMIT 1",
                params![obs.action_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| BotError::Storage(format!("sqlite_dup_check_failed: {e}")))?;
        if already_active.is_some() {
            return Ok(ObservationDisposition::Duplicate);
        }
        // Inherit authoritative non-empty `block_hash` if another fill in the same tx already recorded it.
        tx.query_row(
            "SELECT block_hash FROM native_inclusions
                 WHERE tx_hash = ?1 AND block_hash <> '' AND removed = 0
                 ORDER BY rowid DESC
                 LIMIT 1",
            params![obs.tx_hash],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .map_err(|e| BotError::Storage(format!("sqlite_inherit_bh_failed: {e}")))?
        .unwrap_or_default()
    } else {
        obs_block_hash.to_owned()
    };

    let inclusion_id = format!("{}:{}", obs.action_id, effective_block_hash);

    if obs.removed {
        tx.execute(
                "INSERT INTO native_inclusions (inclusion_id, action_id, tx_hash, block_number, block_hash, removed, recovered)
                 VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6)
                 ON CONFLICT(inclusion_id) DO UPDATE SET removed = 1",
                params![
                    inclusion_id,
                    obs.action_id,
                    obs.tx_hash,
                    obs.block_number as i64,
                    &effective_block_hash,
                    i64::from(obs.recovered),
                ],
            )
            .map_err(|e| BotError::Storage(format!("sqlite_mark_removed_failed: {e}")))?;
        tx.execute(
            "INSERT INTO source_corrections (action_id, reason, old_block_hash, new_block_hash)
                 VALUES (?1, 'removed_log', ?2, NULL)",
            params![obs.action_id, &effective_block_hash],
        )
        .map_err(|e| BotError::Storage(format!("sqlite_correction_failed: {e}")))?;
        return Ok(ObservationDisposition::Removed);
    }

    // Exact same `(action_id, effective_block_hash)` active inclusion?
    let same_block_exists: Option<i64> = tx
        .query_row(
            "SELECT removed FROM native_inclusions WHERE inclusion_id = ?1",
            params![inclusion_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| BotError::Storage(format!("sqlite_dup_check_failed: {e}")))?;

    if same_block_exists == Some(0) {
        return Ok(ObservationDisposition::Duplicate);
    }

    // When an authoritative non-empty `block_hash` arrives for an `action_id` previously
    // observed without a block hash, upgrade the stored
    // inclusion in-place and return `Duplicate` without creating false reorg evidence.
    if !effective_block_hash.is_empty() {
        let empty_placeholder: Option<String> = tx
            .query_row(
                "SELECT inclusion_id FROM native_inclusions
                     WHERE action_id = ?1 AND block_hash = '' AND removed = 0
                     LIMIT 1",
                params![obs.action_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| BotError::Storage(format!("sqlite_placeholder_check_failed: {e}")))?;
        if let Some(old_inc_id) = empty_placeholder {
            tx.execute(
                "UPDATE native_inclusions
                     SET inclusion_id = ?1, block_number = ?2, block_hash = ?3
                     WHERE inclusion_id = ?4",
                params![
                    inclusion_id,
                    obs.block_number as i64,
                    &effective_block_hash,
                    old_inc_id,
                ],
            )
            .map_err(|e| BotError::Storage(format!("sqlite_upgrade_bh_failed: {e}")))?;
            return Ok(ObservationDisposition::Duplicate);
        }
    }

    // Prior inclusion of same `action_id` or `tx_hash` in a DIFFERENT non-empty `block_hash` (reorg reinclusion)?
    let prior_block: Option<String> = if effective_block_hash.is_empty() {
        None
    } else {
        tx.query_row(
            "SELECT block_hash FROM native_inclusions
                 WHERE (action_id = ?1 OR tx_hash = ?2)
                   AND block_hash <> ''
                   AND block_hash != ?3
                 LIMIT 1",
            params![obs.action_id, obs.tx_hash, &effective_block_hash],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| BotError::Storage(format!("sqlite_reinc_check_failed: {e}")))?
    };

    tx.execute(
            "INSERT INTO native_inclusions (inclusion_id, action_id, tx_hash, block_number, block_hash, removed, recovered)
             VALUES (?1, ?2, ?3, ?4, ?5, 0, ?6)
             ON CONFLICT(inclusion_id) DO UPDATE SET removed = 0",
            params![
                inclusion_id,
                obs.action_id,
                obs.tx_hash,
                obs.block_number as i64,
                &effective_block_hash,
                i64::from(obs.recovered),
            ],
        )
        .map_err(|e| BotError::Storage(format!("sqlite_insert_inclusion_failed: {e}")))?;

    let disposition = if let Some(old_bh) = prior_block {
        tx.execute(
            "INSERT INTO source_corrections (action_id, reason, old_block_hash, new_block_hash)
                 VALUES (?1, 'reincluded_transaction', ?2, ?3)",
            params![obs.action_id, old_bh, &effective_block_hash],
        )
        .map_err(|e| BotError::Storage(format!("sqlite_reinc_corr_failed: {e}")))?;
        ObservationDisposition::Reincluded
    } else if obs.recovered {
        ObservationDisposition::Recovered
    } else {
        ObservationDisposition::New
    };

    Ok(disposition)
}

/// Durable local SQLite WAL ledger.
pub struct SqliteDetectionState {
    conn: Connection,
    max_inclusions: usize,
}

impl SqliteDetectionState {
    /// Open the journal. With more than `max_inclusions` entries the old ones are dropped.
    pub fn open(path: &Path, max_inclusions: usize) -> Result<Self, BotError> {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let mut conn = Connection::open(path)
            .map_err(|e| BotError::Storage(format!("sqlite_open_failed: {e}")))?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA busy_timeout = 5000;
            PRAGMA foreign_keys = ON;

            CREATE TABLE IF NOT EXISTS native_actions (
                action_id   TEXT PRIMARY KEY,
                fingerprint TEXT NOT NULL,
                tx_hash     TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS native_inclusions (
                inclusion_id TEXT PRIMARY KEY,
                action_id    TEXT NOT NULL,
                tx_hash      TEXT NOT NULL,
                block_number INTEGER NOT NULL,
                block_hash   TEXT NOT NULL,
                removed      INTEGER NOT NULL DEFAULT 0,
                recovered    INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS source_corrections (
                id             INTEGER PRIMARY KEY AUTOINCREMENT,
                action_id      TEXT NOT NULL,
                reason         TEXT NOT NULL,
                old_block_hash TEXT,
                new_block_hash TEXT
            );

            CREATE TABLE IF NOT EXISTS block_checkpoints (
                stream_id    TEXT PRIMARY KEY,
                block_number INTEGER NOT NULL,
                block_hash   TEXT NOT NULL,
                updated_ms   INTEGER NOT NULL
            );

            -- Pending fills that were copied, so a replacement settlement is recognised.
            CREATE TABLE IF NOT EXISTS pending_fills (
                tx_hash    TEXT NOT NULL,
                order_hash TEXT NOT NULL,
                sender     TEXT NOT NULL,
                nonce      INTEGER NOT NULL,
                origin_tx  TEXT NOT NULL,
                seen_ms    INTEGER NOT NULL,
                PRIMARY KEY (tx_hash, order_hash)
            );
            CREATE INDEX IF NOT EXISTS idx_pending_fills_nonce ON pending_fills(sender, nonce);
            CREATE INDEX IF NOT EXISTS idx_pending_fills_order ON pending_fills(order_hash);
            CREATE INDEX IF NOT EXISTS idx_pending_fills_seen ON pending_fills(seen_ms);

            -- Orders behind journaled fills, to tell repeated fills of one order apart.
            CREATE TABLE IF NOT EXISTS mined_orders (
                action_id  TEXT PRIMARY KEY,
                tx_hash    TEXT NOT NULL,
                order_hash TEXT NOT NULL,
                log_index  INTEGER NOT NULL,
                seen_ms    INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_mined_orders_tx ON mined_orders(tx_hash, order_hash);
            CREATE INDEX IF NOT EXISTS idx_mined_orders_seen ON mined_orders(seen_ms);

            -- Journaled signals the copy worker has not acknowledged yet.
            CREATE TABLE IF NOT EXISTS undelivered_signals (
                action_id TEXT PRIMARY KEY,
                payload   TEXT NOT NULL,
                queued_ms INTEGER NOT NULL
            );
            ",
        )
        .map_err(|e| BotError::Storage(format!("sqlite_schema_init_failed: {e}")))?;

        migrate_legacy_detection_tables(&mut conn)?;

        conn.execute_batch(
            "
            CREATE INDEX IF NOT EXISTS idx_native_inc_action ON native_inclusions(action_id);
            CREATE INDEX IF NOT EXISTS idx_native_inc_tx ON native_inclusions(tx_hash);
            CREATE INDEX IF NOT EXISTS idx_native_inc_block ON native_inclusions(block_hash);
            CREATE INDEX IF NOT EXISTS idx_native_inc_number ON native_inclusions(block_number);
            ",
        )
        .map_err(|e| BotError::Storage(format!("sqlite_schema_init_failed: {e}")))?;

        Ok(Self {
            conn,
            max_inclusions: max_inclusions.max(1024),
        })
    }

    pub fn observe(
        &mut self,
        obs: MinedActionObservation<'_>,
    ) -> Result<ObservationDisposition, BotError> {
        let max_inclusions = self.max_inclusions;
        let tx = self.begin()?;
        let disposition = observe_in(&tx, max_inclusions, obs)?;
        commit(tx)?;
        Ok(disposition)
    }

    /// Tell what [`Self::observe`] would answer, without recording anything.
    pub fn preview(
        &mut self,
        obs: MinedActionObservation<'_>,
    ) -> Result<ObservationDisposition, BotError> {
        let max_inclusions = self.max_inclusions;
        let tx = self.begin()?;
        observe_in(&tx, max_inclusions, obs)
    }

    /// Journal a mined fill and, in the same transaction, the signal that must reach the copy
    /// worker. The signal stays queued until [`Self::mark_delivered`], so a stop in between
    /// cannot lose it.
    ///
    /// `signal.occurrence` counts the earlier fills of the order in the settlement. A source
    /// that saw the whole settlement sets it; for a single log the journal raises it to the
    /// fills it knows at lower log indices, so the order of arrival never matters.
    pub fn journal_signal(
        &mut self,
        obs: MinedActionObservation<'_>,
        signal: &mut OnchainTradeSignal,
        now_ms: i64,
    ) -> Result<ObservationDisposition, BotError> {
        let max_inclusions = self.max_inclusions;
        let action_id = obs.action_id;
        let tx = self.begin()?;
        let disposition = observe_in(&tx, max_inclusions, obs)?;
        if disposition.is_forwarded() {
            if let (Some(order_hash), Some(log_index)) = (signal.order_hash, signal.log_index) {
                let log_index = log_index.cast_signed();
                let order_hash = order_hash.to_lower_hex();
                tx.execute(
                    "DELETE FROM mined_orders WHERE seen_ms < ?1",
                    params![now_ms - LINEAGE_RETENTION_MS],
                )
                .map_err(storage("sqlite_prune_orders_failed"))?;
                let journaled: u32 = tx
                    .query_row(
                        "SELECT COUNT(*) FROM mined_orders
                         WHERE tx_hash = ?1 AND order_hash = ?2 AND log_index < ?3",
                        params![signal.tx_hash, order_hash, log_index],
                        |r| r.get(0),
                    )
                    .map_err(storage("sqlite_occurrence_failed"))?;
                signal.occurrence = signal.occurrence.max(journaled);
                tx.execute(
                    "INSERT OR IGNORE INTO mined_orders
                         (action_id, tx_hash, order_hash, log_index, seen_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![action_id, signal.tx_hash, order_hash, log_index, now_ms],
                )
                .map_err(storage("sqlite_insert_order_failed"))?;
            }
            let payload = serde_json::to_string(signal)
                .map_err(|e| BotError::Storage(format!("signal_encode_failed: {e}")))?;
            tx.execute(
                "INSERT OR REPLACE INTO undelivered_signals (action_id, payload, queued_ms)
                 VALUES (?1, ?2, ?3)",
                params![action_id, payload, now_ms],
            )
            .map_err(storage("sqlite_queue_signal_failed"))?;
        }
        commit(tx)?;
        Ok(disposition)
    }

    /// Acknowledge that the copy worker processed a mined signal.
    pub fn mark_delivered(&mut self, signal: &OnchainTradeSignal) -> Result<(), BotError> {
        let Some(log_index) = signal.log_index else {
            return Ok(());
        };
        self.conn
            .execute(
                "DELETE FROM undelivered_signals WHERE action_id = ?1",
                params![format!("{}:{log_index}", signal.tx_hash)],
            )
            .map(|_| ())
            .map_err(storage("sqlite_acknowledge_failed"))
    }

    /// Whether a fill is journaled and its block still counts.
    pub fn is_journaled(&self, action_id: &str) -> Result<bool, BotError> {
        self.conn
            .prepare_cached("SELECT 1 FROM native_inclusions WHERE action_id = ?1 AND removed = 0")
            .and_then(|mut statement| statement.exists(params![action_id]))
            .map_err(storage("sqlite_journaled_failed"))
    }

    /// Signals an earlier run journaled but never processed, oldest first. Anything queued
    /// before `oldest_ms` is dropped instead: a trade that old must not be copied any more.
    /// A fill whose block was reorganized away stays out unless another block included it.
    pub fn undelivered(&mut self, oldest_ms: i64) -> Result<Vec<OnchainTradeSignal>, BotError> {
        self.conn
            .execute(
                "DELETE FROM undelivered_signals WHERE queued_ms < ?1",
                params![oldest_ms],
            )
            .map_err(storage("sqlite_prune_undelivered_failed"))?;
        let mut statement = self
            .conn
            .prepare(
                "SELECT payload FROM undelivered_signals AS queued
                 WHERE EXISTS (SELECT 1 FROM native_inclusions AS seen
                               WHERE seen.action_id = queued.action_id AND seen.removed = 0)
                 ORDER BY queued.rowid",
            )
            .map_err(storage("sqlite_undelivered_failed"))?;
        let payloads = statement
            .query_map([], |r| r.get::<_, String>(0))
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .map_err(storage("sqlite_undelivered_failed"))?;
        // A row that another version wrote in another format must not keep detection from
        // starting. It ages out like any other.
        Ok(payloads
            .iter()
            .filter_map(|payload| serde_json::from_str(payload).ok())
            .collect())
    }

    /// Remember a pending fill that is about to be copied, and return the settlement whose
    /// identity it carries: its own, or the one it replaces.
    pub fn record_pending_fill(
        &mut self,
        tx_hash: &str,
        order_hash: &str,
        (sender, nonce): (&str, u64),
        now_ms: i64,
    ) -> Result<String, BotError> {
        let origin = self
            .settlement_origin(sender, nonce)?
            .unwrap_or_else(|| tx_hash.to_owned());
        let tx = self.begin()?;
        tx.execute(
            "DELETE FROM pending_fills WHERE seen_ms < ?1",
            params![now_ms - LINEAGE_RETENTION_MS],
        )
        .map_err(storage("sqlite_prune_pending_failed"))?;
        tx.execute(
            "INSERT OR IGNORE INTO pending_fills
                 (tx_hash, order_hash, sender, nonce, origin_tx, seen_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                tx_hash,
                order_hash,
                sender,
                nonce.cast_signed(),
                origin,
                now_ms
            ],
        )
        .map_err(storage("sqlite_insert_pending_failed"))?;
        commit(tx)?;
        Ok(origin)
    }

    /// Settlement under which this sender and nonce were first copied. A nonce is spent once,
    /// so every transaction that shares it is a replacement of the same trade.
    pub fn settlement_origin(&self, sender: &str, nonce: u64) -> Result<Option<String>, BotError> {
        self.conn
            .query_row(
                "SELECT origin_tx FROM pending_fills WHERE sender = ?1 AND nonce = ?2
                 ORDER BY rowid LIMIT 1",
                params![sender, nonce.cast_signed()],
                |r| r.get(0),
            )
            .optional()
            .map_err(storage("sqlite_origin_failed"))
    }

    /// Copied pending fills of one order as `(tx_hash, origin_tx)`.
    pub fn pending_fills_of(&self, order_hash: &str) -> Result<Vec<(String, String)>, BotError> {
        self.conn
            .prepare_cached("SELECT tx_hash, origin_tx FROM pending_fills WHERE order_hash = ?1")
            .and_then(|mut statement| {
                statement
                    .query_map(params![order_hash], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect()
            })
            .map_err(storage("sqlite_pending_order_failed"))
    }

    fn begin(&mut self) -> Result<Transaction<'_>, BotError> {
        self.conn.transaction().map_err(storage("sqlite_tx_failed"))
    }

    pub fn corrections_count(&self) -> Result<u64, BotError> {
        let c: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM source_corrections", [], |r| r.get(0))
            .map_err(|e| BotError::Storage(format!("sqlite_count_corr_failed: {e}")))?;
        Ok(c.max(0) as u64)
    }

    /// Read persisted block checkpoint for `stream_id`.
    pub fn get_checkpoint(&self, stream_id: &str) -> Result<Option<BlockCheckpoint>, BotError> {
        self.conn
            .query_row(
                "SELECT stream_id, block_number, block_hash, updated_ms
                 FROM block_checkpoints
                 WHERE stream_id = ?1",
                params![stream_id],
                |r| {
                    let bn: i64 = r.get(1)?;
                    Ok(BlockCheckpoint {
                        stream_id: r.get(0)?,
                        block_number: bn.max(0) as u64,
                        block_hash: r.get(2)?,
                        updated_ms: r.get(3)?,
                    })
                },
            )
            .optional()
            .map_err(|e| BotError::Storage(format!("sqlite_get_checkpoint_failed: {e}")))
    }

    /// Monotonically advance persisted block checkpoint for `stream_id`.
    pub fn advance_checkpoint(
        &mut self,
        stream_id: &str,
        block_number: u64,
        block_hash: &str,
        now_ms: i64,
    ) -> Result<BlockCheckpoint, BotError> {
        let sid = stream_id.trim();
        if sid.is_empty() {
            return Err(BotError::Validation(
                "checkpoint stream_id must be non-empty".into(),
            ));
        }
        let bn_i64 = i64::try_from(block_number)
            .map_err(|_| BotError::Validation("block_number overflow".into()))?;
        self.conn
            .execute(
                "INSERT INTO block_checkpoints (stream_id, block_number, block_hash, updated_ms)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(stream_id) DO UPDATE
                     SET block_number = excluded.block_number,
                         block_hash = excluded.block_hash,
                         updated_ms = excluded.updated_ms
                 WHERE excluded.block_number >= block_checkpoints.block_number",
                params![sid, bn_i64, block_hash, now_ms],
            )
            .map_err(|e| BotError::Storage(format!("sqlite_advance_checkpoint_failed: {e}")))?;

        self.get_checkpoint(sid)?
            .ok_or_else(|| BotError::Internal("checkpoint missing immediately after upsert".into()))
    }

    /// Roll back `block_checkpoints` and mark `native_inclusions` at `>= invalidated_block_number`
    /// as `removed = 1` upon chain reorganization, recording `source_corrections` audit rows.
    pub fn invalidate_block(
        &mut self,
        stream_id: &str,
        invalidated_block_number: u64,
        reason: &str,
    ) -> Result<Option<u64>, BotError> {
        let bn_i64 = i64::try_from(invalidated_block_number)
            .map_err(|_| BotError::Validation("block_number overflow".into()))?;
        let tx = self
            .conn
            .transaction()
            .map_err(|e| BotError::Storage(format!("sqlite_invalidate_tx_failed: {e}")))?;

        let affected: Vec<(String, String)> = {
            let mut stmt = tx
                .prepare(
                    "SELECT action_id, block_hash
                     FROM native_inclusions
                     WHERE block_number >= ?1 AND removed = 0",
                )
                .map_err(|e| BotError::Storage(format!("sqlite_prepare_invalidate_failed: {e}")))?;
            let rows = stmt
                .query_map(params![bn_i64], |r| Ok((r.get(0)?, r.get(1)?)))
                .map_err(|e| BotError::Storage(format!("sqlite_query_invalidate_failed: {e}")))?;
            let mut list = Vec::new();
            for item in rows {
                list.push(
                    item.map_err(|e| BotError::Storage(format!("sqlite_row_decode_failed: {e}")))?,
                );
            }
            list
        };

        tx.execute(
            "UPDATE native_inclusions SET removed = 1 WHERE block_number >= ?1 AND removed = 0",
            params![bn_i64],
        )
        .map_err(|e| BotError::Storage(format!("sqlite_mark_inclusions_invalid_failed: {e}")))?;

        let safe_reason = if reason.trim().is_empty() {
            "block_invalidated"
        } else {
            reason.trim()
        };
        for (act_id, old_hash) in affected {
            tx.execute(
                "INSERT INTO source_corrections (action_id, reason, old_block_hash, new_block_hash)
                 VALUES (?1, ?2, ?3, NULL)",
                params![act_id, safe_reason, old_hash],
            )
            .map_err(|e| {
                BotError::Storage(format!("sqlite_insert_invalidation_corr_failed: {e}"))
            })?;
        }

        let rolled_back_to = if invalidated_block_number == 0 {
            tx.execute(
                "DELETE FROM block_checkpoints WHERE stream_id = ?1",
                params![stream_id],
            )
            .map_err(|e| BotError::Storage(format!("sqlite_delete_checkpoint_failed: {e}")))?;
            None
        } else {
            let target_bn = invalidated_block_number - 1;
            let target_i64 = i64::try_from(target_bn).unwrap_or(0);
            tx.execute(
                "UPDATE block_checkpoints
                 SET block_number = ?2, block_hash = ''
                 WHERE stream_id = ?1 AND block_number >= ?3",
                params![stream_id, target_i64, bn_i64],
            )
            .map_err(|e| BotError::Storage(format!("sqlite_rollback_checkpoint_failed: {e}")))?;
            Some(target_bn)
        };

        tx.commit()
            .map_err(|e| BotError::Storage(format!("sqlite_commit_invalidate_failed: {e}")))?;

        match rolled_back_to {
            None => Ok(None),
            Some(_) => Ok(self.get_checkpoint(stream_id)?.map(|c| c.block_number)),
        }
    }
}

/// Post-commit stream barrier preventing bootstrap/pre-activation event replay without wall-clock reliance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceBarrier {
    pub request_id: String,
    pub generation: u64,
    pub raw_sequence: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceEventToken {
    pub generation: u64,
    pub sequence: u64,
    pub is_live: bool,
}

impl SourceBarrier {
    /// Enforce `SourceAdmissionPolicy.denial`: requires live disposition, matching generation,
    /// and strictly `token.sequence > self.raw_sequence` (`source_pre_activation`).
    pub fn verify_event_admissible(
        &self,
        locally_owned: bool,
        route_ready: bool,
        token: &SourceEventToken,
    ) -> Result<(), &'static str> {
        if !locally_owned {
            return Err("source_not_locally_owned");
        }
        if !route_ready {
            return Err("source_route_not_ready");
        }
        if !token.is_live {
            return Err("source_event_not_live");
        }
        if token.generation != self.generation {
            return Err("source_generation_mismatch");
        }
        if token.sequence <= self.raw_sequence {
            return Err("source_pre_activation");
        }
        Ok(())
    }
}

fn sqlite_table_exists(conn: &Connection, table: &str) -> Result<bool, BotError> {
    let found: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
            params![table],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| BotError::Storage(format!("sqlite_schema_probe_failed: {e}")))?;
    Ok(found.is_some())
}

fn sqlite_table_has_column(conn: &Connection, table: &str, col: &str) -> Result<bool, BotError> {
    let sql = match table {
        "native_actions" => "PRAGMA table_info(native_actions)",
        "native_inclusions" => "PRAGMA table_info(native_inclusions)",
        _ => {
            return Err(BotError::Storage(
                "unsupported sqlite migration table".into(),
            ));
        }
    };
    let mut stmt = conn
        .prepare(sql)
        .map_err(|e| BotError::Storage(format!("sqlite_schema_probe_failed: {e}")))?;
    let cols = stmt
        .query_map([], |r| r.get::<_, String>(1))
        .map_err(|e| BotError::Storage(format!("sqlite_schema_probe_failed: {e}")))?;
    for c in cols {
        if c.map_err(|e| BotError::Storage(format!("sqlite_schema_probe_failed: {e}")))? == col {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Idempotently upgrade legacy Python `native_detection.sqlite3` tables (`native_actions` and
/// `native_inclusions` without `tx_hash`) while preserving every historical row and backfilling
/// `tx_hash` from legacy `native_action_transactions` when present.
fn migrate_legacy_detection_tables(conn: &mut Connection) -> Result<(), BotError> {
    let actions_needs_tx = !sqlite_table_has_column(conn, "native_actions", "tx_hash")?;
    let inclusions_needs_tx = !sqlite_table_has_column(conn, "native_inclusions", "tx_hash")?;
    if !actions_needs_tx && !inclusions_needs_tx {
        return Ok(());
    }
    let has_tx_lookup = sqlite_table_exists(conn, "native_action_transactions")?;
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| BotError::Storage(format!("sqlite_legacy_migration_tx_failed: {e}")))?;
    if actions_needs_tx {
        tx.execute(
            "ALTER TABLE native_actions ADD COLUMN tx_hash TEXT NOT NULL DEFAULT ''",
            [],
        )
        .map_err(|e| BotError::Storage(format!("sqlite_migrate_native_actions_failed: {e}")))?;
        if has_tx_lookup {
            tx.execute(
                "UPDATE native_actions
                 SET tx_hash = COALESCE(
                     (SELECT transaction_hash FROM native_action_transactions t
                      WHERE t.action_id = native_actions.action_id),
                     ''
                 )
                 WHERE tx_hash = ''",
                [],
            )
            .map_err(|e| {
                BotError::Storage(format!("sqlite_backfill_native_actions_failed: {e}"))
            })?;
        }
    }
    if inclusions_needs_tx {
        tx.execute(
            "ALTER TABLE native_inclusions ADD COLUMN tx_hash TEXT NOT NULL DEFAULT ''",
            [],
        )
        .map_err(|e| BotError::Storage(format!("sqlite_migrate_native_inclusions_failed: {e}")))?;
        if has_tx_lookup {
            tx.execute(
                "UPDATE native_inclusions
                 SET tx_hash = COALESCE(
                     (SELECT transaction_hash FROM native_action_transactions t
                      WHERE t.action_id = native_inclusions.action_id),
                     ''
                 )
                 WHERE tx_hash = ''",
                [],
            )
            .map_err(|e| {
                BotError::Storage(format!("sqlite_backfill_native_inclusions_failed: {e}"))
            })?;
        }
    }
    tx.commit()
        .map_err(|e| BotError::Storage(format!("sqlite_legacy_migration_commit_failed: {e}")))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    /// The bot has run for months. The journal must neither fill up nor forget what may still come
    /// back: recent fills and signals that were not copied yet.
    #[test]
    fn a_full_journal_drops_only_what_cannot_come_back() {
        let dir = TempDir::new().expect("dir");
        let mut state =
            SqliteDetectionState::open(&dir.path().join("journal.sqlite3"), 1_024).expect("open");
        let see = |state: &mut SqliteDetectionState, action_id: &str, block_number: u64| {
            state
                .observe(MinedActionObservation {
                    action_id,
                    fingerprint: action_id,
                    tx_hash: action_id,
                    block_number,
                    block_hash: "0xb",
                    removed: false,
                    recovered: false,
                })
                .expect("observe")
        };
        for number in 0..1_022 {
            see(&mut state, &format!("old-{number}"), 100 + number);
        }
        see(&mut state, "undelivered", 100);
        state
            .conn
            .execute(
                "INSERT INTO undelivered_signals VALUES ('undelivered', '{}', 0)",
                [],
            )
            .expect("queue");
        see(&mut state, "recent", 999_000);
        state
            .advance_checkpoint("logs", 1_000_000, "", 0)
            .expect("last block read");

        let next = see(&mut state, "next", 1_000_001);
        assert_eq!(next, ObservationDisposition::New);
        let left: Vec<String> = ["old-0", "old-1021", "undelivered", "recent", "next"]
            .into_iter()
            .filter(|id| state.is_journaled(id).expect("journal"))
            .map(str::to_owned)
            .collect();
        assert_eq!(left, ["undelivered", "recent", "next"]);
        let again = see(&mut state, "recent", 999_000);
        assert_eq!(again, ObservationDisposition::Duplicate);
    }

    #[test]
    fn opens_and_migrates_legacy_python_native_detection_sqlite() {
        let tmp = TempDir::new().expect("tempdir");
        let db = tmp.path().join("native_detection.sqlite3");
        {
            let conn = Connection::open(&db).expect("open legacy");
            conn.execute_batch(
                "
                CREATE TABLE native_actions (
                    action_id TEXT PRIMARY KEY,
                    fingerprint TEXT NOT NULL
                );
                CREATE TABLE native_inclusions (
                    inclusion_id TEXT PRIMARY KEY,
                    action_id TEXT NOT NULL,
                    block_number INTEGER NOT NULL,
                    block_hash TEXT NOT NULL,
                    removed INTEGER NOT NULL,
                    recovered INTEGER NOT NULL
                );
                CREATE TABLE native_action_transactions (
                    action_id TEXT PRIMARY KEY,
                    transaction_hash TEXT NOT NULL
                );
                INSERT INTO native_actions (action_id, fingerprint)
                    VALUES ('act-1', 'fp-1');
                INSERT INTO native_inclusions (inclusion_id, action_id, block_number, block_hash, removed, recovered)
                    VALUES ('act-1:0xblk1', 'act-1', 100, '0xblk1', 0, 0);
                INSERT INTO native_action_transactions (action_id, transaction_hash)
                    VALUES ('act-1', '0xtx1');
                ",
            )
            .expect("seed legacy schema");
        }

        let mut state = SqliteDetectionState::open(&db, 10_000).expect("migrate and open");
        let disp = state
            .observe(MinedActionObservation {
                action_id: "act-1",
                fingerprint: "fp-1",
                tx_hash: "0xtx1",
                block_number: 100,
                block_hash: "0xblk1",
                removed: false,
                recovered: false,
            })
            .expect("observe existing migrated row");
        assert_eq!(disp, ObservationDisposition::Duplicate);

        let migrated_tx: String = state
            .conn
            .query_row(
                "SELECT tx_hash FROM native_inclusions WHERE inclusion_id = 'act-1:0xblk1'",
                [],
                |r| r.get(0),
            )
            .expect("query migrated tx_hash");
        assert_eq!(migrated_tx, "0xtx1");

        // Re-opening must be idempotent.
        drop(state);
        let _reopened = SqliteDetectionState::open(&db, 10_000).expect("idempotent reopen");
    }
}
