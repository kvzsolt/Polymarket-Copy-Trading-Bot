//! Persistent SQLite WAL recovery journal, gap fencing, blocked-reason preservation,
//! and operator recovery coordinator (``: keep detection recovery reachable and
//! preserve reconnect budget when catchup is blocked).

use std::path::Path;
use std::sync::Arc;

use chrono::Utc;
use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::error::{BotError, BotResult};

pub const DEFAULT_RECOVERY_MAXIMUM_BLOCKS: u64 = 75_000;

/// Persisted recovery job state (`SqliteRecoveryJournal`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryJob {
    pub source_key: String,
    pub phase: String,
    pub from_block: u64,
    pub to_block: u64,
    pub current_block: u64,
    pub reason_code: String,
    pub requests_used: u64,
    pub created_ms: i64,
    pub updated_ms: i64,
}

/// Persisted operator-skipped detection gap record (`skipped_gaps`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkippedGapRecord {
    pub gap_id: String,
    pub source_key: String,
    pub from_block: u64,
    pub to_block: u64,
    pub reason_code: String,
    pub actor: String,
    pub skipped_ms: i64,
}

/// Persisted detection gap record (`gap_fences`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GapFenceRecord {
    pub gap_id: String,
    pub source_key: String,
    pub from_block: u64,
    pub to_block: u64,
    pub reason_code: String,
    pub state: String,
    pub created_ms: i64,
    pub resolved_ms: Option<i64>,
}

/// Durable SQLite WAL recovery journal + gap fence store.
pub struct SqliteRecoveryJournal {
    conn: Connection,
}

impl SqliteRecoveryJournal {
    pub fn open(path: &Path) -> BotResult<Self> {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let mut conn = Connection::open(path)
            .map_err(|e| BotError::Storage(format!("recovery_journal_open_failed: {e}")))?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA busy_timeout = 5000;
            ",
        )
        .map_err(|e| BotError::Storage(format!("recovery_journal_init_failed: {e}")))?;

        migrate_legacy_python_recovery_jobs(&mut conn)?;

        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS recovery_jobs (
                source_key    TEXT PRIMARY KEY,
                phase         TEXT NOT NULL CHECK (phase IN ('idle', 'running', 'blocked', 'completed')),
                from_block    INTEGER NOT NULL,
                to_block      INTEGER NOT NULL,
                current_block INTEGER NOT NULL,
                reason_code   TEXT NOT NULL DEFAULT '',
                requests_used INTEGER NOT NULL DEFAULT 0,
                created_ms    INTEGER NOT NULL DEFAULT 0,
                updated_ms    INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS gap_fences (
                gap_id       TEXT PRIMARY KEY,
                source_key   TEXT NOT NULL,
                from_block   INTEGER NOT NULL,
                to_block     INTEGER NOT NULL,
                reason_code  TEXT NOT NULL,
                state        TEXT NOT NULL CHECK (state IN ('open', 'reconciling', 'cleared')),
                created_ms   INTEGER NOT NULL,
                resolved_ms  INTEGER
            );
            CREATE INDEX IF NOT EXISTS idx_gap_fences_source_state
                ON gap_fences (source_key, state, created_ms DESC);

            CREATE TABLE IF NOT EXISTS skipped_gaps (
                gap_id       TEXT PRIMARY KEY,
                source_key   TEXT NOT NULL,
                from_block   INTEGER NOT NULL,
                to_block     INTEGER NOT NULL,
                reason_code  TEXT NOT NULL,
                actor        TEXT NOT NULL,
                skipped_ms   INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_skipped_gaps_skipped_ms
                ON skipped_gaps (skipped_ms DESC, gap_id ASC);
            ",
        )
        .map_err(|e| BotError::Storage(format!("recovery_journal_init_failed: {e}")))?;
        ensure_recovery_jobs_created_ms_column(&mut conn)?;
        Ok(Self { conn })
    }

    pub fn upsert_job(&mut self, job: &RecoveryJob) -> BotResult<()> {
        let created_ms = if job.created_ms > 0 {
            job.created_ms
        } else {
            job.updated_ms
        };
        self.conn
            .execute(
                "INSERT INTO recovery_jobs (
                     source_key, phase, from_block, to_block, current_block,
                     reason_code, requests_used, created_ms, updated_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT(source_key) DO UPDATE SET
                     phase = excluded.phase,
                     from_block = excluded.from_block,
                     to_block = excluded.to_block,
                     current_block = excluded.current_block,
                     reason_code = excluded.reason_code,
                     requests_used = excluded.requests_used,
                     created_ms = CASE
                         WHEN recovery_jobs.created_ms > 0
                              AND recovery_jobs.from_block = excluded.from_block
                              AND recovery_jobs.to_block = excluded.to_block
                         THEN recovery_jobs.created_ms
                         ELSE excluded.created_ms
                     END,
                     updated_ms = excluded.updated_ms",
                params![
                    job.source_key,
                    job.phase,
                    job.from_block as i64,
                    job.to_block as i64,
                    job.current_block as i64,
                    job.reason_code,
                    job.requests_used as i64,
                    created_ms,
                    job.updated_ms,
                ],
            )
            .map_err(|e| BotError::Storage(format!("recovery_job_upsert_failed: {e}")))?;
        Ok(())
    }

    pub fn get_job(&self, source_key: &str) -> BotResult<Option<RecoveryJob>> {
        self.conn
            .query_row(
                "SELECT source_key, phase, from_block, to_block, current_block,
                        reason_code, requests_used,
                        CASE WHEN created_ms > 0 THEN created_ms ELSE updated_ms END,
                        updated_ms
                 FROM recovery_jobs
                 WHERE source_key = ?1",
                params![source_key],
                |r| {
                    Ok(RecoveryJob {
                        source_key: r.get(0)?,
                        phase: r.get(1)?,
                        from_block: r.get::<_, i64>(2)?.max(0) as u64,
                        to_block: r.get::<_, i64>(3)?.max(0) as u64,
                        current_block: r.get::<_, i64>(4)?.max(0) as u64,
                        reason_code: r.get(5)?,
                        requests_used: r.get::<_, i64>(6)?.max(0) as u64,
                        created_ms: r.get(7)?,
                        updated_ms: r.get(8)?,
                    })
                },
            )
            .optional()
            .map_err(|e| BotError::Storage(format!("recovery_job_get_failed: {e}")))
    }

    pub fn list_jobs(&self) -> BotResult<Vec<RecoveryJob>> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT source_key, phase, from_block, to_block, current_block,
                        reason_code, requests_used,
                        CASE WHEN created_ms > 0 THEN created_ms ELSE updated_ms END,
                        updated_ms
                 FROM recovery_jobs
                 ORDER BY updated_ms DESC, source_key ASC",
            )
            .map_err(|e| BotError::Storage(format!("recovery_job_list_prep_failed: {e}")))?;
        let rows = stmt
            .query_map([], |r| {
                Ok(RecoveryJob {
                    source_key: r.get(0)?,
                    phase: r.get(1)?,
                    from_block: r.get::<_, i64>(2)?.max(0) as u64,
                    to_block: r.get::<_, i64>(3)?.max(0) as u64,
                    current_block: r.get::<_, i64>(4)?.max(0) as u64,
                    reason_code: r.get(5)?,
                    requests_used: r.get::<_, i64>(6)?.max(0) as u64,
                    created_ms: r.get(7)?,
                    updated_ms: r.get(8)?,
                })
            })
            .map_err(|e| BotError::Storage(format!("recovery_job_list_failed: {e}")))?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item.map_err(|e| BotError::Storage(format!("recovery_job_row_failed: {e}")))?);
        }
        Ok(out)
    }

    pub fn record_skipped_gap(
        &mut self,
        source_key: &str,
        from_block: u64,
        to_block: u64,
        reason_code: &str,
        actor: &str,
        skipped_ms: i64,
    ) -> BotResult<SkippedGapRecord> {
        let gap_id = format!("skip:{source_key}:{from_block}:{to_block}:{skipped_ms}");
        self.conn
            .execute(
                "INSERT INTO skipped_gaps (
                     gap_id, source_key, from_block, to_block, reason_code, actor, skipped_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(gap_id) DO NOTHING",
                params![
                    gap_id,
                    source_key,
                    from_block as i64,
                    to_block as i64,
                    reason_code,
                    actor,
                    skipped_ms,
                ],
            )
            .map_err(|e| BotError::Storage(format!("record_skipped_gap_failed: {e}")))?;
        Ok(SkippedGapRecord {
            gap_id,
            source_key: source_key.to_owned(),
            from_block,
            to_block,
            reason_code: reason_code.to_owned(),
            actor: actor.to_owned(),
            skipped_ms,
        })
    }

    pub fn list_skipped_gaps(&self) -> BotResult<Vec<SkippedGapRecord>> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT gap_id, source_key, from_block, to_block, reason_code, actor, skipped_ms
                 FROM skipped_gaps
                 ORDER BY skipped_ms DESC, gap_id ASC",
            )
            .map_err(|e| BotError::Storage(format!("list_skipped_gaps_prep_failed: {e}")))?;
        let rows = stmt
            .query_map([], |r| {
                Ok(SkippedGapRecord {
                    gap_id: r.get(0)?,
                    source_key: r.get(1)?,
                    from_block: r.get::<_, i64>(2)?.max(0) as u64,
                    to_block: r.get::<_, i64>(3)?.max(0) as u64,
                    reason_code: r.get(4)?,
                    actor: r.get(5)?,
                    skipped_ms: r.get(6)?,
                })
            })
            .map_err(|e| BotError::Storage(format!("list_skipped_gaps_failed: {e}")))?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item.map_err(|e| BotError::Storage(format!("skipped_gap_row_failed: {e}")))?);
        }
        Ok(out)
    }

    pub fn open_gap_fence(
        &mut self,
        source_key: &str,
        from_block: u64,
        to_block: u64,
        reason_code: &str,
    ) -> BotResult<GapFenceRecord> {
        let now_ms = Utc::now().timestamp_millis();
        let gap_id = format!("gap:{source_key}:{from_block}:{to_block}");
        self.conn
            .execute(
                "INSERT INTO gap_fences (
                     gap_id, source_key, from_block, to_block, reason_code, state, created_ms, resolved_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, 'open', ?6, NULL)
                 ON CONFLICT(gap_id) DO UPDATE SET
                     reason_code = excluded.reason_code,
                     state = CASE WHEN gap_fences.state = 'cleared' THEN 'open' ELSE gap_fences.state END",
                params![
                    gap_id,
                    source_key,
                    from_block as i64,
                    to_block as i64,
                    reason_code,
                    now_ms,
                ],
            )
            .map_err(|e| BotError::Storage(format!("open_gap_fence_failed: {e}")))?;
        Ok(GapFenceRecord {
            gap_id,
            source_key: source_key.to_owned(),
            from_block,
            to_block,
            reason_code: reason_code.to_owned(),
            state: "open".to_owned(),
            created_ms: now_ms,
            resolved_ms: None,
        })
    }

    pub fn list_gaps(&self, include_cleared: bool) -> BotResult<Vec<GapFenceRecord>> {
        let sql = if include_cleared {
            "SELECT gap_id, source_key, from_block, to_block, reason_code, state, created_ms, resolved_ms
             FROM gap_fences
             ORDER BY created_ms DESC, gap_id ASC"
        } else {
            "SELECT gap_id, source_key, from_block, to_block, reason_code, state, created_ms, resolved_ms
             FROM gap_fences
             WHERE state <> 'cleared'
             ORDER BY created_ms DESC, gap_id ASC"
        };
        let mut stmt = self
            .conn
            .prepare(sql)
            .map_err(|e| BotError::Storage(format!("list_gaps_prep_failed: {e}")))?;
        let rows = stmt
            .query_map([], |r| {
                Ok(GapFenceRecord {
                    gap_id: r.get(0)?,
                    source_key: r.get(1)?,
                    from_block: r.get::<_, i64>(2)?.max(0) as u64,
                    to_block: r.get::<_, i64>(3)?.max(0) as u64,
                    reason_code: r.get(4)?,
                    state: r.get(5)?,
                    created_ms: r.get(6)?,
                    resolved_ms: r.get(7)?,
                })
            })
            .map_err(|e| BotError::Storage(format!("list_gaps_failed: {e}")))?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item.map_err(|e| BotError::Storage(format!("gap_row_failed: {e}")))?);
        }
        Ok(out)
    }

    pub fn clear_gap_fences(&mut self, source_key: Option<&str>) -> BotResult<usize> {
        let now_ms = Utc::now().timestamp_millis();
        let changed = if let Some(sk) = source_key {
            self.conn.execute(
                "UPDATE gap_fences SET state = 'cleared', resolved_ms = ?1
                 WHERE source_key = ?2 AND state <> 'cleared'",
                params![now_ms, sk],
            )
        } else {
            self.conn.execute(
                "UPDATE gap_fences SET state = 'cleared', resolved_ms = ?1
                 WHERE state <> 'cleared'",
                params![now_ms],
            )
        }
        .map_err(|e| BotError::Storage(format!("clear_gap_fences_failed: {e}")))?;
        Ok(changed)
    }

    pub fn clear_blocked_job(&mut self, source_key: Option<&str>) -> BotResult<usize> {
        let now_ms = Utc::now().timestamp_millis();
        let changed = if let Some(sk) = source_key {
            self.conn.execute(
                "UPDATE recovery_jobs
                 SET phase = 'completed', reason_code = '', updated_ms = ?1
                 WHERE source_key = ?2 AND phase = 'blocked'",
                params![now_ms, sk],
            )
        } else {
            self.conn.execute(
                "UPDATE recovery_jobs
                 SET phase = 'completed', reason_code = '', updated_ms = ?1
                 WHERE phase = 'blocked'",
                params![now_ms],
            )
        }
        .map_err(|e| BotError::Storage(format!("clear_blocked_job_failed: {e}")))?;
        Ok(changed)
    }
}

/// Thread-safe coordinator keeping detection recovery reachable even when streams are paused/unmounted.
pub struct DetectionRecoveryCoordinator {
    journal: Arc<Mutex<SqliteRecoveryJournal>>,
    wake: Mutex<Option<Arc<Notify>>>,
}

impl DetectionRecoveryCoordinator {
    #[must_use]
    pub fn new(journal: Arc<Mutex<SqliteRecoveryJournal>>) -> Self {
        Self {
            journal,
            wake: Mutex::new(None),
        }
    }

    /// Bind a wake notifier invoked whenever an operator clears/resumes a blocked recovery job.
    pub fn bind_recovery_wake(&self, notify: Arc<Notify>) {
        *self.wake.lock() = Some(notify);
    }

    /// Inspect persisted terminal block reason for `source_key` without making any provider I/O.
    pub fn blocked_reason(&self, source_key: &str) -> Option<String> {
        let guard = self.journal.lock();
        let job = guard.get_job(source_key).ok().flatten()?;
        if job.phase == "blocked" {
            let reason = if job.reason_code.is_empty() {
                "catchup_blocked".to_owned()
            } else {
                job.reason_code
            };
            return Some(reason);
        }
        None
    }

    /// Persist a blocked catch-up job & open gap fence so reconnect loops stop burning provider budget.
    pub fn record_blocked_gap(
        &self,
        source_key: &str,
        from_block: u64,
        to_block: u64,
        reason_code: &str,
    ) -> BotResult<()> {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.journal.lock();
        guard.upsert_job(&RecoveryJob {
            source_key: source_key.to_owned(),
            phase: "blocked".to_owned(),
            from_block,
            to_block,
            current_block: from_block,
            reason_code: reason_code.to_owned(),
            requests_used: 0,
            created_ms: now_ms,
            updated_ms: now_ms,
        })?;
        let _ = guard.open_gap_fence(source_key, from_block, to_block, reason_code)?;
        Ok(())
    }

    /// Record completed catch-up progress and clear any open gap fences on `source_key`.
    pub fn record_completed(
        &self,
        source_key: &str,
        from_block: u64,
        to_block: u64,
        requests_used: u64,
    ) -> BotResult<()> {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.journal.lock();
        guard.upsert_job(&RecoveryJob {
            source_key: source_key.to_owned(),
            phase: "completed".to_owned(),
            from_block,
            to_block,
            current_block: to_block,
            reason_code: String::new(),
            requests_used,
            created_ms: now_ms,
            updated_ms: now_ms,
        })?;
        let _ = guard.clear_gap_fences(Some(source_key))?;
        Ok(())
    }

    /// Operator action (`POST /api/v1/detection/recovery/*`): clear blocked jobs & open gaps and wake roster/streams.
    pub fn operator_resume_recovery(&self, source_key: Option<&str>) -> BotResult<(usize, usize)> {
        let (cleared_jobs, cleared_gaps) = {
            let mut guard = self.journal.lock();
            let j = guard.clear_blocked_job(source_key)?;
            let g = guard.clear_gap_fences(source_key)?;
            (j, g)
        };
        if let Some(ref notify) = *self.wake.lock() {
            notify.notify_waiters();
        }
        Ok((cleared_jobs, cleared_gaps))
    }

    /// Operator skip action: persist skipped gap records, clear blocked jobs & open fences, and wake streams.
    pub fn operator_skip_recovery(
        &self,
        source_key: Option<&str>,
        skipped_ranges: &[(String, u64, u64, String)],
        actor: &str,
    ) -> BotResult<(usize, usize, Vec<SkippedGapRecord>)> {
        let skipped_ms = Utc::now().timestamp_millis();
        let (cleared_jobs, cleared_gaps, recorded) = {
            let mut guard = self.journal.lock();
            let mut recorded = Vec::with_capacity(skipped_ranges.len());
            for (sk, from_block, to_block, reason_code) in skipped_ranges {
                recorded.push(guard.record_skipped_gap(
                    sk,
                    *from_block,
                    *to_block,
                    reason_code,
                    actor,
                    skipped_ms,
                )?);
            }
            let j = guard.clear_blocked_job(source_key)?;
            let g = guard.clear_gap_fences(source_key)?;
            (j, g, recorded)
        };
        if let Some(ref notify) = *self.wake.lock() {
            notify.notify_waiters();
        }
        Ok((cleared_jobs, cleared_gaps, recorded))
    }

    pub fn list_jobs(&self) -> BotResult<Vec<RecoveryJob>> {
        self.journal.lock().list_jobs()
    }

    pub fn list_gaps(&self, include_cleared: bool) -> BotResult<Vec<GapFenceRecord>> {
        self.journal.lock().list_gaps(include_cleared)
    }

    pub fn list_skipped_gaps(&self) -> BotResult<Vec<SkippedGapRecord>> {
        self.journal.lock().list_skipped_gaps()
    }
}

fn ensure_recovery_jobs_created_ms_column(conn: &mut Connection) -> BotResult<()> {
    let mut has_created_ms = false;
    {
        let mut stmt = conn
            .prepare("PRAGMA table_info(recovery_jobs)")
            .map_err(|e| BotError::Storage(format!("recovery_schema_probe_failed: {e}")))?;
        let cols = stmt
            .query_map([], |r| r.get::<_, String>(1))
            .map_err(|e| BotError::Storage(format!("recovery_schema_probe_failed: {e}")))?;
        for col_res in cols {
            let name = col_res
                .map_err(|e| BotError::Storage(format!("recovery_schema_probe_failed: {e}")))?;
            if name == "created_ms" {
                has_created_ms = true;
            }
        }
    }
    if !has_created_ms {
        conn.execute(
            "ALTER TABLE recovery_jobs ADD COLUMN created_ms INTEGER NOT NULL DEFAULT 0",
            [],
        )
        .map_err(|e| BotError::Storage(format!("recovery_schema_alter_failed: {e}")))?;
        conn.execute(
            "UPDATE recovery_jobs SET created_ms = updated_ms WHERE created_ms = 0",
            [],
        )
        .map_err(|e| BotError::Storage(format!("recovery_schema_backfill_failed: {e}")))?;
    }
    Ok(())
}

/// Idempotently migrate legacy Python `recovery_jobs(source, start_block, target_block,
/// checkpoint_block, requests, created_ms, deadline_ms, phase, reason_code)` into the native Rust
/// `recovery_jobs` schema while preserving the original table as `legacy_python_recovery_jobs`.
fn migrate_legacy_python_recovery_jobs(conn: &mut Connection) -> BotResult<()> {
    let exists: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'recovery_jobs'",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| BotError::Storage(format!("recovery_schema_probe_failed: {e}")))?;
    if exists.is_none() {
        return Ok(());
    }

    let mut has_source_key = false;
    let mut has_legacy_source = false;
    {
        let mut stmt = conn
            .prepare("PRAGMA table_info(recovery_jobs)")
            .map_err(|e| BotError::Storage(format!("recovery_schema_probe_failed: {e}")))?;
        let cols = stmt
            .query_map([], |r| r.get::<_, String>(1))
            .map_err(|e| BotError::Storage(format!("recovery_schema_probe_failed: {e}")))?;
        for col_res in cols {
            let name = col_res
                .map_err(|e| BotError::Storage(format!("recovery_schema_probe_failed: {e}")))?;
            if name == "source_key" {
                has_source_key = true;
            } else if name == "source" {
                has_legacy_source = true;
            }
        }
    }
    if has_source_key || !has_legacy_source {
        return Ok(());
    }

    let backup_exists: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'legacy_python_recovery_jobs'",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| BotError::Storage(format!("recovery_schema_probe_failed: {e}")))?;
    let backup_name = if backup_exists.is_none() {
        "legacy_python_recovery_jobs".to_owned()
    } else {
        format!(
            "legacy_python_recovery_jobs_{}",
            Utc::now().timestamp_millis().max(0)
        )
    };

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| BotError::Storage(format!("recovery_legacy_migration_tx_failed: {e}")))?;
    tx.execute(
        &format!("ALTER TABLE recovery_jobs RENAME TO {backup_name}"),
        [],
    )
    .map_err(|e| BotError::Storage(format!("recovery_legacy_rename_failed: {e}")))?;
    tx.execute_batch(
        "
        CREATE TABLE recovery_jobs (
            source_key    TEXT PRIMARY KEY,
            phase         TEXT NOT NULL CHECK (phase IN ('idle', 'running', 'blocked', 'completed')),
            from_block    INTEGER NOT NULL,
            to_block      INTEGER NOT NULL,
            current_block INTEGER NOT NULL,
            reason_code   TEXT NOT NULL DEFAULT '',
            requests_used INTEGER NOT NULL DEFAULT 0,
            updated_ms    INTEGER NOT NULL
        );
        ",
    )
    .map_err(|e| BotError::Storage(format!("recovery_legacy_create_failed: {e}")))?;
    tx.execute(
        &format!(
            "INSERT OR IGNORE INTO recovery_jobs (
                 source_key, phase, from_block, to_block, current_block,
                 reason_code, requests_used, updated_ms
             )
             SELECT
                 source,
                 CASE lower(phase)
                     WHEN 'caught_up' THEN 'completed'
                     WHEN 'completed' THEN 'completed'
                     WHEN 'running' THEN 'running'
                     WHEN 'catching_up' THEN 'running'
                     WHEN 'recovering' THEN 'running'
                     WHEN 'blocked' THEN 'blocked'
                     WHEN 'paused' THEN 'blocked'
                     WHEN 'failed' THEN 'blocked'
                     ELSE 'idle'
                 END,
                 start_block,
                 target_block,
                 checkpoint_block,
                 COALESCE(reason_code, ''),
                 COALESCE(requests, 0),
                 COALESCE(created_ms, 0)
             FROM {backup_name}"
        ),
        [],
    )
    .map_err(|e| BotError::Storage(format!("recovery_legacy_copy_failed: {e}")))?;
    tx.commit()
        .map_err(|e| BotError::Storage(format!("recovery_legacy_commit_failed: {e}")))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn migrates_legacy_python_recovery_jobs_preserving_history() {
        let tmp = TempDir::new().expect("tempdir");
        let db = tmp.path().join("native_detection.recovery.sqlite3");
        {
            let conn = Connection::open(&db).expect("open legacy");
            conn.execute_batch(
                "
                CREATE TABLE recovery_jobs (
                    source TEXT PRIMARY KEY,
                    start_block INTEGER NOT NULL,
                    target_block INTEGER NOT NULL,
                    checkpoint_block INTEGER NOT NULL,
                    requests INTEGER NOT NULL,
                    created_ms INTEGER NOT NULL,
                    deadline_ms INTEGER NOT NULL,
                    phase TEXT NOT NULL,
                    reason_code TEXT
                );
                INSERT INTO recovery_jobs
                    VALUES ('src-abc', 98627659, 98656520, 98656520, 12, 1765000000000, 1765000060000, 'caught_up', NULL);
                ",
            )
            .expect("seed legacy recovery");
        }

        let journal = SqliteRecoveryJournal::open(&db).expect("migrate recovery");
        let job = journal
            .get_job("src-abc")
            .expect("get migrated job")
            .expect("job exists");
        assert_eq!(job.phase, "completed");
        assert_eq!(job.from_block, 98_627_659);
        assert_eq!(job.to_block, 98_656_520);
        assert_eq!(job.current_block, 98_656_520);
        assert_eq!(job.requests_used, 12);

        drop(journal);
        let reopened = SqliteRecoveryJournal::open(&db).expect("idempotent reopen");
        assert_eq!(reopened.list_jobs().expect("list").len(), 1);
    }
}
