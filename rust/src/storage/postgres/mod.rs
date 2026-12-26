//! PostgreSQL connection pool (`PgPoolConfig`) with secret-safe DSN redaction and the schema
//! migration runner (`PostgresMigrationRunner`).

pub mod extended_repos;
pub mod locks_and_repos;
pub mod position_ledger;
pub mod risk_repos;

pub use extended_repos::{
    ExtendedCopyTaskRepo, LeaderHistoryRepo, LeaderSellSafetyScopeRepo, LeaderSellSafetyScopeRow,
    StaleLocksRepo, StaleLocksResolutionReport, StaleSubmissionLockRow, TaskListFilter,
};
pub use risk_repos::{
    AccountExposureRepo, AccountExposureSnapshot, AccountLossStateRepo, DayStartEquity,
    DurableAccountLossState, DurableRiskLotRow, ReentryLockRow, ReentryLocksRepo, RiskLotsRepo,
    SettledCash, TradingAccountControlRepo, TradingAccountControlRow,
};

use std::fmt;
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{AssertSqlSafe, Executor};

use crate::error::{BotError, BotResult};

/// Bounded PostgreSQL pool configuration (`min_size=2`, `max_size=20`, `acquire_timeout=10s`,
/// `statement_timeout=30000ms`, `idle_in_transaction_session_timeout=60000ms`).
#[derive(Clone)]
pub struct PgPoolConfig {
    connect_options: PgConnectOptions,
    pub min_connections: u32,
    pub max_connections: u32,
    pub acquire_timeout: Duration,
    pub statement_timeout_ms: u32,
    pub idle_in_tx_timeout_ms: u32,
}

impl fmt::Debug for PgPoolConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PgPoolConfig")
            .field("dsn", &"***REDACTED***")
            .field("min_connections", &self.min_connections)
            .field("max_connections", &self.max_connections)
            .field("acquire_timeout", &self.acquire_timeout)
            .finish()
    }
}

impl PgPoolConfig {
    pub fn from_dsn(dsn: &str) -> BotResult<Self> {
        let opts = PgConnectOptions::from_str(dsn)
            .map_err(|_| BotError::Config("invalid PostgreSQL DSN format".into()))?;
        Ok(Self::from_connect_options(opts))
    }

    #[must_use]
    pub fn from_connect_options(connect_options: PgConnectOptions) -> Self {
        Self {
            connect_options,
            min_connections: 2,
            max_connections: 20,
            acquire_timeout: Duration::from_secs(10),
            statement_timeout_ms: 30_000,
            idle_in_tx_timeout_ms: 60_000,
        }
    }

    pub async fn connect(&self) -> BotResult<PgPool> {
        let stmt_timeout = self.statement_timeout_ms;
        let idle_tx_timeout = self.idle_in_tx_timeout_ms;
        PgPoolOptions::new()
            .min_connections(self.min_connections)
            .max_connections(self.max_connections)
            .acquire_timeout(self.acquire_timeout)
            .after_connect(move |conn, _meta| {
                Box::pin(async move {
                    let gucs = format!(
                        "SET statement_timeout = '{stmt_timeout}'; SET idle_in_transaction_session_timeout = '{idle_tx_timeout}';"
                    );
                    conn.execute(sqlx::raw_sql(AssertSqlSafe(gucs))).await?;
                    Ok(())
                })
            })
            .connect_with(self.connect_options.clone())
            .await
            .map_err(|e| BotError::Storage(format!("PostgreSQL pool connect failed: {e}")))
    }
}

/// Summary of a completed migration run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationRunReport {
    pub applied: usize,
    pub skipped: usize,
}

/// Applies every `migrations/*.sql` file that the database does not have yet, in name order and
/// in one transaction. An advisory lock lets only one process migrate at a time.
#[derive(Debug, Clone, Copy, Default)]
pub struct PostgresMigrationRunner;

impl PostgresMigrationRunner {
    /// # Errors
    /// Returns an error when a file cannot be read or applied. The database is unchanged then.
    pub async fn apply_all(pool: &PgPool, migrations_dir: &Path) -> BotResult<MigrationRunReport> {
        let entries = std::fs::read_dir(migrations_dir).map_err(|e| {
            BotError::Storage(format!("read {} failed: {e}", migrations_dir.display()))
        })?;
        let mut files = Vec::new();
        for entry in entries {
            let path = entry
                .map_err(|e| BotError::Storage(format!("read migration entry failed: {e}")))?
                .path();
            if path.extension().is_some_and(|ext| ext == "sql")
                && let Some(id) = path.file_stem().and_then(|stem| stem.to_str())
            {
                files.push((id.to_owned(), path.clone()));
            }
        }
        files.sort();
        if files.is_empty() {
            return Err(BotError::Storage(format!(
                "no migrations in {}",
                migrations_dir.display()
            )));
        }

        let failed = |step: &str, e: sqlx::Error| BotError::Storage(format!("{step} failed: {e}"));
        let mut tx = pool
            .begin()
            .await
            .map_err(|e| failed("begin migration", e))?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('pmcopy:migrations', 0))")
            .execute(&mut *tx)
            .await
            .map_err(|e| failed("migration lock", e))?;
        tx.execute(
            "CREATE TABLE IF NOT EXISTS app_schema_migrations (
                migration_id text PRIMARY KEY,
                applied_at   timestamptz NOT NULL DEFAULT now()
            )",
        )
        .await
        .map_err(|e| failed("create app_schema_migrations", e))?;

        let mut report = MigrationRunReport {
            applied: 0,
            skipped: 0,
        };
        for (id, path) in files {
            let known: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM app_schema_migrations WHERE migration_id = $1)",
            )
            .bind(&id)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| failed("read app_schema_migrations", e))?;
            if known {
                report.skipped += 1;
                continue;
            }
            let sql = std::fs::read_to_string(&path)
                .map_err(|e| BotError::Storage(format!("read migration {id} failed: {e}")))?;
            tx.execute(sqlx::raw_sql(AssertSqlSafe(sql)))
                .await
                .map_err(|e| failed(&format!("migration {id}"), e))?;
            sqlx::query("INSERT INTO app_schema_migrations (migration_id) VALUES ($1)")
                .bind(&id)
                .execute(&mut *tx)
                .await
                .map_err(|e| failed("record migration", e))?;
            report.applied += 1;
        }
        tx.commit()
            .await
            .map_err(|e| failed("commit migration", e))?;
        Ok(report)
    }
}

/// Tie the database to `trading_mode`, or refuse when it already belongs to the other mode.
///
/// Simulated positions would count as real holdings in live mode: the bot would try to sell shares
/// it does not have and measure its limits against them.
///
/// # Errors
/// Returns an error when the database holds the trades of the other mode.
pub async fn claim_trading_mode(pool: &PgPool, trading_mode: &str) -> BotResult<()> {
    let failed = |e: sqlx::Error| BotError::Storage(format!("claim trading mode failed: {e}"));
    sqlx::query("INSERT INTO engine_mode (trading_mode) VALUES ($1) ON CONFLICT DO NOTHING")
        .bind(trading_mode)
        .execute(pool)
        .await
        .map_err(failed)?;
    let owner: String = sqlx::query_scalar("SELECT trading_mode FROM engine_mode")
        .fetch_one(pool)
        .await
        .map_err(failed)?;
    if owner == trading_mode {
        return Ok(());
    }
    Err(BotError::Config(format!(
        "this database holds {owner} trades; use an empty database for {trading_mode} trading"
    )))
}
