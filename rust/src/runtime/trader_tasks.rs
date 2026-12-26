//! Copy tasks defined in `config/traders/*.yml`.
//!
//! The runtime reads its copy tasks from PostgreSQL. This module is the only writer: it turns
//! each trader file into one `CopyTask` and stores it. `pmcopy run` adds missing tasks and
//! never overwrites an existing one; `pmcopy tasks sync` applies every change of the files.

use std::collections::BTreeSet;

use serde::Serialize;
use serde_json::{Map, Value};
use sqlx::postgres::PgPool;

use crate::config::AppConfig;
use crate::error::{BotError, BotResult};
use crate::policy::codecs::CopyTaskCodec;
use crate::policy::domain::{CopyTask, CopyTaskStatus, TaskRunMode};
use crate::storage::postgres::extended_repos::{ExtendedCopyTaskRepo, TaskListFilter};
use crate::storage::postgres::locks_and_repos::CopyTaskRepo;

/// `task:` keys of a trader file that are columns of `copy_tasks`, not policy configuration.
const TASK_COLUMNS: [&str; 3] = ["monitoring_mode", "sizing_mode", "notifications_muted"];
/// Largest page of `ExtendedCopyTaskRepo::list_tasks`.
const LIST_PAGE: i64 = 1000;

/// What one synchronization changed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct TaskSyncReport {
    pub created: Vec<String>,
    pub updated: Vec<String>,
    pub unchanged: Vec<String>,
    pub pruned: Vec<String>,
}

/// Build one `CopyTask` for each trader file of the loaded configuration.
///
/// # Errors
/// Returns an error that names the trader when its file has no `task:` block or an invalid one.
pub fn tasks_from_config(cfg: &AppConfig) -> BotResult<Vec<CopyTask>> {
    let funder = cfg.str_at(&["wallet", "funder_address"]);
    let follower = match funder.trim() {
        "" => "default".to_owned(),
        wallet => wallet.to_ascii_lowercase(),
    };
    let Some(Value::Array(traders)) = cfg.value_at(&["copy_trading", "traders"]) else {
        return Ok(Vec::new());
    };
    let run_mode = if cfg.trading_mode() == "live" {
        TaskRunMode::Live
    } else {
        TaskRunMode::Paper
    };
    traders
        .iter()
        .map(|trader| task_from_trader(trader, &follower, run_mode))
        .collect()
}

/// Without a `trade:` block the task trades in the mode of the engine (`execution.trading_mode`).
fn task_from_trader(trader: &Value, follower: &str, run_mode: TaskRunMode) -> BotResult<CopyTask> {
    let text = |key: &str| {
        trader
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
    };
    let name = text("name").ok_or_else(|| BotError::Config("trader file without a name".into()))?;
    let invalid = |detail: String| BotError::Config(format!("trader {name}: {detail}"));
    let wallet = text("wallet").ok_or_else(|| invalid("wallet is required".into()))?;
    let task = trader
        .get("task")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid("a task: block is required".into()))?;

    let configuration: Map<String, Value> = task
        .iter()
        .filter(|(key, _)| !TASK_COLUMNS.contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    let enabled = trader
        .get("enabled")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let status = if enabled { "active" } else { "paused" };
    let column = |key: &str, default: Value| task.get(key).cloned().unwrap_or(default);

    let mut row = Map::new();
    row.insert("task_id".into(), Value::String(name.clone()));
    row.insert("name".into(), Value::String(name.clone()));
    row.insert(
        "leader_wallet".into(),
        Value::String(wallet.to_ascii_lowercase()),
    );
    row.insert("follower_account".into(), Value::String(follower.into()));
    row.insert("status".into(), Value::String(status.into()));
    row.insert(
        "monitoring_mode".into(),
        column("monitoring_mode", Value::String("normal".into())),
    );
    row.insert(
        "sizing_mode".into(),
        column("sizing_mode", Value::String("fixed".into())),
    );
    row.insert(
        "notifications_muted".into(),
        column("notifications_muted", Value::Bool(false)),
    );
    row.insert("version".into(), Value::from(1));
    row.insert("configuration".into(), Value::Object(configuration));
    let mut decoded = CopyTaskCodec
        .decode_row(&row)
        .map_err(|error| invalid(error.to_string()))?;
    if !task.contains_key("trade") {
        decoded.trade.run_mode = run_mode;
    }
    Ok(decoded)
}

/// Store the tasks that PostgreSQL does not have yet and leave every existing one as it is.
///
/// # Errors
/// Returns an error when the database does not answer.
pub async fn seed_missing_tasks(pool: &PgPool, tasks: &[CopyTask]) -> BotResult<Vec<String>> {
    let mut created = Vec::new();
    for task in tasks {
        if CopyTaskRepo::get_task(pool, &task.task_id).await?.is_none() {
            CopyTaskRepo::create_task(pool, task).await?;
            created.push(task.task_id.clone());
        }
    }
    Ok(created)
}

/// Make the stored tasks equal to `tasks`; with `prune` also delete every other stored task.
///
/// # Errors
/// Returns an error when the database does not answer or a task changed at the same time.
pub async fn sync_tasks(
    pool: &PgPool,
    tasks: &[CopyTask],
    prune: bool,
) -> BotResult<TaskSyncReport> {
    let mut report = TaskSyncReport::default();
    for task in tasks {
        let id = task.task_id.clone();
        match CopyTaskRepo::get_task(pool, &id).await? {
            None => {
                CopyTaskRepo::create_task(pool, task).await?;
                report.created.push(id);
            }
            Some(stored) if same_definition(&stored, task) => report.unchanged.push(id),
            Some(stored) if stored.status == CopyTaskStatus::Deleted => {
                ExtendedCopyTaskRepo::restore_task_cas(pool, task, stored.version).await?;
                report.created.push(id);
            }
            Some(stored) => {
                ExtendedCopyTaskRepo::update_task_cas(pool, task, stored.version).await?;
                report.updated.push(id);
            }
        }
    }
    if prune {
        let wanted: BTreeSet<&str> = tasks.iter().map(|task| task.task_id.as_str()).collect();
        for stored in list_stored_tasks(pool).await? {
            if !wanted.contains(stored.task_id.as_str()) {
                ExtendedCopyTaskRepo::delete_task(pool, &stored.task_id, Some(stored.version))
                    .await?;
                report.pruned.push(stored.task_id);
            }
        }
    }
    Ok(report)
}

/// All stored tasks that are not deleted.
///
/// # Errors
/// Returns an error when the database does not answer.
pub async fn list_stored_tasks(pool: &PgPool) -> BotResult<Vec<CopyTask>> {
    let mut all = Vec::new();
    loop {
        let filter = TaskListFilter {
            limit: LIST_PAGE,
            offset: i64::try_from(all.len()).unwrap_or(i64::MAX),
            ..TaskListFilter::default()
        };
        let page = ExtendedCopyTaskRepo::list_tasks(pool, &filter).await?;
        let last = i64::try_from(page.len()).unwrap_or(0) < LIST_PAGE;
        all.extend(page);
        if last {
            return Ok(all);
        }
    }
}

fn same_definition(stored: &CopyTask, wanted: &CopyTask) -> bool {
    stored.name == wanted.name
        && stored
            .leader_wallet
            .eq_ignore_ascii_case(&wanted.leader_wallet)
        && stored.follower_account == wanted.follower_account
        && stored.status == wanted.status
        && stored.monitoring_mode == wanted.monitoring_mode
        && stored.sizing_mode == wanted.sizing_mode
        && stored.notifications_muted == wanted.notifications_muted
        && CopyTaskCodec.encode_configuration_value(stored)
            == CopyTaskCodec.encode_configuration_value(wanted)
}
