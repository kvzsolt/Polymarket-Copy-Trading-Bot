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
/// Every key a trader file may have; the loader adds `name`.
const TRADER_KEYS: [&str; 4] = ["name", "wallet", "enabled", "task"];
/// Policies the shared task format knows, but this engine does not carry out. Ignoring them would
/// trade differently from what the file says.
const UNSUPPORTED: [(&str, &str); 8] = [
    ("reaction", "counter_trade"),
    ("reaction", "buy_on_sells"),
    ("reaction", "copy_merges"),
    ("reaction", "copy_splits"),
    ("reaction", "copy_conversions"),
    ("spend", "one_entry_per_sports_type"),
    ("limit", "enabled"),
    ("conditional", "enabled"),
];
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
    if let Some(unknown) = trader
        .as_object()
        .into_iter()
        .flat_map(Map::keys)
        .find(|key| !TRADER_KEYS.contains(&key.as_str()))
    {
        return Err(invalid(format!(
            "unknown key `{unknown}`; copy settings belong under task:"
        )));
    }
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
    // YAML reads `no` and `off` as text. Taking that for a yes would trade against the file.
    let enabled = match trader.get("enabled") {
        None => true,
        Some(Value::Bool(enabled)) => *enabled,
        Some(other) => {
            return Err(invalid(format!(
                "enabled must be true or false, not {other}"
            )));
        }
    };
    for (section, key) in UNSUPPORTED {
        let value = task.get(section).and_then(|section| section.get(key));
        if value.is_some_and(|value| *value != Value::Bool(false)) {
            return Err(invalid(format!(
                "task.{section}.{key} is not supported by this version, set it to false"
            )));
        }
    }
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

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// The shipped example with some values changed; `task.x.y` addresses a nested one.
    fn task(changes: &[(&str, Value)]) -> Result<CopyTask, String> {
        let example = std::fs::read_to_string("config/traders/trader.yml.example")
            .expect("shipped example")
            .replace(&"00".repeat(20), &"11".repeat(20));
        let mut file: Value = noyalib::from_str(&example).expect("yaml");
        file["name"] = json!("whale");
        for (path, value) in changes {
            let mut place = &mut file;
            for key in path.split('.') {
                place = &mut place[key];
            }
            *place = value.clone();
        }
        task_from_trader(&file, "default", TaskRunMode::Paper).map_err(|error| error.to_string())
    }

    #[test]
    fn a_trader_file_never_trades_against_what_it_says() {
        let on = task(&[]).expect("the shipped example");
        assert_eq!(on.status, CopyTaskStatus::Active);
        let off = task(&[("enabled", json!(false))]).expect("valid");
        assert_eq!(off.status, CopyTaskStatus::Paused);

        for (key, value, expected) in [
            // YAML 1.2 reads `enabled: no` as text.
            ("enabled", json!("no"), "enabled must be true or false"),
            (
                "protective_risk",
                json!({}),
                "unknown key `protective_risk`",
            ),
            ("task.stop_loss", json!(40), "stop_loss"),
            (
                "task.reaction.counter_trade",
                json!(true),
                "task.reaction.counter_trade is not supported",
            ),
            (
                "task.limit",
                json!({"enabled": true}),
                "task.limit.enabled is not supported",
            ),
        ] {
            let error = task(&[(key, value)]).expect_err(expected);
            assert!(error.contains(expected), "{error}");
        }
    }
}
