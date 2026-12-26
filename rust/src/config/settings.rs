//! Every setting of the bot: its default, its meaning, and whether it is a secret.
//!
//! This table is the single source for the defaults, for `pmcopy config explain`, and for the
//! check that refuses a setting the bot does not have. A limit with a typing error in its name
//! must stop the start instead of silently protecting nothing.

use serde_json::{Map, Value, json};

use super::insert_nested_path;
use crate::error::{BotError, BotResult};

enum Kind {
    Bool(bool),
    Int(i64),
    /// Exact decimal, written as text so that no digit is lost.
    Number(&'static str),
    Text(&'static str),
    /// Text that may only come from `secrets.env` or the environment.
    Secret,
}

struct Setting {
    key: &'static str,
    kind: Kind,
    help: &'static str,
}

const fn setting(key: &'static str, kind: Kind, help: &'static str) -> Setting {
    Setting { key, kind, help }
}

use Kind::{Bool, Int, Number, Secret, Text};

const SETTINGS: &[Setting] = &[
    setting(
        "app.kill_switch",
        Bool(false),
        "Stops every order, also protective exits.",
    ),
    setting(
        "app.data_dir",
        Text("data"),
        "Folder of the local detection state, relative to the deployment root.",
    ),
    setting(
        "app.enable_metrics_server",
        Bool(false),
        "Serves /health, /health/ready, /health/live and /metrics.",
    ),
    setting(
        "app.metrics_bind_host",
        Text("127.0.0.1"),
        "Address of the metrics server. It has no login, so keep it local.",
    ),
    setting("app.metrics_port", Int(9102), "Port of the metrics server."),
    setting(
        "database.dsn",
        Secret,
        "PostgreSQL address, postgresql://user:password@host:5432/name.",
    ),
    setting(
        "wallet.private_key",
        Secret,
        "Key of the wallet that owns the Polymarket deposit wallet. Live mode only.",
    ),
    setting(
        "wallet.funder_address",
        Text(""),
        "Polymarket deposit wallet that holds the money (0x...).",
    ),
    setting(
        "wallet.owner_address",
        Text(""),
        "Owner of the deposit wallet. Live mode takes it from the private key.",
    ),
    setting(
        "wallet.canonical_account_id",
        Text(""),
        "Fixed account UUID. Empty derives one from the funder address.",
    ),
    setting(
        "wallet.clob_api_key",
        Secret,
        "Polymarket API key. Empty derives all three API values from the private key.",
    ),
    setting("wallet.clob_api_secret", Secret, "Polymarket API secret."),
    setting(
        "wallet.clob_api_passphrase",
        Secret,
        "Polymarket API passphrase.",
    ),
    setting(
        "polymarket.rpc_url",
        Text("https://polygon-bor-rpc.publicnode.com"),
        "Polygon HTTP endpoint for balances, receipts and redemptions.",
    ),
    setting(
        "polymarket.fallback_rpc_url",
        Text(""),
        "Second Polygon HTTP endpoint for redemptions.",
    ),
    setting(
        "polymarket.enforce_geoblock",
        Bool(true),
        "Blocks live entries where Polymarket does not allow trading.",
    ),
    setting(
        "polymarket.clob_url",
        Text(""),
        "Order API. Empty is the official one.",
    ),
    setting(
        "polymarket.gamma_url",
        Text(""),
        "Market catalogue API. Empty is the official one.",
    ),
    setting(
        "polymarket.data_url",
        Text(""),
        "Positions and activity API. Empty is the official one.",
    ),
    setting(
        "polymarket.relayer_url",
        Text(""),
        "Gasless relayer. Empty is the official one.",
    ),
    setting(
        "polymarket.geoblock_url",
        Text(""),
        "Geoblock check. Empty is the official one.",
    ),
    setting(
        "polymarket.market_ws_url",
        Text(""),
        "Order book stream. Empty is the official one.",
    ),
    setting(
        "polymarket.user_ws_url",
        Text(""),
        "Own order stream. Empty is the official one.",
    ),
    setting(
        "detection.rpc_ws_url",
        Text(""),
        "Polygon WebSocket (wss://) that reports mined leader trades. Empty derives it from polymarket.rpc_url.",
    ),
    setting(
        "detection.bravado.api_key",
        Secret,
        "Bravado stream key for pending trades. Set both Bravado values or neither.",
    ),
    setting(
        "detection.bravado.api_secret",
        Secret,
        "Bravado stream secret.",
    ),
    setting(
        "detection.verify_erc1155_prefill",
        Bool(true),
        "Checks a leader's holdings on chain before a sell is copied in proportion.",
    ),
    setting(
        "detection.native.state_path",
        Text(""),
        "File of the seen trades. Empty places it in app.data_dir.",
    ),
    setting(
        "detection.native.recovery_overlap",
        Int(8),
        "Blocks read again after a lost connection.",
    ),
    setting(
        "detection.native.recovery_maximum_gap",
        Int(7500),
        "Most blocks that are read back after a lost connection.",
    ),
    setting(
        "execution.trading_mode",
        Text("paper"),
        "paper simulates fills on real order books. live sends real orders.",
    ),
    setting(
        "execution.max_buy_delay_seconds",
        Int(120),
        "A buy of a followed trader older than this is not copied. Exits are always copied.",
    ),
    setting(
        "execution.kill_switch",
        Bool(false),
        "Stops new orders. Stop-losses and other protective exits go on.",
    ),
    setting(
        "paper.initial_bankroll_usdc",
        Number("1000"),
        "Starting balance of the paper account.",
    ),
    setting(
        "risk.max_market_exposure_usdc",
        Number("35"),
        "Most money in one market.",
    ),
    setting(
        "risk.max_event_exposure_usdc",
        Number("35"),
        "Most money in all markets of one event.",
    ),
    setting(
        "risk.max_category_exposure_usdc",
        Number("210"),
        "Most money in one category, such as sports.",
    ),
    setting(
        "risk.max_leader_exposure_usdc",
        Number("140"),
        "Most money in trades copied from one leader.",
    ),
    setting(
        "risk.max_open_positions",
        Int(25),
        "Most positions at the same time.",
    ),
    setting(
        "risk.max_daily_drawdown_pct",
        Number("10"),
        "Loss of today, in percent of the equity, that stops new buys.",
    ),
    setting(
        "risk.daily_realized_net_loss_cap_usdc",
        Number("50"),
        "Realized loss of one day that trips the loss stop. It stays until `pmcopy risk reset`.",
    ),
    setting(
        "risk.mark_drawdown_cap_usdc",
        Number("100"),
        "Fall from the highest equity that trips the loss stop. A withdrawal counts as a fall.",
    ),
    setting(
        "risk.loss_evidence_max_age_seconds",
        Int(30),
        "Oldest balance reading a buy may rely on.",
    ),
    setting(
        "risk.max_snapshot_age_seconds",
        Int(30),
        "Oldest risk snapshot a buy may rely on.",
    ),
    setting(
        "risk.enable_balance_tiered_policy",
        Bool(false),
        "Uses balance_policy_max_open_positions instead of max_open_positions.",
    ),
    setting(
        "risk.balance_policy_reserve_pct",
        Number("0.40"),
        "Share of the balance that is never spent.",
    ),
    setting(
        "risk.balance_policy_reserve_floor",
        Number("35"),
        "Least balance that is never spent.",
    ),
    setting(
        "risk.balance_policy_hard_cap_pct",
        Number("0.05"),
        "Largest order as a share of the equity.",
    ),
    setting(
        "risk.balance_policy_hard_cap_ceiling",
        Number("17.5"),
        "Largest order in USDC.",
    ),
    setting(
        "risk.balance_policy_max_open_positions",
        Int(12),
        "Most positions with the tiered policy.",
    ),
    setting(
        "risk.balance_policy_allow_pyramiding",
        Bool(false),
        "Allows a second buy of a position that is already held.",
    ),
    setting(
        "redemption.relayer_api_key",
        Secret,
        "Relayer API key for `pmcopy redeem --execute`.",
    ),
    setting(
        "redemption.relayer_api_key_address",
        Text(""),
        "Wallet that owns the relayer API key.",
    ),
    setting(
        "redemption.builder_api_key",
        Secret,
        "Builder key, an alternative to the relayer key.",
    ),
    setting("redemption.builder_secret", Secret, "Builder secret."),
    setting(
        "redemption.builder_passphrase",
        Secret,
        "Builder passphrase.",
    ),
];

fn find(key: &str) -> Option<&'static Setting> {
    SETTINGS.iter().find(|setting| setting.key == key)
}

fn unknown(key: &str, origin: &str) -> BotError {
    BotError::Config(format!(
        "unknown setting {key} in {origin}; `pmcopy config explain` lists all settings"
    ))
}

pub(super) fn is_secret(key: &str) -> bool {
    find(key).is_some_and(|setting| matches!(setting.kind, Secret))
}

/// The configuration without any file.
pub(super) fn defaults() -> Map<String, Value> {
    let mut root = Map::new();
    for setting in SETTINGS {
        let parts: Vec<String> = setting.key.split('.').map(str::to_owned).collect();
        let value = match setting.kind {
            Bool(value) => json!(value),
            Int(value) => json!(value),
            Number(text) => serde_json::from_str(text).unwrap_or_else(|_| json!(text)),
            Text(text) => json!(text),
            Secret => json!(""),
        };
        // The keys of the table are unique, so no value meets a section of the same name.
        let _ = insert_nested_path(&mut root, &parts, value);
    }
    root.insert(
        "copy_trading".into(),
        json!({ "traders": [], "wallets": [] }),
    );
    root
}

/// Refuse settings that do not exist and values of the wrong type.
pub(super) fn check(layer: &Map<String, Value>, origin: &str) -> BotResult<()> {
    fn walk(prefix: &str, map: &Map<String, Value>, origin: &str) -> BotResult<()> {
        for (name, value) in map {
            let key = if prefix.is_empty() {
                name.clone()
            } else {
                format!("{prefix}.{name}")
            };
            let section = SETTINGS.iter().any(|setting| {
                setting
                    .key
                    .strip_prefix(&key)
                    .is_some_and(|rest| rest.starts_with('.'))
            });
            match (find(&key), value) {
                (_, Value::Null) if section || find(&key).is_some() => {}
                (None, Value::Object(inner)) if section => walk(&key, inner, origin)?,
                (Some(setting), value) => {
                    let (fits, wanted) = match setting.kind {
                        Bool(_) => (value.is_boolean(), "true or false"),
                        Int(_) => (value.is_i64(), "a whole number"),
                        Number(_) => (value.is_number(), "a number"),
                        Text(_) | Secret => (value.is_string(), "text in quotes"),
                    };
                    if !fits {
                        return Err(BotError::Config(format!(
                            "{key} in {origin} must be {wanted}"
                        )));
                    }
                }
                _ => return Err(unknown(&key, origin)),
            }
        }
        Ok(())
    }
    walk("", layer, origin)
}

/// Read the text of an environment variable as the type of its setting.
pub(super) fn parse(key: &str, raw: &str, origin: &str) -> BotResult<Value> {
    let setting = find(key).ok_or_else(|| unknown(key, origin))?;
    let text = raw.trim();
    let wrong = |wanted: &str| BotError::Config(format!("{key} in {origin} must be {wanted}"));
    match setting.kind {
        Bool(_) if text.eq_ignore_ascii_case("true") => Ok(json!(true)),
        Bool(_) if text.eq_ignore_ascii_case("false") => Ok(json!(false)),
        Bool(_) => Err(wrong("true or false")),
        Int(_) => text
            .parse::<i64>()
            .map(|value| json!(value))
            .map_err(|_| wrong("a whole number")),
        Number(_) => match serde_json::from_str::<Value>(text) {
            Ok(value) if value.is_number() => Ok(value),
            _ => Err(wrong("a number")),
        },
        Text(_) | Secret => Ok(json!(text)),
    }
}

/// Explain one setting, or list every setting whose name contains `query`.
#[must_use]
pub fn explain(query: &str) -> Value {
    let describe = |setting: &Setting| {
        json!({
            "key": setting.key,
            "environment": format!("PMCOPY__{}", setting.key.to_ascii_uppercase().replace('.', "__")),
            "default": match setting.kind {
                Bool(value) => json!(value),
                Int(value) => json!(value),
                Number(text) | Text(text) => json!(text),
                Secret => Value::Null,
            },
            "secret": matches!(setting.kind, Secret),
            "explanation": setting.help,
        })
    };
    let needle = query.trim().to_ascii_lowercase();
    if let Some(setting) = find(&needle) {
        return describe(setting);
    }
    let matches: Vec<Value> = SETTINGS
        .iter()
        .filter(|setting| setting.key.contains(&needle))
        .map(describe)
        .collect();
    json!({ "query": query, "matches": matches })
}
