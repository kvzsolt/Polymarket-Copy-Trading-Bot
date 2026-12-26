//! Layered configuration: defaults, `config/*.yml`, the environment folder, trader files,
//! `secrets.env` (mode 0600, no symlink) and `PMCOPY__*` variables. Later layers win.

pub mod settings;

use std::collections::{BTreeMap, BTreeSet};
use std::fs::OpenOptions;
use std::io::Read;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::error::{BotError, BotResult};

/// Validated runtime configuration with `server_owned_settings` provenance and redacted JSON rendering.
#[derive(Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub environment: String,
    pub dry_run: bool,
    pub deployment_root: PathBuf,
    pub raw: Map<String, Value>,
    pub server_owned_settings: Vec<String>,
}

impl std::fmt::Debug for AppConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppConfig")
            .field("environment", &self.environment)
            .field("dry_run", &self.dry_run)
            .field("deployment_root", &self.deployment_root)
            .field("raw", &"***REDACTED***")
            .finish()
    }
}

/// Options for `load_config`.
#[derive(Debug, Clone, Default)]
pub struct LoadConfigOptions {
    pub deployment_root: Option<PathBuf>,
    pub config_dir: Option<PathBuf>,
    pub environment: Option<String>,
    pub secrets_path: Option<PathBuf>,
    pub overrides: Option<Map<String, Value>>,
    pub env_vars: Option<BTreeMap<String, String>>,
}

impl AppConfig {
    /// Construct an in-memory `AppConfig` directly from a JSON object (for tests).
    #[cfg(test)]
    #[must_use]
    pub fn from_json(val: Value) -> Self {
        Self {
            environment: "paper".to_owned(),
            dry_run: true,
            deployment_root: PathBuf::from("."),
            raw: val.as_object().cloned().unwrap_or_default(),
            server_owned_settings: Vec::new(),
        }
    }

    pub fn load(opts: LoadConfigOptions) -> BotResult<Self> {
        let root = resolve_deployment_root(opts.deployment_root.as_deref());
        let config_dir = opts.config_dir.unwrap_or_else(|| root.join("config"));
        let secrets_path = opts
            .secrets_path
            .unwrap_or_else(|| root.join("secrets.env"));

        let env_map: BTreeMap<String, String> = match opts.env_vars {
            Some(m) => m,
            None => std::env::vars().collect(),
        };

        // Pre-parse optional `secrets.env` (`0600`, `O_NOFOLLOW`, no duplicate keys) so `PMCOPY_ENVIRONMENT` can be resolved.
        let secrets_kv = if secrets_path.exists() {
            read_strict_secrets_env(&secrets_path)?
        } else {
            BTreeMap::new()
        };

        let env_name =
            resolve_environment_name(opts.environment.as_deref(), &env_map, &secrets_kv)?;

        // Layer 1: defaults of `settings::SETTINGS`.
        let mut merged = settings::defaults();
        let mut server_owned = BTreeSet::new();

        // Layer 2 and 3: `config/<section>.yml`, then `config/environments/<env>/<section>.yml`.
        let env_dir = config_dir.join("environments").join(&env_name);
        if env_name != "paper" && !env_dir.is_dir() {
            return Err(BotError::Config(format!(
                "Unknown configuration environment: {env_name}"
            )));
        }
        for dir in [&config_dir, &env_dir] {
            for (section, path) in yaml_files(dir)? {
                let doc = load_yaml_mapping(&path)?;
                let layer = Map::from_iter([(section, Value::Object(doc))]);
                let origin = path.display().to_string();
                settings::check(&layer, &origin)?;
                reject_secrets("", &layer, &origin)?;
                deep_merge_maps(&mut merged, &layer);
            }
        }

        // Layer 4: `config/traders/*.yml` (reject duplicate names/wallets).
        let traders_dir = config_dir.join("traders");
        if traders_dir.is_dir() {
            load_traders_directory(&traders_dir, &mut merged, &mut server_owned)?;
        }

        // Layer 5 to 7: programmatic overrides, `secrets.env`, then `PMCOPY__*` of the process.
        let process: BTreeMap<String, String> = env_map
            .into_iter()
            .filter(|(key, _)| key.starts_with("PMCOPY__"))
            .collect();
        for (origin, layer) in [
            ("overrides", opts.overrides.unwrap_or_default()),
            (
                "secrets.env",
                settings_from_env(&secrets_kv, "secrets.env")?,
            ),
            (
                "environment",
                settings_from_env(&process, "the environment")?,
            ),
        ] {
            settings::check(&layer, origin)?;
            collect_leaf_paths("", &layer, &mut server_owned);
            deep_merge_maps(&mut merged, &layer);
        }

        let trading_mode =
            get_str(&merged, &["execution", "trading_mode"]).unwrap_or_else(|| "paper".to_owned());
        if trading_mode != "paper" && trading_mode != "live" {
            return Err(BotError::Config(format!(
                "execution.trading_mode must be 'paper' or 'live', got {trading_mode}"
            )));
        }

        let cfg = Self {
            environment: env_name,
            dry_run: trading_mode == "paper",
            deployment_root: root,
            raw: merged,
            server_owned_settings: server_owned.into_iter().collect(),
        };
        cfg.validate_semantics()?;
        Ok(cfg)
    }

    pub fn validate_semantics(&self) -> BotResult<()> {
        let dsn = self.database_dsn();
        if !dsn.is_empty() && !dsn.starts_with("postgresql://") && !dsn.starts_with("postgres://") {
            return Err(BotError::Config(
                "database.dsn must start with postgresql:// or postgres://".into(),
            ));
        }
        Ok(())
    }

    #[must_use]
    pub fn str_at(&self, path: &[&str]) -> String {
        get_str(&self.raw, path).unwrap_or_default()
    }

    #[must_use]
    pub fn bool_at(&self, path: &[&str], default: bool) -> bool {
        let mut cur: Option<&Value> = None;
        for (idx, seg) in path.iter().enumerate() {
            cur = if idx == 0 {
                self.raw.get(*seg)
            } else {
                cur.and_then(|v| v.as_object()).and_then(|m| m.get(*seg))
            };
        }
        cur.and_then(Value::as_bool).unwrap_or(default)
    }

    #[must_use]
    pub fn u16_at(&self, path: &[&str], default: u16) -> u16 {
        let mut cur: Option<&Value> = None;
        for (idx, seg) in path.iter().enumerate() {
            cur = if idx == 0 {
                self.raw.get(*seg)
            } else {
                cur.and_then(|v| v.as_object()).and_then(|m| m.get(*seg))
            };
        }
        cur.and_then(Value::as_u64)
            .and_then(|n| u16::try_from(n).ok())
            .unwrap_or(default)
    }

    #[must_use]
    pub fn u64_at(&self, path: &[&str], default: u64) -> u64 {
        self.value_at(path)
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_i64().and_then(|n| u64::try_from(n).ok()))
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
            })
            .unwrap_or(default)
    }

    #[must_use]
    pub fn i64_at(&self, path: &[&str], default: i64) -> i64 {
        self.value_at(path)
            .and_then(|v| {
                v.as_i64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            })
            .unwrap_or(default)
    }

    #[must_use]
    pub fn f64_at(&self, path: &[&str], default: f64) -> f64 {
        self.value_at(path)
            .and_then(|v| {
                v.as_f64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
            })
            .filter(|n| n.is_finite())
            .unwrap_or(default)
    }

    #[must_use]
    pub fn decimal_at(
        &self,
        path: &[&str],
        default: rust_decimal::Decimal,
    ) -> rust_decimal::Decimal {
        use std::str::FromStr;
        self.value_at(path)
            .and_then(|v| match v {
                Value::String(s) => rust_decimal::Decimal::from_str(s.trim()).ok(),
                Value::Number(n) => rust_decimal::Decimal::from_str(&n.to_string()).ok(),
                _ => None,
            })
            .unwrap_or(default)
    }

    #[must_use]
    pub fn value_at(&self, path: &[&str]) -> Option<&Value> {
        let mut cur: Option<&Value> = None;
        for (idx, seg) in path.iter().enumerate() {
            cur = if idx == 0 {
                self.raw.get(*seg)
            } else {
                cur.and_then(|v| v.as_object()).and_then(|m| m.get(*seg))
            };
        }
        cur
    }

    #[must_use]
    pub fn enforce_geoblock(&self) -> bool {
        self.bool_at(&["polymarket", "enforce_geoblock"], true)
    }

    /// Resolve Polymarket Relayer Builder HMAC credentials from the redemption config (`redemption.builder_*`).
    #[must_use]
    pub fn relayer_builder_credentials(
        &self,
    ) -> Option<crate::domain::secrets::RelayerBuilderCredentials> {
        let key = self.str_at(&["redemption", "builder_api_key"]);
        let secret = self.str_at(&["redemption", "builder_secret"]);
        let pass = self.str_at(&["redemption", "builder_passphrase"]);
        if key.is_empty() || secret.is_empty() || pass.is_empty() {
            return None;
        }
        crate::domain::secrets::RelayerBuilderCredentials::new(key, secret, pass).ok()
    }

    #[must_use]
    pub fn polymarket_rpc_url(&self) -> String {
        self.str_at(&["polymarket", "rpc_url"])
    }

    #[must_use]
    pub fn polymarket_fallback_rpc_url(&self) -> String {
        self.str_at(&["polymarket", "fallback_rpc_url"])
    }

    /// Resolve explicit WS RPC URL, or derive `wss://` from canonical HTTPS Alchemy/Infura RPC URLs.
    #[must_use]
    pub fn polymarket_rpc_ws_url(&self) -> Option<String> {
        let explicit = self.str_at(&["detection", "rpc_ws_url"]);
        if !explicit.is_empty() {
            return Some(explicit);
        }
        let http = self.polymarket_rpc_url();
        derive_ws_url_from_http_rpc(&http)
    }

    #[must_use]
    pub fn database_dsn(&self) -> String {
        self.str_at(&["database", "dsn"])
    }

    #[must_use]
    pub fn trading_mode(&self) -> String {
        let m = self.str_at(&["execution", "trading_mode"]);
        if m.is_empty() { "paper".into() } else { m }
    }

    #[must_use]
    pub fn to_redacted_json(&self) -> Value {
        json!({
            "environment": self.environment,
            "dry_run": self.dry_run,
            "server_owned_settings": self.server_owned_settings,
            "config": redact_value("", &Value::Object(self.raw.clone())),
        })
    }
}

fn resolve_deployment_root(explicit: Option<&Path>) -> PathBuf {
    if let Some(p) = explicit {
        return p.to_path_buf();
    }
    if let Ok(env_root) = std::env::var("PMCOPY_DEPLOYMENT_ROOT") {
        let p = PathBuf::from(env_root);
        if p.is_dir() {
            return p;
        }
    }
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let mut cur: Option<&Path> = Some(cwd.as_path());
    while let Some(dir) = cur {
        if dir.join("config/app.yml").exists()
            || dir.join("config/runtime.yml").exists()
            || dir.join("secrets.env").exists()
        {
            return dir.to_path_buf();
        }
        cur = dir.parent();
    }
    cwd
}

fn resolve_environment_name(
    explicit: Option<&str>,
    env_map: &BTreeMap<String, String>,
    secrets_kv: &BTreeMap<String, String>,
) -> BotResult<String> {
    let raw = explicit
        .map(ToOwned::to_owned)
        .or_else(|| env_map.get("PMCOPY_ENVIRONMENT").cloned())
        .or_else(|| secrets_kv.get("PMCOPY_ENVIRONMENT").cloned())
        .unwrap_or_else(|| "paper".to_owned());
    let norm = raw.trim().to_ascii_lowercase();
    if norm.is_empty()
        || norm.len() > 64
        || !norm.as_bytes()[0].is_ascii_lowercase()
        || !norm
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
    {
        return Err(BotError::Config(format!(
            "invalid PMCOPY_ENVIRONMENT name: {raw}"
        )));
    }
    Ok(norm)
}

/// Open `secrets.env` with `O_NOFOLLOW` + `(dev, ino)` TOCTOU verification, require regular file
/// with exact mode `0600`, reject duplicate keys, allow multiline double-quoted PEM values, and permit only
/// `POSTGRES_PASSWORD`, `PMCOPY_ENVIRONMENT`, or `PMCOPY__*`.
pub fn read_strict_secrets_env(path: &Path) -> BotResult<BTreeMap<String, String>> {
    const LINUX_O_NOFOLLOW: i32 = 0o00400000;
    let lstat = std::fs::symlink_metadata(path)
        .map_err(|e| BotError::Config(format!("cannot lstat secrets.env: {e}")))?;
    if lstat.file_type().is_symlink() || !lstat.is_file() {
        return Err(BotError::Config(
            "secrets.env must be a regular non-symlink file".into(),
        ));
    }

    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(LINUX_O_NOFOLLOW)
        .open(path)
        .map_err(|e| BotError::Config(format!("cannot open secrets.env (symlink or I/O): {e}")))?;

    let meta = file
        .metadata()
        .map_err(|e| BotError::Config(format!("stat secrets.env failed: {e}")))?;
    if !meta.is_file() || (meta.dev(), meta.ino()) != (lstat.dev(), lstat.ino()) {
        return Err(BotError::Config(
            "secrets.env must be a regular file".into(),
        ));
    }
    let mode = meta.mode() & 0o777;
    if mode != 0o600 {
        return Err(BotError::Config(format!(
            "secrets.env must have exact permissions 0600, found {mode:04o}"
        )));
    }

    let mut content = String::new();
    file.read_to_string(&mut content)
        .map_err(|e| BotError::Config(format!("read secrets.env failed: {e}")))?;

    parse_dotenv_strict(&content)
}

fn parse_dotenv_strict(content: &str) -> BotResult<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    let mut lines = content.lines().peekable();

    while let Some(raw_line) = lines.next() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let line = trimmed.strip_prefix("export ").unwrap_or(trimmed);
        let Some((k_raw, v_raw)) = line.split_once('=') else {
            return Err(BotError::Config(
                "malformed entry in secrets.env (missing '=')".into(),
            ));
        };
        let key = k_raw.trim();
        if key != "POSTGRES_PASSWORD" && key != "PMCOPY_ENVIRONMENT" && !key.starts_with("PMCOPY__")
        {
            return Err(BotError::Config(format!(
                "forbidden key in secrets.env: {key}"
            )));
        }
        if out.contains_key(key) {
            return Err(BotError::Config(format!(
                "duplicate key in secrets.env: {key}"
            )));
        }

        let val_start = v_raw.trim();
        let val = if let Some(after_quote) = val_start.strip_prefix('"') {
            if let Some(end_stripped) = after_quote.strip_suffix('"')
                && !end_stripped.ends_with('\\')
            {
                end_stripped.replace("\\n", "\n")
            } else {
                let mut acc = String::from(after_quote);
                let mut closed = false;
                for next_l in lines.by_ref() {
                    acc.push('\n');
                    if let Some(before_close) = next_l.trim_end().strip_suffix('"') {
                        acc.push_str(before_close);
                        closed = true;
                        break;
                    }
                    acc.push_str(next_l);
                }
                if !closed {
                    return Err(BotError::Config(format!(
                        "unclosed multiline quoted value for {key}"
                    )));
                }
                acc.replace("\\n", "\n")
            }
        } else if let Some(sq) = val_start
            .strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
        {
            sq.to_owned()
        } else {
            val_start.to_owned()
        };

        if !val.trim().is_empty() {
            out.insert(key.to_owned(), val);
        }
    }
    Ok(out)
}

fn load_yaml_mapping(path: &Path) -> BotResult<Map<String, Value>> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| BotError::Config(format!("read YAML {} failed: {e}", path.display())))?;
    if raw.trim().is_empty() {
        return Ok(Map::new());
    }
    let val: Value = noyalib::from_str(&raw)
        .map_err(|e| BotError::Config(format!("parse YAML {} failed: {e}", path.display())))?;
    match val {
        Value::Null => Ok(Map::new()),
        Value::Object(m) => Ok(m),
        _ => Err(BotError::Config(format!(
            "YAML file {} must contain a top-level mapping",
            path.display()
        ))),
    }
}

fn load_traders_directory(
    traders_dir: &Path,
    merged: &mut Map<String, Value>,
    server_owned: &mut BTreeSet<String>,
) -> BotResult<()> {
    let mut files = Vec::new();
    let rd = std::fs::read_dir(traders_dir)
        .map_err(|e| BotError::Config(format!("read traders dir failed: {e}")))?;
    for entry_res in rd {
        let entry = entry_res.map_err(|e| BotError::Config(format!("traders entry: {e}")))?;
        let p = entry.path();
        if p.extension().and_then(|s| s.to_str()) == Some("yml") {
            files.push(p);
        }
    }
    files.sort();
    if files.is_empty() {
        return Ok(());
    }

    let mut seen_names = BTreeSet::new();
    let mut seen_wallets = BTreeSet::new();
    let mut traders_arr = Vec::new();
    let mut wallets_arr = Vec::new();

    for p in files {
        let mut doc = load_yaml_mapping(&p)?;
        let stem = p
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("trader")
            .to_owned();
        let name = match doc.get("name") {
            Some(Value::String(text)) if !text.trim().is_empty() => text.trim().to_owned(),
            Some(Value::Number(number)) => number.to_string(),
            _ => stem,
        };
        doc.insert("name".into(), Value::String(name.clone()));
        if !seen_names.insert(name.to_ascii_lowercase()) {
            return Err(BotError::Config(format!(
                "duplicate trader name in config/traders: {}",
                p.display()
            )));
        }
        if let Some(w) = doc.get("wallet").and_then(Value::as_str) {
            let w_lc = w.trim().to_ascii_lowercase();
            if !w_lc.is_empty() {
                if !seen_wallets.insert(w_lc.clone()) {
                    return Err(BotError::Config(format!(
                        "duplicate trader wallet in config/traders: {w_lc}"
                    )));
                }
                wallets_arr.push(Value::String(w_lc));
            }
        }
        traders_arr.push(Value::Object(doc));
    }

    if !traders_arr.is_empty() {
        if let Some(Value::Object(ct)) = merged.get_mut("copy_trading") {
            ct.insert("traders".into(), Value::Array(traders_arr));
            if !wallets_arr.is_empty() {
                ct.insert("wallets".into(), Value::Array(wallets_arr));
            }
        }
        server_owned.insert("copy_trading.traders".into());
        server_owned.insert("copy_trading.wallets".into());
        server_owned.insert("copy_trading.leaders".into());
    }
    Ok(())
}

fn settings_from_env(
    pairs: &BTreeMap<String, String>,
    origin: &str,
) -> BotResult<Map<String, Value>> {
    let mut root = Map::new();
    for (name, raw) in pairs {
        let Some(path) = name.strip_prefix("PMCOPY__") else {
            continue;
        };
        let key = path.to_ascii_lowercase().replace("__", ".");
        // An empty value means unset, but the name must still be right.
        let value = settings::parse(&key, raw, origin);
        if raw.trim().is_empty() {
            if value.is_err_and(|error| error.to_string().contains("unknown setting")) {
                settings::parse(&key, raw, origin)?;
            }
            continue;
        }
        let parts: Vec<String> = key.split('.').map(str::to_owned).collect();
        insert_nested_path(&mut root, &parts, value?)?;
    }
    Ok(root)
}

/// The `*.yml` files of a folder with the name of their section, in name order.
fn yaml_files(dir: &Path) -> BotResult<Vec<(String, PathBuf)>> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Ok(Vec::new());
    };
    let mut files = Vec::new();
    for entry in entries {
        let path = entry
            .map_err(|e| BotError::Config(format!("read {} failed: {e}", dir.display())))?
            .path();
        if path.extension().is_some_and(|ext| ext == "yml")
            && let Some(section) = path.file_stem().and_then(|stem| stem.to_str())
        {
            files.push((section.to_owned(), path.clone()));
        }
    }
    files.sort();
    Ok(files)
}

fn reject_secrets(prefix: &str, map: &Map<String, Value>, origin: &str) -> BotResult<()> {
    for (name, value) in map {
        let key = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}.{name}")
        };
        if let Value::Object(inner) = value {
            reject_secrets(&key, inner, origin)?;
        } else if settings::is_secret(&key) && value.as_str().is_some_and(|v| !v.trim().is_empty())
        {
            return Err(BotError::Config(format!(
                "{key} is a secret and must not be in {origin}; put it into secrets.env"
            )));
        }
    }
    Ok(())
}

fn insert_nested_path(
    target: &mut Map<String, Value>,
    parts: &[String],
    val: Value,
) -> BotResult<()> {
    if parts.len() == 1 {
        if target.get(&parts[0]).is_some_and(Value::is_object) && !val.is_object() {
            return Err(BotError::Config(format!(
                "scalar/object collision at {}",
                parts[0]
            )));
        }
        target.insert(parts[0].clone(), val);
        return Ok(());
    }
    let head = &parts[0];
    let entry = target
        .entry(head.clone())
        .or_insert_with(|| Value::Object(Map::new()));
    let Some(sub_obj) = entry.as_object_mut() else {
        return Err(BotError::Config(format!(
            "scalar/object collision at {head}"
        )));
    };
    insert_nested_path(sub_obj, &parts[1..], val)
}

/// Deep-merge `overlay` onto `base`; `Value::Null` is skipped ("null means unset").
pub fn deep_merge_maps(base: &mut Map<String, Value>, overlay: &Map<String, Value>) {
    for (k, v) in overlay {
        if v.is_null() {
            continue;
        }
        if let Some(ov_obj) = v.as_object()
            && let Some(Value::Object(base_obj)) = base.get_mut(k)
        {
            deep_merge_maps(base_obj, ov_obj);
            continue;
        }
        base.insert(k.clone(), v.clone());
    }
}

fn collect_leaf_paths(prefix: &str, map: &Map<String, Value>, acc: &mut BTreeSet<String>) {
    for (k, v) in map {
        if v.is_null() {
            continue;
        }
        let path = if prefix.is_empty() {
            k.clone()
        } else {
            format!("{prefix}.{k}")
        };
        if let Some(obj) = v.as_object()
            && !obj.is_empty()
        {
            collect_leaf_paths(&path, obj, acc);
        } else {
            acc.insert(path);
        }
    }
}

/// Derive a WebSocket RPC URL from known HTTPS Polygon providers (Alchemy, Infura, QuickNode)
/// when an explicit WS URL was not separately configured.
#[must_use]
pub fn derive_ws_url_from_http_rpc(http_url: &str) -> Option<String> {
    let trimmed = http_url.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with("wss://") || trimmed.starts_with("ws://") {
        return Some(trimmed.to_owned());
    }
    let parsed = url::Url::parse(trimmed).ok()?;
    let host = parsed.host_str()?.to_ascii_lowercase();
    let is_alchemy = host.ends_with(".g.alchemy.com") || host.ends_with(".alchemy.com");
    let is_infura = host.ends_with(".infura.io");
    // These providers serve both protocols at the same path.
    let is_same_path = [".quiknode.pro", ".publicnode.com", ".drpc.org"]
        .iter()
        .any(|domain| host.ends_with(domain));
    if !is_alchemy && !is_infura && !is_same_path {
        return None;
    }
    let mut ws = parsed;
    let new_scheme = if ws.scheme() == "https" { "wss" } else { "ws" };
    ws.set_scheme(new_scheme).ok()?;
    if is_infura && !ws.path().starts_with("/ws/") {
        let p = ws.path().to_owned();
        ws.set_path(&format!("/ws{}", p));
    }
    Some(ws.to_string())
}

fn get_str(root: &Map<String, Value>, path: &[&str]) -> Option<String> {
    let mut cur: Option<&Value> = None;
    for (idx, seg) in path.iter().enumerate() {
        cur = if idx == 0 {
            root.get(*seg)
        } else {
            cur.and_then(Value::as_object).and_then(|m| m.get(*seg))
        };
    }
    cur.and_then(Value::as_str).map(ToOwned::to_owned)
}

const EXACT_OR_BOUNDARY_SECRET_KEYS: &[&str] = &[
    "private_key",
    "privatekey",
    "privkey",
    "clob_api_key",
    "clob_secret",
    "clob_passphrase",
    "database_url",
    "api_key",
    "apikey",
    "api_secret",
    "api_passphrase",
    "api_token",
    "token",
    "dsn",
    "secret",
    "passphrase",
    "password",
    "passwd",
    "mnemonic",
    "seed_phrase",
    "authorization_key",
    "encryption_key",
    "reference_key",
    "verification_key",
    "webhook_secret",
    "rpc_url",
    "ws_url",
    "wss_url",
];

/// Returns `true` when `key_name` matches a secret field on exact or underscore boundaries
/// (preserving non-secret plural/market-identifier keys such as `tokens`, `max_tokens`, `token_id`, `token_symbol`).
#[must_use]
pub fn is_secret_config_key(key_name: &str) -> bool {
    let lc = key_name.trim().to_ascii_lowercase();
    if lc.is_empty()
        || matches!(
            lc.as_str(),
            "tokens"
                | "max_tokens"
                | "token_id"
                | "token_ids"
                | "clob_token_id"
                | "clob_token_ids"
                | "token_symbol"
                | "token_address"
                | "token_count"
        )
    {
        return false;
    }
    EXACT_OR_BOUNDARY_SECRET_KEYS.iter().any(|&sec| {
        lc == sec || lc.ends_with(&format!("_{sec}")) || lc.starts_with(&format!("{sec}_"))
    })
}

fn redact_value(key_name: &str, val: &Value) -> Value {
    if is_secret_config_key(key_name) {
        return match val {
            Value::Null => Value::Null,
            _ => Value::String("***REDACTED***".into()),
        };
    }
    match val {
        Value::Object(m) => {
            let mut out = Map::new();
            for (k, v) in m {
                out.insert(k.clone(), redact_value(k, v));
            }
            Value::Object(out)
        }
        Value::Array(arr) => Value::Array(arr.iter().map(|item| redact_value("", item)).collect()),
        other => other.clone(),
    }
}
