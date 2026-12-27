//! Layered configuration, secret redaction and CLI exit codes.

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use pmcopy_engine::cli::run_cli_from_iter;
use pmcopy_engine::config::{AppConfig, LoadConfigOptions, settings};
use rust_decimal::Decimal;
use tempfile::TempDir;

#[test]
fn config_loader_merges_every_layer_enforces_0600_secrets_and_redacts_them() {
    let tmp = TempDir::new().unwrap();
    let secrets_file = tmp.path().join("secrets.env");
    std::fs::write(
        &secrets_file,
        "PMCOPY_ENVIRONMENT=live\n\
         PMCOPY__DATABASE__DSN=postgresql://bot:supersecret@127.0.0.1:5432/pmcopy\n\
         PMCOPY__REDEMPTION__RELAYER_API_KEY=relayer-key-123\n\
         PMCOPY__WALLET__PRIVATE_KEY=0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318\n",
    )
    .unwrap();

    // Mode `0644` on `secrets.env` MUST fail closed!
    std::fs::set_permissions(&secrets_file, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(
        AppConfig::load(LoadConfigOptions {
            deployment_root: Some(Path::new(".").to_path_buf()),
            secrets_path: Some(secrets_file.clone()),
            env_vars: Some(BTreeMap::new()),
            ..LoadConfigOptions::default()
        })
        .is_err(),
        "0644 secrets.env must be rejected"
    );

    // Mode `0600` succeeds and overlays `live` (`trading_mode == 'live'`)!
    std::fs::set_permissions(&secrets_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    let cfg = AppConfig::load(LoadConfigOptions {
        deployment_root: Some(Path::new(".").to_path_buf()),
        secrets_path: Some(secrets_file),
        env_vars: Some(BTreeMap::new()),
        ..LoadConfigOptions::default()
    })
    .expect("valid config");

    assert_eq!(cfg.environment, "live");
    assert_eq!(cfg.trading_mode(), "live");
    assert!(!cfg.dry_run);
    assert!(
        cfg.server_owned_settings
            .contains(&"database.dsn".to_owned())
    );

    let redacted_str = cfg.to_redacted_json().to_string();
    assert!(!redacted_str.contains("supersecret"));
    assert!(!redacted_str.contains("relayer-key-123"));
    assert!(!redacted_str.contains("4c0883a6"));
    assert!(redacted_str.contains("***REDACTED***"));

    // A setting that does not exist, a value of the wrong type and a secret in a YAML file all
    // stop the start. Each of them would otherwise switch a protection off without a word.
    let load = |env: &[(&str, &str)], yaml: Option<(&str, &str)>| {
        let dir = TempDir::new().unwrap();
        if let Some((name, text)) = yaml {
            std::fs::write(dir.path().join(name), text).unwrap();
        }
        AppConfig::load(LoadConfigOptions {
            deployment_root: Some(dir.path().to_path_buf()),
            config_dir: Some(dir.path().to_path_buf()),
            env_vars: Some(
                env.iter()
                    .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                    .collect(),
            ),
            ..LoadConfigOptions::default()
        })
        .map_err(|error| error.to_string())
    };
    for (env, yaml, reason) in [
        (
            Some("PMCOPY__RISK__MAX_DAILY_SPEND_USDC"),
            None,
            "unknown setting",
        ),
        (
            None,
            Some(("risk.yml", "max_daily_spend_usdc: 5")),
            "unknown setting",
        ),
        (
            None,
            Some(("rsik.yml", "max_open_positions: 5")),
            "unknown setting",
        ),
        (
            None,
            Some(("risk.yml", "max_open_positions: many")),
            "whole number",
        ),
        (
            None,
            Some(("wallet.yml", "private_key: \"0x1\"")),
            "is a secret",
        ),
    ] {
        let env: Vec<(&str, &str)> = env.map(|name| (name, "5")).into_iter().collect();
        let error = load(&env, yaml).unwrap_err();
        assert!(error.contains(reason), "{env:?} {yaml:?}: {error}");
    }
    let cfg = load(
        &[
            ("PMCOPY__WALLET__CLOB_API_PASSPHRASE", "1234e999"),
            ("PMCOPY__RISK__MAX_MARKET_EXPOSURE_USDC", "12.5"),
        ],
        None,
    )
    .unwrap();
    assert_eq!(
        cfg.str_at(&["wallet", "clob_api_passphrase"]),
        "1234e999",
        "text that looks like a number stays text"
    );
    assert_eq!(
        cfg.decimal_at(&["risk", "max_market_exposure_usdc"], Decimal::ZERO),
        Decimal::new(125, 1)
    );
}

/// A setting nobody reads is a promise the bot does not keep, above all when it is a limit.
#[test]
fn the_engine_reads_every_setting_it_offers() {
    fn sources(dir: &Path, text: &mut String) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                sources(&path, text);
            } else if path.file_name().unwrap() != "settings.rs" {
                text.push_str(&std::fs::read_to_string(path).unwrap());
            }
        }
    }
    let mut text = String::new();
    sources(Path::new("src"), &mut text);
    let compact: String = text.split_whitespace().collect();
    let all = settings::explain("");
    let all = all["matches"].as_array().unwrap();
    assert!(all.len() > 40, "{}", all.len());
    for setting in all {
        let key = setting["key"].as_str().unwrap();
        let path = key.replace('.', "\",\"");
        assert!(
            compact.contains(&format!("_at(&[\"{path}\"]")),
            "nothing reads {key}"
        );
    }
}

#[tokio::test]
async fn cli_commands_enforce_exact_exit_codes_and_safety_guards() {
    let tmp = TempDir::new().unwrap();
    let base_opts = LoadConfigOptions {
        deployment_root: Some(Path::new(".").to_path_buf()),
        secrets_path: Some(tmp.path().join("none.env")),
        env_vars: Some(BTreeMap::new()),
        ..LoadConfigOptions::default()
    };

    assert_eq!(
        run_cli_from_iter(
            ["pmcopy", "config", "explain", "execution.trading_mode"],
            base_opts.clone()
        )
        .await,
        0
    );
    assert_eq!(
        run_cli_from_iter(["pmcopy", "config", "validate"], base_opts.clone()).await,
        0
    );
    assert_eq!(
        run_cli_from_iter(["pmcopy", "config", "print"], base_opts.clone()).await,
        0
    );
    assert_eq!(
        run_cli_from_iter(["pmcopy", "status"], base_opts.clone()).await,
        0
    );

    // Live trading resumes only with the exact word, checked before the database is touched.
    let mut live = base_opts.clone();
    live.env_vars
        .as_mut()
        .unwrap()
        .insert("PMCOPY__EXECUTION__TRADING_MODE".into(), "live".into());
    for extra in [vec![], vec!["--confirm", "NOPE"]] {
        let mut args = vec!["pmcopy", "trading", "resume", "--reason", "test"];
        args.extend(&extra);
        assert_eq!(run_cli_from_iter(args, live.clone()).await, 2, "{extra:?}");
    }

    // `profile-leader` with `..` path traversal in `--output` MUST exit 2!
    assert_eq!(
        run_cli_from_iter(
            [
                "pmcopy",
                "profile-leader",
                "--wallet",
                "0x7777777777777777777777777777777777777777",
                "--output",
                "../escape.json"
            ],
            base_opts
        )
        .await,
        2
    );
}
