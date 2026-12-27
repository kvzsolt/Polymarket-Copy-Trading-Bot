//! `pmcopy` binary. Results go to stdout as JSON, the log goes to stderr.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

use std::io::IsTerminal as _;

use pmcopy_engine::cli::run_cli_from_iter;
use pmcopy_engine::config::LoadConfigOptions;
use tracing_subscriber::filter::EnvFilter;

#[tokio::main]
async fn main() {
    // `RUST_LOG=debug pmcopy run` shows more.
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info,sqlx=warn")),
        )
        .with_ansi(std::io::stderr().is_terminal())
        .with_writer(std::io::stderr)
        .init();
    let code = run_cli_from_iter(std::env::args_os(), LoadConfigOptions::default()).await;
    std::process::exit(code);
}
