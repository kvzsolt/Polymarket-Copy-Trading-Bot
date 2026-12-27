//! Native Rust low-latency Polymarket copy-trading runtime.
//!
//! Enforces compile-time safety invariants across all production modules:
//! - `#![forbid(unsafe_code)]`: zero unsafe blocks anywhere in the crate.
//! - Zero `unwrap()` / `expect()` in non-test code.
//! - Zero floating-point representations for financial quantities.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod adapters;
pub mod cli;
pub mod config;
pub mod detection;
pub mod discovery;
pub mod domain;
pub mod enrichment;
pub mod error;
pub mod execution;
pub mod market_data;
pub mod math;
pub mod policy;
pub mod risk;
pub mod runtime;
pub mod signing;
pub mod storage;
pub mod telemetry;
