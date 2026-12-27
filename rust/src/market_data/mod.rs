//! Atomic Market WebSocket frame decoding, per-`token_id` sharded `MarketStateStore` with
//! component-level source isolation, `20s` quiet-stream continuity, and conflict dirtying.

pub mod decoder;
pub mod service;
pub mod store;

pub use service::{MarketDataService, SubscriptionReconciler};
