//! Authority-aware ultra-low-latency order pre-signing pool (`Phase 4`).
//!
//! Precomputes exchange EIP-712 / ERC-7739 domain separators and maintains a bounded,
//! account-scoped pool of exact pre-signed order candidates with explicit lifecycle states:
//! `Prepared -> Available -> Claimed -> Dispatched -> Consumed | Invalidated | Expired | Uncertain`.
//!
//! Safety guarantees:
//! - **Zero approximation**: claiming requires 100% exact match on `(canonical_account_id,
//!   grant_id, grant_revision, owner_epoch, stop_generation, task_id, task_revision, chain_id,
//!   exchange_address, domain_version, token_id, side, maker, signer, maker_amount_micro,
//!   taker_amount_micro, order_type, post_only, builder_bytes32, tick_size)`.
//! - **Single-consumer atomic claim**: each `salt` can transition `Available -> Claimed` at most once.
//! - **Instant invalidation**: `invalidate_token` (on `tick_size_change` or `market_resolved`),
//!   `invalidate_account` (on grant revoke, stop_generation bump, or owner_epoch change), and
//!   `invalidate_task` (on task edit/pause/delete) immediately mark matching candidates `Invalidated`.
//! - **Transparent cold JIT fallback**: any cache miss records a typed `PreSignMissReason` and
//!   falls back cleanly to synchronous/remote signing without skipping any financial/risk check.

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Utc};
use dashmap::DashMap;
use parking_lot::Mutex;
use rust_decimal::Decimal;
use uuid::Uuid;

use crate::domain::orders::{CanonicalOrderPayload, VenueOrderType};
use crate::domain::secrets::REDACTED_MASK;
use crate::error::BotError;
use crate::math::units::{Bytes32, EvmAddress, OrderSide, TokenId};
use crate::signing::eip712::{LocalEoaSigner, PrecomputedExchangeDomain};
use crate::signing::erc7739::sign_order_local_erc7739;

/// Explicit lifecycle state for every pre-signed order candidate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreSignState {
    Prepared,
    Available,
    Claimed,
    Dispatched,
    Consumed,
    Invalidated,
    Expired,
    Uncertain,
}

/// Reason recorded when hot-path order submission cannot use a pre-signed candidate and falls back to JIT.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreSignMissReason {
    EmptySlot,
    ExpiredTtl,
    InvalidatedCandidate,
    CapacityExhausted,
}

/// Exact composite key binding economic terms AND live authority revisions.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PreSignKey {
    pub canonical_account_id: Uuid,
    pub grant_id: Uuid,
    pub grant_revision: u64,
    pub owner_epoch: u64,
    pub stop_generation: u64,
    pub task_id: String,
    pub task_revision: u64,
    pub chain_id: u64,
    pub exchange_address: EvmAddress,
    pub domain_version: String,
    pub token_id: TokenId,
    pub side: OrderSide,
    pub maker: EvmAddress,
    pub signer: EvmAddress,
    pub maker_amount_micro: u64,
    pub taker_amount_micro: u64,
    pub order_type: VenueOrderType,
    pub post_only: bool,
    pub builder_bytes32: Bytes32,
    pub tick_size: Decimal,
}

/// Claimed pre-signed order ready for L2 HMAC wire serialization and single-attempt `POST /order`.
#[derive(Clone)]
pub struct ClaimedPreSignedOrder {
    pub candidate_id: u64,
    pub payload: CanonicalOrderPayload,
    signature_hex: String,
}

impl ClaimedPreSignedOrder {
    #[inline]
    pub fn signature_hex(&self) -> &str {
        &self.signature_hex
    }
}

impl fmt::Debug for ClaimedPreSignedOrder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClaimedPreSignedOrder")
            .field("candidate_id", &self.candidate_id)
            .field("salt", &self.payload.salt)
            .field("token_id", &self.payload.token_id)
            .field("signature", &REDACTED_MASK)
            .finish()
    }
}

struct StoredCandidate {
    candidate_id: u64,
    state: PreSignState,
    payload: CanonicalOrderPayload,
    signature_hex: String,
}

/// Telemetry counters for the pre-signing engine.
#[derive(Default)]
pub struct PreSignMetrics {
    pub prepared_total: AtomicU64,
    pub hits_total: AtomicU64,
    pub misses_total: AtomicU64,
    pub invalidated_total: AtomicU64,
    pub expired_total: AtomicU64,
    pub uncertain_total: AtomicU64,
    pub jit_fallbacks_total: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreSignMetricsSnapshot {
    pub prepared_total: u64,
    pub hits_total: u64,
    pub misses_total: u64,
    pub invalidated_total: u64,
    pub expired_total: u64,
    pub uncertain_total: u64,
    pub jit_fallbacks_total: u64,
}

/// Bounded, multi-tenant authority-aware order pre-signing pool.
pub struct PreSignPool {
    max_per_key: usize,
    max_keys: usize,
    next_candidate_id: AtomicU64,
    next_salt: AtomicU64,
    domains: DashMap<(u64, EvmAddress, String), PrecomputedExchangeDomain>,
    buckets: DashMap<PreSignKey, Mutex<VecDeque<StoredCandidate>>>,
    in_flight: DashMap<u64, PreSignState>,
    metrics: PreSignMetrics,
}

impl PreSignPool {
    pub fn new(max_per_key: usize, max_keys: usize, initial_salt_ms: u64) -> Self {
        Self {
            max_per_key: max_per_key.clamp(1, 16),
            max_keys: max_keys.clamp(16, 16_384),
            next_candidate_id: AtomicU64::new(1),
            next_salt: AtomicU64::new(initial_salt_ms),
            domains: DashMap::new(),
            buckets: DashMap::new(),
            in_flight: DashMap::new(),
            metrics: PreSignMetrics::default(),
        }
    }

    /// Monotonically allocate a strictly increasing integer `salt`.
    #[inline]
    pub fn allocate_salt(&self, floor_ms: u64) -> u64 {
        let mut current = self.next_salt.load(Ordering::Relaxed);
        loop {
            let candidate = current.max(floor_ms) + 1;
            match self.next_salt.compare_exchange_weak(
                current,
                candidate,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return candidate,
                Err(actual) => current = actual,
            }
        }
    }

    /// Fetch or compute cached EIP-712 / ERC-7739 domain constants for `(chain_id, exchange, version)`.
    pub fn domain_for(
        &self,
        chain_id: u64,
        exchange: EvmAddress,
        version: &str,
    ) -> PrecomputedExchangeDomain {
        let key = (chain_id, exchange, version.to_owned());
        if let Some(existing) = self.domains.get(&key) {
            return *existing;
        }
        let computed = PrecomputedExchangeDomain::new(chain_id, exchange, version);
        self.domains.insert(key, computed);
        computed
    }

    /// Pre-sign and stage one exact candidate in `Available` state.
    pub fn pre_sign_local(
        &self,
        signer: &LocalEoaSigner,
        key: PreSignKey,
        price_limit: Decimal,
        now_ms: u64,
        order_expires_at: DateTime<Utc>,
    ) -> Result<u64, BotError> {
        if self.buckets.len() >= self.max_keys && !self.buckets.contains_key(&key) {
            return Err(BotError::Signer(
                "presign_pool_key_capacity_reached".to_owned(),
            ));
        }
        let salt = self.allocate_salt(now_ms);
        let payload = CanonicalOrderPayload {
            venue_id: "polymarket".to_owned(),
            chain_id: key.chain_id,
            exchange_address: key.exchange_address,
            domain_version: key.domain_version.clone(),
            token_id: key.token_id.clone(),
            side: key.side,
            maker: key.maker,
            signer: key.signer,
            maker_amount_micro: key.maker_amount_micro,
            taker_amount_micro: key.taker_amount_micro,
            signature_type: 3,
            salt,
            timestamp_ms: now_ms,
            expiration_unix: 0,
            order_type: key.order_type,
            post_only: key.post_only,
            metadata_bytes32: Bytes32::ZERO,
            builder_bytes32: key.builder_bytes32,
            price_limit,
            order_expires_at,
        };
        let domain = self.domain_for(key.chain_id, key.exchange_address, &key.domain_version);
        let signature_hex = sign_order_local_erc7739(signer, &domain, &payload)?;
        let candidate_id = self.next_candidate_id.fetch_add(1, Ordering::Relaxed);
        let stored = StoredCandidate {
            candidate_id,
            state: PreSignState::Available,
            payload,
            signature_hex,
        };

        let entry = self
            .buckets
            .entry(key)
            .or_insert_with(|| Mutex::new(VecDeque::with_capacity(self.max_per_key)));
        let mut queue = entry.lock();
        while queue.len() >= self.max_per_key {
            if queue.pop_front().is_some() {
                self.metrics.expired_total.fetch_add(1, Ordering::Relaxed);
            }
        }
        queue.push_back(stored);
        self.metrics.prepared_total.fetch_add(1, Ordering::Relaxed);
        Ok(candidate_id)
    }

    /// Atomically claim a fresh `Available` pre-signed candidate matching `key` 100%, or return
    /// `Err(PreSignMissReason)` in `< 500 ns` so the caller can invoke cold JIT signing.
    pub fn try_claim(
        &self,
        key: &PreSignKey,
        now: DateTime<Utc>,
    ) -> Result<ClaimedPreSignedOrder, PreSignMissReason> {
        let Some(bucket) = self.buckets.get(key) else {
            self.metrics.misses_total.fetch_add(1, Ordering::Relaxed);
            return Err(PreSignMissReason::EmptySlot);
        };
        let mut queue = bucket.lock();
        let mut saw_expired = false;
        let mut saw_invalid = false;
        while let Some(mut item) = queue.pop_front() {
            if item.state != PreSignState::Available {
                saw_invalid = true;
                continue;
            }
            if now >= item.payload.order_expires_at {
                saw_expired = true;
                self.metrics.expired_total.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            item.state = PreSignState::Claimed;
            self.in_flight
                .insert(item.candidate_id, PreSignState::Claimed);
            self.metrics.hits_total.fetch_add(1, Ordering::Relaxed);
            return Ok(ClaimedPreSignedOrder {
                candidate_id: item.candidate_id,
                payload: item.payload,
                signature_hex: item.signature_hex,
            });
        }
        self.metrics.misses_total.fetch_add(1, Ordering::Relaxed);
        if saw_expired {
            Err(PreSignMissReason::ExpiredTtl)
        } else if saw_invalid {
            Err(PreSignMissReason::InvalidatedCandidate)
        } else {
            Err(PreSignMissReason::EmptySlot)
        }
    }

    /// Claim from pool on exact hit, or immediately sign cold JIT using cached domain constants.
    pub fn claim_or_sign_local(
        &self,
        signer: &LocalEoaSigner,
        key: &PreSignKey,
        price_limit: Decimal,
        now: DateTime<Utc>,
        now_ms: u64,
        order_expires_at: DateTime<Utc>,
    ) -> Result<(ClaimedPreSignedOrder, bool), BotError> {
        if let Ok(hit) = self.try_claim(key, now) {
            return Ok((hit, true));
        }
        self.metrics
            .jit_fallbacks_total
            .fetch_add(1, Ordering::Relaxed);
        let salt = self.allocate_salt(now_ms);
        let payload = CanonicalOrderPayload {
            venue_id: "polymarket".to_owned(),
            chain_id: key.chain_id,
            exchange_address: key.exchange_address,
            domain_version: key.domain_version.clone(),
            token_id: key.token_id.clone(),
            side: key.side,
            maker: key.maker,
            signer: key.signer,
            maker_amount_micro: key.maker_amount_micro,
            taker_amount_micro: key.taker_amount_micro,
            signature_type: 3,
            salt,
            timestamp_ms: now_ms,
            expiration_unix: 0,
            order_type: key.order_type,
            post_only: key.post_only,
            metadata_bytes32: Bytes32::ZERO,
            builder_bytes32: key.builder_bytes32,
            price_limit,
            order_expires_at,
        };
        let domain = self.domain_for(key.chain_id, key.exchange_address, &key.domain_version);
        let signature_hex = sign_order_local_erc7739(signer, &domain, &payload)?;
        let candidate_id = self.next_candidate_id.fetch_add(1, Ordering::Relaxed);
        self.in_flight.insert(candidate_id, PreSignState::Claimed);
        Ok((
            ClaimedPreSignedOrder {
                candidate_id,
                payload,
                signature_hex,
            },
            false,
        ))
    }

    pub fn mark_dispatched(&self, candidate_id: u64) {
        self.in_flight
            .insert(candidate_id, PreSignState::Dispatched);
    }

    pub fn mark_consumed(&self, candidate_id: u64) {
        self.in_flight.remove(&candidate_id);
    }

    /// Record ambiguous transport failure (`Uncertain`) — candidate salt is retired and never reused.
    pub fn mark_uncertain(&self, candidate_id: u64) {
        self.in_flight.insert(candidate_id, PreSignState::Uncertain);
        self.metrics.uncertain_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Immediately invalidate all cached candidates for `token_id` (e.g. on `tick_size_change` or `market_resolved`).
    pub fn invalidate_token(&self, token_id: &TokenId) -> u64 {
        let mut count = 0u64;
        for entry in self.buckets.iter() {
            if &entry.key().token_id == token_id {
                let mut q = entry.value().lock();
                count += q.len() as u64;
                q.clear();
            }
        }
        self.metrics
            .invalidated_total
            .fetch_add(count, Ordering::Relaxed);
        count
    }

    /// Immediately invalidate all cached candidates for `canonical_account_id` (grant revoke, stop, epoch change).
    pub fn invalidate_account(&self, canonical_account_id: Uuid) -> u64 {
        let mut count = 0u64;
        for entry in self.buckets.iter() {
            if entry.key().canonical_account_id == canonical_account_id {
                let mut q = entry.value().lock();
                count += q.len() as u64;
                q.clear();
            }
        }
        self.metrics
            .invalidated_total
            .fetch_add(count, Ordering::Relaxed);
        count
    }

    /// Immediately invalidate all cached candidates for `task_id` (task config update, pause, delete).
    pub fn invalidate_task(&self, task_id: &str) -> u64 {
        let mut count = 0u64;
        for entry in self.buckets.iter() {
            if entry.key().task_id == task_id {
                let mut q = entry.value().lock();
                count += q.len() as u64;
                q.clear();
            }
        }
        self.metrics
            .invalidated_total
            .fetch_add(count, Ordering::Relaxed);
        count
    }

    pub fn metrics_snapshot(&self) -> PreSignMetricsSnapshot {
        PreSignMetricsSnapshot {
            prepared_total: self.metrics.prepared_total.load(Ordering::Relaxed),
            hits_total: self.metrics.hits_total.load(Ordering::Relaxed),
            misses_total: self.metrics.misses_total.load(Ordering::Relaxed),
            invalidated_total: self.metrics.invalidated_total.load(Ordering::Relaxed),
            expired_total: self.metrics.expired_total.load(Ordering::Relaxed),
            uncertain_total: self.metrics.uncertain_total.load(Ordering::Relaxed),
            jit_fallbacks_total: self.metrics.jit_fallbacks_total.load(Ordering::Relaxed),
        }
    }
}
