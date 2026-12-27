//! Bounded Infura log recovery planning and append-only `ProviderRevisionLedger` (`PROVISIONAL -> CONFIRMED | RETRACTED`).

use std::collections::{HashMap, VecDeque};

use serde::{Deserialize, Serialize};

use crate::error::BotError;

/// Fills remembered for revision checks. The oldest is forgotten first; a repeat that old is
/// still refused by the mined-log journal and by the durable order intent.
const MAX_TRACKED_FILLS: usize = 65_536;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderFinality {
    Provisional,
    Confirmed,
    Retracted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderRevisionRecord {
    pub source_id: String,
    pub revision: u64,
    pub finality: ProviderFinality,
    pub has_authoritative_receipt: bool,
    pub correction_reason: Option<&'static str>,
}

/// Append-only provider revision state machine for providers that report a fill before it is mined:
/// - Only `revision == 1` enters fresh callback routing (`should_route_fresh_callback == true`).
/// - `Confirmed` -> `Provisional` downgrades are strictly rejected (`confirmed_fill_downgrade_rejected`).
/// - `Confirmed` deliveries require `has_authoritative_receipt == true`.
/// - `Retracted` is terminal and never triggers automatic inverse unwind orders.
#[derive(Default)]
pub struct ProviderRevisionLedger {
    latest: HashMap<String, ProviderRevisionRecord>,
    arrival: VecDeque<String>,
}

impl ProviderRevisionLedger {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn observe(
        &mut self,
        source_id: impl Into<String>,
        finality: ProviderFinality,
        has_authoritative_receipt: bool,
    ) -> Result<(ProviderRevisionRecord, bool), BotError> {
        let source_id = source_id.into();
        if finality == ProviderFinality::Confirmed && !has_authoritative_receipt {
            return Err(BotError::Storage(
                "confirmed_provider_delivery_requires_receipt".to_owned(),
            ));
        }

        match self.latest.get(&source_id) {
            None => {
                let rec = ProviderRevisionRecord {
                    source_id: source_id.clone(),
                    revision: 1,
                    finality,
                    has_authoritative_receipt,
                    correction_reason: None,
                };
                if self.arrival.len() >= MAX_TRACKED_FILLS
                    && let Some(oldest) = self.arrival.pop_front()
                {
                    self.latest.remove(&oldest);
                }
                self.arrival.push_back(source_id.clone());
                self.latest.insert(source_id, rec.clone());
                let route = finality != ProviderFinality::Retracted;
                Ok((rec, route))
            }
            Some(prev) => {
                if prev.finality == ProviderFinality::Confirmed
                    && finality == ProviderFinality::Provisional
                {
                    return Err(BotError::Storage(
                        "confirmed_fill_downgrade_rejected".to_owned(),
                    ));
                }
                if prev.finality == ProviderFinality::Retracted {
                    return Err(BotError::Storage(
                        "retracted_fill_transition_rejected".to_owned(),
                    ));
                }
                let reason = match (prev.finality, finality) {
                    (ProviderFinality::Provisional, ProviderFinality::Confirmed) => {
                        Some("preconfirmation_estimate_replaced_by_confirmed")
                    }
                    (_, ProviderFinality::Retracted) => Some("provisional_retracted"),
                    _ => None,
                };
                let rec = ProviderRevisionRecord {
                    source_id: source_id.clone(),
                    revision: prev.revision + 1,
                    finality,
                    has_authoritative_receipt,
                    correction_reason: reason,
                };
                self.latest.insert(source_id, rec.clone());
                // Only `revision == 1` routes fresh copy callbacks (`revision != 1` is evidence-only)!
                Ok((rec, false))
            }
        }
    }
}

/// Bounded block-range recovery planner (`BoundedLogRecovery` over Alchemy/Infura `eth_getLogs`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryBlockWindow {
    pub from_block: u64,
    pub to_block: u64,
}

pub fn plan_bounded_log_recovery(
    last_checkpoint_block: u64,
    current_head_block: u64,
    overlap_blocks: u64,
    maximum_gap_blocks: u64,
    max_chunk_blocks: u64,
) -> Result<Vec<RecoveryBlockWindow>, BotError> {
    if current_head_block < last_checkpoint_block {
        return Ok(Vec::new());
    }
    let gap = current_head_block - last_checkpoint_block;
    if gap > maximum_gap_blocks {
        return Err(BotError::Storage("gap_exceeds_limit".to_owned()));
    }
    let start = last_checkpoint_block.saturating_sub(overlap_blocks);
    let step = max_chunk_blocks.max(1);
    let mut windows = Vec::new();
    let mut cur = start;
    while cur <= current_head_block {
        let end = (cur + step - 1).min(current_head_block);
        windows.push(RecoveryBlockWindow {
            from_block: cur,
            to_block: end,
        });
        cur = end + 1;
    }
    Ok(windows)
}
