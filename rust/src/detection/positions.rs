//! Keeps the fills of one leader position in the order the leader made them.
//!
//! A SELL waits for a balance proof while a BUY needs none, so a later BUY could overtake it: a
//! full exit would then also sell what the follower bought after it. A second pending SELL has
//! a different problem: the chain still shows the balance from before the first one. In both
//! cases the later fill is left to its mined twin, which arrives in block order.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::detection::bravado::LeaderFill;
use crate::detection::order_filled::OnchainTradeSignal;
use crate::math::units::{Bytes32, EvmAddress, OrderSide};

/// A pending fill without any outcome for this long no longer blocks its position. The feed
/// reports the outcome of a settlement within seconds; this only covers a lost frame.
const UNRESOLVED_LIMIT: Duration = Duration::from_secs(120);
/// Failed settlements remembered, oldest forgotten first. A late frame follows within seconds.
const MAX_FAILED_SETTLEMENTS: usize = 4_096;

type PositionKey = (EvmAddress, String);
/// Settlement hash and order hash.
type FillKey = (String, Bytes32);

/// What the tracker needs to know about a fill.
#[derive(Debug, Clone, Copy)]
pub struct FillRef<'a> {
    pub leader: EvmAddress,
    pub token_id: &'a str,
    pub tx_hash: &'a str,
    pub order_hash: Bytes32,
    pub side: OrderSide,
}

impl<'a> FillRef<'a> {
    #[must_use]
    pub fn of_signal(signal: &'a OnchainTradeSignal) -> Option<Self> {
        Some(Self {
            leader: signal.leader_wallet,
            token_id: &signal.token_id,
            tx_hash: &signal.tx_hash,
            order_hash: signal.order_hash?,
            side: signal.side,
        })
    }

    fn position(&self) -> PositionKey {
        (self.leader, self.token_id.to_owned())
    }

    fn key(&self) -> FillKey {
        (self.tx_hash.to_owned(), self.order_hash)
    }
}

impl<'a> From<&'a LeaderFill> for FillRef<'a> {
    fn from(fill: &'a LeaderFill) -> Self {
        Self {
            leader: fill.leader,
            token_id: &fill.token_id,
            tx_hash: &fill.tx_hash,
            order_hash: fill.order_hash,
            side: fill.side(),
        }
    }
}

struct PendingFill {
    side: OrderSide,
    copied: bool,
    /// A later fill of the position is already mined, so this proof came too late.
    overtaken: bool,
    seen: Instant,
}

impl PendingFill {
    fn new(side: OrderSide, copied: bool) -> Self {
        Self {
            side,
            copied,
            overtaken: false,
            seen: Instant::now(),
        }
    }

    fn is_waiting_sell(&self) -> bool {
        self.side == OrderSide::Sell && !self.copied
    }
}

#[derive(Default)]
struct Position {
    /// Mined SELLs seen but not yet handed to the copy worker.
    held: usize,
    pending: HashMap<FillKey, PendingFill>,
    /// Newest block with a fill of the position, and when that fill was reported.
    mined: Option<(u64, Instant)>,
}

impl Position {
    fn note_block(&mut self, block: u64) {
        let newest = self.mined.map_or(block, |(known, _)| known.max(block));
        self.mined = Some((newest, Instant::now()));
    }
}

#[derive(Default)]
struct Positions {
    open: HashMap<PositionKey, Position>,
    failed: HashSet<String>,
    failed_arrival: VecDeque<String>,
}

impl Positions {
    fn tidy(&mut self) {
        self.open.retain(|_, position| {
            position
                .pending
                .retain(|_, fill| fill.seen.elapsed() < UNRESOLVED_LIMIT);
            position.mined = position
                .mined
                .filter(|(_, reported)| reported.elapsed() < UNRESOLVED_LIMIT);
            position.held > 0 || !position.pending.is_empty() || position.mined.is_some()
        });
    }
}

/// Shared by the feed reader, the mined worker, the Polygon log stream and the copy worker.
#[derive(Clone, Default)]
pub struct PositionOrder(Arc<Mutex<Positions>>);

impl PositionOrder {
    /// Register a pending fill and return whether it may be copied before it is mined. A SELL
    /// additionally needs [`Self::confirm_sell`] once its size is proven.
    #[must_use]
    pub fn admit_pending(&self, fill: &FillRef<'_>) -> bool {
        let mut positions = self.0.lock();
        positions.tidy();
        if positions.failed.contains(fill.tx_hash) {
            return false;
        }
        let position = positions.open.entry(fill.position()).or_default();
        let in_order = position.held == 0
            && match fill.side {
                OrderSide::Buy => !position.pending.values().any(PendingFill::is_waiting_sell),
                OrderSide::Sell => position.pending.is_empty(),
            };
        let copied = in_order && fill.side == OrderSide::Buy;
        position
            .pending
            .entry(fill.key())
            .or_insert_with(|| PendingFill::new(fill.side, copied));
        in_order
    }

    /// Return whether a pending SELL proven at `block` is still the next fill of its position,
    /// and count it as copied if so. A node that trails the feed proves a balance from before
    /// the last mined fill, which says nothing about this one.
    #[must_use]
    pub fn confirm_sell(&self, fill: &FillRef<'_>, block: u64) -> bool {
        let mut positions = self.0.lock();
        positions
            .open
            .get_mut(&fill.position())
            .filter(|position| position.mined.is_none_or(|(mined, _)| mined <= block))
            .and_then(|position| position.pending.get_mut(&fill.key()))
            .filter(|pending| !pending.overtaken)
            .map(|pending| pending.copied = true)
            .is_some()
    }

    /// Leave a fill to its mined twin, and later pending fills of the position with it.
    pub fn defer(&self, fill: &FillRef<'_>) {
        let mut positions = self.0.lock();
        let position = positions.open.entry(fill.position()).or_default();
        position
            .pending
            .entry(fill.key())
            .or_insert_with(|| PendingFill::new(fill.side, false))
            .copied = false;
    }

    /// Record that another source already delivered a mined fill. It says nothing new about the
    /// order of the position, so a later SELL whose proof is under way stays valid.
    pub fn repeated(&self, fill: &FillRef<'_>, block: u64) {
        let mut positions = self.0.lock();
        if let Some(position) = positions.open.get_mut(&fill.position()) {
            position.pending.remove(&fill.key());
            position.note_block(block);
        }
        positions.tidy();
    }

    /// Record that a fill is mined in `block`. For a SELL that was not copied yet the returned hold keeps
    /// pending fills of the position back; drop it after handing over the mined signal.
    #[must_use]
    pub fn mined(&self, fill: &FillRef<'_>, block: u64) -> Option<SellHold> {
        let mut positions = self.0.lock();
        let key = fill.position();
        let position = positions.open.entry(key.clone()).or_default();
        position.note_block(block);
        let copied = position
            .pending
            .remove(&fill.key())
            .is_some_and(|pending| pending.copied);
        for pending in position.pending.values_mut() {
            pending.overtaken |= pending.is_waiting_sell();
        }
        if fill.side == OrderSide::Sell && !copied {
            position.held += 1;
            return Some(SellHold {
                positions: self.clone(),
                key,
            });
        }
        positions.tidy();
        None
    }

    /// Whether the settlement is known to have failed, so nothing may be copied from it.
    #[must_use]
    pub fn has_failed(&self, tx_hash: &str) -> bool {
        self.0.lock().failed.contains(tx_hash)
    }

    /// Forget the pending fills of a settlement that failed, and refuse late ones.
    pub fn settlement_failed(&self, tx_hash: &str) {
        let mut positions = self.0.lock();
        for position in positions.open.values_mut() {
            position.pending.retain(|(tx, _), _| tx != tx_hash);
        }
        if positions.failed.insert(tx_hash.to_owned()) {
            positions.failed_arrival.push_back(tx_hash.to_owned());
        }
        if positions.failed_arrival.len() > MAX_FAILED_SETTLEMENTS
            && let Some(oldest) = positions.failed_arrival.pop_front()
        {
            positions.failed.remove(&oldest);
        }
        positions.tidy();
    }
}

/// Keeps a position closed for pending fills until a mined SELL reached the copy worker.
pub struct SellHold {
    positions: PositionOrder,
    key: PositionKey,
}

impl Drop for SellHold {
    fn drop(&mut self) {
        let mut positions = self.positions.0.lock();
        if let Some(position) = positions.open.get_mut(&self.key) {
            position.held = position.held.saturating_sub(1);
        }
        positions.tidy();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fill(tx_hash: &'static str, side: OrderSide) -> FillRef<'static> {
        FillRef {
            leader: EvmAddress::ZERO,
            token_id: "1",
            tx_hash,
            order_hash: Bytes32::from_bytes([0xaa; 32]),
            side,
        }
    }

    #[test]
    fn a_buy_waits_for_an_earlier_sell_of_the_same_position_only() {
        let order = PositionOrder::default();
        let sell = fill("a", OrderSide::Sell);
        assert!(order.admit_pending(&sell));
        assert!(!order.admit_pending(&fill("b", OrderSide::Buy)));
        let elsewhere = FillRef {
            token_id: "2",
            ..fill("c", OrderSide::Buy)
        };
        assert!(order.admit_pending(&elsewhere), "unrelated position");
        assert!(order.confirm_sell(&sell, 7));
        assert!(order.admit_pending(&fill("d", OrderSide::Buy)));
    }

    #[test]
    fn a_mined_sell_blocks_pending_fills_until_it_is_handed_over() {
        let order = PositionOrder::default();
        let hold = order.mined(&fill("a", OrderSide::Sell), 7);
        assert!(!order.admit_pending(&fill("b", OrderSide::Buy)));
        drop(hold);
        assert!(order.admit_pending(&fill("c", OrderSide::Buy)));
        assert!(order.mined(&fill("c", OrderSide::Buy), 7).is_none());
    }

    #[test]
    fn a_second_sell_and_an_overtaken_sell_are_left_to_the_mined_fill() {
        let order = PositionOrder::default();
        let (first, second) = (fill("a", OrderSide::Sell), fill("b", OrderSide::Sell));
        assert!(order.admit_pending(&first));
        assert!(!order.admit_pending(&second), "same pre-sale balance");
        assert!(order.mined(&fill("c", OrderSide::Buy), 7).is_none());
        assert!(
            !order.confirm_sell(&first, 7),
            "a later fill is already mined"
        );
    }

    #[test]
    fn a_repeated_mined_fill_does_not_invalidate_a_later_sell() {
        let order = PositionOrder::default();
        let sell = fill("b", OrderSide::Sell);
        assert!(order.mined(&fill("a", OrderSide::Buy), 7).is_none());
        assert!(order.admit_pending(&sell));
        order.repeated(&fill("a", OrderSide::Buy), 7);
        assert!(order.confirm_sell(&sell, 7));
    }

    #[test]
    fn a_balance_from_before_the_last_mined_fill_proves_nothing() {
        let order = PositionOrder::default();
        let sell = fill("b", OrderSide::Sell);
        assert!(order.mined(&fill("a", OrderSide::Buy), 8).is_none());
        assert!(order.admit_pending(&sell));
        assert!(!order.confirm_sell(&sell, 7), "the node trails the feed");
        assert!(order.confirm_sell(&sell, 8));
    }

    #[test]
    fn a_failed_settlement_cancels_its_proof_and_frees_the_position() {
        let order = PositionOrder::default();
        let sell = fill("a", OrderSide::Sell);
        assert!(order.admit_pending(&sell));
        order.settlement_failed("a");
        assert!(!order.confirm_sell(&sell, 7));
        assert!(!order.admit_pending(&sell), "late replay");
        assert!(order.admit_pending(&fill("b", OrderSide::Sell)));
    }
}
