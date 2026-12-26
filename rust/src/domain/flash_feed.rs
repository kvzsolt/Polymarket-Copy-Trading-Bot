//! Availability of the pre-confirmation (Flash) feed, shared by detection and task policy.

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

/// The feed grant expires at least hourly and forces a reconnect. Within this window the feed
/// still counts as available, so a routine reconnect does not pause Flash tasks.
const RECONNECT_GRACE_MS: i64 = 10_000;

/// Lock-free feed state: written by the feed session, read on every policy decision.
#[derive(Debug)]
pub struct FlashFeedHealth {
    live: AtomicBool,
    lost_at_ms: AtomicI64,
}

impl Default for FlashFeedHealth {
    fn default() -> Self {
        Self {
            live: AtomicBool::new(false),
            lost_at_ms: AtomicI64::new(i64::MIN),
        }
    }
}

impl FlashFeedHealth {
    /// Record that every subscription is acknowledged and the provider reports live data.
    /// Returns whether this changed the state.
    pub fn mark_live(&self) -> bool {
        !self.live.swap(true, Ordering::AcqRel)
    }

    /// Record a lost or degraded feed. Repeated calls keep the time of the first loss.
    /// Returns whether this changed the state.
    pub fn mark_lost(&self, now_ms: i64) -> bool {
        let was_live = self.live.swap(false, Ordering::AcqRel);
        if was_live {
            self.lost_at_ms.store(now_ms, Ordering::Release);
        }
        was_live
    }

    /// Return whether Flash tasks may rely on pending fills at `now_ms` (unix milliseconds).
    #[must_use]
    pub fn is_available(&self, now_ms: i64) -> bool {
        self.live.load(Ordering::Acquire)
            || now_ms.saturating_sub(self.lost_at_ms.load(Ordering::Acquire)) < RECONNECT_GRACE_MS
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn availability_follows_the_feed_with_a_short_reconnect_grace() {
        let feed = FlashFeedHealth::default();
        assert!(!feed.is_available(1_000), "never connected");
        feed.mark_live();
        assert!(feed.is_available(1_000));
        feed.mark_lost(1_000);
        feed.mark_lost(9_000);
        assert!(feed.is_available(10_999), "routine reconnect");
        assert!(
            !feed.is_available(11_000),
            "outage counted from the first loss"
        );
    }
}
