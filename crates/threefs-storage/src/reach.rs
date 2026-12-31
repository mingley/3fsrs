//! Decides when a target no longer takes part in replication although its
//! server still renews the lease. The managers keep such a target in its
//! chain, and every write of that chain waits for it.
//!
//! Its neighbours see only that no answer comes. They cannot tell whether
//! this server hangs, the one behind it, or the network between them. If they
//! drew conclusions, a chain could shed its healthy members and keep the bad
//! one. So each server tests itself. It sends its own peer port the requests
//! that a neighbour would send, and gives up a target that does not answer
//! them. Giving up is always safe, because the target stops first.
//!
//! The test does not leave the host. If two servers cannot reach each other
//! but both reach the managers, neither gives up, and the chain stays blocked.
//! Only the managers could decide which of them has to go.

use std::sync::Mutex;
use std::time::Duration;

use threefs_core::{ChainId, ChainVersion};

type At = (ChainId, ChainVersion);

#[derive(Default)]
struct State {
    /// What the failures below are about.
    at: Option<At>,
    looked: u64,
    failing: u64,
}

pub(crate) struct Reach {
    limit: u64,
    state: Mutex<State>,
}

impl Reach {
    pub fn new(limit: Duration) -> Self {
        Self {
            limit: u64::try_from(limit.as_micros()).unwrap_or(u64::MAX),
            state: Mutex::default(),
        }
    }

    /// How long to wait for an answer, and between two tests.
    pub fn interval(limit: Duration) -> Duration {
        (limit / 4).max(Duration::from_millis(1))
    }

    /// The target answered, or nobody waits for it.
    pub fn reset(&self) {
        *self.state.lock().unwrap() = State::default();
    }

    /// Note a failed test. Returns whether the target failed for so long in
    /// the same chain version that it has to go.
    pub fn failed(&self, now: u64, at: At) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.at != Some(at) {
            *state = State {
                at: Some(at),
                looked: now,
                failing: 0,
            };
            return false;
        }
        // The whole process may have been paused in between.
        let passed = now.saturating_sub(state.looked).min(self.limit / 2);
        state.looked = now;
        state.failing += passed;
        state.failing >= self.limit
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_lasting_failure_in_one_chain_version_counts() {
        let reach = Reach::new(Duration::from_micros(100));
        let at = |version| (ChainId(1), ChainVersion(version));
        assert!(!reach.failed(1000, at(1)));
        assert!(!reach.failed(1050, at(1)));
        reach.reset();
        assert!(!reach.failed(1100, at(1)));
        // One pause of any length is not enough.
        assert!(!reach.failed(9000, at(1)));
        assert!(!reach.failed(9049, at(1)));
        assert!(!reach.failed(9050, at(2)), "a new version starts over");
        assert!(!reach.failed(9100, at(2)));
        assert!(reach.failed(9150, at(2)));
        assert!(reach.failed(9151, at(2)), "until it is reset");
    }
}
