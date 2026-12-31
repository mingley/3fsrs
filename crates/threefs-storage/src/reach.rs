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
//! That test does not leave the host. If two servers cannot reach each other but
//! both reach the managers, neither gives up. So a target that passes its own
//! test also asks the other members. If one gives no answer for half as long
//! again, which leaves it time to find a fault of its own, this server
//! complains to the managers with every heartbeat. They pick one of the two and
//! tell its server, which then gives up that target in the same way.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use threefs_core::{ChainId, ChainVersion, TargetId};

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

/// How one target sees the other members of its chain.
pub(crate) struct Neighbours {
    limit: Duration,
    members: Mutex<BTreeMap<TargetId, Reach>>,
    unreachable: Mutex<Vec<(TargetId, At)>>,
    order: Mutex<Option<At>>,
}

impl Neighbours {
    /// `limit` is that of the target's own test.
    pub fn new(limit: Duration) -> Self {
        Self {
            limit: limit + limit / 2,
            members: Mutex::default(),
            unreachable: Mutex::default(),
            order: Mutex::default(),
        }
    }

    /// Note who has just answered under this chain version.
    pub fn update(&self, now: u64, at: At, answers: &[(TargetId, bool)]) {
        let mut members = self.members.lock().unwrap();
        members.retain(|target, _| answers.iter().any(|(other, _)| other == target));
        let mut lost = Vec::new();
        for &(target, answered) in answers {
            let member = members
                .entry(target)
                .or_insert_with(|| Reach::new(self.limit));
            if answered {
                member.reset();
            } else if member.failed(now, at) {
                lost.push((target, at));
            }
        }
        *self.unreachable.lock().unwrap() = lost;
    }

    pub fn unreachable(&self) -> Vec<(TargetId, At)> {
        self.unreachable.lock().unwrap().clone()
    }

    /// The managers want this target to leave.
    pub fn order(&self, at: At) {
        *self.order.lock().unwrap() = Some(at);
    }

    pub fn ordered(&self) -> Option<At> {
        *self.order.lock().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_neighbour_counts_as_unreachable_after_a_longer_time() {
        let neighbours = Neighbours::new(Duration::from_micros(100));
        let at = (ChainId(1), ChainVersion(1));
        let (a, b) = (TargetId(1), TargetId(2));
        for now in (0..=150).step_by(50) {
            assert_eq!(neighbours.unreachable(), []);
            neighbours.update(now, at, &[(a, false), (b, now != 100)]);
        }
        assert_eq!(neighbours.unreachable(), [(a, at)]);
        neighbours.update(200, at, &[(a, true), (b, true)]);
        assert_eq!(neighbours.unreachable(), []);
    }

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
