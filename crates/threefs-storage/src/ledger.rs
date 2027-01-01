//! What a disk did wrong without failing completely, and when that is enough.
//!
//! * **One chunk is damaged** if its bytes fail their checksum, or if the disk
//!   reports an error for them. Both mean the same: this replica lost the bytes
//!   and the others still have them. Clients read elsewhere, and the chunk is
//!   repaired. So one bad sector never costs the whole disk.
//! * **The disk has to go** once this happened to [`MAX_DAMAGED`] different
//!   chunks within an hour, because the next ones are then only a matter of
//!   time. It also has to go after the first write that fails for any reason
//!   but a lack of space, such as `EIO` or a file system that turned read-only.
//!   A write cannot go around a replica as a read can.
//! * **After an operator brought back a disk that left for its damage**, damage from
//!   before does not count. Nobody knows how much of it there is until a whole
//!   scrub has passed, which begins at once. So up to then,
//!   the first time that a chunk is found damaged says nothing about the disk now.
//!   The second time does, as the chunk was written again in between. Without this
//!   rule a disk with many old damaged chunks would leave again after every
//!   [`MAX_DAMAGED`] of them. Failed writes count at once. A disk that left for
//!   another reason, or that nobody scrubs, gets no such time.
//! * The last serving replica stays, as it is better than none. A failed sync is
//!   the exception, see `health.rs`. After one, not even good reads prove
//!   anything about what is stored.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use threefs_core::{ChunkId, StatusCode, ThreeFsError};
use threefs_proto::MessagePacket;
use tokio::sync::Notify;

use crate::server::ChunkCounters;
use crate::wire::Request;

/// Different damaged chunks within [`WINDOW`] that a disk may have.
const MAX_DAMAGED: usize = 16;
/// In microseconds, about an hour.
const WINDOW: u64 = 3_600_000_000;
/// Chunks to look at. A scrub finds the ones that do not fit.
const MAX_SUSPECTS: usize = 1024;

#[derive(Default)]
struct State {
    /// Reading them failed, but nobody has looked why.
    suspects: BTreeSet<ChunkId>,
    /// Damaged, and the last attempt to restore them failed.
    open: BTreeSet<ChunkId>,
    /// Where the scrub continues.
    cursor: Option<ChunkId>,
    /// When a chunk was last seen damaged.
    damaged: BTreeMap<ChunkId, u64>,
    /// Set from the return of the disk until a whole scrub passed: the chunks
    /// that were found damaged since.
    amnesty: Option<BTreeSet<ChunkId>>,
    /// Damage that does not count, until it is repaired, and whether the
    /// counters have it.
    old: BTreeMap<ChunkId, bool>,
    /// There was no room for a suspect, so this scrub does not find all.
    missed: bool,
    /// The next scrub should not wait for its usual time.
    hurry: bool,
    counters: ChunkCounters,
    unwritable: Option<String>,
}

#[derive(Default)]
pub(crate) struct Ledger {
    state: Mutex<State>,
    /// There is something to look at.
    pub wake: Notify,
}

impl Ledger {
    pub fn suspect(&self, id: &ChunkId) {
        let mut state = self.state.lock().unwrap();
        if state.open.contains(id) || state.suspects.contains(id) {
            return;
        }
        if state.suspects.len() >= MAX_SUSPECTS {
            state.missed = true;
            return;
        }
        state.suspects.insert(id.clone());
        if let Some(seen) = &mut state.amnesty
            && seen.insert(id.clone())
        {
            state.old.insert(id.clone(), false);
        }
        self.wake.notify_one();
    }

    /// The attempt to restore it failed.
    pub fn postpone(&self, id: ChunkId) {
        self.state.lock().unwrap().open.insert(id);
    }

    pub fn repaired(&self, id: &ChunkId) {
        let mut state = self.state.lock().unwrap();
        state.counters.repaired += 1;
        state.old.remove(id);
    }

    pub fn scrubbed_to(&self) -> Option<ChunkId> {
        self.state.lock().unwrap().cursor.clone()
    }

    pub fn scrubbed(&self, chunks: u64, next: Option<ChunkId>) {
        let mut state = self.state.lock().unwrap();
        state.counters.scrubbed += chunks;
        if next.is_none() {
            state.counters.passes += 1;
            if !std::mem::take(&mut state.missed) {
                state.amnesty = None;
            }
        }
        state.cursor = next;
    }

    /// Learn from a request that this disk could not serve.
    pub fn note(&self, packet: &MessagePacket, error: &ThreeFsError) {
        match error.code() {
            StatusCode::ChecksumMismatch => {
                for id in Request::keys(packet) {
                    self.suspect(&id);
                }
            }
            StatusCode::Internal if Request::adds_data(packet) => {
                let mut state = self.state.lock().unwrap();
                let reason = || format!("cannot write: {}", error.message());
                state.unwritable.get_or_insert_with(reason);
                self.wake.notify_one();
            }
            _ => {}
        }
    }

    /// Chunks to repair. `all` includes those that it failed for before.
    pub fn take_suspects(&self, all: bool) -> BTreeSet<ChunkId> {
        let mut state = self.state.lock().unwrap();
        let mut taken = std::mem::take(&mut state.suspects);
        if all {
            taken.append(&mut state.open);
        }
        taken
    }

    /// The disk really has no good copy of its version of this chunk.
    pub fn damaged(&self, id: &ChunkId, now: u64) {
        let mut state = self.state.lock().unwrap();
        if let Some(counted) = state.old.get_mut(id) {
            if !std::mem::replace(counted, true) {
                state.counters.damaged += 1;
            }
            return;
        }
        state
            .damaged
            .retain(|_, at| now.saturating_sub(*at) < WINDOW);
        if state.damaged.insert(id.clone(), now).is_none() {
            state.counters.damaged += 1;
        }
    }

    pub fn counters(&self) -> ChunkCounters {
        let state = self.state.lock().unwrap();
        ChunkCounters {
            open: state.open.len() as u64,
            ..state.counters
        }
    }

    /// An operator vouches for the disk. The counters go on. If it left for its
    /// damage and is `scrubbed`, that starts over to find what else there is.
    pub fn forgive(&self, scrubbed: bool) {
        let mut state = self.state.lock().unwrap();
        let worn = state.damaged.len() >= MAX_DAMAGED || state.amnesty.is_some();
        state.damaged.clear();
        state.unwritable = None;
        if !(worn && scrubbed) {
            return;
        }
        state.hurry = true;
        self.wake.notify_one();
        state.cursor = None;
        state.missed = false;
        let open = state.open.iter().map(|id| (id.clone(), true));
        let suspects = state.suspects.iter().map(|id| (id.clone(), false));
        let old: BTreeMap<_, _> = suspects.chain(open).collect();
        state.amnesty = Some(old.keys().cloned().collect());
        state.old = old;
    }

    /// Whether to scrub now. Says so once.
    pub fn hurries(&self) -> bool {
        std::mem::take(&mut self.state.lock().unwrap().hurry)
    }

    /// Why this disk should leave its chain.
    pub fn verdict(&self) -> Option<String> {
        let state = self.state.lock().unwrap();
        let many = || format!("{} chunks were damaged within an hour", state.damaged.len());
        let bad = (state.damaged.len() >= MAX_DAMAGED).then(many);
        state.unwritable.clone().or(bad)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn many_different_damaged_chunks_condemn_a_disk() {
        let ledger = Ledger::default();
        let id = |n: usize| ChunkId::new([n as u8]);
        for time in 0..100 {
            ledger.damaged(&id(0), time);
        }
        assert_eq!((ledger.counters().damaged, ledger.verdict()), (1, None));
        for n in 1..MAX_DAMAGED {
            assert_eq!(ledger.verdict(), None);
            ledger.damaged(&id(n), WINDOW - 1);
        }
        assert!(ledger.verdict().unwrap().contains("damaged"));
        ledger.forgive(true);
        assert_eq!(ledger.verdict(), None);
        assert_eq!(ledger.counters().damaged, MAX_DAMAGED as u64);

        // The same number over a longer time does not.
        let ledger = Ledger::default();
        for n in 0..3 * MAX_DAMAGED {
            ledger.damaged(&id(n), n as u64 * WINDOW / 10);
            assert_eq!(ledger.verdict(), None);
        }
    }

    #[test]
    fn old_damage_does_not_condemn_a_disk_again() {
        let id = |n: usize| ChunkId::new([n as u8]);
        let find = |ledger: &Ledger, n: usize| {
            ledger.suspect(&id(n));
            for id in ledger.take_suspects(false) {
                ledger.damaged(&id, 0);
            }
        };
        let ledger = Ledger::default();
        (0..MAX_DAMAGED).for_each(|n| find(&ledger, n));
        assert!(ledger.verdict().is_some());
        ledger.scrubbed(1, Some(id(40)));
        ledger.forgive(true);
        assert_eq!(ledger.scrubbed_to(), None);
        assert!(ledger.hurries() && !ledger.hurries());

        // Found in the first pass, also if the repair needs a second attempt.
        for n in MAX_DAMAGED..4 * MAX_DAMAGED {
            find(&ledger, n);
            ledger.postpone(id(n));
            for id in ledger.take_suspects(true) {
                ledger.damaged(&id, 1);
                ledger.repaired(&id);
            }
        }
        assert_eq!(ledger.counters().damaged, 4 * MAX_DAMAGED as u64);
        assert_eq!(ledger.verdict(), None);

        // What breaks again after its repair is new damage.
        let again = MAX_DAMAGED..2 * MAX_DAMAGED;
        again.for_each(|n| find(&ledger, n));
        assert!(ledger.verdict().is_some());

        // So is all that appears after the pass, but not what it found last.
        ledger.forgive(true);
        ledger.suspect(&id(0));
        ledger.scrubbed(1, None);
        find(&ledger, 0);
        for n in 1..=MAX_DAMAGED {
            assert_eq!(ledger.verdict(), None);
            find(&ledger, n);
        }
        assert!(ledger.verdict().is_some());

        // A failed write never waits for the end of the pass.
        ledger.forgive(true);
        ledger.state.lock().unwrap().unwritable = Some("cannot write".into());
        assert!(ledger.verdict().is_some());

        // Without a scrub, or after leaving for another reason, all damage counts.
        for (found, scrubbed) in [(MAX_DAMAGED, false), (MAX_DAMAGED - 1, true)] {
            let ledger = Ledger::default();
            (0..found).for_each(|n| find(&ledger, n));
            ledger.forgive(scrubbed);
            assert!(!ledger.hurries());
            (0..MAX_DAMAGED).for_each(|n| find(&ledger, n));
            assert!(ledger.verdict().is_some());
        }
    }
}
