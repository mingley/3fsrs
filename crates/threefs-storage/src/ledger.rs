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
        let known = state.open.contains(id) || state.suspects.len() >= MAX_SUSPECTS;
        if !known && state.suspects.insert(id.clone()) {
            self.wake.notify_one();
        }
    }

    /// The attempt to restore it failed.
    pub fn postpone(&self, id: ChunkId) {
        self.state.lock().unwrap().open.insert(id);
    }

    pub fn repaired(&self) {
        self.state.lock().unwrap().counters.repaired += 1;
    }

    pub fn scrubbed_to(&self) -> Option<ChunkId> {
        self.state.lock().unwrap().cursor.clone()
    }

    pub fn scrubbed(&self, chunks: u64, next: Option<ChunkId>) {
        let mut state = self.state.lock().unwrap();
        state.counters.scrubbed += chunks;
        state.counters.passes += u64::from(next.is_none());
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

    /// An operator vouches for the disk. The counters go on.
    pub fn forgive(&self) {
        let mut state = self.state.lock().unwrap();
        state.damaged.clear();
        state.unwritable = None;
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
        ledger.forgive();
        assert_eq!(ledger.verdict(), None);
        assert_eq!(ledger.counters().damaged, MAX_DAMAGED as u64);

        // The same number over a longer time does not.
        let ledger = Ledger::default();
        for n in 0..3 * MAX_DAMAGED {
            ledger.damaged(&id(n), n as u64 * WINDOW / 10);
            assert_eq!(ledger.verdict(), None);
        }
    }
}
