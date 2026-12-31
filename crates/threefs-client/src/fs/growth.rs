//! Running writes of this client that make a file longer.
//!
//! A write that crosses chunks sends them at the same time, and the last one
//! can arrive first. Storage then shows the new end of the file, with zeros
//! where the rest is missing. A read that meets such a write ends in front of
//! it instead, as if it had come first.
//!
//! Other clients cannot know of the write. They may see the zeros until it is
//! complete.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};

use threefs_core::InodeId;

#[derive(Default)]
pub(super) struct Growth(Mutex<HashMap<InodeId, Track>>);

#[derive(Default)]
struct Track {
    clock: u64,
    readers: usize,
    /// Running ones, and those that ended while someone reads.
    writes: Vec<Write>,
    /// The end of what was completed since this exists.
    done: u64,
}

struct Write {
    number: u64,
    start: u64,
    end: u64,
    finished: Option<u64>,
}

/// Dropping it counts as a failure. Part of the data can be there.
pub(super) struct Writing<'a> {
    growth: &'a Growth,
    inode: InodeId,
    number: u64,
}

pub(super) struct Reading<'a> {
    growth: &'a Growth,
    inode: InodeId,
    since: u64,
    done: u64,
}

impl Growth {
    fn lock(&self) -> MutexGuard<'_, HashMap<InodeId, Track>> {
        self.0.lock().expect("growth lock")
    }

    /// The file had at least `start` bytes, or the write begins there.
    pub fn write(&self, inode: InodeId, start: u64, end: u64) -> Writing<'_> {
        let mut tracks = self.lock();
        let track = tracks.entry(inode).or_default();
        track.clock += 1;
        let number = track.clock;
        track.writes.push(Write {
            number,
            start,
            end,
            finished: None,
        });
        Writing {
            growth: self,
            inode,
            number,
        }
    }

    /// Call this before the read, and [`Reading::limit`] after it.
    pub fn read(&self, inode: InodeId) -> Reading<'_> {
        let mut tracks = self.lock();
        let track = tracks.entry(inode).or_default();
        track.clock += 1;
        track.readers += 1;
        Reading {
            growth: self,
            inode,
            since: track.clock,
            done: track.done,
        }
    }

    fn settle(&self, inode: InodeId, change: impl FnOnce(&mut Track)) {
        let mut tracks = self.lock();
        let track = tracks.get_mut(&inode).expect("in use");
        track.clock += 1;
        change(track);
        if track.readers == 0 {
            track.writes.retain(|write| write.finished.is_none());
            if track.writes.is_empty() {
                tracks.remove(&inode);
            }
        }
    }
}

impl Writing<'_> {
    pub fn finish(self) {
        self.growth.settle(self.inode, |track| {
            let write = track.writes.iter().find(|w| w.number == self.number);
            track.done = track.done.max(write.expect("still running").end);
        });
    }
}

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        self.growth.settle(self.inode, |track| {
            let now = track.clock;
            for write in &mut track.writes {
                if write.number == self.number {
                    write.finished = Some(now);
                }
            }
        });
    }
}

impl Reading<'_> {
    /// Where the read has to end. The file is complete up to `certain`, and
    /// someone reported the length `reported`. That can come from storage, and
    /// so from one of the writes.
    pub fn limit(&self, certain: u64, reported: u64) -> u64 {
        let certain = certain.max(self.done);
        let tracks = self.growth.lock();
        let writes = &tracks.get(&self.inode).expect("in use").writes;
        let met = || {
            let met = |write: &&Write| write.finished.is_none_or(|at| at > self.since);
            writes.iter().filter(met)
        };
        let mut end = reported.max(certain);
        while let Some(write) = met().find(|w| w.start.max(certain) < end && end <= w.end) {
            end = write.start.max(certain);
        }
        met()
            .filter(|write| write.end > end)
            .map(|write| write.start.max(end))
            .min()
            .unwrap_or(u64::MAX)
    }
}

impl Drop for Reading<'_> {
    fn drop(&mut self) {
        self.growth.settle(self.inode, |track| track.readers -= 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_ends_before_the_writes_that_it_meets() {
        let growth = Growth::default();
        let file = InodeId(5);
        let first = growth.write(file, 100, 300);
        let read = growth.read(file);
        let second = growth.write(file, 300, 400);
        assert_eq!(read.limit(100, 100), 100);
        // Reported lengths that come from the writes themselves.
        for reported in [150, 300, 301, 400] {
            assert_eq!(read.limit(0, reported), 100);
        }
        // Something behind both writes was there before.
        assert_eq!(read.limit(0, 500), u64::MAX);
        assert_eq!(read.limit(200, 200), 200);
        first.finish();
        assert_eq!(read.limit(100, 300), 100);
        let later = growth.read(file);
        assert_eq!(later.limit(100, 350), 300);
        second.finish();
        assert_eq!(later.limit(100, 400), 300);
        assert_eq!(growth.read(file).limit(100, 400), u64::MAX);
        assert_eq!(growth.read(InodeId(6)).limit(0, 9), u64::MAX);

        let failed = growth.write(file, 400, 900);
        drop(failed);
        assert_eq!(growth.read(file).limit(400, 700), u64::MAX);
        drop((read, later));
        assert!(growth.lock().is_empty());
    }
}
