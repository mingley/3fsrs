//! Combines small writes that wait for the same chunk.
//!
//! Storage replaces a chunk as a whole, one update at a time. Writes that
//! arrive during an update would each wait for their own. Here they form a
//! line instead: whoever is first takes every waiting write that touches or
//! overlaps its own range, directly or through others, and sends them as one.
//! A write that finds nobody ahead goes out at once, so nothing waits longer
//! in the hope of company.
//!
//! All writers of a combined update drive it together. It continues when some
//! of them are cancelled and stops when all are, as a single write would.
//! Whatever they hold while writing, such as a lock against truncation,
//! therefore also covers the update.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use bytes::{Bytes, BytesMut};
use futures_util::FutureExt;
use futures_util::future::Shared;
use threefs_core::Result;
use tokio::sync::{Mutex as AsyncMutex, oneshot};

pub type Update = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// The lines of one file, by chunk.
#[derive(Debug, Default)]
pub struct Combiner {
    lines: Mutex<HashMap<u32, Arc<Line>>>,
}

#[derive(Debug, Default)]
struct Line {
    /// Held by the update in progress.
    turn: Arc<AsyncMutex<()>>,
    waiting: Mutex<Waiting>,
}

#[derive(Debug, Default)]
struct Waiting {
    next: u64,
    /// In order of arrival.
    writes: Vec<Write>,
}

#[derive(Debug)]
struct Write {
    ticket: u64,
    offset: u32,
    data: Bytes,
    join: oneshot::Sender<Shared<Update>>,
}

impl Write {
    fn end(&self) -> u32 {
        self.offset + self.data.len() as u32
    }
}

/// A place in a line. Leaves it when dropped, and removes an empty line.
struct Place<'a> {
    combiner: &'a Combiner,
    chunk: u32,
    line: Arc<Line>,
    ticket: u64,
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        let mut waiting = self.line.waiting.lock().expect("line lock");
        waiting.writes.retain(|write| write.ticket != self.ticket);
        drop(waiting);
        let mut lines = self.combiner.lines.lock().expect("lines lock");
        // The map and this place.
        if Arc::strong_count(&self.line) == 2 {
            lines.remove(&self.chunk);
        }
    }
}

impl Place<'_> {
    /// Take the run of waiting writes around this one, oldest first. None if
    /// someone else took this one.
    fn take_run(&self) -> Option<Vec<Write>> {
        let mut waiting = self.line.waiting.lock().expect("line lock");
        let own = waiting.writes.iter().find(|w| w.ticket == self.ticket)?;
        let own = (own.offset, own.end());
        let mut order: Vec<_> = waiting.writes.iter().map(|w| (w.offset, w.end())).collect();
        order.sort_unstable();
        let mut run = order[0];
        for (offset, until) in order.into_iter().skip(1) {
            if offset <= run.1 {
                run.1 = run.1.max(until);
            } else if own.0 < offset {
                break;
            } else {
                run = (offset, until);
            }
        }
        debug_assert!(run.0 <= own.0 && own.1 <= run.1);
        let writes = std::mem::take(&mut waiting.writes);
        let (taken, left) = writes
            .into_iter()
            .partition(|w| run.0 <= w.offset && w.end() <= run.1);
        waiting.writes = left;
        Some(taken)
    }
}

/// The bytes of a run. Later arrivals win where writes overlap.
fn merge(run: &[Write]) -> (u32, Bytes) {
    if let [write] = run {
        return (write.offset, write.data.clone());
    }
    let start = run.iter().map(|w| w.offset).min().unwrap_or(0);
    let end = run.iter().map(Write::end).max().unwrap_or(0);
    let mut data = BytesMut::zeroed((end - start) as usize);
    for write in run {
        let at = (write.offset - start) as usize;
        data[at..at + write.data.len()].copy_from_slice(&write.data);
    }
    (start, data.freeze())
}

impl Combiner {
    fn enter(
        &self,
        chunk: u32,
        offset: u32,
        data: Bytes,
    ) -> (Place<'_>, oneshot::Receiver<Shared<Update>>) {
        let line = {
            let mut lines = self.lines.lock().expect("lines lock");
            Arc::clone(lines.entry(chunk).or_default())
        };
        let (join, joined) = oneshot::channel();
        let mut waiting = line.waiting.lock().expect("line lock");
        let ticket = waiting.next;
        waiting.next += 1;
        waiting.writes.push(Write {
            ticket,
            offset,
            data,
            join,
        });
        drop(waiting);
        let place = Place {
            combiner: self,
            chunk,
            line,
            ticket,
        };
        (place, joined)
    }

    /// Write `data` into a chunk, alone or together with others. `send` starts
    /// the update for the range it is given.
    pub async fn write(
        &self,
        chunk: u32,
        offset: u32,
        data: Bytes,
        send: impl FnOnce(u32, Bytes) -> Update,
    ) -> Result<()> {
        let (place, mut joined) = self.enter(chunk, offset, data);
        let turn = tokio::select! {
            biased;
            Ok(update) = &mut joined => return update.await,
            turn = Arc::clone(&place.line.turn).lock_owned() => turn,
        };
        let Some(run) = place.take_run() else {
            // Taken since the select looked. The sender follows at once.
            drop(turn);
            return match joined.await {
                Ok(update) => update.await,
                Err(_) => unreachable!("a taken write is always answered"),
            };
        };
        let (offset, data) = merge(&run);
        let update = send(offset, data);
        let update: Update = Box::pin(async move {
            let _turn = turn;
            update.await
        });
        let update = update.shared();
        for write in run {
            // Fails for this write itself and for cancelled ones.
            let _ = write.join.send(update.clone());
        }
        drop(joined);
        update.await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runs_are_the_connected_ranges() {
        let combiner = Combiner::default();
        let ranges: [(u32, usize); 8] = [
            (50, 10),
            (10, 5),
            (0, 30),
            (25, 5),
            (30, 20),
            (61, 4),
            (80, 1),
            (12, 2),
        ];
        let mut places = Vec::new();
        for (index, (offset, len)) in ranges.into_iter().enumerate() {
            let data = vec![index as u8; len].into();
            places.push(combiner.enter(7, offset, data));
        }
        let tickets = |run: Option<Vec<Write>>| -> Vec<u64> {
            run.unwrap().iter().map(|write| write.ticket).collect()
        };
        assert_eq!(tickets(places[6].0.take_run()), [6]);
        let run = places[4].0.take_run().unwrap();
        let (start, data) = merge(&run);
        assert_eq!(start, 0);
        let mut expected = vec![2; 60];
        expected[12..14].fill(7);
        expected[25..30].fill(3);
        expected[30..50].fill(4);
        expected[50..].fill(0);
        assert_eq!(data, expected);
        assert_eq!(tickets(Some(run)), [0, 1, 2, 3, 4, 7]);
        assert!(places[0].0.take_run().is_none());
        assert_eq!(tickets(places[5].0.take_run()), [5]);
        places.clear();
        assert!(combiner.lines.lock().unwrap().is_empty());
    }
}
