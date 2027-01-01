//! A store that yields at every call and fails on a seeded schedule. A single
//! threaded runtime then replays each interleaving from the seed alone.
#![allow(dead_code)]

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use threefs_client::{
    ChunkStore, Decision, Expect, FileStore, MemoryStore, Surveyed, Versioned, WallClock,
};
use threefs_core::{ChainId, ChunkId, ChunkVer, Result, StatusCode, ThreeFsError};
use threefs_proto::services::FilesystemStats;
use threefs_storage::ReadRange;
use tokio::sync::Notify;

pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[derive(Default)]
pub struct Inner {
    pub memory: MemoryStore,
    pub reads: AtomicUsize,
    pub updates: AtomicUsize,
    /// Fail the update after this many, before applying it.
    pub cut: AtomicUsize,
    /// Per mille of updates to fail, half of them after applying.
    pub fail: AtomicU64,
    pub rng: Mutex<Option<Rng>>,
    /// A chunk whose bytes are damaged. Every read call that covers it fails.
    pub damaged: Mutex<Option<ChunkId>>,
    hook: Mutex<Option<Hook>>,
    /// Delay the reply to the next file update until this is notified.
    pub hold: Mutex<Option<Arc<Notify>>>,
}

struct Hook {
    reads: bool,
    skip: usize,
    run: Box<dyn FnOnce() + Send>,
}

/// Complete a future that never waits, as is every call on an unseeded store.
pub fn immediately<F: Future>(future: F) -> F::Output {
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    match std::pin::pin!(future).poll(&mut context) {
        std::task::Poll::Ready(output) => output,
        std::task::Poll::Pending => panic!("unexpected wait"),
    }
}

#[derive(Clone, Default)]
pub struct Flaky(pub Arc<Inner>);

enum Fault {
    None,
    Before,
    After,
}

fn lost() -> ThreeFsError {
    ThreeFsError::new(StatusCode::TimedOut, "injected fault")
}

impl Flaky {
    pub fn seeded(seed: u64, fail: u64) -> Self {
        let store = Self::default();
        store.0.fail.store(fail, Ordering::Relaxed);
        *store.0.rng.lock().unwrap() = Some(Rng(seed));
        store
    }

    pub fn heal(&self) {
        self.0.fail.store(0, Ordering::Relaxed);
    }

    pub fn live(&self) -> usize {
        self.0.memory.len()
    }

    /// Flip one bit of `data` inside the chunk under `prefix` that holds it.
    pub async fn corrupt_last_match(&self, prefix: &[u8], data: &[u8]) {
        let memory = &self.0.memory;
        for chain in chains(0..=99) {
            let ids = memory.list(chain, prefix.to_vec(), None, 9).await.unwrap();
            for id in ids {
                let range = ReadRange {
                    id: id.clone(),
                    offset: 0,
                    len: 1 << 19,
                };
                let found = memory.read(chain, vec![range]).await.unwrap().remove(0);
                let found = found.unwrap();
                if let Some(at) = found.data.windows(data.len()).position(|w| w == data) {
                    let mut bad = found.data.to_vec();
                    bad[at] ^= 1;
                    let expect = Expect::Version(found.version);
                    memory.put(chain, id, bad.into(), expect).await.unwrap();
                    return;
                }
            }
        }
        panic!("data not found");
    }

    /// Run once, right before the read or the update that follows `skip` others.
    pub fn before(&self, reads: bool, skip: usize, run: impl FnOnce() + Send + 'static) {
        let run = Box::new(run);
        *self.0.hook.lock().unwrap() = Some(Hook { reads, skip, run });
    }

    fn trigger(&self, reads: bool) {
        let mut slot = self.0.hook.lock().unwrap();
        let hook = slot.take_if(|hook| {
            let due = hook.reads == reads && hook.skip == 0;
            hook.skip -= usize::from(hook.reads == reads && !due);
            due
        });
        drop(slot);
        if let Some(hook) = hook {
            (hook.run)();
        }
    }

    async fn pause(&self) {
        let turns = match self.0.rng.lock().unwrap().as_mut() {
            Some(rng) => rng.below(4),
            None => 0,
        };
        for _ in 0..turns {
            tokio::task::yield_now().await;
        }
    }

    fn fault(&self) -> Fault {
        self.0.updates.fetch_add(1, Ordering::Relaxed);
        match self.0.cut.load(Ordering::Relaxed) {
            0 => {}
            1 => return Fault::Before,
            n => self.0.cut.store(n - 1, Ordering::Relaxed),
        }
        let limit = self.0.fail.load(Ordering::Relaxed);
        match self.0.rng.lock().unwrap().as_mut() {
            Some(rng) => match rng.below(1000) {
                n if n * 2 < limit => Fault::Before,
                n if n < limit => Fault::After,
                _ => Fault::None,
            },
            None => Fault::None,
        }
    }

    fn settle(fault: Fault, apply: impl FnOnce() -> Result<Decision>) -> Result<Decision> {
        match fault {
            Fault::None => apply(),
            Fault::Before => Err(lost()),
            Fault::After => {
                apply()?;
                Err(lost())
            }
        }
    }
}

impl ChunkStore for Flaky {
    async fn read(&self, chain: ChainId, ranges: Vec<ReadRange>) -> Result<Vec<Option<Versioned>>> {
        self.0.reads.fetch_add(1, Ordering::Relaxed);
        self.trigger(true);
        self.pause().await;
        let damaged = self.0.damaged.lock().unwrap().clone();
        if ranges
            .iter()
            .any(|range| Some(&range.id) == damaged.as_ref())
        {
            return Err(ThreeFsError::new(StatusCode::ChecksumMismatch, "damaged"));
        }
        self.0.memory.read(chain, ranges).await
    }

    async fn put(
        &self,
        chain: ChainId,
        id: ChunkId,
        data: Bytes,
        expect: Expect,
    ) -> Result<Decision> {
        self.trigger(false);
        self.pause().await;
        let fault = self.fault();
        let applied = match fault {
            Fault::Before => return Self::settle(fault, || unreachable!()),
            _ => self.0.memory.put(chain, id, data, expect).await,
        };
        self.pause().await;
        Self::settle(fault, || applied)
    }

    async fn remove(&self, chain: ChainId, id: ChunkId, version: ChunkVer) -> Result<Decision> {
        self.trigger(false);
        self.pause().await;
        let fault = self.fault();
        let applied = match fault {
            Fault::Before => return Self::settle(fault, || unreachable!()),
            _ => self.0.memory.remove(chain, id, version).await,
        };
        self.pause().await;
        Self::settle(fault, || applied)
    }

    async fn list(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
        after: Option<ChunkId>,
        limit: usize,
    ) -> Result<Vec<ChunkId>> {
        self.pause().await;
        self.0.memory.list(chain, prefix, after, limit).await
    }

    async fn survey(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
        after: Option<ChunkId>,
        limit: usize,
        len: u32,
    ) -> Result<Vec<Surveyed>> {
        self.pause().await;
        let memory = &self.0.memory;
        let mut rows = memory.survey(chain, prefix, after, limit, len).await?;
        let damaged = self.0.damaged.lock().unwrap().clone();
        for row in &mut rows {
            // Storage does not notice.
            if Some(&row.id) == damaged.as_ref() {
                let len = row.unverified.as_ref().map_or(0, Bytes::len);
                row.unverified = Some(vec![0x33; len].into());
            }
        }
        Ok(rows)
    }
}

impl Flaky {
    async fn update(&self, apply: impl Future<Output = Result<()>>) -> Result<()> {
        self.trigger(false);
        self.pause().await;
        match self.fault() {
            Fault::None => {
                let hold = self.0.hold.lock().unwrap().take();
                apply.await?;
                if let Some(hold) = hold {
                    hold.notified().await;
                }
            }
            Fault::Before => return Err(lost()),
            Fault::After => {
                apply.await?;
                return Err(lost());
            }
        }
        self.pause().await;
        Ok(())
    }
}

impl FileStore for Flaky {
    async fn write(&self, chain: ChainId, id: ChunkId, offset: u32, data: Bytes) -> Result<()> {
        self.update(self.0.memory.write(chain, id, offset, data))
            .await
    }

    async fn resize(&self, chain: ChainId, id: ChunkId, len: u32) -> Result<()> {
        self.update(self.0.memory.resize(chain, id, len)).await
    }

    async fn discard(&self, chain: ChainId, id: ChunkId) -> Result<()> {
        self.update(self.0.memory.discard(chain, id)).await
    }

    async fn last(&self, chain: ChainId, prefix: Vec<u8>) -> Result<Option<(ChunkId, u32)>> {
        self.pause().await;
        self.0.memory.last(chain, prefix).await
    }

    async fn stats(&self, chains: &[ChainId]) -> Result<FilesystemStats> {
        self.0.memory.stats(chains).await
    }
}

/// Starts at an arbitrary date and moves only when told to.
pub fn manual_clock() -> (Arc<AtomicU64>, WallClock) {
    let time = Arc::new(AtomicU64::new(1_800_000_000_000_000));
    let shared = time.clone();
    (time, Arc::new(move || shared.load(Ordering::Relaxed)))
}

pub fn chains(range: std::ops::RangeInclusive<u32>) -> Vec<ChainId> {
    range.map(ChainId).collect()
}

pub fn pattern(len: usize, seed: u64) -> Bytes {
    let mut rng = Rng(seed);
    let mut out = Vec::with_capacity(len + 8);
    while out.len() < len {
        out.extend_from_slice(&rng.next().to_le_bytes());
    }
    out.truncate(len);
    out.into()
}

pub fn run<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}
