//! A simulated bad network between the client and the coordinator of a chain:
//! updates that arrive late, more than once or never.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use threefs_client::{
    ChainStore, ChunkStore, Coordinators, Decision, Expect, Failed, FileStore, MemoryStore,
};
use threefs_core::{ChainId, ChunkId, ChunkVer, Result, StatusCode, ThreeFsError};
use threefs_storage::{
    Content, EntryState, Guard, ListEntry, ListPage, ListQuery, Mutation, ReadRange,
    Versioned as Stored,
};

mod support;
use support::Rng;

const CHAIN: ChainId = ChainId(1);

fn pattern(len: usize, seed: u64) -> Bytes {
    let mut rng = Rng(seed);
    (0..len).map(|_| rng.next() as u8).collect()
}

fn lost() -> ThreeFsError {
    ThreeFsError::new(StatusCode::TimedOut, "no reply")
}

type Update = (ChunkId, Guard, Mutation);

/// One chain in memory behind a bad network. A call that times out may have
/// applied, may never apply, or may apply at any later time, even twice.
struct Late {
    rng: Mutex<Rng>,
    /// Per mille.
    lose: u64,
    values: Mutex<std::collections::BTreeMap<ChunkId, (u32, Option<Bytes>)>>,
    travelling: Mutex<Vec<Update>>,
    /// Late arrivals that found their guard broken.
    refused: Mutex<usize>,
}

impl Late {
    fn new(seed: u64, lose: u64) -> Self {
        Self {
            rng: Mutex::new(Rng(seed)),
            lose,
            values: Mutex::default(),
            travelling: Mutex::default(),
            refused: Mutex::default(),
        }
    }

    fn dice(&self, n: u64) -> u64 {
        self.rng.lock().unwrap().below(n)
    }

    fn apply(&self, (id, guard, op): Update) -> Result<ChunkVer> {
        let mut values = self.values.lock().unwrap();
        let (version, data) = values.get(&id).cloned().unwrap_or((0, None));
        assert!(matches!(guard, Guard::Version(_)), "unguarded update");
        if guard != Guard::Version(ChunkVer(version)) {
            return Err(ThreeFsError::new(StatusCode::PreconditionFailed, "guard"));
        }
        let next = match op {
            Mutation::Put(data) => Some(data),
            Mutation::Remove => None,
            Mutation::Write { offset, data: part } => {
                let mut data = data.unwrap_or_default().to_vec();
                let offset = offset as usize;
                data.resize(data.len().max(offset + part.len()), 0);
                data[offset..offset + part.len()].copy_from_slice(&part);
                Some(data.into())
            }
            Mutation::Truncate(len) => {
                let missing = || ThreeFsError::new(StatusCode::NotFound, "absent");
                let mut data = data.ok_or_else(missing)?.to_vec();
                data.resize(len as usize, 0);
                Some(data.into())
            }
            other => panic!("unexpected {other:?}"),
        };
        values.insert(id, (version + 1, next));
        Ok(ChunkVer(version + 1))
    }

    /// Something from earlier may arrive before each call.
    fn arrive(&self) {
        let mut travelling = self.travelling.lock().unwrap();
        while !travelling.is_empty() && self.dice(3) == 0 {
            let index = self.dice(travelling.len() as u64) as usize;
            let update = travelling[index].clone();
            if self.dice(3) != 0 {
                travelling.swap_remove(index);
            }
            if self.apply(update).is_err() {
                *self.refused.lock().unwrap() += 1;
            }
        }
    }
}

impl Coordinators for Late {
    const DELAYED: bool = true;

    fn available(&self, _: ChainId) -> bool {
        true
    }

    fn choices(&self, _: ChainId) -> Result<usize> {
        Ok(1)
    }

    async fn read(&self, _: ChainId, _: usize, ranges: &[ReadRange]) -> Result<Vec<Stored>> {
        tokio::task::yield_now().await;
        self.arrive();
        if self.dice(1000) < self.lose {
            return Err(lost());
        }
        let values = self.values.lock().unwrap();
        let find = |range: &ReadRange| {
            let (version, data) = values.get(&range.id).cloned().unwrap_or((0, None));
            let content = data.map_or(Content::Absent, |data| {
                let start = data.len().min(range.offset as usize);
                let end = data.len().min(start + range.len as usize);
                Content::Data(data.slice(start..end))
            });
            Stored {
                version: ChunkVer(version),
                content,
            }
        };
        Ok(ranges.iter().map(find).collect())
    }

    async fn list(&self, _: ChainId, _: usize, query: &ListQuery) -> Result<ListPage> {
        self.arrive();
        let values = self.values.lock().unwrap();
        let rows = values.iter().filter_map(|(id, (version, data))| {
            Some(ListEntry {
                id: id.clone(),
                version: ChunkVer(*version),
                state: EntryState::Live(data.as_ref()?.len() as u32),
            })
        });
        let entries: Vec<_> = rows
            .filter(|row| row.id.as_bytes().starts_with(&query.prefix))
            .filter(|row| query.after.as_ref().is_none_or(|after| row.id > *after))
            .take(query.limit.into())
            .collect();
        let full = entries.len() == usize::from(query.limit);
        let next = entries.last().filter(|_| full).map(|row| row.id.clone());
        Ok(ListPage { entries, next })
    }

    async fn update(
        &self,
        _: ChainId,
        id: &ChunkId,
        guard: Guard,
        op: Mutation,
    ) -> std::result::Result<ChunkVer, Failed> {
        tokio::task::yield_now().await;
        self.arrive();
        let unknown = |error| Failed {
            error,
            harmless: false,
        };
        let update = (id.clone(), guard, op);
        if self.dice(1000) >= self.lose {
            return self.apply(update).map_err(unknown);
        }
        match self.dice(3) {
            0 => drop(self.apply(update)),
            1 => self.travelling.lock().unwrap().push(update),
            _ => {
                let _ = self.apply(update.clone());
                self.travelling.lock().unwrap().push(update);
            }
        }
        Err(unknown(lost()))
    }
}

async fn get(store: &impl ChunkStore, id: &ChunkId) -> Option<threefs_client::Versioned> {
    let range = ReadRange {
        id: id.clone(),
        offset: 0,
        len: 1 << 19,
    };
    store.read(CHAIN, vec![range]).await.unwrap().remove(0)
}

/// Once a call has returned, no copy of it changes anything, so one caller
/// sees exactly what it did.
#[tokio::test(start_paused = true)]
async fn delayed_copies_of_an_update_never_apply_later() {
    let mut refused = 0;
    for seed in 0..60 {
        let store = ChainStore::over(Late::new(seed, 300), Duration::from_secs(600));
        let memory = MemoryStore::default();
        let mut rng = Rng(seed ^ 77);
        for step in 0..200 {
            let id = ChunkId::new([b'k', rng.below(3) as u8]);
            let (ours, model) = (get(&store, &id).await, get(&memory, &id).await);
            assert_eq!(
                ours.as_ref().map(|found| &found.data),
                model.as_ref().map(|found| &found.data),
                "seed {seed} step {step}"
            );
            let data = pattern(1 + rng.below(50) as usize, rng.next());
            let len = rng.below(80) as u32;
            match rng.below(5) {
                0 => {
                    let write = store.write(CHAIN, id.clone(), len, data.clone());
                    write.await.unwrap();
                    memory.write(CHAIN, id, len, data).await.unwrap();
                }
                1 => {
                    store.resize(CHAIN, id.clone(), len).await.unwrap();
                    memory.resize(CHAIN, id, len).await.unwrap();
                }
                2 => {
                    store.discard(CHAIN, id.clone()).await.unwrap();
                    memory.discard(CHAIN, id).await.unwrap();
                }
                3 => {
                    let expect = |found: &Option<threefs_client::Versioned>| match found {
                        Some(found) if step % 3 != 0 => Expect::Version(found.version),
                        _ => Expect::Absent,
                    };
                    let a = store.put(CHAIN, id.clone(), data.clone(), expect(&ours));
                    let a = a.await.unwrap();
                    let b = memory.put(CHAIN, id, data, expect(&model)).await.unwrap();
                    assert_eq!(a == Decision::Conflict, b == Decision::Conflict);
                }
                _ => {
                    if let (Some(ours), Some(model)) = (ours, model) {
                        let removed = store.remove(CHAIN, id.clone(), ours.version).await;
                        assert!(matches!(removed, Ok(Decision::Applied(_))));
                        memory.remove(CHAIN, id, model.version).await.unwrap();
                    }
                }
            }
        }
        refused += *store.backend().refused.lock().unwrap();
    }
    assert!(refused > 500, "{refused}");
}

/// Each task owns a few bytes of one chunk. None of its completed writes may
/// be undone by a neighbour that writes the same chunk.
#[tokio::test(start_paused = true)]
async fn writers_of_one_chunk_keep_each_others_bytes() {
    for seed in 0..30 {
        let store = ChainStore::over(Late::new(seed, 200), Duration::from_secs(600));
        let store = Arc::new(store);
        let id = ChunkId::new(b"shared");
        let mut tasks = Vec::new();
        for task in 0..6_u32 {
            let (store, id) = (store.clone(), id.clone());
            tasks.push(tokio::spawn(async move {
                let mut last = Bytes::new();
                for round in 0..10 {
                    last = pattern(20, u64::from(task * 100 + round));
                    let write = store.write(CHAIN, id.clone(), task * 20, last.clone());
                    write.await.unwrap();
                    let found = get(&*store, &id).await.unwrap().data;
                    let at = task as usize * 20;
                    assert_eq!(found[at..at + 20], last, "seed {seed} task {task}");
                }
                last
            }));
        }
        let mut expected = Vec::new();
        for task in tasks {
            expected.extend_from_slice(&task.await.unwrap());
        }
        assert_eq!(get(&*store, &id).await.unwrap().data, expected);
    }
}
