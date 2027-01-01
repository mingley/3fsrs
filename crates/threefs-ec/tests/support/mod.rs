//! Chains in memory, with faults at chosen operations and seeded scheduling.

use std::collections::{BTreeMap, HashSet};
use std::sync::Mutex;

use threefs_core::{ChainId, ChunkId, ChunkVer, Result, StatusCode, ThreeFsError};
use threefs_ec::{Chains, Change, Row, RowState, State, Versioned};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// The caller dies before or after the operation takes effect.
    CrashBefore,
    CrashAfter,
    /// One request or one reply is lost. The caller lives on.
    LoseRequest,
    LoseReply,
}

type Table = BTreeMap<ChunkId, (ChunkVer, State)>;
type Hook = Box<dyn FnOnce(&mut Inner) + Send>;

#[derive(Default)]
pub struct Inner {
    pub tables: BTreeMap<ChainId, Table>,
    /// The version of keys without a row, see [`Inner::forget`].
    pub floors: BTreeMap<ChainId, u32>,
    pub down: HashSet<ChainId>,
    /// Chains that take no new data.
    pub full: HashSet<ChainId>,
    pub damaged: HashSet<(ChainId, ChunkId)>,
    pub operations: usize,
    fault: Option<(usize, Fault)>,
    hook: Option<(usize, Hook)>,
    crashed: bool,
    schedule: Option<u64>,
    /// Call [`Inner::forget`] at random, if operations are shuffled.
    pub forgetful: bool,
}

impl Inner {
    /// What another client does, outside the faults and the operation count.
    pub fn set(&mut self, chain: ChainId, id: &ChunkId, state: State) {
        let floor = self.floors.get(&chain).copied().unwrap_or(0);
        let table = self.tables.entry(chain).or_default();
        let version = match table.get(id) {
            Some((version, State::Absent)) => version.get().max(floor),
            Some((version, _)) => version.get(),
            None => floor,
        };
        table.insert(id.clone(), (ChunkVer(version + 1), state));
        self.damaged.remove(&(chain, id.clone()));
    }

    /// Erase all tombstones of a chain, as storage servers do after a while.
    /// From then on, absent keys have the highest of their versions.
    pub fn forget(&mut self, chain: ChainId) {
        let Some(table) = self.tables.get_mut(&chain) else {
            return;
        };
        let floor = self.floors.entry(chain).or_default();
        table.retain(|_, (version, state)| {
            let keep = *state != State::Absent;
            if !keep {
                *floor = version.get().max(*floor);
            }
            keep
        });
    }
}

/// Pages hold three rows, so that scans keep crossing page boundaries.
const PAGE: usize = 3;

#[derive(Default)]
pub struct Cluster(Mutex<Inner>);

fn lost() -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, "injected fault")
}

impl Cluster {
    pub fn edit<T>(&self, edit: impl FnOnce(&mut Inner) -> T) -> T {
        edit(&mut self.0.lock().unwrap())
    }

    /// Restart counting and arm one fault.
    pub fn arm(&self, at: usize, fault: Fault) {
        self.edit(|inner| {
            inner.operations = 0;
            inner.fault = Some((at, fault));
        });
    }

    /// Run `hook` just before operation `at`, as a concurrent client would.
    pub fn interrupt(&self, at: usize, hook: impl FnOnce(&mut Inner) + Send + 'static) {
        self.edit(|inner| {
            inner.operations = 0;
            inner.hook = Some((at, Box::new(hook)));
        });
    }

    /// End a crash. Returns whether the armed fault or hook had been reached.
    pub fn revive(&self) -> bool {
        self.edit(|inner| {
            inner.crashed = false;
            inner.fault.take().is_none() & inner.hook.take().is_none()
        })
    }

    /// Suspend operations at random from now on.
    pub fn shuffle(&self, seed: u64) {
        self.edit(|inner| inner.schedule = Some(seed | 1));
    }

    fn suspend(&self) -> bool {
        self.edit(|inner| {
            inner.schedule.as_mut().is_some_and(|state| {
                *state ^= *state << 13;
                *state ^= *state >> 7;
                *state ^= *state << 17;
                *state & 3 != 0
            })
        })
    }

    async fn operate<T>(
        &self,
        chain: ChainId,
        work: impl FnOnce(&mut Inner) -> Result<T>,
    ) -> Result<T> {
        while self.suspend() {
            tokio::task::yield_now().await;
        }
        let result = self.edit(|inner| {
            if inner.forgetful && inner.schedule.is_some_and(|state| state >> 8 & 15 == 0) {
                inner.forget(chain);
            }
            let number = inner.operations;
            inner.operations += 1;
            if inner.crashed || inner.down.contains(&chain) {
                return Err(lost());
            }
            if let Some((_, hook)) = inner.hook.take_if(|(at, _)| *at == number) {
                hook(inner);
            }
            let fault = inner.fault.take_if(|(at, _)| *at == number);
            let fault = fault.map(|(_, fault)| fault);
            inner.crashed = matches!(fault, Some(Fault::CrashBefore | Fault::CrashAfter));
            if matches!(fault, Some(Fault::CrashBefore | Fault::LoseRequest)) {
                return Err(lost());
            }
            let result = work(inner);
            if fault.is_some() {
                return Err(lost());
            }
            result
        });
        while self.suspend() {
            tokio::task::yield_now().await;
        }
        result
    }

    fn get(inner: &Inner, chain: ChainId, id: &ChunkId) -> Result<Versioned> {
        if inner.damaged.contains(&(chain, id.clone())) {
            return Err(ThreeFsError::new(StatusCode::ChecksumMismatch, "damaged"));
        }
        let found = inner.tables.get(&chain).and_then(|table| table.get(id));
        let floor = ChunkVer(inner.floors.get(&chain).copied().unwrap_or(0));
        let (mut version, state) = found.cloned().unwrap_or((floor, State::Absent));
        if state == State::Absent {
            version = version.max(floor);
        }
        Ok(Versioned { version, state })
    }
}

impl Chains for &Cluster {
    fn available(&self, chain: ChainId) -> bool {
        self.edit(|inner| !inner.down.contains(&chain))
    }

    async fn read(&self, chain: ChainId, id: &ChunkId, offset: u32, len: u32) -> Result<Versioned> {
        self.operate(chain, |inner| {
            let mut found = Cluster::get(inner, chain, id)?;
            if let State::Data(data) = &mut found.state {
                let start = data.len().min(offset as usize);
                let end = data.len().min(start.saturating_add(len as usize));
                *data = data.slice(start..end);
            }
            Ok(found)
        })
        .await
    }

    async fn update(
        &self,
        chain: ChainId,
        id: &ChunkId,
        expected: ChunkVer,
        change: Change,
    ) -> Result<ChunkVer> {
        self.operate(chain, |inner| {
            // As in the storage crate, only the exact version of a damaged row
            // lets it be replaced.
            let floor = ChunkVer(inner.floors.get(&chain).copied().unwrap_or(0));
            let found = inner.tables.get(&chain).and_then(|table| table.get(id));
            let version = match found {
                Some((version, State::Absent)) => floor.max(*version),
                Some((version, _)) => *version,
                None => floor,
            };
            if version != expected {
                Cluster::get(inner, chain, id)?;
                return Err(ThreeFsError::new(
                    StatusCode::PreconditionFailed,
                    "moved on",
                ));
            }
            if inner.full.contains(&chain) && matches!(change, Change::Put(_)) {
                return Err(ThreeFsError::new(StatusCode::NoSpace, "full"));
            }
            let state = match change {
                Change::Put(data) => State::Data(data),
                Change::Seal(descriptor) => State::Sealed(descriptor),
                Change::Remove => State::Absent,
            };
            inner.set(chain, id, state);
            Ok(ChunkVer(expected.get() + 1))
        })
        .await
    }

    async fn list(
        &self,
        chain: ChainId,
        prefix: &[u8],
        after: Option<&ChunkId>,
        limit: u16,
    ) -> Result<(Vec<Row>, Option<ChunkId>)> {
        self.operate(chain, |inner| {
            let Some(table) = inner.tables.get(&chain) else {
                return Ok((Vec::new(), None));
            };
            let matching = table.iter().filter(|(id, _)| {
                id.as_bytes().starts_with(prefix) && after.is_none_or(|after| *id > after)
            });
            let rows: Vec<_> = matching
                .take(PAGE.min(limit.into()))
                .map(|(id, (version, state))| Row {
                    id: id.clone(),
                    version: *version,
                    state: match state {
                        _ if inner.damaged.contains(&(chain, id.clone())) => RowState::Damaged,
                        State::Absent => RowState::Absent,
                        State::Data(data) => RowState::Data(data.len() as u32),
                        State::Sealed(descriptor) => RowState::Sealed(descriptor.clone()),
                    },
                })
                .collect();
            let next = rows.last().map(|row| row.id.clone());
            Ok((rows, next))
        })
        .await
    }
}
