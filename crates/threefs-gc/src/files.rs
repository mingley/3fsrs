//! Removal of file chunks that belong to no file.
//!
//! The metadata service removes the chunks of a deleted file before the inode.
//! A client that lost its write session, or a delayed write, can still store a
//! chunk after that. Nothing names such a chunk any more, so only a scan finds
//! it.
//!
//! The scan first lists a chunk and then asks for its inode. An inode exists
//! before its first chunk is written, and its ID is never used again. A
//! missing inode is therefore final, whatever happens at the same time.
//!
//! That argument fails if the metadata itself is wrong: another cluster's, or
//! restored from an old backup. Then nearly every chunk looks abandoned. Two
//! rules limit the damage. An inode has to be missing for `wait` before its
//! chunks go, and a pass removes nothing if more than `max_share` of all
//! inodes with chunks are missing.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::Duration;

use threefs_client::{ChunkStore, Decision, WallClock};
use threefs_core::{ChainId, ChunkId, InodeId, Result, StatusCode, ThreeFsError};
use threefs_proto::services::{MetaService, StatInodes, file_chunk_id, parse_file_chunk_id};
use threefs_storage::{MAX_BATCH_READS, ReadRange};

use crate::{Failures, PAGE, Task, check_chains, invalid, join_all};

/// Missing inodes remembered per chain and pass. The rest waits.
const MAX_MISSING: usize = 1 << 16;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FileRules {
    /// How long this collector must have seen an inode missing. A restart
    /// starts over.
    pub wait: Duration,
    /// Remove nothing if a larger share of inodes than this is missing. One
    /// turns this check off.
    pub max_share: f64,
}

impl Default for FileRules {
    fn default() -> Self {
        Self {
            wait: Duration::from_secs(24 * 3600),
            max_share: 0.05,
        }
    }
}

/// An inode with chunks on several chains counts once for each.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileReport {
    pub inodes: u64,
    pub missing: u64,
    /// Missing, but not for long enough yet.
    pub waiting: u64,
    pub removed_chunks: u64,
    /// Nothing was removed, because too many inodes were missing. Make sure
    /// that the metadata service is the right one and complete.
    pub refused: bool,
    pub failures: Failures,
}

/// Which inodes exist. Every [`MetaService`] can tell.
pub trait Inodes: Send + Sync {
    /// Those of `inodes` that do not exist, in the same order. At most
    /// [`threefs_proto::services::MAX_PAGE`] per call. The answer must reflect
    /// every inode created before the call.
    fn missing(&self, inodes: Vec<InodeId>) -> impl Future<Output = Result<Vec<InodeId>>> + Send;
}

impl<M: MetaService + Send + Sync> Inodes for M {
    async fn missing(&self, inodes: Vec<InodeId>) -> Result<Vec<InodeId>> {
        let request = StatInodes {
            inodes: inodes.clone(),
        };
        let found = self.stat_inodes(request).await?.inodes;
        let matches = found
            .iter()
            .zip(&inodes)
            .all(|(found, asked)| found.as_ref().is_none_or(|found| found.id == *asked));
        if found.len() != inodes.len() || !matches {
            return Err(ThreeFsError::new(
                StatusCode::Internal,
                "metadata service answered for other inodes",
            ));
        }
        Ok(inodes
            .into_iter()
            .zip(found)
            .filter_map(|(inode, found)| found.is_none().then_some(inode))
            .collect())
    }
}

/// Looks for file chunks without an inode.
pub struct FileCollector<S, M> {
    store: S,
    meta: M,
    chains: Vec<ChainId>,
    rules: FileRules,
    concurrency: usize,
    clock: WallClock,
    /// When each inode was first found missing.
    missing: Mutex<HashMap<(ChainId, InodeId), u64>>,
}

#[derive(Default)]
struct Survey {
    inodes: u64,
    absent: u64,
    missing: Vec<InodeId>,
}

fn prefix(inode: InodeId) -> Vec<u8> {
    let mut prefix = file_chunk_id(inode, 0, 0).as_bytes().to_vec();
    prefix.truncate(prefix.len() - size_of::<u16>() - size_of::<u32>());
    prefix
}

fn all_files() -> Vec<u8> {
    let mut all = prefix(InodeId(0));
    all.truncate(all.len() - size_of::<u64>());
    all
}

impl<S: ChunkStore, M: Inodes> FileCollector<S, M> {
    /// `chains` are the replicated chains that may hold file data. `meta` has
    /// to answer from the current state of the metadata.
    pub fn new(
        store: S,
        meta: M,
        chains: Vec<ChainId>,
        rules: FileRules,
        concurrency: usize,
        clock: WallClock,
    ) -> Result<Self> {
        check_chains(&chains, concurrency)?;
        if !(0.0..=1.0).contains(&rules.max_share) {
            return Err(invalid("a share must be between zero and one"));
        }
        Ok(Self {
            store,
            meta,
            chains,
            rules,
            concurrency,
            clock,
            missing: Mutex::default(),
        })
    }

    /// One pass. A chain that fails is left as it is and named in the report.
    pub async fn run(&self) -> FileReport {
        let mut report = FileReport::default();
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(self.chains.len());
        for &chain in &self.chains {
            tasks.push(Box::pin(async move { (chain, self.survey(chain).await) }));
        }
        let now = (self.clock)();
        let mut due: BTreeMap<ChainId, Vec<InodeId>> = BTreeMap::new();
        for (chain, survey) in join_all(self.concurrency, tasks).await {
            match survey {
                Ok(survey) => {
                    report.inodes += survey.inodes;
                    report.missing += survey.absent;
                    let ripe = self.ripen(chain, &survey.missing, now);
                    report.waiting += survey.absent - ripe.len() as u64;
                    due.insert(chain, ripe);
                }
                Err(error) => report.failures.add(chain, error),
            }
        }
        report.refused = report.missing as f64 > report.inodes as f64 * self.rules.max_share;
        if report.refused {
            return report;
        }
        let mut tasks: Vec<Task<'_, _>> = Vec::new();
        for (chain, inodes) in due {
            for inode in inodes {
                tasks.push(Box::pin(async move {
                    let mut removed = 0;
                    let outcome = self.remove(chain, inode, &mut removed).await;
                    (chain, removed, outcome)
                }));
            }
        }
        for (chain, removed, outcome) in join_all(self.concurrency, tasks).await {
            report.removed_chunks += removed;
            if let Err(error) = outcome {
                report.failures.add(chain, error);
            }
        }
        report
    }

    /// Record what is missing on a chain. Returns what was missing for long.
    fn ripen(&self, chain: ChainId, missing: &[InodeId], now: u64) -> Vec<InodeId> {
        let mut known = self.missing.lock().unwrap();
        let current: BTreeSet<_> = missing.iter().copied().collect();
        known.retain(|(at, inode), _| *at != chain || current.contains(inode));
        current
            .into_iter()
            .filter(|&inode| {
                let first = *known.entry((chain, inode)).or_insert(now);
                u128::from(now.saturating_sub(first)) >= self.rules.wait.as_micros()
            })
            .collect()
    }

    async fn survey(&self, chain: ChainId) -> Result<Survey> {
        let mut survey = Survey::default();
        let mut after: Option<ChunkId> = None;
        loop {
            let ids = self.store.list(chain, all_files(), after, PAGE).await?;
            // Longer keys with the same first bytes can name fragments.
            let mut inodes: Vec<_> = ids
                .iter()
                .filter_map(|id| Some(parse_file_chunk_id(id)?.0))
                .collect();
            inodes.dedup();
            let last = inodes.last().copied();
            if !inodes.is_empty() {
                survey.inodes += inodes.len() as u64;
                let absent = self.meta.missing(inodes).await?;
                survey.absent += absent.len() as u64;
                let room = MAX_MISSING - survey.missing.len();
                survey.missing.extend(absent.into_iter().take(room));
            }
            if ids.len() < PAGE {
                return Ok(survey);
            }
            // The rest of a large file says nothing new.
            let end = last.map(|inode| file_chunk_id(inode, u16::MAX, u32::MAX));
            after = ids.last().cloned().max(end);
        }
    }

    async fn remove(&self, chain: ChainId, inode: InodeId, removed: &mut u64) -> Result<()> {
        if self.meta.missing(vec![inode]).await?.is_empty() {
            // Inode IDs are not used twice, so the metadata was incomplete.
            return Err(ThreeFsError::new(
                StatusCode::Internal,
                "a missing inode appeared again",
            ));
        }
        let mut after = None;
        loop {
            let mut ids = self
                .store
                .list(chain, prefix(inode), after, MAX_BATCH_READS.min(PAGE))
                .await?;
            let more = ids.len() == MAX_BATCH_READS.min(PAGE);
            after = ids.last().cloned();
            ids.retain(|id| parse_file_chunk_id(id).is_some_and(|(owner, ..)| owner == inode));
            let ranges = ids
                .iter()
                .map(|id| ReadRange {
                    id: id.clone(),
                    offset: 0,
                    len: 1,
                })
                .collect();
            let found = if ids.is_empty() {
                Vec::new()
            } else {
                self.store.read(chain, ranges).await?
            };
            for (id, found) in ids.into_iter().zip(found) {
                // A write that arrives right now is left for the next pass.
                if let Some(found) = found
                    && self.store.remove(chain, id, found.version).await? != Decision::Conflict
                {
                    *removed += 1;
                }
            }
            if !more {
                return Ok(());
            }
        }
    }
}
