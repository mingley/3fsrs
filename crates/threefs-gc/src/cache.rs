//! Eviction of cached blobs.
//!
//! A pass lists every chain, merges what the replicas know about reads, and
//! removes what is too old. The rest goes into a histogram of idle time. If
//! the table is still too large, the histogram gives the age from which blobs
//! have to go, and a second pass removes those. Memory use therefore does not
//! depend on the size of the table, and the order is that of the last use
//! over the *whole* table, up to the width of one histogram bucket.
//!
//! Each pass asks for the read times right before they remove a blob.
//! One that was read since the first pass stays.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_client::kvcache::Listed;
use threefs_client::{ChunkStore, KvCacheClient, WallClock};
use threefs_core::{ChainId, ChunkId, Result};

use crate::access::{Access, AccessTimes, last_uses};
use crate::stats::{Cut, Hottest, TableStats};
use crate::{Failures, PAGE, Task, check_chains, invalid, join_all};

/// What counts as the last use of a blob.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Recency {
    /// Its last read, on any replica. Needs storage that records reads.
    #[default]
    Read,
    /// Its creation. Works on any storage, but drops popular blobs too.
    Created,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CacheRules {
    pub recency: Recency,
    /// Remove a blob this long after it was written, whatever its use.
    pub max_age: Option<Duration>,
    /// Remove a blob this long after its last use.
    pub max_idle: Option<Duration>,
    /// Remove the least recently used blobs beyond this many bytes of data.
    /// Replicas, parity and headers come on top.
    pub max_bytes: Option<u64>,
    /// How many of the most read trees to report.
    pub hottest: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CacheReport {
    pub stats: TableStats,
    /// Blobs past `max_age` or `max_idle`.
    pub expired: u64,
    /// Blobs removed to get below `max_bytes`.
    pub evicted: u64,
    pub removed_bytes: u64,
    /// Blobs that were replaced or removed by others while being examined.
    pub changed: u64,
    /// Abandoned parts of large blobs.
    pub parts: u64,
    pub failures: Failures,
}

/// Applies rules to one KVCache table.
pub struct CacheCollector<S, A> {
    client: Arc<KvCacheClient<S>>,
    times: A,
    chains: Vec<ChainId>,
    rules: CacheRules,
    concurrency: usize,
    clock: WallClock,
}

#[derive(Default)]
struct Pass {
    stats: TableStats,
    hottest: Hottest,
}

/// Which blobs a pass over the chains removes.
#[derive(Clone, Copy)]
enum Mode<'a> {
    /// None at all.
    Measure,
    Expire,
    Shrink(&'a Mutex<Cut>),
}

enum Fate {
    Removed,
    Changed,
    Kept,
}

/// Removals wait for a disk, so many of them at once pay off. Scans take the
/// processor time of the storage servers, so few chains at once are enough.
pub const MAX_CHAINS: usize = 4;

fn exceeds(age: u64, limit: Option<Duration>) -> bool {
    limit.is_some_and(|limit| u128::from(age) >= limit.as_micros())
}

impl<S: ChunkStore, A: AccessTimes> CacheCollector<S, A> {
    /// `chains` are all chains that may hold blobs of the table. Up to
    /// `concurrency` removals run at once on a chain, and no more than
    /// [`MAX_CHAINS`] chains are examined at a time.
    pub fn new(
        client: Arc<KvCacheClient<S>>,
        times: A,
        chains: Vec<ChainId>,
        rules: CacheRules,
        concurrency: usize,
        clock: WallClock,
    ) -> Result<Self> {
        check_chains(&chains, concurrency)?;
        if [rules.max_age, rules.max_idle].contains(&Some(Duration::ZERO)) {
            return Err(invalid("a cached blob needs some time to live"));
        }
        Ok(Self {
            client,
            times,
            chains,
            rules,
            concurrency,
            clock,
        })
    }

    /// One pass over the table. A chain that fails is not examined any
    /// further, and the report says so.
    pub async fn run(&self) -> CacheReport {
        let now = (self.clock)();
        let mut report = CacheReport::default();
        let mut stats = self.sweep(Mode::Expire, now, &mut report).await;
        // Parts of blobs that were just removed are gone already.
        self.sweep_parts(&mut report).await;
        let limit = self.rules.max_bytes.unwrap_or(u64::MAX);
        let excess = stats.bytes.saturating_sub(limit);
        if excess > 0 {
            let cut = Mutex::new(stats.idle.cut(excess));
            let failed = report.failures.count;
            let rest = self.sweep(Mode::Shrink(&cut), now, &mut report).await;
            // Rather an earlier picture than one that lacks whole chains.
            if report.failures.count == failed {
                stats = rest;
            }
        }
        report.stats = stats;
        report
    }

    /// How the table is used, without removing anything, not even abandoned
    /// parts. Of the rules, only `recency` and `hottest` matter. Chains that
    /// failed are missing from the statistics, in whole or in part.
    pub async fn measure(&self) -> (TableStats, Failures) {
        let mut report = CacheReport::default();
        let now = (self.clock)();
        let stats = self.sweep(Mode::Measure, now, &mut report).await;
        (stats, report.failures)
    }

    async fn sweep(&self, mode: Mode<'_>, now: u64, report: &mut CacheReport) -> TableStats {
        let pass = Mutex::new(Pass {
            stats: TableStats::default(),
            hottest: Hottest::new(self.rules.hottest),
        });
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(self.chains.len());
        for &chain in &self.chains {
            let pass = &pass;
            tasks.push(Box::pin(async move {
                let mut done = CacheReport::default();
                if let Err(error) = self.sweep_chain(chain, mode, now, pass, &mut done).await {
                    done.failures.add(chain, error);
                }
                done
            }));
        }
        for done in join_all(self.concurrency.min(MAX_CHAINS), tasks).await {
            report.expired += done.expired;
            report.evicted += done.evicted;
            report.removed_bytes += done.removed_bytes;
            report.changed += done.changed;
            report.failures.merge(done.failures);
        }
        let Pass { mut stats, hottest } = pass.into_inner().unwrap();
        stats.hottest = hottest.top(self.rules.hottest);
        stats
    }

    async fn sweep_chain(
        &self,
        chain: ChainId,
        mode: Mode<'_>,
        now: u64,
        pass: &Mutex<Pass>,
        done: &mut CacheReport,
    ) -> Result<()> {
        let mut after: Option<ChunkId> = None;
        loop {
            let page = self.client.list(chain, after, PAGE).await?;
            for (_, error) in page.failures {
                done.failures.add(chain, error);
            }
            let uses = match self.rules.recency {
                _ if page.items.is_empty() => Vec::new(),
                Recency::Read => last_uses(&self.times, chain, &page.items).await?,
                Recency::Created => page
                    .items
                    .iter()
                    .map(|blob| Access {
                        last: blob.meta.created_micros(),
                        reads: 0,
                        observed: false,
                    })
                    .collect(),
            };
            let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(page.items.len());
            for (blob, used) in page.items.iter().zip(uses) {
                tasks.push(Box::pin(async move {
                    (blob, used, self.settle(blob, used, mode, now).await)
                }));
            }
            for (blob, used, fate) in join_all(self.concurrency, tasks).await {
                match fate {
                    Ok(Fate::Removed) => {
                        match mode {
                            Mode::Measure => unreachable!("measuring removes nothing"),
                            Mode::Expire => done.expired += 1,
                            Mode::Shrink(_) => done.evicted += 1,
                        }
                        done.removed_bytes += blob.meta.len;
                    }
                    Ok(Fate::Changed) => done.changed += 1,
                    Ok(Fate::Kept) => pass.lock().unwrap().keep(blob, used, now),
                    Err(error) => done.failures.add(chain, error),
                }
            }
            match page.next {
                Some(next) => after = Some(next),
                None => return Ok(()),
            }
        }
    }

    async fn settle(&self, blob: &Listed, used: Access, mode: Mode<'_>, now: u64) -> Result<Fate> {
        let idle = now.saturating_sub(used.last);
        let goes = match mode {
            Mode::Measure => false,
            Mode::Expire => {
                exceeds(
                    now.saturating_sub(blob.meta.created_micros()),
                    self.rules.max_age,
                ) || exceeds(idle, self.rules.max_idle)
            }
            Mode::Shrink(cut) => cut.lock().unwrap().take(idle, blob.meta.len),
        };
        Ok(if !goes {
            Fate::Kept
        } else if self.client.remove_listed(blob).await? {
            Fate::Removed
        } else {
            Fate::Changed
        })
    }

    async fn sweep_parts(&self, report: &mut CacheReport) {
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(self.chains.len());
        for &chain in &self.chains {
            tasks.push(Box::pin(async move {
                let mut removed = 0;
                let mut failures = Failures::default();
                let mut after = None;
                loop {
                    match self.client.collect(chain, after, PAGE).await {
                        Ok(page) => {
                            removed += page.removed as u64;
                            for (_, error) in page.failures {
                                failures.add(chain, error);
                            }
                            after = page.next;
                        }
                        Err(error) => {
                            failures.add(chain, error);
                            after = None;
                        }
                    }
                    if after.is_none() {
                        return (removed, failures);
                    }
                }
            }));
        }
        for (removed, failures) in join_all(self.concurrency.min(MAX_CHAINS), tasks).await {
            report.parts += removed;
            report.failures.merge(failures);
        }
    }
}

impl Pass {
    fn keep(&mut self, blob: &Listed, used: Access, now: u64) {
        let stats = &mut self.stats;
        stats.blobs += 1;
        stats.bytes += blob.meta.len;
        stats.oldest = Some(stats.oldest.map_or(used.last, |t| t.min(used.last)));
        stats.newest = Some(stats.newest.map_or(used.last, |t| t.max(used.last)));
        stats.idle.add(now.saturating_sub(used.last), blob.meta.len);
        if used.observed {
            let after = used.last.saturating_sub(blob.meta.created_micros());
            stats.reuse.add(after, blob.meta.len);
        }
        self.hottest.add(&blob.key.root, used.reads);
    }
}
