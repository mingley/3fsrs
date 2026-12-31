//! Schedules the maintenance of one BlobKV table. The client crate defines
//! what may be removed and why that is safe.

use std::sync::Arc;
use std::time::Duration;

use threefs_client::blobkv::MaintainOptions;
use threefs_client::{BlobKvClient, ChunkStore};
use threefs_core::{ChainId, Result};

use crate::{Failures, PAGE, Task, check_chains, invalid, join_all};

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BlobRules {
    /// Rewrite the live values of a chunk below this share of its bytes.
    pub min_live: f64,
    /// Forget deletions of this age. A put that carries an older timestamp
    /// than a forgotten deletion succeeds. `None` keeps them all.
    pub retention: Option<Duration>,
}

impl Default for BlobRules {
    fn default() -> Self {
        Self {
            min_live: MaintainOptions::default().min_live,
            retention: Some(Duration::from_secs(7 * 24 * 3600)),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BlobReport {
    pub chunks: u64,
    pub removed_chunks: u64,
    pub relocated: u64,
    pub live_bytes: u64,
    /// Found dead in this pass, including what was removed.
    pub dead_bytes: u64,
    pub forgotten: u64,
    pub failures: Failures,
}

pub struct BlobCollector<S> {
    client: Arc<BlobKvClient<S>>,
    chunk_chains: Vec<ChainId>,
    key_chains: Vec<ChainId>,
    rules: BlobRules,
    concurrency: usize,
}

impl<S: ChunkStore> BlobCollector<S> {
    /// `chunk_chains` must contain every chain that ever held chunks of the
    /// table, also those that no longer receive new ones.
    pub fn new(
        client: Arc<BlobKvClient<S>>,
        chunk_chains: Vec<ChainId>,
        key_chains: Vec<ChainId>,
        rules: BlobRules,
        concurrency: usize,
    ) -> Result<Self> {
        check_chains(&chunk_chains, concurrency)?;
        check_chains(&key_chains, concurrency)?;
        if !(0.0..=1.0).contains(&rules.min_live) {
            return Err(invalid("a share must be between zero and one"));
        }
        Ok(Self {
            client,
            chunk_chains,
            key_chains,
            rules,
            concurrency,
        })
    }

    /// One pass over the table. Fails to do more on a chain that fails.
    pub async fn run(&self) -> BlobReport {
        let mut tasks: Vec<Task<'_, BlobReport>> = Vec::new();
        for &chain in &self.chunk_chains {
            tasks.push(Box::pin(self.maintain(chain)));
        }
        if let Some(retention) = self.rules.retention {
            for &chain in &self.key_chains {
                tasks.push(Box::pin(self.forget(chain, retention)));
            }
        }
        let mut report = BlobReport::default();
        for part in join_all(self.concurrency, tasks).await {
            report.chunks += part.chunks;
            report.removed_chunks += part.removed_chunks;
            report.relocated += part.relocated;
            report.live_bytes += part.live_bytes;
            report.dead_bytes += part.dead_bytes;
            report.forgotten += part.forgotten;
            report.failures.merge(part.failures);
        }
        report
    }

    async fn maintain(&self, chain: ChainId) -> BlobReport {
        let mut report = BlobReport::default();
        let options = MaintainOptions {
            min_live: self.rules.min_live,
        };
        let mut after = None;
        loop {
            match self.client.maintain(chain, after, PAGE, options).await {
                Ok(page) => {
                    report.chunks += page.scanned as u64;
                    report.removed_chunks += page.removed as u64;
                    report.relocated += page.relocated as u64;
                    report.live_bytes += page.live_bytes;
                    report.dead_bytes += page.dead_bytes;
                    for (_, error) in page.failures {
                        report.failures.add(chain, error);
                    }
                    after = page.next;
                }
                Err(error) => {
                    report.failures.add(chain, error);
                    return report;
                }
            }
            if after.is_none() {
                return report;
            }
        }
    }

    async fn forget(&self, chain: ChainId, retention: Duration) -> BlobReport {
        let mut report = BlobReport::default();
        let mut after = None;
        loop {
            let page = self
                .client
                .purge_tombstones(chain, after, PAGE, retention)
                .await;
            match page {
                Ok(page) => {
                    report.forgotten += page.removed as u64;
                    after = page.next;
                }
                Err(error) => {
                    report.failures.add(chain, error);
                    return report;
                }
            }
            if after.is_none() {
                return report;
            }
        }
    }
}
