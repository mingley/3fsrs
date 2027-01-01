//! When blobs were last read, according to every replica that serves them.

use std::sync::Arc;
use std::time::Duration;

use threefs_client::kvcache::Listed;
use threefs_core::{ChainId, Result, StatusCode, ThreeFsError};
use threefs_proto::services::{ChainEpoch, ListAccesses};
use threefs_storage::{RouteSource, StorageClient};

/// What one replica knows about one blob.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Read {
    /// The replica did not serve the blob to a client after this time, in
    /// microseconds since the Unix epoch on its own clock.
    pub last: u64,
    /// Reads that it remembers. At zero, `last` is only as far back as it can
    /// tell. A replica that restarted reports when that was.
    pub count: u64,
}

/// Reads made by background work must not be recorded. Otherwise every scan
/// would make all that it examined look recently used.
pub trait AccessTimes: Send + Sync {
    /// One answer from every replica that may serve reads of this chain, each
    /// in the order of `blobs`. Fails if one of them does not answer, because
    /// it could know of a newer read.
    fn reads(
        &self,
        chain: ChainId,
        blobs: &[Listed],
    ) -> impl Future<Output = Result<Vec<Vec<Read>>>> + Send;
}

/// For storage that does not record reads. Rules that need them then fail.
#[derive(Debug, Clone, Copy, Default)]
pub struct NotTracked;

impl AccessTimes for NotTracked {
    async fn reads(&self, _: ChainId, _: &[Listed]) -> Result<Vec<Vec<Read>>> {
        Err(ThreeFsError::unimplemented("read times of stored blobs"))
    }
}

/// Asks the storage servers of a cluster.
pub struct ReplicaTimes<S> {
    client: Arc<StorageClient<S>>,
    source: Arc<S>,
    budget: Duration,
}

impl<S: RouteSource> ReplicaTimes<S> {
    /// `source` should be the one that `client` uses. `budget` limits the
    /// wait for each replica.
    pub fn new(client: Arc<StorageClient<S>>, source: Arc<S>, budget: Duration) -> Self {
        Self {
            client,
            source,
            budget,
        }
    }
}

impl<S: RouteSource> AccessTimes for ReplicaTimes<S> {
    async fn reads(&self, chain: ChainId, blobs: &[Listed]) -> Result<Vec<Vec<Read>>> {
        let routing = self.source.snapshot().await?;
        let route = routing.chains.get(&chain).ok_or_else(|| {
            ThreeFsError::new(StatusCode::NotFound, format!("{chain} does not exist"))
        })?;
        // Every replica checks the version. So these were all that served at
        // the time of the first answer.
        let request = ListAccesses {
            at: ChainEpoch {
                chain,
                version: route.version,
            },
            chunks: blobs.iter().map(|blob| blob.head().clone()).collect(),
        };
        let mut answers = Vec::new();
        for member in route.serving() {
            let answer = self.client.ask(member, &request, self.budget).await?;
            let reads = answer.accesses.iter().map(|access| Read {
                last: access.last,
                count: access.count.into(),
            });
            answers.push(reads.collect());
        }
        Ok(answers)
    }
}

/// The last use of a blob, merged over all replicas.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Access {
    /// The blob was not used after this time. Never earlier than the truth.
    pub last: u64,
    /// Reads that some replica remembers.
    pub reads: u64,
    /// Whether `last` is the time of an actual read.
    pub observed: bool,
}

/// When each of `blobs` was last used, in the same order. They all have to be
/// on `chain`, and be no more than one listing returns
/// ([`threefs_storage::MAX_LIST_ROWS`]). Any replica may have served the latest
/// read, so this fails if one of them does not answer.
pub async fn last_uses(
    times: &impl AccessTimes,
    chain: ChainId,
    blobs: &[Listed],
) -> Result<Vec<Access>> {
    let mut merged: Vec<_> = blobs
        .iter()
        .map(|blob| Access {
            last: blob.meta.created_micros(),
            reads: 0,
            observed: false,
        })
        .collect();
    let answers = times.reads(chain, blobs).await?;
    if answers.is_empty() {
        return Err(ThreeFsError::new(StatusCode::Unavailable, "no replica"));
    }
    for answer in answers {
        if answer.len() != blobs.len() {
            return Err(ThreeFsError::new(
                StatusCode::Internal,
                "wrong number of read times",
            ));
        }
        for (access, read) in merged.iter_mut().zip(answer) {
            let known = read.count > 0;
            // On a tie, prefer the actual read.
            if read.last > access.last || (read.last == access.last && known) {
                access.last = read.last;
                access.observed = known;
            }
            access.reads = access.reads.saturating_add(read.count);
        }
    }
    Ok(merged)
}
