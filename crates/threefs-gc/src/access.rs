//! When blobs were last read, according to every replica that serves them.

use threefs_client::kvcache::Listed;
use threefs_core::{ChainId, NodeId, Result, StatusCode, ThreeFsError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Read {
    /// Microseconds since the Unix epoch, on the replica's clock.
    pub last: u64,
    pub count: u64,
}

/// What one replica remembers about some blobs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reads {
    /// A blob without an entry was certainly not read here after this time.
    /// A replica that lost its memory reports when it began to remember.
    pub horizon: u64,
    /// In request order.
    pub blobs: Vec<Option<Read>>,
}

/// Reads made by background work must not be recorded. Otherwise every scan
/// would make all that it examined look recently used.
pub trait AccessTimes: Send + Sync {
    /// Every replica that may currently answer reads of this chain.
    fn replicas(&self, chain: ChainId) -> Result<Vec<NodeId>>;

    fn reads(
        &self,
        chain: ChainId,
        replica: NodeId,
        blobs: &[Listed],
    ) -> impl Future<Output = Result<Reads>> + Send;
}

/// For storage that does not record reads. Rules that need them then fail.
#[derive(Debug, Clone, Copy, Default)]
pub struct NotTracked;

impl AccessTimes for NotTracked {
    fn replicas(&self, _chain: ChainId) -> Result<Vec<NodeId>> {
        Err(ThreeFsError::unimplemented("read times of stored blobs"))
    }

    async fn reads(&self, _: ChainId, _: NodeId, _: &[Listed]) -> Result<Reads> {
        Err(ThreeFsError::unimplemented("read times of stored blobs"))
    }
}

/// Merged over all replicas.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Access {
    /// The blob was not used after this time. Never earlier than the truth.
    pub last: u64,
    /// Reads that some replica remembers.
    pub reads: u64,
    /// Whether `last` is the time of an actual read.
    pub observed: bool,
}

/// Ask all replicas, since any of them may have served the latest read. One
/// that does not answer could know of a newer read, so its failure is final.
pub(crate) async fn merge(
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
    let replicas = times.replicas(chain)?;
    if replicas.is_empty() {
        return Err(ThreeFsError::new(StatusCode::Unavailable, "no replica"));
    }
    for replica in replicas {
        let answer = times.reads(chain, replica, blobs).await?;
        if answer.blobs.len() != blobs.len() {
            return Err(ThreeFsError::new(
                StatusCode::Internal,
                "wrong number of read times",
            ));
        }
        for (access, read) in merged.iter_mut().zip(answer.blobs) {
            let last = read.map_or(answer.horizon, |read| read.last);
            // On a tie, prefer the actual read.
            if last > access.last || (last == access.last && read.is_some()) {
                access.last = last;
                access.observed = read.is_some();
            }
            access.reads = access
                .reads
                .saturating_add(read.map_or(0, |read| read.count));
        }
    }
    Ok(merged)
}
