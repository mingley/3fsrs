//! Background reclamation on chunk chains.
//!
//! - [`CacheCollector`]: evicts cached blobs by age, idle time and size, and
//!   reports how a table is used.
//! - [`FileCollector`]: removes file chunks whose inode no longer exists.
//! - [`BlobCollector`]: compacts BlobKV chunks and forgets old deletions.
//! - [`GcWorker`]: runs any of them periodically.
//!
//! Every removal is conditional on the version that was examined, and every
//! pass can stop anywhere and start over. Several workers may cover the same
//! chains. They only repeat each other's reads.
//!
//! Only keys of these three kinds are ever listed. The fragments of striped
//! values belong to the erasure-coding worker.

mod access;
mod blobkv;
mod cache;
mod files;
mod stats;
mod worker;

pub use access::{Access, AccessTimes, NotTracked, Read, ReplicaTimes, last_uses};
pub use blobkv::{BlobCollector, BlobReport, BlobRules};
pub use cache::{CacheCollector, CacheReport, CacheRules, MAX_CHAINS, Recency};
pub use files::{FileCollector, FileReport, FileRules, Inodes};
pub use stats::{Ages, HotRoot, TableStats};
pub use worker::{GcWorker, Job, JobStatus, Summary};

use std::fmt;
use std::pin::Pin;

use futures_util::stream::{FuturesUnordered, StreamExt};
use threefs_core::{ChainId, ImplementationState, Result, StatusCode, SubsystemInfo, ThreeFsError};

/// Keys per page. The most that one storage listing returns.
const PAGE: usize = threefs_storage::MAX_LIST_ROWS as usize;

/// What went wrong in a pass that carried on with the rest.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Failures {
    pub count: usize,
    /// The first one, and the chain where it happened.
    pub first: Option<(ChainId, ThreeFsError)>,
}

impl Failures {
    fn add(&mut self, chain: ChainId, error: ThreeFsError) {
        self.count += 1;
        self.first.get_or_insert((chain, error));
    }

    fn merge(&mut self, other: Self) {
        self.count += other.count;
        if self.first.is_none() {
            self.first = other.first;
        }
    }
}

impl fmt::Display for Failures {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} failures", self.count)?;
        if let Some((chain, error)) = &self.first {
            write!(f, ", first on chain {}: {error}", chain.get())?;
        }
        Ok(())
    }
}

fn invalid(reason: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, reason)
}

/// Erased, so that callers' futures stay `Send` for every borrow lifetime.
type Task<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Await every task, at most `limit` at a time. Outputs arrive in any order.
async fn join_all<T: Send>(limit: usize, tasks: Vec<Task<'_, T>>) -> Vec<T> {
    let mut done = Vec::with_capacity(tasks.len());
    let mut waiting = tasks.into_iter();
    let mut running: FuturesUnordered<_> = waiting.by_ref().take(limit.max(1)).collect();
    while let Some(output) = running.next().await {
        done.push(output);
        running.extend(waiting.next());
    }
    done
}

fn check_chains(chains: &[ChainId], concurrency: usize) -> Result<()> {
    let distinct: std::collections::BTreeSet<_> = chains.iter().collect();
    if chains.is_empty() || distinct.len() != chains.len() || concurrency == 0 {
        return Err(invalid("expected distinct chains and nonzero concurrency"));
    }
    Ok(())
}

/// Returns subsystem metadata for `threefs-gc`.
#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-gc",
        upstream_path: "src/gc_worker",
        target_phase: "Phase 7",
        state: ImplementationState::Partial,
    }
}
