use std::sync::Arc;
use std::time::Duration;

use threefs_core::{Result, StatusCode, ThreeFsError};
use threefs_meta::FileStorage;
use threefs_proto::services::{FilesystemStats, Inode};

use tokio::sync::Mutex;
use tokio::time::Instant;

use super::{ChainTables, FileData, blobdir};
use crate::store::FileStore;

/// A server that has not caught up with the routing is a matter of time, but the
/// metadata service would pass on the code as an answer about the file.
fn later(error: ThreeFsError) -> ThreeFsError {
    match error.code() {
        StatusCode::VersionMismatch => {
            ThreeFsError::new(StatusCode::Unavailable, error.to_string())
        }
        _ => error,
    }
}

/// How long the free space is remembered. Each question goes to every chain.
const STATS_AGE: Duration = Duration::from_secs(5);

/// The view of chunk storage that a metadata service needs.
#[derive(Debug, Clone)]
pub struct StoredFiles<S> {
    store: S,
    tables: ChainTables,
    concurrency: usize,
    /// Locked while asking, so that nobody else asks meanwhile.
    stats: Arc<Mutex<Option<(Instant, FilesystemStats)>>>,
}

impl<S: FileStore> StoredFiles<S> {
    /// `concurrency` limits the storage calls in flight for one file.
    pub fn new(store: S, tables: ChainTables, concurrency: usize) -> Self {
        Self {
            store,
            tables,
            concurrency,
            stats: Arc::default(),
        }
    }
}

impl<S: FileStore + 'static> FileStorage for StoredFiles<S> {
    async fn length(&self, file: &Inode) -> Result<u64> {
        let data = FileData::resolve(file, &self.tables).await.map_err(later)?;
        let length = data.stored_length(&self.store, self.concurrency).await;
        length.map_err(later)
    }

    async fn remove(&self, file: &Inode) -> Result<()> {
        if file.holds_blobs() {
            let removed = blobdir::remove_all(&self.store, &self.tables, self.concurrency, file);
            return removed.await.map_err(later);
        }
        let data = FileData::resolve(file, &self.tables).await.map_err(later)?;
        let removed = data.truncate(&self.store, self.concurrency, 0).await;
        removed.map_err(later)
    }

    async fn holds_blobs(&self, directory: &Inode) -> Result<bool> {
        let any = blobdir::any(&self.store, &self.tables, self.concurrency, directory);
        any.await.map_err(later)
    }

    async fn stats(&self) -> Result<FilesystemStats> {
        let mut known = self.stats.lock().await;
        if let Some((at, stats)) = &*known
            && at.elapsed() < STATS_AGE
        {
            return Ok(stats.clone());
        }
        let stats = self.store.stats(&self.tables.chains()).await;
        let stats = stats.map_err(later)?;
        *known = Some((Instant::now(), stats.clone()));
        Ok(stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routing_that_is_behind_is_no_final_answer() {
        let code = |code| later(ThreeFsError::new(code, "reason")).code();
        assert_eq!(code(StatusCode::VersionMismatch), StatusCode::Unavailable);
        assert_eq!(
            code(StatusCode::ChecksumMismatch),
            StatusCode::ChecksumMismatch
        );
    }
}
