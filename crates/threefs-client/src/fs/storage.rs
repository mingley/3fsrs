use threefs_core::Result;
use threefs_meta::FileStorage;
use threefs_proto::services::{FilesystemStats, Inode};

use super::{ChainTables, FileData};
use crate::store::FileStore;

/// The view of chunk storage that a metadata service needs.
#[derive(Debug, Clone)]
pub struct StoredFiles<S> {
    store: S,
    tables: ChainTables,
    concurrency: usize,
}

impl<S: FileStore> StoredFiles<S> {
    /// `concurrency` limits the storage calls in flight for one file.
    pub fn new(store: S, tables: ChainTables, concurrency: usize) -> Self {
        Self {
            store,
            tables,
            concurrency,
        }
    }
}

impl<S: FileStore + 'static> FileStorage for StoredFiles<S> {
    async fn length(&self, file: &Inode) -> Result<u64> {
        let data = FileData::resolve(file, &self.tables).await?;
        data.stored_length(&self.store, self.concurrency).await
    }

    async fn remove(&self, file: &Inode) -> Result<()> {
        let data = FileData::resolve(file, &self.tables).await?;
        data.truncate(&self.store, self.concurrency, 0).await
    }

    async fn stats(&self) -> Result<FilesystemStats> {
        self.store.stats(&self.tables.chains()).await
    }
}
