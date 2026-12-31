//! The RPC contract on top of the transactions.

use threefs_proto::services::{
    AbsolutePath, CloseFile, CreateFile, DirectoryPage, FilesystemStats, InodeBatch, KeepAlive,
    Lease, ListDirectory, LockDirectory, MAX_PAGE, MakeDirectory, MakeLink, MakeSpecial,
    MakeSymlink, MetaDone, MetaService, Migration, OpenFile, OpenedFile, PruneSessions, RealPath,
    RemoveEntry, RenameEntry, SetAttributes, StartMigration, StatFilesystem, StatInodes, StatPath,
    StepMigration, SyncFile,
};

use super::resolve::find;
use super::*;

impl<K: TransactionalKv, S: FileStorage> MetaStore<K, S> {
    async fn stat_in(&self, txn: &mut K::Transaction, request: &StatPath) -> Result<Inode> {
        let user = request.caller.user();
        let inode = find(txn, &user, &request.path, request.follow, false).await?;
        with_times(txn, inode).await
    }

    async fn inodes_in(
        &self,
        txn: &mut K::Transaction,
        request: &StatInodes,
    ) -> Result<InodeBatch> {
        if request.inodes.len() > MAX_PAGE as usize {
            return Err(invalid("too many inodes in one request"));
        }
        let mut inodes = Vec::with_capacity(request.inodes.len());
        for id in &request.inodes {
            inodes.push(match peek(txn, *id).await? {
                Some(inode) => Some(with_times(txn, inode).await?),
                None => None,
            });
        }
        Ok(InodeBatch { inodes })
    }
}

impl<K: TransactionalKv, S: FileStorage> MetaService for MetaStore<K, S> {
    async fn stat_path(&self, request: StatPath) -> Result<Inode> {
        transact!(self, read, |txn| self.stat_in(&mut txn, &request))
    }

    async fn stat_inodes(&self, request: StatInodes) -> Result<InodeBatch> {
        transact!(self, read, |txn| self.inodes_in(&mut txn, &request))
    }

    async fn open_file(&self, request: OpenFile) -> Result<OpenedFile> {
        transact!(self, write, |txn| self.open_in(&mut txn, &request))
    }

    async fn create_file(&self, request: CreateFile) -> Result<OpenedFile> {
        transact!(self, write, |txn| self.create_in(&mut txn, &request))
    }

    async fn sync_file(&self, request: SyncFile) -> Result<Inode> {
        transact!(self, write, |txn| self.sync_in(&mut txn, &request))
    }

    async fn close_file(&self, request: CloseFile) -> Result<Inode> {
        transact!(self, write, |txn| self.close_in(&mut txn, &request))
    }

    async fn make_directory(&self, request: MakeDirectory) -> Result<Inode> {
        transact!(self, write, |txn| self.directory_in(&mut txn, &request))
    }

    async fn make_symlink(&self, request: MakeSymlink) -> Result<Inode> {
        transact!(self, write, |txn| self.symlink_in(&mut txn, &request))
    }

    async fn make_special(&self, request: MakeSpecial) -> Result<Inode> {
        transact!(self, write, |txn| self.special_in(&mut txn, &request))
    }

    async fn make_link(&self, request: MakeLink) -> Result<Inode> {
        transact!(self, write, |txn| self.link_in(&mut txn, &request))
    }

    async fn remove_entry(&self, request: RemoveEntry) -> Result<MetaDone> {
        transact!(self, write, |txn| self.remove_in(&mut txn, &request)).map(|()| MetaDone {})
    }

    async fn rename_entry(&self, request: RenameEntry) -> Result<Inode> {
        transact!(self, write, |txn| self.rename_in(&mut txn, &request))
    }

    async fn list_directory(&self, request: ListDirectory) -> Result<DirectoryPage> {
        transact!(self, read, |txn| self.list_in(&mut txn, &request))
    }

    async fn set_attributes(&self, request: SetAttributes) -> Result<Inode> {
        transact!(self, write, |txn| self
            .set_attributes_in(&mut txn, &request))
    }

    async fn real_path(&self, request: RealPath) -> Result<AbsolutePath> {
        transact!(self, write, |txn| self.real_path_in(&mut txn, &request))
    }

    async fn lock_directory(&self, request: LockDirectory) -> Result<MetaDone> {
        transact!(self, write, |txn| self.lock_in(&mut txn, &request)).map(|()| MetaDone {})
    }

    async fn keep_alive(&self, request: KeepAlive) -> Result<Lease> {
        let lease = transact!(self, write, |txn| self.keep_alive_in(&mut txn, &request))?;
        self.note_opened(&request.opened);
        Ok(lease)
    }

    async fn prune_sessions(&self, request: PruneSessions) -> Result<MetaDone> {
        transact!(self, write, |txn| self.prune_in(&mut txn, &request)).map(|()| MetaDone {})
    }

    async fn start_migration(&self, request: StartMigration) -> Result<Migration> {
        transact!(self, write, |txn| self
            .start_migration_in(&mut txn, &request))
    }

    async fn step_migration(&self, request: StepMigration) -> Result<Inode> {
        transact!(self, write, |txn| self
            .step_migration_in(&mut txn, &request))
    }

    async fn stat_filesystem(&self, _request: StatFilesystem) -> Result<FilesystemStats> {
        self.0.storage.stats().await
    }
}
