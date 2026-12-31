//! Copying a file into another layout, to change its chain table, chunk size
//! or stripe. See [`StartMigration`].

use std::sync::Arc;
use std::time::{Duration, Instant};

use threefs_core::{InodeId, Result, UserInfo};
use threefs_proto::services::{
    Inode, Layout, MetaService, MigrationStep, PathAt, StartMigration, StepMigration,
};

use super::{FileData, FsClient, call};
use crate::store::FileStore;

/// Bytes copied at a time, or one chunk if that is more.
const STEP: usize = 8 << 20;
/// Much shorter than any sensible removal delay.
const CHECK: Duration = Duration::from_secs(10);

impl<M: MetaService + Send, S: FileStore + 'static> FsClient<M, S> {
    /// Move the contents of a file to `layout`. Others can read it meanwhile.
    /// A file that is open for writing is refused with `LockHeld`. If someone
    /// opens it for writing during the copy, the copy is dropped and this fails
    /// with `VersionMismatch`. The file is unharmed after any error.
    pub async fn migrate(&self, user: &UserInfo, path: PathAt, layout: Layout) -> Result<Inode> {
        let id = self.stat(user, path, true).await?.id;
        let request = StartMigration {
            caller: self.caller(user),
            inode: id,
            layout,
        };
        let started = call!(self, start_migration, request)?;
        let version = started.target.version;
        let copied = self
            .copy(user, version, &started.inode, started.target)
            .await;
        let step = match copied {
            Ok(()) => MigrationStep::Commit,
            Err(_) => MigrationStep::Cancel,
        };
        let ended = self.step_migration(user, id, version, step).await;
        copied.and(ended)
    }

    async fn step_migration(
        &self,
        user: &UserInfo,
        inode: InodeId,
        version: u16,
        step: MigrationStep,
    ) -> Result<Inode> {
        let request = StepMigration {
            caller: self.caller(user),
            inode,
            version,
            step,
        };
        call!(self, step_migration, request)
    }

    async fn copy(
        &self,
        user: &UserInfo,
        version: u16,
        inode: &Inode,
        target: Layout,
    ) -> Result<()> {
        let length = inode.file()?.length;
        let chunk = target.chunk_size as usize;
        let mut copy = inode.clone();
        copy.file_mut()?.layout = target;
        let from = FileData::resolve(inode, &self.0.tables).await?;
        let to = FileData::resolve(&copy, &self.0.tables).await?;
        let (store, limit) = (Arc::clone(&self.0.store), self.0.config.concurrency);
        let step = (STEP / chunk).max(1) * chunk;
        let mut checked = Instant::now();
        let mut offset = 0;
        while offset < length {
            if checked.elapsed() > CHECK {
                self.step_migration(user, inode.id, version, MigrationStep::Check)
                    .await?;
                checked = Instant::now();
            }
            let len = (length - offset).min(step as u64) as usize;
            let mut data = from.read(&*store, limit, offset, len, length).await?.data;
            data.truncate(len);
            // Whole chunks of zeros stay holes. Metadata knows the length.
            let mut at = offset;
            let mut run = at;
            let mut pending = data.clone();
            for part in data.chunks(chunk) {
                if part.iter().all(|&byte| byte == 0) {
                    let before = pending.split_to((at - run) as usize);
                    to.write(&*store, limit, run, before).await?;
                    let _hole = pending.split_to(part.len());
                    run = at + part.len() as u64;
                }
                at += part.len() as u64;
            }
            to.write(&*store, limit, run, pending).await?;
            offset += len as u64;
        }
        Ok(())
    }
}
