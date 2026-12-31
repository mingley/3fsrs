//! Moving a file to another layout while it stays readable.
//!
//! A client copies the contents. Chunk keys contain the layout version, so the
//! copy and the original never meet. Any write session ends the move before it
//! starts, because its writes would miss the copy. Until then, and after a
//! crash of the copying client, the file is as it was.
//!
//! Whatever loses, the copy or the original, becomes garbage. Clients that
//! still use the old layout have the removal delay to notice.

use threefs_proto::services::{Migration, MigrationStep, MoveState, StartMigration, StepMigration};

use super::file::has_writer;
use super::*;

async fn state(txn: &mut impl Transaction, id: InodeId) -> Result<Option<MoveState>> {
    let bytes = txn.get(&keys::migration(id)).await?;
    bytes.map(|bytes| MoveState::decode(&bytes)).transpose()
}

fn put_state(
    txn: &mut impl Transaction,
    id: InodeId,
    version: u16,
    target: Option<Layout>,
) -> Result<()> {
    let state = MoveState { version, target };
    txn.set(&keys::migration(id), state.encode()?)
}

/// The same file with its contents in `layout`.
fn placed(inode: &Inode, layout: Layout) -> Result<Inode> {
    let mut inode = inode.clone();
    inode.file_mut()?.layout = layout;
    Ok(inode)
}

/// A copy in the making, as a file of its own.
pub(super) async fn copy_of(txn: &mut impl Transaction, inode: &Inode) -> Result<Option<Inode>> {
    let target = state(txn, inode.id).await?.and_then(|state| state.target);
    target.map(|target| placed(inode, target)).transpose()
}

impl<K: TransactionalKv, S: FileStorage> MetaStore<K, S> {
    /// Remove the chunks of this version of a file once the delay is over.
    fn retire(&self, txn: &mut K::Transaction, old: &Inode) -> Result<()> {
        let delay = micros(self.0.options.removal_delay);
        let due = self.now().saturating_add(delay);
        let key = keys::retired(old.id, due, old.file()?.layout.version);
        txn.set(&key, old.encode()?)
    }

    /// Give up a copy, if there is one. Every new write session needs this.
    pub(super) async fn end_migration(
        &self,
        txn: &mut K::Transaction,
        inode: &Inode,
    ) -> Result<()> {
        if let Some(MoveState { version, target }) = state(txn, inode.id).await?
            && let Some(target) = target
        {
            self.retire(txn, &placed(inode, target)?)?;
            put_state(txn, inode.id, version, None)?;
        }
        Ok(())
    }

    async fn movable(
        &self,
        txn: &mut K::Transaction,
        caller: &Caller,
        id: InodeId,
    ) -> Result<Inode> {
        let inode = load(txn, id)
            .await?
            .filter(|inode| inode.links > 0)
            .ok_or_else(|| missing("inode does not exist"))?;
        inode.file()?;
        inode.acl.check(&caller.user(), Access::Write)?;
        if inode.acl.iflags & IMMUTABLE != 0 {
            return Err(denied("the file is immutable"));
        }
        Ok(inode)
    }

    pub(super) async fn start_migration_in(
        &self,
        txn: &mut K::Transaction,
        request: &StartMigration,
    ) -> Result<Migration> {
        let mut inode = self.movable(txn, &request.caller, request.inode).await?;
        let id = inode.id;
        if has_writer(txn, id, None).await? {
            return Err(error(StatusCode::LockHeld, "the file is open for writing"));
        }
        self.end_migration(txn, &inode).await?;
        if inode.file()?.lazy_length {
            self.settle(&mut inode).await?;
            put_inode(txn, &inode)?;
        }
        let used = state(txn, id).await?.map_or(0, |state| state.version);
        let version = used
            .max(inode.file()?.layout.version)
            .checked_add(1)
            .ok_or_else(|| error(StatusCode::Unavailable, "the file was moved too often"))?;
        let mut target = self.assign_chains(&request.layout, id)?;
        target.version = version;
        put_state(txn, id, version, Some(target.clone()))?;
        Ok(Migration { inode, target })
    }

    pub(super) async fn step_migration_in(
        &self,
        txn: &mut K::Transaction,
        request: &StepMigration,
    ) -> Result<Inode> {
        let mut inode = self.movable(txn, &request.caller, request.inode).await?;
        let moving = state(txn, inode.id).await?;
        let copy = moving.and_then(|state| {
            let target = state.target?;
            (target.version == request.version).then_some((state.version, target))
        });
        let done = inode.file()?.layout.version == request.version;
        match (request.step, copy) {
            (MigrationStep::Check, Some(_)) => {}
            (MigrationStep::Commit, Some((version, target))) => {
                self.retire(txn, &inode)?;
                inode.file_mut()?.layout = target;
                advance(&mut inode.changed, self.now());
                put_inode(txn, &inode)?;
                put_state(txn, inode.id, version, None)?;
            }
            (MigrationStep::Cancel, Some(_)) => self.end_migration(txn, &inode).await?,
            // Repeated after a lost reply.
            (MigrationStep::Commit, None) if done => {}
            (MigrationStep::Cancel, None) if !done => {}
            _ => {
                return Err(error(
                    StatusCode::VersionMismatch,
                    "the migration ended, because of a writer or another migration",
                ));
            }
        }
        Ok(inode)
    }
}
