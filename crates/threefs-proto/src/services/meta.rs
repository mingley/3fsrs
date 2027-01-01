//! Metadata messages and the inode schema.
//!
//! The same encoding serves the wire and the durable store, so stored values
//! begin with the protocol number of their format, too. They can be much older
//! than the oldest supported peer, hence a field keeps its number forever.
//! Names are raw bytes, as in
//! POSIX. All times are signed microseconds since the Unix epoch.

use bytes::Bytes;
use threefs_core::{
    ChunkId, ClientId, Gid, InodeId, Result, StatusCode, ThreeFsError, Uid, UserInfo,
};

use super::RpcRequest;
use super::wire::{self, Body, Reader, Writer};
use crate::{MessagePacket, ServiceId, invalid, protocol};

mod layout;
pub use layout::{
    ChainRef, ChainSelection, DEFAULT_CHUNK, Layout, MAX_CHUNK, MAX_STRIPE, StripeMap,
};
pub(super) mod replica;
pub use replica::*;

pub const ROOT_INODE: InodeId = InodeId(0);
/// Longest name of one path component, in bytes.
pub const MAX_NAME: usize = 255;
/// Longest path or symbolic link target, in bytes.
pub const MAX_PATH: usize = 4096;
/// Most entries in one directory page and most inodes in one batch.
pub const MAX_PAGE: u32 = 1024;

pub const PERMISSION_BITS: u32 = 0o7777;
pub const SET_UID: u32 = 0o4000;
pub const SET_GID: u32 = 0o2000;
pub const STICKY: u32 = 0o1000;
/// Linux `FS_IMMUTABLE_FL`. Blocks writes, renames, links and removal.
pub const IMMUTABLE: u32 = 0x10;
/// Linux `FS_HUGE_FILE_FL`. The owner may set it. It has no effect here.
pub const HUGE_FILE: u32 = 0x4_0000;

// Unit-only enums. The discriminant is the tag on the wire.
macro_rules! tags {
    ($(#[$doc:meta])* $name:ident { $($(#[$item:meta])* $variant:ident = $tag:literal $(since $since:literal)?),+ $(,)? }) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        #[repr(u8)]
        pub enum $name { $($(#[$item])* $variant = $tag),+ }

        impl Body for $name {
            fn write(&self, out: &mut Writer) -> Result<()> {
                match self { $(Self::$variant => { $(out.need($since);)? })+ }
                (*self as u8).write(out)
            }

            fn read(input: &mut Reader) -> Result<Self> {
                match u8::read(input)? {
                    $($tag => Ok(Self::$variant),)+
                    _ => Err(invalid(concat!("unknown ", stringify!($name)))),
                }
            }

            #[cfg(test)]
            fn sample(seed: &mut crate::services::golden::Seed) -> Self {
                let known = [$((1_u8 $(.max($since))?, $tag)),+];
                match seed.choose(&known) {
                    $($tag => Self::$variant,)+
                    _ => unreachable!(),
                }
            }
        }
    };
}

message! {
    /// Who is asking. The server trusts these fields, so the transport must
    /// authenticate its peers. A nonzero `request` identifies one logical
    /// mutation of `client`. Send the same value again when retrying after a
    /// timeout, and a mutation that already took effect is not repeated.
    Caller {
        uid: Uid,
        gid: Gid,
        groups: Vec<Gid>,
        client: ClientId,
        request: u128,
    }
}

impl Caller {
    #[must_use]
    pub fn user(&self) -> UserInfo {
        UserInfo {
            uid: self.uid,
            gid: self.gid,
            groups: self.groups.clone(),
        }
    }
}

message! {
    /// A path relative to a directory inode. An empty path names `parent`
    /// itself, of any type. A leading slash starts at the root instead.
    PathAt { parent: InodeId, path: Bytes }
}

impl PathAt {
    #[must_use]
    pub fn inode(inode: InodeId) -> Self {
        Self::new(inode, Bytes::new())
    }

    #[must_use]
    pub fn new(parent: InodeId, path: impl Into<Bytes>) -> Self {
        Self {
            parent,
            path: path.into(),
        }
    }

    #[must_use]
    pub fn root(path: impl Into<Bytes>) -> Self {
        Self::new(ROOT_INODE, path)
    }
}

message! {
    /// Ownership, permission bits (`0o7777`) and Linux inode flags.
    Acl { uid: Uid, gid: Gid, mode: u32, iflags: u32 }
}

tags! {
    /// Requested access, with the POSIX permission bit values.
    Access { Execute = 1, Write = 2, Read = 4, ReadWrite = 6 }
}

impl Access {
    #[must_use]
    pub const fn writes(self) -> bool {
        self as u8 & 2 != 0
    }
}

impl Acl {
    /// The first matching class decides: owner, then group, then others. Root
    /// always passes.
    pub fn check(&self, user: &UserInfo, access: Access) -> Result<()> {
        let shift = if user.uid == self.uid {
            6
        } else if user.in_group(self.gid) {
            3
        } else {
            0
        };
        let wanted = access as u32;
        if user.is_root() || (self.mode >> shift) & wanted == wanted {
            return Ok(());
        }
        Err(ThreeFsError::new(
            StatusCode::PermissionDenied,
            format!("mode {:04o} denies {access:?}", self.mode),
        ))
    }
}

tags! {
    /// A FIFO or socket has a name and attributes only. Client hosts implement
    /// the pipe or socket itself.
    SpecialKind { Fifo = 0, Socket = 1 }
}

tags! {
    EntryKind { File = 0, Directory = 1, Symlink = 2, Fifo = 3, Socket = 4 }
}

message! {
    /// `length` is exact unless `lazy_length` is set. Then it is only a lower
    /// bound inside the last data chunk, and the exact end of the file comes
    /// from that chunk's stored length. Each truncation that may shorten the
    /// file increments `truncate_version`.
    FileData {
        length: u64,
        truncate_version: u64,
        lazy_length: bool,
        layout: Layout,
    }
}

message! {
    /// `parent` and `name` locate the directory's only entry. The layout is a
    /// template for new files. While a client holds `lock`, only that client
    /// may change the entries.
    DirectoryData {
        parent: InodeId,
        name: Bytes,
        layout: Layout,
        lock: Option<ClientId>,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InodeData {
    File(FileData),
    Directory(DirectoryData),
    Symlink(Bytes),
    Special(SpecialKind),
    /// A directory whose files are known to storage only. It has no entries
    /// here, its layout is complete, and its lock is never taken.
    Blobs(DirectoryData),
}

impl Body for InodeData {
    fn write(&self, out: &mut Writer) -> Result<()> {
        match self {
            Self::File(file) => {
                0_u8.write(out)?;
                file.write(out)
            }
            Self::Directory(directory) => {
                1_u8.write(out)?;
                directory.write(out)
            }
            Self::Symlink(target) => {
                2_u8.write(out)?;
                target.write(out)
            }
            Self::Special(kind) => {
                3_u8.write(out)?;
                kind.write(out)
            }
            Self::Blobs(directory) => {
                4_u8.write(out)?;
                directory.write(out)
            }
        }
    }

    fn read(input: &mut Reader) -> Result<Self> {
        Ok(match u8::read(input)? {
            0 => Self::File(Body::read(input)?),
            1 => Self::Directory(Body::read(input)?),
            2 => Self::Symlink(Body::read(input)?),
            3 => Self::Special(Body::read(input)?),
            4 => Self::Blobs(Body::read(input)?),
            _ => return Err(invalid("unknown inode type")),
        })
    }

    #[cfg(test)]
    fn sample(seed: &mut crate::services::golden::Seed) -> Self {
        match seed.pick(5) {
            0 => Self::File(Body::sample(seed)),
            1 => Self::Directory(Body::sample(seed)),
            2 => Self::Symlink(Body::sample(seed)),
            3 => Self::Special(Body::sample(seed)),
            _ => Self::Blobs(Body::sample(seed)),
        }
    }
}

message! {
    /// A directory always has one link. An inode without links stays readable
    /// by ID until garbage collection removes it.
    Inode {
        id: InodeId,
        acl: Acl,
        links: u32,
        accessed: i64,
        modified: i64,
        changed: i64,
        data: InodeData,
    }
}

impl Inode {
    pub fn encode(&self) -> Result<Bytes> {
        wire::encode(protocol::STORED, 1, self)
    }

    pub fn decode(bytes: &Bytes) -> Result<Self> {
        wire::decode(bytes)
    }

    #[must_use]
    pub const fn kind(&self) -> EntryKind {
        match self.data {
            InodeData::File(_) => EntryKind::File,
            InodeData::Directory(_) | InodeData::Blobs(_) => EntryKind::Directory,
            InodeData::Symlink(_) => EntryKind::Symlink,
            InodeData::Special(SpecialKind::Fifo) => EntryKind::Fifo,
            InodeData::Special(SpecialKind::Socket) => EntryKind::Socket,
        }
    }

    pub fn file(&self) -> Result<&FileData> {
        match &self.data {
            InodeData::File(file) => Ok(file),
            InodeData::Directory(_) | InodeData::Blobs(_) => Err(is_directory()),
            _ => Err(not_file()),
        }
    }

    pub fn file_mut(&mut self) -> Result<&mut FileData> {
        match &mut self.data {
            InodeData::File(file) => Ok(file),
            InodeData::Directory(_) | InodeData::Blobs(_) => Err(is_directory()),
            _ => Err(not_file()),
        }
    }

    #[must_use]
    pub const fn holds_blobs(&self) -> bool {
        matches!(self.data, InodeData::Blobs(_))
    }

    pub fn directory(&self) -> Result<&DirectoryData> {
        match &self.data {
            InodeData::Directory(directory) | InodeData::Blobs(directory) => Ok(directory),
            _ => Err(not_directory()),
        }
    }

    pub fn directory_mut(&mut self) -> Result<&mut DirectoryData> {
        match &mut self.data {
            InodeData::Directory(directory) | InodeData::Blobs(directory) => Ok(directory),
            _ => Err(not_directory()),
        }
    }

    /// Storage key of one chunk of this file.
    pub fn chunk_id(&self, chunk: u32) -> Result<ChunkId> {
        Ok(file_chunk_id(self.id, self.file()?.layout.version, chunk))
    }
}

fn is_directory() -> ThreeFsError {
    ThreeFsError::new(StatusCode::IsDirectory, "inode is a directory")
}

fn not_directory() -> ThreeFsError {
    ThreeFsError::new(StatusCode::NotDirectory, "inode is not a directory")
}

fn not_file() -> ThreeFsError {
    ThreeFsError::new(StatusCode::NotFile, "inode is not a regular file")
}

/// Chunk keys of files start with two zero bytes, then the inode, the layout
/// version and the chunk index, all big endian. The keys of one file are
/// contiguous and in order on every chain. Other key spaces must start with
/// different bytes.
#[must_use]
pub fn file_chunk_id(inode: InodeId, layout_version: u16, chunk: u32) -> ChunkId {
    let mut key = Vec::with_capacity(16);
    key.extend_from_slice(&[0, 0]);
    key.extend_from_slice(&inode.get().to_be_bytes());
    key.extend_from_slice(&layout_version.to_be_bytes());
    key.extend_from_slice(&chunk.to_be_bytes());
    ChunkId::new(key)
}

/// The inverse of [`file_chunk_id`], or `None` for a key of another space.
#[must_use]
pub fn parse_file_chunk_id(key: &ChunkId) -> Option<(InodeId, u16, u32)> {
    let key: &[u8; 16] = key.as_bytes().try_into().ok()?;
    if key[..2] != [0, 0] {
        return None;
    }
    Some((
        InodeId(u64::from_be_bytes(key[2..10].try_into().ok()?)),
        u16::from_be_bytes([key[10], key[11]]),
        u32::from_be_bytes(key[12..].try_into().ok()?),
    ))
}

message! {
    /// `request` identifies the client and mutation that made this entry, to
    /// recognize its retry. Zero if that is not possible.
    DirectoryEntry { inode: InodeId, kind: EntryKind, request: u128 }
}

impl DirectoryEntry {
    pub fn encode(&self) -> Result<Bytes> {
        wire::encode(protocol::STORED, 1, self)
    }

    pub fn decode(bytes: &Bytes) -> Result<Self> {
        wire::decode(bytes)
    }
}

message! {
    /// Resolve a path. `follow` applies to a final symbolic link. Links in the
    /// middle of a path are always followed.
    StatPath { caller: Caller, path: PathAt, follow: bool }
}

message! {
    /// Read up to [`MAX_PAGE`] inodes by ID without permission checks on the
    /// directories above them.
    StatInodes { inodes: Vec<InodeId> }
}
message! {
    /// In request order, with `None` for an inode that does not exist.
    InodeBatch { inodes: Vec<Option<Inode>> }
}

message! {
    /// Open an existing file, or a directory for reading.
    ///
    /// Write access needs a `session` that is unique to this open. It protects
    /// an unlinked file until `CloseFile`. Opening with `truncate` does not
    /// change the length yet. See [`OpenedFile`].
    OpenFile {
        caller: Caller,
        path: PathAt,
        access: Access,
        truncate: bool,
        directory: bool,
        session: Option<u128>,
    }
}

message! {
    /// Open a file and create it first if the name does not exist. Follows a
    /// final symbolic link unless `exclusive`. `mode` and `layout` only apply
    /// to a new file. Without a layout the directory's template applies.
    CreateFile {
        caller: Caller,
        path: PathAt,
        mode: u32,
        access: Access,
        exclusive: bool,
        truncate: bool,
        layout: Option<Layout>,
        session: Option<u128>,
    }
}

message! {
    /// When `must_truncate` is set, remove the file's chunks and then send
    /// `SyncFile` with a `truncate` of zero and the inode's current
    /// `truncate_version`, before writing any data.
    OpenedFile { inode: Inode, created: bool, must_truncate: bool }
}

message! {
    /// A length and the `truncate_version` the client knew at that time.
    VersionedLength { length: u64, truncate_version: u64 }
}

message! {
    /// Publish what a writer did. `written` is the end of its furthest write,
    /// never less than any completed write since the last sync. `truncated`
    /// reports that storage was already cut or extended to that length, and
    /// carries the `truncate_version` seen before that work. These two and
    /// `modified` need the write session of the open file. `NotFound` for a
    /// session means that it expired. Open the file again and repeat the sync.
    ///
    /// Times only move forward. With `lazy`, the server may skip a durable
    /// update when the write stayed in the last chunk, and then sets
    /// `lazy_length`. Readers must then ask storage for the exact length.
    SyncFile {
        caller: Caller,
        inode: InodeId,
        session: Option<u128>,
        written: Option<VersionedLength>,
        truncated: Option<VersionedLength>,
        accessed: Option<i64>,
        modified: Option<i64>,
        lazy: bool,
    }
}

message! {
    /// Like `SyncFile`, then end the session. The length becomes exact when no
    /// other writer is left. Repeating a close is harmless. If the session
    /// expired and `written` is not covered by the stored length, this fails
    /// with `NotFound`. Open the file again and publish the length there.
    CloseFile {
        caller: Caller,
        inode: InodeId,
        session: Option<u128>,
        written: Option<VersionedLength>,
        accessed: Option<i64>,
        modified: Option<i64>,
    }
}

message! {
    /// With `recursive`, also create missing parents. An existing final
    /// directory is an error in either case. With `blobs`, the final directory
    /// is one for files that only storage knows. See [`InodeData::Blobs`].
    MakeDirectory {
        caller: Caller,
        path: PathAt,
        mode: u32,
        recursive: bool,
        layout: Option<Layout>,
        blobs: bool,
    }
}
message! { MakeSymlink { caller: Caller, path: PathAt, target: Bytes } }
message! { MakeSpecial { caller: Caller, path: PathAt, mode: u32, kind: SpecialKind } }
message! {
    /// Add a name for an existing inode that is not a directory.
    MakeLink { caller: Caller, existing: PathAt, follow: bool, path: PathAt }
}

tags! {
    RemoveKind {
        /// Anything but a directory, like `unlink`.
        File = 0,
        /// An empty directory, like `rmdir`.
        Directory = 1,
        /// Either of the above.
        Any = 2,
        /// Also a directory with all its contents. The names disappear at
        /// once. Background collection frees the contents later.
        Recursive = 3,
    }
}
message! {
    /// `expected` rejects the call if the name leads to a different inode.
    RemoveEntry {
        caller: Caller,
        path: PathAt,
        kind: RemoveKind,
        expected: Option<InodeId>,
    }
}

tags! {
    RenameKind {
        /// Atomically replace a file or an empty directory.
        Replace = 0,
        /// Fail if the new name exists.
        NoReplace = 1,
        /// Atomically swap two existing names.
        Exchange = 2,
    }
}
message! {
    /// Returns the moved inode. `expected` applies to the source.
    RenameEntry {
        caller: Caller,
        from: PathAt,
        to: PathAt,
        kind: RenameKind,
        expected: Option<InodeId>,
    }
}

message! {
    /// List names after `after` in byte order, starting with the empty name.
    /// `.` and `..` are not included. `limit` is capped at [`MAX_PAGE`], and
    /// zero selects that maximum.
    ListDirectory {
        caller: Caller,
        path: PathAt,
        after: Bytes,
        limit: u32,
        attributes: bool,
    }
}
message! {
    /// `attributes` is present if requested.
    ListedEntry { name: Bytes, inode: InodeId, kind: EntryKind, attributes: Option<Inode> }
}
message! {
    /// One consistent page. Later pages see later changes.
    DirectoryPage { entries: Vec<ListedEntry>, more: bool }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetTime {
    /// The server's current time.
    Now,
    At(i64),
}

impl Body for SetTime {
    fn write(&self, out: &mut Writer) -> Result<()> {
        match self {
            Self::Now => None,
            Self::At(time) => Some(*time),
        }
        .write(out)
    }

    fn read(input: &mut Reader) -> Result<Self> {
        Ok(Option::read(input)?.map_or(Self::Now, Self::At))
    }

    #[cfg(test)]
    fn sample(seed: &mut crate::services::golden::Seed) -> Self {
        Option::sample(seed).map_or(Self::Now, Self::At)
    }
}

message! {
    /// Change the fields that are present. A layout applies to directories
    /// only, as the template for new files.
    SetAttributes {
        caller: Caller,
        path: PathAt,
        follow: bool,
        uid: Option<Uid>,
        gid: Option<Gid>,
        mode: Option<u32>,
        iflags: Option<u32>,
        accessed: Option<SetTime>,
        modified: Option<SetTime>,
        layout: Option<Layout>,
    }
}

message! {
    /// The absolute path without symbolic links, like `realpath`.
    RealPath { caller: Caller, path: PathAt }
}
message! { AbsolutePath { path: Bytes } }

tags! {
    LockAction {
        /// Take the lock unless another client holds it.
        Take = 0,
        /// Take the lock from any holder.
        Seize = 1,
        /// Release the caller's own lock.
        Release = 2,
        /// Remove any lock.
        Clear = 3,
    }
}
message! { LockDirectory { caller: Caller, inode: InodeId, action: LockAction } }

message! {
    /// Extend the lease on all write sessions of this client. Sessions of a
    /// client that stops calling are closed after the server's timeout.
    ///
    /// `opened` lists files that the client has open, whatever the mode. They
    /// keep their data for a while after losing the last name. Files beyond
    /// [`MAX_OPENED`] go into further calls.
    KeepAlive { client: ClientId, opened: Vec<InodeId> }
}
message! {
    /// Write sessions last for `timeout_micros` after a call, and the data of
    /// opened files for `opened_micros`. A client has to call well before the
    /// shorter one ends. Zero means that opened files are not protected.
    Lease { timeout_micros: u64, opened_micros: u64 }
}
/// Most files in one [`KeepAlive`].
pub const MAX_OPENED: usize = 1 << 16;
message! {
    /// End sessions whose `CloseFile` never arrived. The length is settled from
    /// storage before each session disappears.
    PruneSessions { client: ClientId, sessions: Vec<SessionRef> }
}
message! { SessionRef { inode: InodeId, session: u128 } }
message! {
    /// Begin to copy a file into `layout`, which can be a template. Ends any
    /// earlier attempt. Fails with `LockHeld` while someone has the file
    /// open for writing.
    StartMigration { caller: Caller, inode: InodeId, layout: Layout }
}
message! {
    /// The client copies the contents of `inode` to the same offsets of a file
    /// with the layout `target`, and then commits.
    Migration { inode: Inode, target: Layout }
}
tags! {
    /// `Check` fails once the migration is over. Data written more than the
    /// removal delay after the end could stay behind, so a client has to check
    /// more often than that. `Commit` puts the copy into effect.
    MigrationStep { Check = 0, Commit = 1, Cancel = 2 }
}
message! {
    /// `version` is that of the target layout. Any new write session ends the
    /// migration, and later steps then fail with `VersionMismatch`.
    StepMigration { caller: Caller, inode: InodeId, version: u16, step: MigrationStep }
}
message! {
    /// Stored with every file that was ever moved. `version` is the highest
    /// that any layout of the file had, so that none comes twice. `target` is
    /// where a copy is being made.
    MoveState { version: u16, target: Option<Layout> }
}

impl MoveState {
    pub fn encode(&self) -> Result<Bytes> {
        wire::encode(protocol::STORED, 1, self)
    }

    pub fn decode(bytes: &Bytes) -> Result<Self> {
        wire::decode(bytes)
    }
}

message! { StatFilesystem { caller: Caller } }
message! { FilesystemStats { capacity_bytes: u64, free_bytes: u64 } }
message! { MetaDone {} }

service!(MetaService, META, Meta {
    stat_path = 1: StatPath -> Inode,
    stat_inodes = 2: StatInodes -> InodeBatch,
    open_file = 3: OpenFile -> OpenedFile,
    create_file = 4: CreateFile -> OpenedFile,
    sync_file = 5: SyncFile -> Inode,
    close_file = 6: CloseFile -> Inode,
    make_directory = 7: MakeDirectory -> Inode,
    make_symlink = 8: MakeSymlink -> Inode,
    make_special = 9: MakeSpecial -> Inode,
    make_link = 10: MakeLink -> Inode,
    remove_entry = 11: RemoveEntry -> MetaDone,
    rename_entry = 12: RenameEntry -> Inode,
    list_directory = 13: ListDirectory -> DirectoryPage,
    set_attributes = 14: SetAttributes -> Inode,
    real_path = 15: RealPath -> AbsolutePath,
    lock_directory = 16: LockDirectory -> MetaDone,
    keep_alive = 17: KeepAlive -> Lease,
    prune_sessions = 18: PruneSessions -> MetaDone,
    stat_filesystem = 19: StatFilesystem -> FilesystemStats,
    start_migration = 20: StartMigration -> Migration,
    step_migration = 21: StepMigration -> Inode,
});

#[cfg(test)]
mod tests;
