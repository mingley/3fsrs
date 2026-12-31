//! Paged listings of one replica's keys while writes continue.
//!
//! Each key is reported at its own visibility point. A page is not a snapshot.
//! A key committed before the first page and never removed appears exactly
//! once. A key created or removed meanwhile may appear or not.

use bytes::Bytes;
use threefs_core::{ChunkId, ChunkVer, Result, StatusCode, ThreeFsError};

use crate::MAX_KEY;

/// The most rows in one page, and the most keys examined to fill it.
pub const MAX_LIST_ROWS: u16 = 256;
/// The most bytes of a value that a listing returns.
pub const MAX_PEEK: u32 = 8 << 10;
/// Stop a page once its rows, or the keys it examined, take this much space.
pub(crate) const LIST_BYTES: usize = 1 << 20;
/// Stop a page once it had to read this many image bytes from disk.
pub(crate) const LIST_LOAD_BYTES: usize = 8 << 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListQuery {
    /// Only keys that start with these bytes. Empty selects every key.
    pub prefix: Bytes,
    /// Only keys strictly after this one in the direction of the listing. It
    /// must start with the prefix but need not exist.
    pub after: Option<ChunkId>,
    /// The most rows to return, in 1..=[`MAX_LIST_ROWS`].
    pub limit: u16,
    /// Also report removed keys. They are otherwise skipped, but still have
    /// to be examined and count towards the work of a page.
    pub tombstones: bool,
    /// From the last key to the first. With a limit of one this finds the last
    /// key of a prefix, unless a long run of tombstones follows it.
    pub reverse: bool,
    /// Survey large values by their first bytes instead of reading them whole.
    ///
    /// Each live row then has up to this many bytes of its value, at most
    /// [`MAX_PEEK`]. Zero asks for the state and length alone.
    ///
    /// The price is that damage in a large value can go unnoticed. Its row
    /// says `Live`, and the length and bytes may come from damaged storage.
    /// Confirm them by other means, such as a checksum within the bytes, and
    /// guard whatever follows by the version, which is reliable. A version is
    /// kept elsewhere. `None` checks every image completely.
    pub peek: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntryState {
    Removed,
    /// Data of this length.
    Live(u32),
    /// The descriptor.
    Sealed(Bytes),
    /// The stored bytes fail their checksum or are no valid image. This says
    /// nothing about other replicas. Replace the key by a `Put`, `Seal` or
    /// `Remove` guarded by the version of this row.
    Damaged,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListEntry {
    pub id: ChunkId,
    pub version: ChunkVer,
    pub state: EntryState,
    /// See [`ListQuery::peek`]. Empty for a row that is not live.
    pub unverified: Bytes,
}

impl ListEntry {
    /// The size of this row in a reply.
    pub(crate) fn encoded_len(&self) -> usize {
        let state = match &self.state {
            EntryState::Removed | EntryState::Damaged => 0,
            EntryState::Live(_) => 8 + self.unverified.len(),
            EntryState::Sealed(descriptor) => 4 + descriptor.len(),
        };
        2 + self.id.as_bytes().len() + 4 + 1 + state
    }
}

/// Rows in key order, descending for a reverse listing.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ListPage {
    /// Can be short or even empty while `next` is set.
    pub entries: Vec<ListEntry>,
    /// The last key examined. Pass it as [`ListQuery::after`] to continue.
    /// `None` at the end of the listing.
    pub next: Option<ChunkId>,
}

fn invalid(message: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

/// The smallest key greater than `id`.
pub(crate) fn successor(id: &ChunkId) -> ChunkId {
    ChunkId::new([id.as_bytes(), &[0]].concat())
}

impl ListQuery {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.prefix.len() > MAX_KEY || !(1..=MAX_LIST_ROWS).contains(&self.limit) {
            return Err(invalid("invalid list prefix or limit"));
        }
        if self.peek.is_some_and(|len| len > MAX_PEEK) {
            return Err(invalid("a listing cannot return that much of a value"));
        }
        if self.after.as_ref().is_some_and(|id| {
            !(1..=MAX_KEY).contains(&id.as_bytes().len())
                || !id.as_bytes().starts_with(&self.prefix)
        }) {
            return Err(invalid("invalid list cursor"));
        }
        Ok(())
    }

    /// Whether a listing in this direction visits `a` before `b`.
    pub(crate) fn precedes(&self, a: &ChunkId, b: &ChunkId) -> bool {
        if self.reverse { a > b } else { a < b }
    }

    /// Whether a row counts towards the limit.
    pub(crate) fn selects(&self, state: &EntryState) -> bool {
        self.tombstones || *state != EntryState::Removed
    }

    /// How many bytes of a value come with its row.
    fn peeked(&self, state: &EntryState) -> usize {
        match (self.peek, state) {
            (Some(most), EntryState::Live(len)) => most.min(*len) as usize,
            _ => 0,
        }
    }

    /// Whether `page` can answer this query. A cursor must make progress and
    /// not precede any row that it accompanies. An `audit` also reports all
    /// tombstones it met, on top of the rows that the query selects.
    pub(crate) fn check(&self, page: &ListPage, audit: bool) -> Result<()> {
        let mut last = self.after.as_ref();
        let mut ordered = page.entries.iter().all(|row| {
            let ok = last.is_none_or(|last| self.precedes(last, &row.id))
                && row.id.as_bytes().starts_with(&self.prefix)
                && row.version.get() != 0
                && (audit || self.selects(&row.state))
                && row.unverified.len() == self.peeked(&row.state);
            last = Some(&row.id);
            ok
        });
        if let Some(next) = &page.next {
            ordered &= next.as_bytes().starts_with(&self.prefix)
                && Some(next) != self.after.as_ref()
                && last.is_none_or(|last| !self.precedes(next, last));
        }
        let selected = page.entries.iter().filter(|row| self.selects(&row.state));
        if !ordered
            || page.entries.len() > usize::from(MAX_LIST_ROWS)
            || selected.count() > usize::from(self.limit)
        {
            return Err(invalid("list page does not match the query"));
        }
        Ok(())
    }
}
