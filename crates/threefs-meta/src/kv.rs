//! The ordered, transactional key-value interface that all metadata lives in.
//!
//! A backend provides serializable transactions by optimistic concurrency.
//! Reads see committed data without blocking writers. Commit fails if a
//! tracked read is no longer current. The interface is asynchronous so that a
//! remote store can implement it. [`crate::PartitionedKv`] always answers
//! reads immediately.

use std::ops::Range;

use bytes::Bytes;
use threefs_core::{Result, StatusCode, ThreeFsError};

/// Longest key, in bytes.
pub const MAX_KEY: usize = 4096;
/// Largest value, in bytes.
pub const MAX_VALUE: usize = 1 << 20;
/// Largest encoded write set of one transaction, in bytes.
pub const MAX_TRANSACTION: usize = 8 << 20;

pub type KeyValue = (Bytes, Bytes);

pub trait TransactionalKv: Send + Sync + 'static {
    type Transaction: Transaction;

    fn begin(&self) -> impl Future<Output = Result<Self::Transaction>> + Send;
}

/// Reads include the transaction's own earlier writes. Dropping a transaction
/// discards it.
///
/// Reads of one running transaction can come from different moments. Only a
/// successful commit proves that all tracked reads were true at once. A caller
/// that is about to report an error based on its reads should therefore commit
/// first as well, or call [`Transaction::validate`].
pub trait Transaction: Send {
    /// Read a key and fail the commit if it changes in the meantime.
    fn get(&mut self, key: &[u8]) -> impl Future<Output = Result<Option<Bytes>>> + Send;

    /// Read a key without tracking it.
    fn peek(&mut self, key: &[u8]) -> impl Future<Output = Result<Option<Bytes>>> + Send;

    /// Up to `limit` pairs in key order. The commit fails if anything in the
    /// part of the range that this call covered changes, including new keys.
    fn scan(
        &mut self,
        range: Range<&[u8]>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<KeyValue>>> + Send;

    /// Like `scan` without tracking.
    fn peek_scan(
        &mut self,
        range: Range<&[u8]>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<KeyValue>>> + Send;

    fn set(&mut self, key: &[u8], value: Bytes) -> Result<()>;

    fn clear(&mut self, key: &[u8]) -> Result<()>;

    /// Store the bytewise greater of the current value and `value`. This does
    /// not read the key, so concurrent calls do not conflict with each other.
    /// They do conflict with transactions that read the key.
    fn max(&mut self, key: &[u8], value: Bytes) -> Result<()>;

    /// Check that all tracked reads are still current, and that everything
    /// read so far is durable. Does not write.
    fn validate(&mut self) -> impl Future<Output = Result<()>> + Send;

    /// Wait until everything read so far is durable, without checking whether
    /// it is current. Enough for an answer that rests on one read.
    fn settle(&mut self) -> impl Future<Output = Result<()>> + Send;

    /// Apply all writes atomically and durably, or none.
    ///
    /// `TransactionConflict` means that nothing was applied and the caller may
    /// start over. After any other error the outcome is unknown.
    fn commit(self) -> impl Future<Output = Result<()>> + Send;
}

pub(crate) fn conflict() -> ThreeFsError {
    ThreeFsError::new(StatusCode::TransactionConflict, "a read is out of date")
}

/// The end of the range of all keys with this prefix.
pub(crate) fn prefix_end(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < u8::MAX {
            end.push(last + 1);
            return end;
        }
    }
    vec![u8::MAX; MAX_KEY + 1]
}
