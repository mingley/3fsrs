//! Per-user admission before the first RPC or key lock. A caller owns its
//! operation future throughout. The queue holds only small wakeup handles.

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use threefs_core::{
    ChunkId, ChunkVer, FeatureFlags, NodeId, Result, StatusCode, ThreeFsError, Uid,
};
use threefs_net::Transport;
use tokio::sync::Notify;

use crate::{Chain, MAX_VALUE, Mutation, RequestId, UserQosFairQueue};

const MIN_CHARGE: u32 = 4096;

/// Share one dispatcher across all callers of a chain. The caller supplies an
/// authenticated UID and trusted read estimates. Direct calls to the underlying
/// chain bypass admission. A permit spans the entire chain operation.
///
/// Admission uses logical byte estimates with a 4 KiB minimum per operation.
/// Update charges cover the write end (including gaps) or the requested
/// truncate/extend length. Removes pay the minimum. Actual disk traffic can
/// differ due to replication, retained suffixes, retries, and cache hits.
pub struct Dispatcher<'a, T> {
    chain: &'a Chain<T>,
    window: Window,
}

impl<'a, T: Transport> Dispatcher<'a, T> {
    /// At most `window` calls hold grants. The queue separately bounds both
    /// waiting calls per UID and total waiting calls. A full queue returns
    /// `Unavailable` immediately. All limits must be positive.
    pub fn new(
        chain: &'a Chain<T>,
        window: usize,
        quantum_bytes: u32,
        max_per_user: usize,
        capacity: usize,
    ) -> Result<Self> {
        Ok(Self {
            chain,
            window: Window::new(window, quantum_bytes, max_per_user, capacity)?,
        })
    }

    /// Use a trusted size estimate in 1..=MAX_VALUE bytes, or MAX_VALUE if
    /// unknown. This charge does not truncate the returned value.
    pub async fn read(
        &self,
        user: Uid,
        at: NodeId,
        id: &ChunkId,
        estimated_bytes: u32,
    ) -> Result<Option<Bytes>> {
        let _permit = self.window.acquire(user, estimated_bytes).await?;
        self.chain.read(at, id).await
    }

    /// Cancellation while queued removes the request before any RPC. After
    /// dispatch the outcome can be unknown. Retry with the same request ID
    /// and mutation when deduplication is enabled.
    pub async fn update(
        &self,
        user: Uid,
        id: &ChunkId,
        request: RequestId,
        op: Mutation,
        flags: FeatureFlags,
    ) -> Result<ChunkVer> {
        let charge = (op.checked_end()? as u32).max(MIN_CHARGE);
        let _permit = self.window.acquire(user, charge).await?;
        self.chain.update(id, request, op, flags).await
    }
}

struct Window(Mutex<State>);

struct State {
    free: usize,
    waiting: UserQosFairQueue<Arc<Notify>>,
}

struct Permit<'a> {
    window: &'a Window,
    queued: Option<(Uid, Arc<Notify>)>,
}

impl Window {
    fn new(window: usize, quantum: u32, per_user: usize, capacity: usize) -> Result<Self> {
        if window == 0 {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "empty dispatch window",
            ));
        }
        Ok(Self(Mutex::new(State {
            free: window,
            waiting: UserQosFairQueue::new(quantum, MAX_VALUE as u32, per_user, capacity)?,
        })))
    }

    async fn acquire(&self, uid: Uid, bytes: u32) -> Result<Permit<'_>> {
        if !(1..=MAX_VALUE as u32).contains(&bytes) {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "invalid dispatch size estimate",
            ));
        }
        let ticket = {
            let mut state = self.0.lock().unwrap();
            if state.free > 0 {
                // Returned slots go straight to existing waiters. A free
                // slot implies no backlog, so this path needs no allocation.
                debug_assert!(state.waiting.is_empty());
                state.free -= 1;
                return Ok(Permit {
                    window: self,
                    queued: None,
                });
            }
            let ticket = Arc::new(Notify::new());
            state
                .waiting
                .enqueue(uid, bytes.max(MIN_CHARGE), ticket.clone())?;
            ticket
        };
        // Install cancellation cleanup before the first suspension. Each
        // ticket has one recipient. Notify also records a grant sent early.
        let mut permit = Permit {
            window: self,
            queued: Some((uid, ticket.clone())),
        };
        ticket.notified().await;
        permit.queued = None;
        Ok(permit)
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let next = {
            let mut state = self.window.0.lock().unwrap();
            if let Some((uid, ticket)) = &self.queued
                && state
                    .waiting
                    .cancel(*uid, |other| Arc::ptr_eq(ticket, other))
                    .is_some()
            {
                return;
            }
            // Dequeue transfers ownership of one slot even before notify_one.
            // A cancelled future whose ticket was already selected must hand
            // that grant on, exactly as if it had finished doing the work.
            let Some(next) = state.waiting.dequeue() else {
                state.free += 1;
                return;
            };
            next
        };
        next.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::task::{Context, Poll, Waker};
    use tokio::sync::oneshot;
    use tokio::task::JoinSet;

    fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    #[tokio::test]
    async fn admission_rejects_invalid_limits_and_charges() {
        assert!(Window::new(0, 4096, 1, 2).is_err());
        assert!(Window::new(1, 0, 1, 2).is_err());
        assert!(Window::new(1, 4096, 3, 2).is_err());
        let window = Window::new(1, 4096, 1, 2).unwrap();
        for cost in [0, MAX_VALUE as u32 + 1] {
            assert!(matches!(window.acquire(Uid(1), cost).await, Err(error)
                if error.code() == StatusCode::InvalidArgument));
        }
        assert_eq!(window.0.lock().unwrap().free, 1);
    }

    #[tokio::test]
    async fn cancellation_reclaims_waiters_grants_and_active_slots() -> Result<()> {
        let window = Window::new(2, 4096, 1, 2)?;
        let active = window.acquire(Uid(1), 1).await?;
        let other = window.acquire(Uid(1), 1).await?;
        let mut first = Box::pin(window.acquire(Uid(2), 1));
        assert!(poll_once(first.as_mut()).is_pending());
        assert!(matches!(window.acquire(Uid(2), 1).await, Err(error)
            if error.code() == StatusCode::Unavailable));
        let mut second = Box::pin(window.acquire(Uid(3), 1));
        assert!(poll_once(second.as_mut()).is_pending());
        assert!(matches!(window.acquire(Uid(4), 1).await, Err(error)
            if error.code() == StatusCode::Unavailable));

        drop(first);
        let mut third = Box::pin(window.acquire(Uid(2), 1));
        assert!(poll_once(third.as_mut()).is_pending());
        drop(active);
        // The selected call receives a grant but is cancelled before polling.
        drop(second);
        let Poll::Ready(granted) = poll_once(third.as_mut()) else {
            panic!("lost the grant during cancellation");
        };
        let granted = granted?;
        assert_eq!(window.0.lock().unwrap().free, 0);
        drop(granted);
        drop(other);
        let state = window.0.lock().unwrap();
        assert_eq!(state.free, 2);
        assert!(state.waiting.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn contended_window_hands_real_tasks_equal_byte_turns() -> Result<()> {
        let window = Arc::new(Window::new(1, 4096, 32, 36)?);
        let hold = window.acquire(Uid(0), 1).await?;
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut jobs = JoinSet::new();
        for (uid, cost, count) in [(Uid(1), 32768, 4), (Uid(2), 4096, 32)] {
            for index in 0..count {
                let window = window.clone();
                let order = order.clone();
                let (started, enqueued) = oneshot::channel();
                jobs.spawn(async move {
                    // The single-thread runtime cannot resume the parent
                    // until this task suspends on its occupied window.
                    started.send(()).unwrap();
                    let _permit = window.acquire(uid, cost).await.unwrap();
                    order.lock().unwrap().push((uid, index));
                });
                enqueued.await.unwrap();
            }
        }
        assert_eq!(window.0.lock().unwrap().waiting.len(), 36);
        drop(hold);
        while let Some(job) = jobs.join_next().await {
            job.unwrap();
        }
        let mut writes = 0;
        let mut reads = 0;
        for &(uid, index) in order.lock().unwrap().iter() {
            if uid == Uid(1) {
                assert_eq!(index, writes);
                // A large writer needs eight quanta. The first grant arrives
                // after seven small reads and each next one after eight more.
                assert_eq!(reads, 7 + 8 * writes);
                writes += 1;
            } else {
                assert_eq!(index, reads);
                reads += 1;
            }
        }
        assert_eq!((writes, reads), (4, 32));
        Ok(())
    }
}
