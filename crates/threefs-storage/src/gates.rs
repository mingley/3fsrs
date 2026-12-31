//! One async gate per key with a writer inside or waiting. Distinct keys
//! never wait for each other. A shared stripe would hold an unrelated write
//! for a complete replication round trip on every hash collision.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex as Table};

use threefs_core::ChunkId;
use tokio::sync::{Mutex, OwnedMutexGuard};

#[derive(Default)]
pub(crate) struct KeyGates(Table<BTreeMap<ChunkId, Arc<Mutex<()>>>>);

/// Created before the first suspension, so a cancelled waiter also cleans up.
struct Interest<'a> {
    gates: &'a KeyGates,
    id: &'a ChunkId,
    gate: Option<Arc<Mutex<()>>>,
}

impl Drop for Interest<'_> {
    fn drop(&mut self) {
        let mut table = self.gates.0.lock().unwrap();
        // Drop under the table lock. Every other holder or waiter owns its
        // own interest and will repeat this check when it leaves.
        drop(self.gate.take());
        if table
            .get(self.id)
            .is_some_and(|gate| Arc::strong_count(gate) == 1)
        {
            table.remove(self.id);
        }
    }
}

/// Fields drop in order. Hand the gate to the next waiter before cleanup.
pub(crate) struct KeyGuard<'a> {
    _held: OwnedMutexGuard<()>,
    _interest: Interest<'a>,
}

impl KeyGates {
    /// Waiters for one key are served in arrival order.
    pub(crate) async fn lock<'a>(&'a self, id: &'a ChunkId) -> KeyGuard<'a> {
        let gate = Arc::clone(self.0.lock().unwrap().entry(id.clone()).or_default());
        let interest = Interest {
            gates: self,
            id,
            gate: Some(Arc::clone(&gate)),
        };
        KeyGuard {
            _held: gate.lock_owned().await,
            _interest: interest,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    fn poll<F: Future>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    // Outside a runtime, so no cooperative budget interferes with polling.
    #[test]
    fn only_equal_keys_wait_and_the_table_empties_even_after_cancellation() {
        let gates = KeyGates::default();
        let keys: Vec<_> = (0_u16..1024)
            .map(|n| ChunkId::new(n.to_be_bytes()))
            .collect();
        let mut held = Vec::new();
        for id in &keys {
            let Poll::Ready(guard) = poll(pin!(gates.lock(id))) else {
                panic!("a distinct key waited");
            };
            held.push(guard);
        }
        {
            let mut cancelled = Box::pin(gates.lock(&keys[0]));
            let mut next = pin!(gates.lock(&keys[0]));
            let mut last = pin!(gates.lock(&keys[0]));
            for waiter in [&mut next, &mut last] {
                assert!(poll(cancelled.as_mut()).is_pending());
                assert!(poll(waiter.as_mut()).is_pending());
            }
            drop(cancelled);
            held.remove(0);
            let Poll::Ready(guard) = poll(next.as_mut()) else {
                panic!("cancellation lost the handoff");
            };
            assert!(poll(last.as_mut()).is_pending());
            drop(guard);
            // The last waiter still owns the entry a newcomer must find.
            let mut late = pin!(gates.lock(&keys[0]));
            assert!(poll(late.as_mut()).is_pending());
            assert!(poll(last.as_mut()).is_ready());
            assert!(poll(late.as_mut()).is_ready());
        }
        held.clear();
        assert!(gates.0.lock().unwrap().is_empty());
    }
}
