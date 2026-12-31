//! Coalesces concurrent requests for one expensive serial step, such as a
//! sync. A request joins the batch that starts after it arrives. Nothing ever
//! waits for a batch to fill, so an idle engine adds no delay.

use std::collections::HashSet;
use std::hash::{BuildHasher, RandomState};
use std::mem;
use std::sync::{Arc, Condvar, Mutex};

use threefs_core::{ChunkId, Result, StatusCode, ThreeFsError};

enum Signal {
    Lead,
    Done(Result<()>),
}

#[derive(Default)]
struct Waiter {
    signal: Mutex<Option<Signal>>,
    ready: Condvar,
}

impl Waiter {
    fn send(&self, signal: Signal) {
        *self.signal.lock().unwrap() = Some(signal);
        self.ready.notify_one();
    }

    fn wait(&self) -> Signal {
        let mut signal = self.signal.lock().unwrap();
        loop {
            match signal.take() {
                Some(signal) => return signal,
                None => signal = self.ready.wait(signal).unwrap(),
            }
        }
    }
}

struct State<T> {
    queue: Vec<(T, Arc<Waiter>)>,
    leading: bool,
}

/// At most one batch runs at a time. The first arrival runs it on its own
/// thread, then hands leadership to a request that arrived in the meantime.
pub(crate) struct Group<T>(Mutex<State<T>>);

impl<T> Default for Group<T> {
    fn default() -> Self {
        Self(Mutex::new(State {
            queue: Vec::new(),
            leading: false,
        }))
    }
}

/// Reports a result to the whole batch exactly once, even on unwind.
struct Leader<'a, T> {
    group: &'a Group<T>,
    own: Arc<Waiter>,
    waiters: Vec<Arc<Waiter>>,
    result: Result<()>,
}

impl<T> Drop for Leader<'_, T> {
    fn drop(&mut self) {
        // Start the next batch before waking everyone in this one.
        let next = {
            let mut state = self.group.0.lock().unwrap();
            state.leading = !state.queue.is_empty();
            state.queue.first().map(|(_, waiter)| waiter.clone())
        };
        if let Some(next) = next {
            next.send(Signal::Lead);
        }
        for waiter in &self.waiters {
            if !Arc::ptr_eq(waiter, &self.own) {
                waiter.send(Signal::Done(self.result.clone()));
            }
        }
    }
}

impl<T> Group<T> {
    /// Return the outcome of a `run` that started after this call and
    /// included `item`. Every caller must pass an equivalent `run`.
    pub(crate) fn submit(&self, item: T, run: impl FnOnce(Vec<T>) -> Result<()>) -> Result<()> {
        let own = Arc::new(Waiter::default());
        let leads = {
            let mut state = self.0.lock().unwrap();
            state.queue.push((item, own.clone()));
            !mem::replace(&mut state.leading, true)
        };
        if !leads && let Signal::Done(result) = own.wait() {
            return result;
        }
        let batch = mem::take(&mut self.0.lock().unwrap().queue);
        let (items, waiters) = batch.into_iter().unzip();
        let mut leader = Leader {
            group: self,
            own,
            waiters,
            result: Err(ThreeFsError::new(
                StatusCode::Internal,
                "batch leader panicked",
            )),
        };
        leader.result = run(items);
        leader.result.clone()
    }
}

#[derive(Default)]
struct KeyShard {
    held: Mutex<HashSet<ChunkId>>,
    released: Condvar,
}

/// Exclusive ownership of a key from validation until publication. Mutations
/// of different keys proceed in parallel.
pub(crate) struct KeyGates {
    shards: [KeyShard; 64],
    hasher: RandomState,
}

impl Default for KeyGates {
    fn default() -> Self {
        Self {
            shards: std::array::from_fn(|_| KeyShard::default()),
            hasher: RandomState::new(),
        }
    }
}

pub(crate) struct KeyGuard<'a> {
    shard: &'a KeyShard,
    id: &'a ChunkId,
}

impl KeyGates {
    fn shard(&self, id: &ChunkId) -> &KeyShard {
        &self.shards[self.hasher.hash_one(id) as usize % self.shards.len()]
    }

    /// `None` if someone else owns the key.
    pub(crate) fn try_lock<'a>(&'a self, id: &'a ChunkId) -> Option<KeyGuard<'a>> {
        let shard = self.shard(id);
        let owned = shard.held.lock().unwrap().insert(id.clone());
        // Not `then_some`. A guard that is built and dropped frees the key.
        owned.then(|| KeyGuard { shard, id })
    }

    pub(crate) fn lock<'a>(&'a self, id: &'a ChunkId) -> KeyGuard<'a> {
        let shard = self.shard(id);
        let mut held = shard.held.lock().unwrap();
        while held.contains(id) {
            held = shard.released.wait(held).unwrap();
        }
        held.insert(id.clone());
        KeyGuard { shard, id }
    }
}

impl Drop for KeyGuard<'_> {
    fn drop(&mut self) {
        self.shard.held.lock().unwrap().remove(self.id);
        self.shard.released.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    // Hold the first batch until `count` others are queued behind it.
    fn wait_for_queue<T>(group: &Group<T>, count: usize) {
        while group.0.lock().unwrap().queue.len() < count {
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn requests_during_a_batch_share_the_next_one_and_its_error() {
        let group = Group::default();
        let batches = Mutex::new(Vec::new());
        thread::scope(|scope| {
            let (started, first) = mpsc::channel();
            let (release, gate) = mpsc::channel::<()>();
            let leader = scope.spawn(|| {
                group.submit(0, move |items| {
                    assert_eq!(items, [0]);
                    started.send(()).unwrap();
                    gate.recv().unwrap();
                    Ok(())
                })
            });
            first.recv().unwrap();
            let followers: Vec<_> = (1..=8)
                .map(|n| {
                    let (group, batches) = (&group, &batches);
                    scope.spawn(move || {
                        group.submit(n, |mut items| {
                            items.sort_unstable();
                            batches.lock().unwrap().push(items);
                            Err(ThreeFsError::new(StatusCode::Unavailable, "disk"))
                        })
                    })
                })
                .collect();
            wait_for_queue(&group, 8);
            release.send(()).unwrap();
            leader.join().unwrap().unwrap();
            for follower in followers {
                let error = follower.join().unwrap().unwrap_err();
                assert_eq!(error.code(), StatusCode::Unavailable);
            }
        });
        assert_eq!(*batches.lock().unwrap(), [(1..=8).collect::<Vec<_>>()]);
        group.submit(9, |_| Ok(())).unwrap();
    }

    #[test]
    fn a_panicking_leader_fails_its_batch_and_releases_the_group() {
        let group = Group::default();
        thread::scope(|scope| {
            let (started, first) = mpsc::channel();
            let (release, gate) = mpsc::channel::<()>();
            let leader = scope.spawn(|| {
                group.submit((), move |_| {
                    started.send(()).unwrap();
                    gate.recv().unwrap();
                    panic!("injected")
                })
            });
            first.recv().unwrap();
            let next = scope.spawn(|| group.submit((), |_| Ok(())));
            wait_for_queue(&group, 1);
            release.send(()).unwrap();
            leader.join().unwrap_err();
            next.join().unwrap().unwrap();
        });
    }

    #[test]
    fn a_key_has_one_owner_while_other_keys_proceed() {
        let gates = KeyGates::default();
        let (a, b) = (ChunkId::new([1]), ChunkId::new([2]));
        let held = gates.lock(&a);
        drop(gates.lock(&b));
        drop(held);
        let inside = AtomicUsize::new(0);
        let start = Barrier::new(8);
        thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..500 {
                        let _guard = gates.lock(&a);
                        assert_eq!(inside.fetch_add(1, Ordering::SeqCst), 0);
                        thread::yield_now();
                        inside.fetch_sub(1, Ordering::SeqCst);
                    }
                });
            }
        });
        assert!(
            gates
                .shards
                .iter()
                .all(|s| s.held.lock().unwrap().is_empty())
        );
    }

    #[test]
    fn a_refused_attempt_leaves_the_key_to_its_owner() {
        let keys = KeyGates::default();
        let id = ChunkId::new(b"key");
        let owner = keys.lock(&id);
        for _ in 0..2 {
            assert!(keys.try_lock(&id).is_none());
        }
        drop(owner);
        let owner = keys.try_lock(&id);
        assert!(owner.is_some() && keys.try_lock(&id).is_none());
    }
}
