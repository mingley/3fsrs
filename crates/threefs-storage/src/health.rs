//! Decides when a disk is lost. A chunk engine fences itself after a failed
//! sync, but a disk that never answers reports nothing. So all blocking work
//! of a target runs through here, and work that does not end in time counts
//! as a failure too. Its callers then get an error at once. The thread itself
//! cannot be stopped, so a limit per target keeps threads for other disks.
//!
//! A failure is final for the engine. Only opening the disk again tells what it
//! really holds, see `comeback.rs`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::{Result, StatusCode, ThreeFsError};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

/// Disk operations of one target at a time. A runtime with many targets needs
/// at least this many blocking threads for each of them, and some to spare.
pub const DISK_THREADS: usize = 64;

pub(crate) struct Health {
    limit: u64,
    /// Time that passed while someone was looking. A gap counts only in part,
    /// because the whole process may have been paused.
    watched: AtomicU64,
    last_look: Mutex<Option<u64>>,
    next: AtomicU64,
    /// When each running operation began, in watched time.
    running: Mutex<BTreeMap<u64, u64>>,
    threads: Arc<Semaphore>,
    failure: watch::Sender<Option<ThreeFsError>>,
    /// The disk itself is in question, not only whether it answers.
    lasting: AtomicBool,
}

/// Held by the blocking thread, because its caller can disappear earlier.
pub(crate) struct Running(Arc<Health>, u64);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.running.lock().unwrap().remove(&self.1);
    }
}

fn lost(reason: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, format!("target failed: {reason}"))
}

impl Health {
    pub fn new(limit: Duration) -> Self {
        Self {
            limit: u64::try_from(limit.as_micros()).unwrap_or(u64::MAX),
            watched: AtomicU64::new(0),
            last_look: Mutex::default(),
            next: AtomicU64::new(0),
            running: Mutex::default(),
            threads: Arc::new(Semaphore::new(DISK_THREADS)),
            failure: watch::Sender::new(None),
            lasting: AtomicBool::new(false),
        }
    }

    /// Look at least this often.
    pub fn interval(limit: Duration) -> Duration {
        (limit / 8).clamp(Duration::from_millis(1), Duration::from_millis(500))
    }

    /// The time in microseconds that someone has been looking.
    pub fn watched(&self) -> u64 {
        self.watched.load(Ordering::SeqCst)
    }

    pub fn failure(&self) -> Option<ThreeFsError> {
        self.failure.borrow().clone()
    }

    /// Returns once the disk is lost.
    pub async fn failed(&self) -> ThreeFsError {
        let mut failure = self.failure.subscribe();
        let failure = failure.wait_for(Option::is_some).await;
        // The sender lives as long as `self`.
        failure
            .ok()
            .and_then(|error| error.clone())
            .unwrap_or_else(|| lost("no longer watched"))
    }

    /// Keeps the first reason, unless that was a passing one. The target stays
    /// out until an operator wants it back.
    pub fn fail(&self, reason: &str) {
        self.failure.send_if_modified(|failure| {
            let first = !self.lasting.swap(true, Ordering::SeqCst);
            if first {
                *failure = Some(lost(reason));
            }
            first
        });
    }

    /// Like [`Self::fail`], for something that says nothing bad about the data.
    pub fn fail_for_now(&self, reason: &str) {
        self.failure.send_if_modified(|failure| {
            let first = failure.is_none();
            failure.get_or_insert_with(|| lost(reason));
            first
        });
    }

    pub fn is_lasting(&self) -> bool {
        self.lasting.load(Ordering::SeqCst)
    }

    /// Compare the work in progress with the limit. `engine` is the engine's
    /// own opinion.
    pub fn examine(&self, now: u64, engine: Result<()>) {
        let mut last = self.last_look.lock().unwrap();
        let passed = now.saturating_sub(last.replace(now).unwrap_or(now));
        let watched = self
            .watched
            .fetch_add(passed.min(self.limit / 4), Ordering::SeqCst)
            + passed.min(self.limit / 4);
        drop(last);
        if let Err(error) = engine {
            self.fail(error.message());
        }
        let running = self.running.lock().unwrap();
        // Operation numbers increase with time, so the first is the oldest.
        if let Some((_, begin)) = running.first_key_value()
            && watched.saturating_sub(*begin) > self.limit
        {
            self.fail_for_now("an operation did not finish in time");
        }
    }

    /// Count as one operation until the result is dropped.
    pub fn begin(self: &Arc<Self>) -> Running {
        let mut running = self.running.lock().unwrap();
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        running.insert(id, self.watched.load(Ordering::SeqCst));
        Running(Arc::clone(self), id)
    }

    /// Like [`Self::run`] for disk work that waits without a thread. It gets a
    /// task of its own, so that it still counts if the caller disappears.
    pub async fn watch<T: Send + 'static>(
        self: &Arc<Self>,
        work: impl Future<Output = T> + Send + 'static,
    ) -> Result<T> {
        let done = async {
            let running = self.begin();
            tokio::spawn(async move {
                let _running = running;
                work.await
            })
            .await
            .map_err(|_| ThreeFsError::new(StatusCode::Internal, "storage task aborted"))
        };
        tokio::select! {
            biased;
            error = self.failed() => Err(error),
            result = done => result,
        }
    }

    #[cfg(all(test, feature = "fault-injection"))]
    pub fn is_exhausted(&self) -> bool {
        self.threads.available_permits() == 0
    }

    /// Run `work` on a blocking thread as soon as the disk has one to spare. It
    /// has to [`Self::begin`] each of its operations. Dropped without running
    /// if the disk is lost before.
    pub fn occupy(self: &Arc<Self>, work: impl FnOnce() + Send + 'static) {
        let start = |thread| {
            tokio::task::spawn_blocking(move || {
                let _thread: OwnedSemaphorePermit = thread;
                work();
            })
        };
        if let Ok(thread) = Arc::clone(&self.threads).try_acquire_owned() {
            start(thread);
            return;
        }
        let health = Arc::clone(self);
        tokio::spawn(async move {
            let free = Arc::clone(&health.threads).acquire_owned();
            tokio::select! {
                biased;
                _ = health.failed() => {}
                Ok(thread) = free => drop(start(thread)),
            }
        });
    }

    /// Run disk work on a blocking thread. If the disk fails meanwhile, the
    /// work may still finish at any time later.
    pub async fn run<T: Send + 'static>(
        self: &Arc<Self>,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let done = async {
            let thread = Arc::clone(&self.threads).acquire_owned().await;
            let health = Arc::clone(self);
            tokio::task::spawn_blocking(move || {
                let _thread = thread;
                let _running = health.begin();
                work()
            })
            .await
            .map_err(|_| ThreeFsError::new(StatusCode::Internal, "storage task aborted"))?
        };
        tokio::select! {
            biased;
            error = self.failed() => Err(error),
            result = done => result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    const LIMIT: Duration = Duration::from_micros(800);

    #[tokio::test]
    async fn work_that_never_ends_fails_the_disk_and_releases_its_callers() {
        let health = Arc::new(Health::new(LIMIT));
        health.examine(1000, Ok(()));
        assert_eq!(health.run(|| Ok(5)).await, Ok(5));
        let (release, blocked) = mpsc::channel::<()>();
        let (started, start) = tokio::sync::oneshot::channel();
        let stuck = tokio::spawn({
            let health = Arc::clone(&health);
            async move {
                let work = move || {
                    started.send(()).unwrap();
                    let _ = blocked.recv();
                    Ok(())
                };
                health.run(work).await
            }
        });
        start.await.unwrap();
        // A pause of the process is not the disk's fault.
        health.examine(1_000_000, Ok(()));
        for step in 1..=3 {
            health.examine(1_000_000 + step * 200, Ok(()));
        }
        assert_eq!(health.failure(), None);
        assert_eq!(health.run(|| Ok(6)).await, Ok(6), "others continue");
        health.examine(1_000_601, Ok(()));
        let error = stuck.await.unwrap().unwrap_err();
        assert_eq!(error.code(), StatusCode::Unavailable);
        assert_eq!(health.failure(), Some(error.clone()));
        let refused = health.run(|| -> Result<()> { panic!("disk was used again") });
        assert_eq!(refused.await, Err(error));
        release.send(()).unwrap();
    }

    #[tokio::test]
    async fn a_read_without_a_thread_is_watched_even_when_abandoned() {
        let health = Arc::new(Health::new(LIMIT));
        health.examine(0, Ok(()));
        assert_eq!(health.watch(async { 5 }).await, Ok(5));
        let (_hold, held) = tokio::sync::oneshot::channel::<()>();
        let (started, start) = tokio::sync::oneshot::channel();
        let hung = health.watch(async move {
            started.send(()).unwrap();
            held.await
        });
        tokio::select! {
            _ = hung => panic!("hung read finished"),
            result = start => result.unwrap(),
        }
        let waiting = tokio::spawn({
            let health = Arc::clone(&health);
            async move { health.watch(std::future::pending::<()>()).await }
        });
        for step in 1..=5 {
            health.examine(step * 200, Ok(()));
        }
        let error = waiting.await.unwrap().unwrap_err();
        assert_eq!(health.failure(), Some(error.clone()));
        let refused = health.watch(async { panic!("disk was used again") });
        assert_eq!(refused.await, Err::<(), _>(error));
    }

    #[tokio::test]
    async fn an_abandoned_call_still_counts_and_a_fenced_engine_fails() {
        let health = Arc::new(Health::new(LIMIT));
        health.examine(0, Ok(()));
        let (_release, blocked) = mpsc::channel::<()>();
        let (started, start) = tokio::sync::oneshot::channel();
        {
            let work = move || {
                started.send(()).unwrap();
                let _ = blocked.recv();
                Ok(())
            };
            let call = health.run(work);
            tokio::select! {
                _ = call => panic!("blocked work finished"),
                result = start => result.unwrap(),
            }
        }
        for step in 1..=5 {
            health.examine(step * 200, Ok(()));
        }
        assert!(health.failure().is_some() && !health.is_lasting());
        drop(_release);
        // What the operation then reports counts for more.
        health.fail("sync");
        assert!(health.is_lasting());
        assert!(health.failure().unwrap().message().ends_with("sync"));

        let fenced = Health::new(LIMIT);
        fenced.examine(0, Err(ThreeFsError::new(StatusCode::Internal, "sync")));
        fenced.fail("later");
        assert!(fenced.failure().unwrap().message().ends_with("sync"));
    }
}
