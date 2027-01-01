//! Reads from a copy that follows a primary.
//!
//! The backup asks the primary how far its log is confirmed. It then has to
//! contain the same log up to there, which a position and its epoch prove, and
//! includes every commit that was reported before the question. The read runs
//! on the local tables. They can be ahead of what is confirmed, so an answer
//! waits until everything that it saw is.
//!
//! One question covers all reads that arrived before it was sent. The primary
//! therefore does almost nothing for them.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use threefs_core::{Result, StatusCode, ThreeFsError};
use tokio::sync::{Notify, watch};
use tokio::time::{Instant, timeout_at};

use super::log::Epochs;

/// How long a read can wait for a confirmation.
const PATIENCE: Duration = Duration::from_secs(3);

#[derive(Clone)]
struct Answer {
    /// Questions before this number are answered.
    covers: u64,
    result: Result<u64>,
}

/// What a copy knows about its own log and the primary's. A replacement of the
/// copy's data gets a new one.
pub(super) struct Backup {
    log: Mutex<Epochs>,
    /// The tables can contain parts of the commits up to here. Nothing can be
    /// read before they are complete.
    whole: u64,
    applied: watch::Sender<u64>,
    /// The next question's number.
    asked: AtomicU64,
    wake: Notify,
    answers: watch::Sender<Answer>,
    /// The highest position known to be confirmed, with the same log here.
    confirmed: AtomicU64,
}

pub(super) fn unavailable(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, message)
}

impl Backup {
    pub(super) fn new(applied: u64, whole: u64, epochs: Epochs) -> Self {
        Self {
            log: Mutex::new(epochs),
            whole,
            applied: watch::Sender::new(applied),
            asked: AtomicU64::new(0),
            wake: Notify::new(),
            answers: watch::Sender::new(Answer {
                covers: 0,
                result: Ok(0),
            }),
            confirmed: AtomicU64::new(0),
        }
    }

    /// The tables now contain the log up to here.
    pub(super) fn advance(&self, applied: u64, epochs: &Epochs) {
        let mut log = self.log.lock().expect("backup lock");
        if log.last() != epochs.last() {
            *log = epochs.clone();
        }
        drop(log);
        self.applied.send_replace(applied);
    }

    /// Epoch, last applied and last confirmed position.
    pub(super) fn position(&self) -> (u64, u64, u64) {
        let epoch = self.log.lock().expect("backup lock").last();
        let confirmed = self.confirmed.load(Ordering::Acquire);
        (epoch, *self.applied.borrow(), confirmed)
    }

    /// Fail all reads, now and later.
    pub(super) fn close(&self) {
        self.answers.send_replace(Answer {
            covers: u64::MAX,
            result: Err(unavailable("this metadata replica changes its role")),
        });
    }

    /// A confirmed position that is not before any commit that was reported
    /// before this call. The tables include it.
    pub(super) async fn confirm(&self) -> Result<u64> {
        let number = self.asked.fetch_add(1, Ordering::SeqCst);
        let mut answers = self.answers.subscribe();
        self.wake.notify_one();
        let answer = answers
            .wait_for(|answer| answer.covers > number)
            .await
            .map_err(|_| unavailable("this metadata replica stopped"))?;
        answer.result.clone()
    }

    /// Wait until everything up to `observed` is confirmed.
    pub(super) async fn settle(&self, observed: u64) -> Result<()> {
        let end = Instant::now() + PATIENCE;
        while self.confirmed.load(Ordering::Acquire) < observed {
            // Commits that never count disappear only with the whole copy.
            timeout_at(end, self.confirm())
                .await
                .map_err(|_| unavailable("a change is not confirmed yet"))??;
            if Instant::now() >= end {
                return Err(unavailable("a change is not confirmed yet"));
            }
        }
        // A closed copy can have become the primary's, which goes on changing
        // it. What was seen here is confirmed all the same.
        Ok(())
    }

    /// Answer questions with `ask`, one at a time, until the copy is closed.
    pub(super) async fn answer<F>(&self, ask: impl Fn() -> F)
    where
        F: Future<Output = Result<(u64, u64)>>,
    {
        let mut covered = 0;
        loop {
            let covers = self.asked.load(Ordering::SeqCst);
            if covers == covered {
                self.wake.notified().await;
                continue;
            }
            let result = match ask().await {
                Ok((position, epoch)) => self.include(position, epoch).await,
                Err(error) => Err(error),
            };
            covered = covers;
            let open = self.answers.send_if_modified(|answer| {
                let open = answer.covers != u64::MAX;
                if open {
                    *answer = Answer { covers, result };
                }
                open
            });
            if !open {
                return;
            }
        }
    }

    pub(super) async fn include(&self, position: u64, epoch: u64) -> Result<u64> {
        let mut applied = self.applied.subscribe();
        let wait = applied.wait_for(|applied| *applied >= position.max(self.whole));
        let arrived = tokio::time::timeout(PATIENCE, wait).await;
        if !matches!(arrived, Ok(Ok(_))) {
            return Err(unavailable("this metadata replica is behind"));
        }
        if self.log.lock().expect("backup lock").at(position) != Some(epoch) {
            return Err(unavailable("this metadata replica is not up to date"));
        }
        self.confirmed.fetch_max(position, Ordering::AcqRel);
        Ok(position)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The same position in another log proves nothing about this one.
    #[tokio::test]
    async fn only_the_same_log_counts_as_confirmed() {
        let mut epochs = Epochs::new(4, 2);
        assert!(epochs.extend(7, 3));
        let backup = Backup::new(9, 0, epochs);
        for (position, epoch, same) in [(9, 3, true), (9, 4, false), (6, 3, false), (3, 1, false)] {
            let result = backup.include(position, epoch).await;
            assert_eq!(result.is_ok(), same, "{position} of epoch {epoch}");
        }
        assert_eq!(backup.confirmed.load(Ordering::Relaxed), 9);
        backup.settle(9).await.unwrap();
        backup.close();
        assert!(backup.settle(10).await.is_err());
        assert!(backup.confirm().await.is_err());
    }
}
