//! When a long-running worker does what.

use std::future::Future;
use std::time::Duration;

use threefs_core::{Result, ThreeFsError};

use crate::{Chains, EcWorker, Group, Report};

/// Where the worker learns what to convert, usually the current routing.
pub trait Plan: Send + Sync {
    fn groups(&self) -> impl Future<Output = Result<Vec<Group>>> + Send;
}

/// Times between the starts of two passes of the same kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Schedule {
    pub convert: Duration,
    pub maintain: Duration,
    /// Replaces the maintenance pass that falls due with it. The first one
    /// waits this long after a start, since it reads every fragment.
    pub verify: Duration,
}

impl Default for Schedule {
    fn default() -> Self {
        Self {
            convert: Duration::from_secs(10 * 60),
            maintain: Duration::from_secs(3600),
            verify: Duration::from_secs(7 * 24 * 3600),
        }
    }
}

/// What one call of [`Scheduled::run_due`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Ran {
    /// The plan could not be renewed, so the previous one stayed in use.
    pub stale: Option<ThreeFsError>,
    pub maintained: Option<Report>,
    pub converted: Option<Report>,
}

/// A worker with its plan and schedule. As with [`EcWorker`], the caller
/// supplies a monotonic clock.
pub struct Scheduled<P, C> {
    plan: P,
    worker: EcWorker<C>,
    schedule: Schedule,
    planned: bool,
    next_convert: Duration,
    next_maintain: Duration,
    next_verify: Duration,
}

impl<P: Plan, C: Chains> Scheduled<P, C> {
    pub fn new(plan: P, worker: EcWorker<C>, schedule: Schedule, now: Duration) -> Self {
        Self {
            plan,
            worker,
            schedule,
            planned: false,
            next_convert: now,
            next_maintain: now,
            next_verify: now.saturating_add(schedule.verify),
        }
    }

    pub fn worker(&self) -> &EcWorker<C> {
        &self.worker
    }

    /// How long nothing will be due.
    #[must_use]
    pub fn idle(&self, now: Duration) -> Duration {
        let next = self.next_convert.min(self.next_maintain);
        next.min(self.next_verify).saturating_sub(now)
    }

    /// Run the passes that are due. Fails, and leaves them due, only while no
    /// plan was ever available.
    pub async fn run_due(&mut self, now: Duration) -> Result<Ran> {
        let mut ran = Ran::default();
        if !self.idle(now).is_zero() {
            return Ok(ran);
        }
        match self.plan.groups().await {
            Ok(groups) => {
                self.worker.set_groups(groups);
                self.planned = true;
            }
            Err(error) if self.planned => ran.stale = Some(error),
            Err(error) => return Err(error),
        }
        // Repair first: a lost fragment matters more than a cold copy.
        let verify = now >= self.next_verify;
        if verify || now >= self.next_maintain {
            self.next_maintain = now.saturating_add(self.schedule.maintain);
            if verify {
                self.next_verify = now.saturating_add(self.schedule.verify);
            }
            ran.maintained = Some(self.worker.maintain(now, verify).await);
        }
        if now >= self.next_convert {
            self.next_convert = now.saturating_add(self.schedule.convert);
            ran.converted = Some(self.worker.convert(now).await);
        }
        Ok(ran)
    }
}
