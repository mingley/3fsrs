//! How a target that left its chain returns while its server keeps running.
//!
//! It goes the way of a restarted server, for one target. Its engine, with all
//! caches, locks and counters of its health, is dropped. The directory is opened
//! again by [`Target::open`], which a start uses too, and the target follows the
//! routing from there: it records that it may have missed writes, reports itself,
//! receives everything from its predecessor and only then serves. So there is one
//! path into a chain, and this file only decides when a target may take it.
//!
//! # Nothing from before is acknowledged or served afterwards
//!
//! * **Replies.** A target that leaves closes its [`Epoch`](crate::epoch::Epoch)
//!   first. Every step of every request checks this before it answers, and a
//!   closed one never opens again. Service needs a new one, and a new chain
//!   version.
//! * **Chain version.** The old engine is not even closed before this server has
//!   seen a routing in which the target is out. Leaving changed the version, so
//!   messages of the old one are refused by everybody, and no report from then
//!   can bring the target back. A chain that is missing from the routing says
//!   nothing about that. The disk may have recorded that it is complete
//!   under the old version. That does not help it, because the next thing it
//!   records is that it was out. After that it cannot serve before it caught up.
//! * **Memory.** Nothing refers to the old engine when it is dropped, or else the
//!   return has to wait ([`Target::into_parts`]). Its threads are gone then,
//!   including one that hung, and so are late writes. What still holds an open
//!   extent file, such as a cached handle, also holds its lock, and opening fails
//!   until that is gone. Only the ledger of damaged chunks is carried over.
//! * **Page cache.** After a failed sync the kernel may keep pages in memory as
//!   clean that never reached the disk. They would pass every checksum until the
//!   next power loss. So the files are synced and then dropped from the page cache
//!   before they are read again. Only Linux has a portable call for the second
//!   part. Elsewhere such a disk is as trustworthy as after a restart.
//! * **The disk.** It has to be the very same one, and may not have adopted less
//!   than it had when it was closed. This process knows that better than the
//!   managers, which only know what it told them, so it does not register again.
//!   That would replace the registration of all its targets, and a refused disk
//!   would take the healthy ones along. The lease belongs to the node and goes on.
//!   Floors and receipts are read from the disk, see `forget.rs`.
//!
//! The last member that served is the exception to catching up, as at a start.
//! Nobody has anything newer, and what it acknowledged was synced before.
//!
//! # Without a disk from the start
//!
//! A server starts without the targets whose disk is missing or broken, so that
//! the others serve. Such a target is closed like one that failed, and only an
//! operator can bring it in. The server does not announce it before it has
//! opened the disk, so the managers list it as missing. Then it registers once
//! more, with this disk, and the managers say whether it is the one they know.
//! From there on all is as above. Nothing is ever written to a directory without
//! a valid identity, as it may be the empty one below a file system that is not
//! mounted.
//!
//! # A disk that is slow from the start
//!
//! A server also starts without a target that takes longer than the disk timeout
//! to open. Its disk may hang, or it has a long log to read. Nobody can tell from
//! outside, and the server does not have to: the opening goes on, and when it
//! ends, the target joins without an operator. This is safe because nothing was
//! skipped. The code is that of a start, the managers check the disk as at a
//! start, and this process never served from it, so there is nothing to forget.
//! If the opening fails in the end, the target waits for an operator.
//!
//! So the limit decides only how long the others wait. Beyond the time after
//! which the managers give up a silent server, ten seconds by default like the
//! limit, a longer wait saves nothing: all its targets have left their chains by
//! then and have to catch up anyway. A server on which no disk answers starts as
//! well. Ending the process would throw away what a long log has cost so far,
//! again after each restart, and a running one can say what it waits for.
//!
//! There is one attempt at a time. A request by an operator waits for the one
//! that hangs, because a second one could not learn more. The engine's lock keeps
//! other processes out. They can use the disk before this one gets to the lock,
//! so the identity is read a second time once it is held. If it has changed, or
//! another disk is mounted there by now, the target is not used.
//!
//! # Who decides
//!
//! * A target whose disk is not in question returns by itself: one that lost the
//!   connection to another member, that did not answer its peers, or whose disk
//!   operation took too long but ended well. It waits for three times the disk
//!   timeout, and twice as long each further time. After [`MAX_RETURNS`] in a row
//!   it stays out. A day in service starts the count again. Before it returns, it
//!   has to reach the others and itself, as it would only block the chain.
//! * Everything else waits for an operator: a failed sync, a rejected write, many
//!   damaged chunks, no space to catch up, chunks that are too small for the
//!   chain. So does a target that was disabled. Enabling it is the request to
//!   return, and [`StorageServer::reopen_target`](crate::StorageServer::reopen_target)
//!   is another. One request leads to one attempt to open the disk. The managers
//!   keep the routing version in which a target was last enabled. So a server
//!   notices the request even if it never saw the target disabled.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::{Result, RoutingInfoVersion, StatusCode, ThreeFsError};
use tokio::task::JoinHandle;

use crate::epoch::unavailable;
use crate::ledger::Ledger;
use crate::membership::Claim;
use crate::target::Target;

/// In a row, without an operator.
const MAX_RETURNS: u32 = 5;
/// In microseconds, a day. After this long in service a failure is a new one.
const STEADY: u64 = 24 * 3_600_000_000;

/// What is left of a target whose engine was dropped.
#[derive(Clone)]
pub(crate) struct Closed {
    /// Still announced, because the target belongs to this server. `None` if
    /// this process has not seen the disk yet.
    pub claim: Option<Claim>,
    pub failure: ThreeFsError,
    /// Only an operator can bring it back.
    pub lasting: bool,
    pub ledger: Arc<Ledger>,
}

#[derive(Default)]
struct State {
    closed: Option<Closed>,
    /// An operator wants it back.
    asked: bool,
    /// But not before the target is enabled.
    disabled: bool,
    /// Returns by itself so far.
    returns: u32,
    /// Returns of any kind, for metrics.
    total: u64,
    /// When it left, and when it came back before that.
    left: Option<u64>,
    back: Option<u64>,
    /// Routing version in which an operator last enabled it.
    enabled: Option<RoutingInfoVersion>,
}

impl State {
    fn is_stuck(&self, lasting: bool) -> bool {
        !self.disabled && !self.asked && (lasting || self.returns >= MAX_RETURNS)
    }
}

pub(crate) enum Job {
    Closing(JoinHandle<Result<()>>),
    /// The outer error only matters at the start, see [`Target::start`].
    Opening(JoinHandle<Result<Result<Target>>>),
    /// The managers do not know yet.
    Opened(Arc<Target>),
}

pub(crate) struct Comeback {
    /// Before the first return, in microseconds.
    pause: u64,
    state: Mutex<State>,
    /// Disk work of its own that may hang. Whoever wants the result holds it.
    pub job: tokio::sync::Mutex<Option<Job>>,
}

impl Comeback {
    pub fn new(disk_timeout: Duration) -> Self {
        let pause = disk_timeout.saturating_mul(3).as_micros();
        Self {
            pause: u64::try_from(pause).unwrap_or(u64::MAX),
            state: Mutex::default(),
            job: tokio::sync::Mutex::default(),
        }
    }

    /// For a target that cannot be opened when the server starts.
    pub fn without_disk(disk_timeout: Duration, error: &ThreeFsError) -> Self {
        let comeback = Self::new(disk_timeout);
        comeback.close(Closed {
            claim: None,
            failure: cannot_open(error),
            lasting: true,
            ledger: Arc::default(),
        });
        comeback
    }

    /// For a target that the server does not wait for any longer when it starts.
    pub fn slow(disk_timeout: Duration, opening: JoinHandle<Result<Result<Target>>>) -> Self {
        let comeback = Self {
            job: tokio::sync::Mutex::new(Some(Job::Opening(opening))),
            ..Self::new(disk_timeout)
        };
        comeback.close(Closed {
            claim: None,
            failure: unavailable("target failed: its disk is still being opened"),
            lasting: false,
            ledger: Arc::default(),
        });
        comeback
    }

    /// The managers accepted this disk.
    pub fn found(&self, claim: Claim) {
        if let Some(closed) = &mut self.state.lock().unwrap().closed {
            closed.claim = Some(claim);
        }
    }

    pub fn closed(&self) -> Option<Closed> {
        self.state.lock().unwrap().closed.clone()
    }

    pub fn close(&self, closed: Closed) {
        self.state.lock().unwrap().closed = Some(closed);
    }

    /// Closing or opening it went wrong. A request is used up with that.
    pub fn failed(&self, error: &ThreeFsError) {
        let mut state = self.state.lock().unwrap();
        (state.asked, state.disabled) = (false, false);
        if let Some(closed) = &mut state.closed {
            closed.lasting = true;
            closed.failure = cannot_open(error);
        }
    }

    pub fn ask(&self) {
        self.state.lock().unwrap().asked = true;
    }

    /// It must not return by itself, and not because of an earlier request.
    pub fn stay(&self) {
        let mut state = self.state.lock().unwrap();
        state.asked = state.disabled;
        if let Some(closed) = &mut state.closed {
            closed.lasting = true;
        }
    }

    /// Enabling it again is a request.
    pub fn disabled(&self) {
        let mut state = self.state.lock().unwrap();
        (state.asked, state.disabled) = (true, true);
    }

    /// The routing says when it was last enabled. If that happened since the last
    /// look and the target is out, it is a request.
    pub fn enabled(&self, at: RoutingInfoVersion, out: bool) {
        let mut state = self.state.lock().unwrap();
        let before = state.enabled.replace(at);
        state.asked |= out && before.is_some_and(|before| at > before);
    }

    /// The target left, if that is new.
    pub fn left(&self, now: u64) {
        let mut state = self.state.lock().unwrap();
        if state.left.is_none() {
            state.left = Some(now);
            if state
                .back
                .is_some_and(|back| now.saturating_sub(back) >= STEADY)
            {
                state.returns = 0;
            }
        }
    }

    /// Whether it may return now, and if so whether an operator wants it to.
    pub fn due(&self, now: u64) -> Result<bool> {
        let state = self.state.lock().unwrap();
        if state.asked {
            return Ok(true);
        }
        let lasting = state.closed.as_ref().is_none_or(|closed| closed.lasting);
        // It was slow when the server started, and never in a chain since.
        if !lasting && state.closed.as_ref().is_some_and(|c| c.claim.is_none()) {
            return Ok(false);
        }
        if lasting || state.returns >= MAX_RETURNS {
            return Err(unavailable("waiting for an operator"));
        }
        let pause = self.pause.saturating_mul(1 << state.returns);
        if now.saturating_sub(state.left.unwrap_or(now)) < pause {
            return Err(unavailable("waiting before it returns"));
        }
        Ok(false)
    }

    /// Whether a failed target stays out until an operator helps.
    pub fn is_stuck(&self, lasting: bool) -> bool {
        self.state.lock().unwrap().is_stuck(lasting)
    }

    pub fn total(&self) -> u64 {
        self.state.lock().unwrap().total
    }

    /// What to expect, for an operator.
    pub fn outlook(&self, lasting: bool) -> &'static str {
        let state = self.state.lock().unwrap();
        if state.disabled {
            "returns once it is enabled"
        } else if state.asked {
            "about to return"
        } else if state.is_stuck(lasting) {
            "waits for an operator"
        } else {
            "returns by itself"
        }
    }

    /// It is open again.
    pub fn returned(&self, now: u64) {
        let mut state = self.state.lock().unwrap();
        state.returns = match std::mem::take(&mut state.asked) {
            true => 0,
            false => state.returns + 1,
        };
        state.total += 1;
        state.disabled = false;
        state.closed = None;
        state.left = None;
        state.back = Some(now);
    }
}

fn cannot_open(error: &ThreeFsError) -> ThreeFsError {
    let reason = format!("target failed: cannot open it: {}", error.message());
    ThreeFsError::new(error.code(), reason)
}

/// Whether an error of [`Target::reopen`] only means that it is too early.
pub(crate) fn too_early(error: &ThreeFsError) -> bool {
    error.code() == StatusCode::Unavailable
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::TargetId;

    fn closed(lasting: bool) -> Closed {
        Closed {
            claim: Some(Claim {
                target: TargetId(1),
                disk: [0; 16],
                adopted: None,
                complete: false,
            }),
            failure: unavailable("target failed: test"),
            lasting,
            ledger: Arc::default(),
        }
    }

    #[test]
    fn pauses_grow_until_an_operator_has_to_help() {
        let comeback = Comeback::new(Duration::from_micros(10));
        let mut now = 1000;
        for n in 0..MAX_RETURNS {
            comeback.left(now);
            comeback.left(now + 7);
            comeback.close(closed(false));
            assert_eq!(comeback.outlook(false), "returns by itself");
            now += 30 << n;
            assert!(comeback.due(now - 1).is_err());
            assert_eq!(comeback.due(now), Ok(false));
            comeback.returned(now);
        }
        comeback.left(now);
        comeback.close(closed(false));
        assert_eq!(comeback.outlook(false), "waits for an operator");
        assert!(comeback.due(now + STEADY).is_err());
        comeback.ask();
        assert_eq!(comeback.due(now), Ok(true));
        comeback.returned(now);
        // The count starts again, now and after a day in service.
        for passed in [1, STEADY] {
            now += passed;
            comeback.left(now);
            comeback.close(closed(false));
            assert_eq!(comeback.due(now + 30), Ok(false));
            comeback.returned(now);
        }
    }

    #[test]
    fn a_bad_disk_and_a_failed_attempt_need_one_request_each() {
        let comeback = Comeback::new(Duration::ZERO);
        comeback.left(0);
        comeback.close(closed(true));
        assert!(comeback.due(STEADY).is_err());
        comeback.ask();
        assert_eq!(comeback.due(0), Ok(true));
        comeback.failed(&ThreeFsError::new(StatusCode::Internal, "EIO"));
        assert!(comeback.due(STEADY).is_err());
        assert!(comeback.closed().unwrap().failure.message().contains("EIO"));
        comeback.close(closed(false));
        assert_eq!(comeback.due(0), Ok(false));
        comeback.stay();
        assert!(comeback.due(STEADY).is_err());
        comeback.close(closed(false));
        comeback.failed(&ThreeFsError::new(StatusCode::Internal, "EIO"));
        assert!(comeback.due(STEADY).is_err(), "not again by itself");
    }
}
