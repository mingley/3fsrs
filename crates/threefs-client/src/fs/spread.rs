//! Which metadata server gets a request that changes nothing.
//!
//! Every server gives the same answers, but a backup asks the primary first.
//! So the primary is the fastest as long as it keeps up. When it does not, a
//! read waits in its queue on either way, and no client gains by moving alone.
//! The clients gain together, because one question of a backup covers many
//! reads. Therefore the length of that queue decides, and not which server
//! answers sooner: while it is long, each client moves more of its reads.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use threefs_core::NodeId;
use threefs_net::TcpTransport;

/// How often to look for backups that joined or recovered.
const REFRESH: Duration = Duration::from_secs(5);
/// Times in the queue of the primary. An answer takes it about 10 us.
const LONG: u64 = 250_000;
const SHORT: u64 = 80_000;
/// All reads, as a share.
const ALL: u64 = 1 << 10;
/// Change of the share with each answer of the primary.
const STEP: u64 = 4;

/// Moving average of the time to an answer, and the calls in flight.
#[derive(Default)]
pub(super) struct Load {
    nanos: AtomicU64,
    waiting: AtomicU64,
}

impl Load {
    fn expected(&self) -> u64 {
        let waiting = self.waiting.load(Ordering::Relaxed);
        let nanos = self.nanos.load(Ordering::Relaxed);
        nanos.max(1).saturating_mul(waiting + 1)
    }

    pub fn begin(&self) -> Waiting<'_> {
        self.waiting.fetch_add(1, Ordering::Relaxed);
        Waiting(self, Instant::now())
    }

    fn learn(&self, took: u64) -> u64 {
        // A lost update between threads only drops one sample.
        let old = self.nanos.load(Ordering::Relaxed);
        let new = old - old / 8 + took / 8;
        self.nanos.store(new, Ordering::Relaxed);
        new
    }
}

/// A call in flight, which may be cancelled.
pub(super) struct Waiting<'a>(&'a Load, Instant);

impl Waiting<'_> {
    /// Returns the new average.
    pub fn answered(self) -> u64 {
        self.0.learn(self.1.elapsed().as_nanos() as u64)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.waiting.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(super) struct Backup {
    pub node: NodeId,
    pub addr: SocketAddr,
    pub transport: TcpTransport,
    pub load: Load,
}

#[derive(Default)]
pub(super) struct Readers {
    pub primary: Load,
    /// Time to open a connection to the primary, which its queue does not
    /// delay.
    network: AtomicU64,
    /// Part of the reads for backups, out of [`ALL`].
    share: AtomicU64,
    /// Connected ones only, so that no read waits for a connection.
    backups: RwLock<Vec<Arc<Backup>>>,
    refreshed: Mutex<Option<Instant>>,
    turn: AtomicU64,
    /// Answers of backups.
    pub spread: AtomicU64,
}

/// The next share, after the primary answered in `took` on average.
fn adjust(share: u64, took: u64, network: u64, backups: usize) -> u64 {
    let most = ALL * backups as u64 / (backups as u64 + 1);
    let queue = took.saturating_sub(network);
    let share = match queue {
        LONG.. => share + STEP,
        SHORT.. => share,
        _ => share.saturating_sub(STEP),
    };
    share.min(most)
}

impl Readers {
    /// A backup, or none to ask the primary.
    pub fn pick(&self) -> Option<Arc<Backup>> {
        let share = self.share.load(Ordering::Relaxed);
        if share == 0 {
            return None;
        }
        // An odd factor visits every remainder, in a mixed order.
        let turn = self.turn.fetch_add(1, Ordering::Relaxed);
        if turn.wrapping_mul(619) % ALL >= share {
            return None;
        }
        let backups = self.backups.read().expect("backup lock");
        let best = backups.iter().min_by_key(|backup| backup.load.expected());
        best.cloned()
    }

    pub fn primary_answered(&self, waiting: Waiting<'_>) {
        let took = waiting.answered();
        let network = self.network.load(Ordering::Relaxed);
        let old = self.share.load(Ordering::Relaxed);
        let new = adjust(old, took, network, self.count());
        if new != old {
            self.share.store(new, Ordering::Relaxed);
        }
    }

    pub fn count(&self) -> usize {
        self.backups.read().expect("backup lock").len()
    }

    /// Whether the caller should look for backups now. True once per period.
    pub fn is_due(&self) -> bool {
        let mut refreshed = self.refreshed.lock().expect("refresh lock");
        let due = refreshed.is_none_or(|at| at.elapsed() >= REFRESH);
        if due {
            *refreshed = Some(Instant::now());
        }
        due
    }

    pub fn known(&self, node: NodeId, addr: SocketAddr) -> Option<Arc<Backup>> {
        let backups = self.backups.read().expect("backup lock");
        let same = |backup: &&Arc<Backup>| {
            backup.node == node && backup.addr == addr && backup.transport.is_connected()
        };
        backups.iter().find(same).cloned()
    }

    pub fn replace(&self, network: Duration, backups: Vec<Arc<Backup>>) {
        let network = network.as_nanos() as u64;
        self.network.store(network, Ordering::Relaxed);
        *self.backups.write().expect("backup lock") = backups;
    }

    /// Leave a server out until the next look for backups.
    pub fn drop_backup(&self, failed: &Arc<Backup>) {
        let mut backups = self.backups.write().expect("backup lock");
        backups.retain(|backup| !Arc::ptr_eq(backup, failed));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_queue_of_the_primary_decides_the_share() {
        let network = 100_000;
        let after = |mut share, queue, backups| {
            for _ in 0..1000 {
                share = adjust(share, network + queue, network, backups);
            }
            share
        };
        // A slow network is not a queue.
        assert_eq!(after(0, 0, 2), 0);
        // All servers get the same at most, and it stays with a medium queue.
        assert_eq!(after(0, LONG, 1), ALL / 2);
        assert_eq!(after(0, LONG, 2), ALL * 2 / 3);
        assert_eq!(after(300, SHORT, 2), 300);
        assert_eq!(after(0, SHORT, 2), 0);
        assert_eq!(after(ALL / 2, SHORT - 1, 2), 0);
        // Backups may vanish.
        assert_eq!(after(ALL / 2, LONG, 0), 0);
    }

    #[test]
    fn cancelled_calls_leave_no_load_behind() {
        let load = Load::default();
        load.learn(8000);
        drop(load.begin());
        assert_eq!(load.expected(), 1000);
        let call = load.begin();
        assert_eq!(load.expected(), 2000);
        call.answered();
        assert!(load.waiting.load(Ordering::Relaxed) == 0);
    }
}
