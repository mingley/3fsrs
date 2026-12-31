//! Unique, time-ordered identities without a random number generator. The
//! leading timestamp lets garbage collection age an object from its key alone.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use threefs_core::ClientId;

use crate::placement::hash64;

/// Microseconds since the Unix epoch, as observed by this client.
pub type WallClock = Arc<dyn Fn() -> u64 + Send + Sync>;

pub fn system_clock() -> WallClock {
    Arc::new(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_micros() as u64)
    })
}

/// Creation time followed by a digest of the writer. One client never issues
/// the same stamp twice while its process lives. Objects named by a stamp are
/// created with an absence guard, so reuse after a clock step is detected.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Stamp(pub [u8; 16]);

impl Stamp {
    pub fn micros(self) -> u64 {
        u64::from_be_bytes(self.0[..8].try_into().expect("eight bytes"))
    }
}

impl fmt::Debug for Stamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Stamp({:032x})", u128::from_be_bytes(self.0))
    }
}

/// Start of a write whose first objects others may collect by age. Collectors
/// compare wall clocks, and a monotonic clock may stop while a machine sleeps,
/// so whichever of the two saw more time pass counts.
#[derive(Clone, Copy)]
pub(crate) struct Started {
    steady: Instant,
    wall: u64,
}

pub(crate) struct Stamper {
    clock: WallClock,
    last: AtomicU64,
    writer: u64,
}

impl Stamper {
    pub fn new(client: ClientId, clock: WallClock) -> Self {
        Self {
            clock,
            last: AtomicU64::new(0),
            writer: hash64(0, &[&client.get().to_be_bytes()]),
        }
    }

    pub fn now(&self) -> u64 {
        (self.clock)()
    }

    pub fn start(&self) -> Started {
        Started {
            steady: Instant::now(),
            wall: self.now(),
        }
    }

    /// Whether half of the grace period is over. The other half covers clock
    /// skew and the last storage call.
    pub fn is_late(&self, started: Started, grace: Duration) -> bool {
        let wall = Duration::from_micros(self.now().saturating_sub(started.wall));
        started.steady.elapsed().max(wall) > grace / 2
    }

    /// Strictly increasing within this client, even if the clock is not.
    pub fn next(&self) -> Stamp {
        let now = self.now();
        let last = self
            .last
            .update(Ordering::Relaxed, Ordering::Relaxed, |last| {
                now.max(last.saturating_add(1))
            });
        let micros = now.max(last.saturating_add(1));
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&micros.to_be_bytes());
        bytes[8..].copy_from_slice(&self.writer.to_be_bytes());
        Stamp(bytes)
    }
}
