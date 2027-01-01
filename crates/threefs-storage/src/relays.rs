//! How many forwarded writes a server passes on at a time.
//!
//! Such a write holds a slot of the server while it waits for the next one,
//! which may in turn wait for this one on behalf of another chain. So they get
//! only a part of the slots that idle connections leave. The other requests of
//! peers never wait for the network, so they always find a slot.
//!
//! Whoever sends more is refused and waits on its side, see `links.rs`. If that
//! is a server which passes the write on itself, it keeps its own place here.
//! Two chains that cross the same servers in opposite order could then take all
//! places and wait for each other. To prevent this, writes that pass through
//! further servers after the next get only half of the places, those that pass
//! through two more only a quarter, and so on. So a write is refused only if
//! another one is in its way that goes no further than itself. What that one waits
//! for goes less far, and the end of a chain needs no place, so no circle closes.
//! (Only a chain with more members than the number of places has binary digits
//! gets around this. Then the time limit of the requests ends it.)

use threefs_net::ServerLimits;
use tokio::sync::{Semaphore, SemaphorePermit};

/// The places for writes that pass through at least one server from here on,
/// this one, then for those that pass through at least two, and so on.
pub(crate) struct Relays(Vec<Semaphore>);

impl Relays {
    pub fn new(limits: ServerLimits) -> Self {
        let places = (limits.slots.saturating_sub(limits.connections) / 2).max(1);
        let halves = std::iter::successors(Some(places), |&n| (n > 1).then_some(n / 2));
        Self(halves.map(Semaphore::new).collect())
    }

    /// A place for a write that has `successors` more servers to go to, or
    /// `None` if it has to come again.
    pub fn enter(&self, successors: usize) -> Option<Vec<SemaphorePermit<'_>>> {
        let levels = self.0.iter().take(successors);
        levels.map(|level| level.try_acquire().ok()).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_longer_way_leaves_places_for_shorter_ones() {
        let relays = Relays::new(ServerLimits {
            connections: 32,
            slots: 128,
        });
        let mut long: Vec<_> = (0..12).map(|_| relays.enter(3).unwrap()).collect();
        assert!(relays.enter(3).is_none() && relays.enter(9).is_none());
        long.extend((0..12).map(|_| relays.enter(2).unwrap()));
        assert!(relays.enter(2).is_none());
        let short: Vec<_> = (0..24).map(|_| relays.enter(1).unwrap()).collect();
        assert!(relays.enter(1).is_none());
        // The end of a chain is never refused.
        assert!(relays.enter(0).is_some());
        drop(short);
        // A refusal leaves nothing behind.
        assert!(relays.enter(2).is_none());
        let short: Vec<_> = (0..).map_while(|_| relays.enter(1)).collect();
        assert_eq!(short.len(), 24);
    }

    #[test]
    fn the_smallest_server_passes_on_one_at_a_time() {
        let relays = Relays::new(ServerLimits {
            connections: 2,
            slots: 2,
        });
        let one = relays.enter(4);
        assert!(one.is_some() && relays.enter(1).is_none());
    }
}
