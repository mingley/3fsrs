//! Equal-share deficit round robin. One queue serves one dispatch resource,
//! e.g. a disk. Callers charge reads and writes in the same byte units.

use std::collections::{BTreeMap, VecDeque};

use threefs_core::{Result, StatusCode, ThreeFsError, Uid};

#[derive(Debug)]
struct Turn {
    uid: Uid,
    credit: u64,
}

/// Bounded FIFO per user. A backlogged user earns one quantum each round
/// and can dispatch as many jobs as its credit covers. Empty users lose their
/// credit and rejoin at the tail. Activation order breaks ties deterministically.
///
/// A head job is eligible after at most `ceil(cost / quantum)` new rounds.
/// This bounds dispatch order. Admission and device completion are separate.
#[derive(Debug)]
pub struct UserQosFairQueue<T> {
    quantum: u64,
    max_cost: u32,
    max_per_user: usize,
    capacity: usize,
    len: usize,
    // Exactly one turn per nonempty FIFO. The front owns the current visit.
    active: VecDeque<Turn>,
    queues: BTreeMap<Uid, VecDeque<(u32, T)>>,
}

impl<T> UserQosFairQueue<T> {
    /// Set the quantum and maximum job cost in bytes. The two queue limits
    /// count waiting jobs. Set max_per_user below capacity to reserve headroom.
    pub fn new(
        quantum_bytes: u32,
        max_cost_bytes: u32,
        max_per_user: usize,
        capacity: usize,
    ) -> Result<Self> {
        if quantum_bytes == 0 || max_cost_bytes == 0 || !(1..=capacity).contains(&max_per_user) {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "invalid queue limits or quantum",
            ));
        }
        Ok(Self {
            quantum: u64::from(quantum_bytes),
            max_cost: max_cost_bytes,
            max_per_user,
            capacity,
            len: 0,
            active: VecDeque::new(),
            queues: BTreeMap::new(),
        })
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Reject invalid charges and return Unavailable on backpressure.
    /// Rejection consumes the item but leaves every queue and credit unchanged.
    pub fn enqueue(&mut self, uid: Uid, cost_bytes: u32, item: T) -> Result<()> {
        if !(1..=self.max_cost).contains(&cost_bytes) {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "invalid I/O charge",
            ));
        }
        if self.len == self.capacity {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "device queue full",
            ));
        }
        let queue = self.queues.entry(uid).or_default();
        if queue.len() == self.max_per_user {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "user queue full",
            ));
        }
        if queue.is_empty() {
            self.active.push_back(Turn {
                uid,
                credit: self.quantum,
            });
        }
        queue.push_back((cost_bytes, item));
        self.len += 1;
        Ok(())
    }

    /// Remove a waiting job without advancing the round or spending credit.
    /// Search only this user's bounded FIFO. An emptied queue loses its turn.
    pub(crate) fn cancel(&mut self, uid: Uid, mut matches: impl FnMut(&T) -> bool) -> Option<T> {
        let queue = self.queues.get_mut(&uid)?;
        let index = queue.iter().position(|(_, item)| matches(item))?;
        let (_, item) = queue.remove(index)?;
        self.len -= 1;
        if queue.is_empty() {
            self.queues.remove(&uid);
            self.active.retain(|turn| turn.uid != uid);
        }
        Some(item)
    }

    /// Select one job, or return None only if the device is idle.
    pub fn dequeue(&mut self) -> Option<T> {
        while !self.active.is_empty() {
            let mut rounds = u64::MAX;
            for _ in 0..self.active.len() {
                let turn = &mut self.active[0];
                let uid = turn.uid;
                let queue = self.queues.get_mut(&uid).expect("active FIFO");
                let cost = u64::from(queue[0].0);
                if cost <= turn.credit {
                    turn.credit -= cost;
                    let (_, item) = queue.pop_front().unwrap();
                    if queue.is_empty() {
                        self.active.pop_front();
                        self.queues.remove(&uid);
                    }
                    self.len -= 1;
                    return Some(item);
                }
                rounds = rounds.min((cost - turn.credit).div_ceil(self.quantum));
                turn.credit += self.quantum;
                self.active.rotate_left(1);
            }
            // No eligible job. Jump over the remaining empty rounds so even
            // a one-byte quantum tests eligibility at most twice per user.
            // Credit after the jump is always below max_cost + quantum.
            if rounds > 1 {
                for turn in &mut self.active {
                    turn.credit += (rounds - 1) * self.quantum;
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn activation_order_fifo_and_limits_survive_rejections() {
        assert!(UserQosFairQueue::<()>::new(0, 10, 2, 3).is_err());
        assert!(UserQosFairQueue::<()>::new(1, 10, 4, 3).is_err());
        let mut q = UserQosFairQueue::new(10, 10, 2, 3).unwrap();
        for cost in [0, 11] {
            assert_eq!(
                q.enqueue(Uid(1), cost, 'x').unwrap_err().code(),
                StatusCode::InvalidArgument
            );
        }
        q.enqueue(Uid(9), 7, 'a').unwrap();
        q.enqueue(Uid(9), 4, 'b').unwrap();
        assert_eq!(
            q.enqueue(Uid(9), 1, 'x').unwrap_err().code(),
            StatusCode::Unavailable
        );
        q.enqueue(Uid(1), 10, 'c').unwrap();
        assert_eq!(
            q.enqueue(Uid(2), 1, 'x').unwrap_err().code(),
            StatusCode::Unavailable
        );
        assert_eq!(q.len(), 3);
        assert_eq!(q.dequeue(), Some('a'));
        assert_eq!(q.dequeue(), Some('c'));
        assert_eq!(q.dequeue(), Some('b'));
        assert_eq!(q.dequeue(), None);
        assert!(q.is_empty());
    }

    #[test]
    fn cancel_releases_capacity_and_idle_credit_without_disturbing_other_users() {
        let mut q = UserQosFairQueue::new(4, 8, 3, 4).unwrap();
        for id in [1, 2, 3] {
            q.enqueue(Uid(1), 8, id).unwrap();
        }
        q.enqueue(Uid(2), 4, 4).unwrap();
        assert_eq!(q.cancel(Uid(2), |id| *id == 2), None);
        assert_eq!(q.cancel(Uid(1), |id| *id == 2), Some(2));
        assert_eq!(q.len(), 3);
        q.enqueue(Uid(2), 4, 5).unwrap();
        assert_eq!(q.dequeue(), Some(4));
        // User 1 accumulated two quanta while waiting. Cancelling its
        // remaining jobs must prevent that credit carrying into a new turn.
        assert_eq!(q.cancel(Uid(1), |_| true), Some(1));
        assert_eq!(q.cancel(Uid(1), |_| true), Some(3));
        q.enqueue(Uid(1), 8, 6).unwrap();
        assert_eq!(q.dequeue(), Some(5));
        assert_eq!(q.dequeue(), Some(6));
        assert!(q.is_empty());
    }

    #[test]
    fn large_charges_skip_empty_rounds_without_wrapping() {
        let mut q = UserQosFairQueue::new(1, u32::MAX, 1, 2).unwrap();
        q.enqueue(Uid(1), u32::MAX, 'a').unwrap();
        q.enqueue(Uid(2), u32::MAX - 1, 'b').unwrap();
        assert_eq!(q.dequeue(), Some('b'));
        assert_eq!(q.dequeue(), Some('a'));
    }

    #[test]
    fn foreground_reader_waits_behind_at_most_one_checkpoint_write() {
        const WRITE: u32 = 4 * 1024 * 1024;
        let mut q = UserQosFairQueue::new(65536, WRITE, 32, 33).unwrap();
        for _ in 0..32 {
            q.enqueue(Uid(1), WRITE, 'w').unwrap();
        }
        let mut writes = 0;
        for _ in 0..1024 {
            q.enqueue(Uid(2), 4096, 'r').unwrap();
            let mut selected = q.dequeue().unwrap();
            if selected == 'w' {
                writes += 1;
                q.enqueue(Uid(1), WRITE, 'w').unwrap();
                selected = q.dequeue().unwrap();
            }
            assert_eq!(selected, 'r');
        }
        // One checkpoint dispatch per 64 visits even with a fresh reader every turn.
        assert_eq!(writes, 16);
        assert_eq!(q.len(), 32);
    }

    #[test]
    fn saturated_users_share_bytes_even_for_nonintegral_quanta() {
        let mut q = UserQosFairQueue::new(512, 1560, 4, 8).unwrap();
        let costs = [1560, 128];
        for (i, cost) in costs.into_iter().enumerate() {
            for _ in 0..4 {
                q.enqueue(Uid(i as u32), cost, i).unwrap();
            }
        }
        let mut served = [0u64; 2];
        for _ in 0..4096 {
            let i = q.dequeue().unwrap();
            served[i] += u64::from(costs[i]);
            assert!(served[0].abs_diff(served[1]) <= 1560 + 512);
            q.enqueue(Uid(i as u32), costs[i], i).unwrap();
        }
    }
}
