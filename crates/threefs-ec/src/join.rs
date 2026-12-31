//! Run borrowed futures side by side within one task.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Outputs in input order. At most `limit` futures are in progress at once.
/// Every wake polls all of them, which suits the few dozen RPCs of a stripe.
///
/// The iterator is consumed right away. Holding it across an await would stop
/// callers from being spawned on other threads.
pub fn join<F: Future>(limit: usize, futures: impl IntoIterator<Item = F>) -> Join<F> {
    let slots: Vec<_> = futures
        .into_iter()
        .map(|future| Slot::Waiting(Box::pin(future)))
        .collect();
    Join {
        limit: limit.max(1),
        slots,
    }
}

enum Slot<F: Future> {
    Waiting(Pin<Box<F>>),
    Done(Option<F::Output>),
}

pub struct Join<F: Future> {
    limit: usize,
    slots: Vec<Slot<F>>,
}

// The futures are boxed and outputs are only moved, so nothing here is pinned.
impl<F: Future> Unpin for Join<F> {}

impl<F: Future> Future for Join<F> {
    type Output = Vec<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Futures start in order and one that finishes makes room for the next
        // in the same sweep, so the first `limit` unfinished ones are running.
        let limit = self.limit;
        let mut pending = 0;
        for slot in &mut self.slots {
            if let Slot::Waiting(future) = slot {
                match future.as_mut().poll(cx) {
                    Poll::Ready(output) => *slot = Slot::Done(Some(output)),
                    Poll::Pending => pending += 1,
                }
            }
            if pending == limit {
                break;
            }
        }
        if pending > 0 {
            return Poll::Pending;
        }
        let outputs = self.slots.iter_mut().filter_map(|slot| match slot {
            Slot::Done(output) => output.take(),
            Slot::Waiting(_) => None,
        });
        Poll::Ready(outputs.collect())
    }
}

/// Results of the first `count` futures that succeed, or of all that do if
/// they are fewer. The others are dropped.
pub async fn first<T, E>(
    count: usize,
    futures: impl IntoIterator<Item = impl Future<Output = Result<T, E>>>,
) -> Vec<T> {
    let mut running: Vec<_> = futures.into_iter().map(Box::pin).collect();
    let mut done = Vec::with_capacity(count);
    std::future::poll_fn(|cx| {
        running.retain_mut(|future| {
            if done.len() >= count {
                return true;
            }
            match future.as_mut().poll(cx) {
                Poll::Ready(result) => {
                    done.extend(result.ok());
                    false
                }
                Poll::Pending => true,
            }
        });
        if done.len() >= count || running.is_empty() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    done
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[tokio::test]
    async fn the_first_successes_are_enough() {
        let work = |i: usize| async move {
            if i == 0 {
                std::future::pending::<()>().await;
            }
            if i % 2 == 1 { Err(i) } else { Ok(i) }
        };
        assert_eq!(first(2, (0..6).map(work)).await, [2, 4]);
        assert_eq!(first(3, (1..6).map(work)).await, [2, 4]);
    }

    #[tokio::test]
    async fn outputs_keep_input_order_and_the_limit_holds() {
        let (active, peak) = (Cell::new(0), Cell::new(0));
        let work = (0..20_u64).map(|i| {
            let (active, peak) = (&active, &peak);
            async move {
                active.set(active.get() + 1);
                peak.set(peak.get().max(active.get()));
                for _ in 0..(20 - i) % 7 {
                    tokio::task::yield_now().await;
                }
                active.set(active.get() - 1);
                i
            }
        });
        assert_eq!(join(3, work).await, (0..20).collect::<Vec<_>>());
        assert_eq!(peak.get(), 3);
        assert!(
            join(3, Vec::<std::future::Ready<()>>::new())
                .await
                .is_empty()
        );
    }
}
