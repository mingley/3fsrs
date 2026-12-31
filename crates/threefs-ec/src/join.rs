//! Run borrowed futures side by side within one task.

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::task::Poll;

/// Outputs in input order. At most `limit` futures are in progress at once.
/// Every wake polls all of them, which suits the few dozen RPCs of a stripe.
pub async fn join<F: Future>(limit: usize, futures: impl IntoIterator<Item = F>) -> Vec<F::Output> {
    let mut waiting = futures.into_iter().enumerate();
    let mut running: Vec<(usize, Pin<Box<F>>)> = Vec::new();
    let mut done: Vec<Option<F::Output>> = Vec::new();
    poll_fn(|cx| {
        loop {
            while running.len() < limit.max(1)
                && let Some((index, future)) = waiting.next()
            {
                done.push(None);
                running.push((index, Box::pin(future)));
            }
            let before = running.len();
            running.retain_mut(|(index, future)| match future.as_mut().poll(cx) {
                Poll::Ready(output) => {
                    done[*index] = Some(output);
                    false
                }
                Poll::Pending => true,
            });
            if running.is_empty() && before == 0 {
                return Poll::Ready(());
            }
            // Finished futures free slots, and new ones need a first poll.
            if running.len() == before {
                return Poll::Pending;
            }
        }
    })
    .await;
    done.into_iter().flatten().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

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
