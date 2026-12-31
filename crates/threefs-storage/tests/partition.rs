//! Servers that reach the managers but not each other.
#![cfg(feature = "fault-injection")]

mod cluster;

use std::sync::atomic::Ordering;

use cluster::*;
use threefs_core::{NodeId, PublicTargetState, Result, StatusCode};

/// In simulated time. A lease has to be renewed several times meanwhile.
const LIMIT: u64 = 2_000_000;

fn cut(c: &Cluster, from: u32, to: u32, cut: bool) {
    c.servers[&from].cut_off(NodeId(to), cut);
}

/// Let time pass while every server renews its lease. This does not check the
/// disks, because a real sync could take longer than the simulated limit.
async fn pass(c: &Cluster, micros: u64) {
    let step = LEASE / 2;
    for _ in 0..micros / step {
        c.clock.pass(step);
        for server in c.servers.values() {
            server.heartbeat().await.unwrap();
            let _ = server.advance().await;
            server.check_replication().await.unwrap();
        }
        assert!(c.manager.expire().is_empty(), "all leases are renewed");
    }
}

async fn cluster(name: &str, nodes: u32) -> Result<Cluster> {
    DISK_TIMEOUT.store(LIMIT / 1000, Ordering::SeqCst);
    let c = Cluster::new(name, nodes).await?;
    c.write(1, "a", 1, "old").await?;
    Ok(c)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_of_two_servers_without_a_connection_leaves_the_chain() -> Result<()> {
    for (from, to) in [(1, 2), (2, 1), (2, 3), (3, 2), (1, 3), (3, 1)] {
        for both in [false, true] {
            let mut c = cluster(&format!("pair{from}{to}{both}"), 3).await?;
            cut(&c, from, to, true);
            if both {
                cut(&c, to, from, true);
            }
            pass(&c, LIMIT).await;
            assert_eq!(c.serving().len(), 3, "too early");
            pass(&c, 2 * LIMIT).await;
            let left = c.serving();
            let lost: Vec<_> = (1..=3).filter(|node| !left.contains(node)).collect();
            assert!(lost == [from] || lost == [to], "{from} {to}: {lost:?}");
            c.settle_except(lost[0]).await;
            assert_eq!(c.write(left[0], "a", 2, "new").await?, 2);
            c.check("a", Some("new")).await;
            let status = c.servers[&lost[0]].status().remove(0);
            assert!(!status.reads && !status.writes);
            let trouble = status.trouble.expect("it says why");
            assert!(trouble.message().contains("reached"), "{trouble}");

            // It comes back once the connection does.
            c.kill(lost[0]);
            c.start(lost[0]).await?;
            for (from, to) in [(from, to), (to, from)] {
                cut(&c, from, to, false);
            }
            c.settle().await;
            assert_eq!(c.serving().len(), 3);
            c.check("a", Some("new")).await;
            pass(&c, 3 * LIMIT).await;
            assert_eq!(c.serving().len(), 3);
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_nobody_reaches_goes_and_the_last_one_stays() -> Result<()> {
    // Node 2 can call the others, so it sees nothing wrong.
    let c = cluster("inbound", 3).await?;
    cut(&c, 1, 2, true);
    cut(&c, 3, 2, true);
    pass(&c, 3 * LIMIT).await;
    assert_eq!(c.serving(), [1, 3]);
    c.settle_except(2).await;
    c.write(1, "a", 2, "new").await?;
    // The remaining two lose each other as well.
    cut(&c, 1, 3, true);
    cut(&c, 3, 1, true);
    pass(&c, 6 * LIMIT).await;
    assert_eq!(c.serving(), [1]);
    c.write(1, "a", 3, "end").await?;
    c.check("a", Some("end")).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_returning_server_does_not_block_a_chain_that_it_cannot_reach() -> Result<()> {
    let mut c = cluster("returning", 2).await?;
    c.kill(2);
    c.expire().await;
    c.settle().await;
    cut(&c, 1, 2, true);
    c.start(2).await?;
    for _ in 0..5 {
        let _ = c.round().await;
    }
    assert!(c.route().syncing().is_some());
    let blocked = c.write(1, "a", 2, "new").await.unwrap_err().code();
    assert!(matches!(
        blocked,
        StatusCode::Unavailable | StatusCode::TimedOut
    ));
    pass(&c, 3 * LIMIT).await;
    assert!(
        c.route()
            .members
            .iter()
            .all(|member| member.node != NodeId(2) || member.state == PublicTargetState::Offline)
    );
    c.settle_except(2).await;
    c.write(1, "a", 2, "new").await?;
    c.check("a", Some("new")).await;
    Ok(())
}
