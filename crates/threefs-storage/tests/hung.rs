//! Servers that renew their lease but do not answer other servers.

mod cluster;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use cluster::*;
use threefs_core::{Result, StatusCode, TargetId};
use threefs_mgmtd::Command;
use threefs_storage::format_target;
use tokio::net::TcpStream;

/// In simulated time. A lease has to be renewed several times meanwhile.
const LIMIT: Duration = Duration::from_secs(2);

async fn start(c: &mut Cluster, node: u32, hangs: bool) -> Result<Option<TcpStream>> {
    if hangs {
        return c.start_hung(node).await.map(Some);
    }
    c.start(node).await.map(|()| None)
}

async fn cluster(name: &str, nodes: u32, hanging: &[u32]) -> Result<(Cluster, Vec<TcpStream>)> {
    PEER_TIMEOUT.store(150, Ordering::SeqCst);
    DISK_TIMEOUT.store(LIMIT.as_millis() as u64, Ordering::SeqCst);
    let clock = ManualClock::default();
    let mut c = Cluster {
        root: scratch(name),
        manager: Arc::new(Manager::new(clock.clone(), LEASE)),
        clock,
        servers: Default::default(),
    };
    let mut held = Vec::new();
    for node in 1..=nodes {
        format_target(&c.path(node), CLUSTER, TargetId(node.into()), LAYOUT)?;
        held.extend(start(&mut c, node, hanging.contains(&node)).await?);
    }
    c.manager.apply(Command::SetChain {
        id: CHAIN,
        targets: (1..=nodes).map(|t| TargetId(t.into())).collect(),
    })?;
    Ok((c, held))
}

/// Let time pass while every server renews its lease. This does not check the
/// disks, because a real sync could take longer than the simulated limit.
async fn pass(c: &Cluster, time: Duration) {
    let step = LEASE / 2;
    for _ in 0..time.as_micros() as u64 / step {
        c.clock.pass(step);
        for server in c.servers.values() {
            let _ = server.heartbeat().await;
            let _ = server.advance().await;
            server.check_replication().await.unwrap();
        }
        assert!(c.manager.expire().is_empty(), "all leases are renewed");
    }
}

fn hangs(c: &Cluster, node: u32) -> bool {
    let trouble = c.servers[&node].status().remove(0).trouble;
    trouble.is_some_and(|error| error.message().contains("replication hangs"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_does_not_answer_its_peers_leaves_the_chain() -> Result<()> {
    for node in 1..=3 {
        let (mut c, held) = cluster(&format!("hung{node}"), 3, &[node]).await?;
        pass(&c, LIMIT / 2).await;
        assert_eq!(c.serving().len(), 3, "it gets some time");
        assert!(c.write(1, "k", 1, "one").await.is_err(), "the chain waits");
        pass(&c, 2 * LIMIT).await;
        let rest: Vec<_> = (1..=3).filter(|&other| other != node).collect();
        assert_eq!(c.serving(), rest);
        assert!(hangs(&c, node));
        c.write(rest[0], "k", 1, "one").await?;
        c.check("k", Some("one")).await;

        // It would also hold up the chain while it catches up.
        c.kill(node);
        drop(held);
        let held = start(&mut c, node, true).await?;
        pass(&c, 3 * LIMIT).await;
        assert_eq!(c.serving(), rest);
        assert!(hangs(&c, node));
        c.write(rest[0], "k", 2, "two").await?;

        c.kill(node);
        drop(held);
        start(&mut c, node, false).await?;
        c.settle().await;
        assert_eq!(c.serving().len(), 3);
        // Healthy servers stay, however long it takes.
        pass(&c, 3 * LIMIT).await;
        let trouble = |node| c.servers[&node].status().remove(0).trouble;
        assert_eq!(c.serving().len(), 3, "{:?}", [1, 2, 3].map(trouble));
        c.check("k", Some("two")).await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_last_serving_member_stays_even_if_nobody_can_reach_it() -> Result<()> {
    let (c, _held) = cluster("hung-all", 3, &[1, 2, 3]).await?;
    pass(&c, 6 * LIMIT).await;
    let last = c.serving();
    assert_eq!(last.len(), 1);
    assert!(!hangs(&c, last[0]));
    c.write(last[0], "k", 1, "one").await?;
    c.check("k", Some("one")).await;
    let gone = (1..=3).filter(|node| !last.contains(node));
    for node in gone {
        assert!(hangs(&c, node));
        let refused = c.read(node, "k").await.unwrap_err();
        assert_eq!(refused.code(), StatusCode::NotAdmitted);
    }
    Ok(())
}
