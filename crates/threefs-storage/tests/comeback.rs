//! Targets that had to leave their chain return while their server keeps
//! running. See `src/comeback.rs` for the reasons.

mod cluster;

use std::fs;
use std::sync::atomic::Ordering;

use cluster::*;
use threefs_core::{Result, StatusCode, TargetId};
use threefs_mgmtd::Command;
use threefs_storage::format_target;

/// In simulated time. A lease has to be renewed several times meanwhile.
const LIMIT: u64 = 2_000_000;

fn id(node: u32) -> TargetId {
    TargetId(node.into())
}

fn trouble(c: &Cluster, node: u32) -> String {
    let trouble = c.servers[&node].status().remove(0).trouble;
    trouble.map(|error| error.to_string()).unwrap_or_default()
}

async fn cluster(name: &str, nodes: u32) -> Result<Cluster> {
    DISK_TIMEOUT.store(LIMIT / 1000, Ordering::SeqCst);
    let c = Cluster::new(name, nodes).await?;
    c.write(1, "k", 1, "one").await?;
    Ok(c)
}

/// Let time pass while every server renews its lease and follows the routing.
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

/// Whether someone else could use the directory.
fn is_free(c: &Cluster, node: u32) -> bool {
    let extents = fs::File::open(c.path(node).join("extents.bin")).unwrap();
    extents.try_lock().is_ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_operator_brings_back_a_target_of_any_role() -> Result<()> {
    let c = cluster("operator", 3).await?;
    let refused = c.servers[&1].reopen_target(id(1)).unwrap_err();
    assert_eq!(refused.code(), StatusCode::InvalidArgument);
    let unknown = c.servers[&1].reopen_target(id(9)).unwrap_err();
    assert_eq!(unknown.code(), StatusCode::NotFound);
    let texts = ["two", "six", "ten"];
    for (n, place) in [0, 1, 2].into_iter().enumerate() {
        let lost = c.serving()[place];
        let old = c.at();
        let server = &c.servers[&lost];
        server.fail_target(id(lost), "bad disk").await?;
        c.settle_except(lost).await;
        let sequence = n as u64 + 2;
        c.write(c.serving()[0], "k", sequence, texts[n]).await?;
        pass(&c, 60 * LIMIT).await;
        assert_eq!(c.serving().len(), 2, "not by itself");
        assert!(trouble(&c, lost).contains("bad disk, waits for an operator"));
        assert!(is_free(&c, lost), "its files are closed");
        let status = server.status().remove(0);
        assert!(status.waiting && status.usage.is_none());
        let returns = status.returns;

        server.reopen_target(id(lost))?;
        assert!(trouble(&c, lost).contains("about to return"));
        c.settle().await;
        assert_eq!(c.serving().len(), 3);
        assert_eq!(trouble(&c, lost), "");
        let status = server.status().remove(0);
        assert!(!status.waiting && status.usage.is_some());
        assert_eq!(status.returns, returns + 1);
        c.check("k", Some(texts[n])).await;
        let address = server.addresses().0;
        let stale = read(address, old, "k").await.unwrap_err();
        assert_eq!(stale.code(), StatusCode::VersionMismatch);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_last_replica_returns_with_what_it_acknowledged() -> Result<()> {
    let c = cluster("last-returns", 3).await?;
    for node in [1, 2, 3] {
        c.servers[&node].fail_target(id(node), "all").await?;
    }
    assert!(c.serving().is_empty());
    // The others have to wait for the last one.
    for node in [1, 2, 3] {
        assert!(c.serving().is_empty());
        c.servers[&node].reopen_target(id(node))?;
        pass(&c, 2 * LEASE).await;
    }
    c.settle().await;
    assert_eq!(c.serving().len(), 3);
    c.check("k", Some("one")).await;
    Ok(())
}

/// Its disk says that it is complete under the current version. But it may have
/// missed what others acknowledged by now, or lost what it acknowledged itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_target_stays_out_until_the_managers_know_that_it_left() -> Result<()> {
    for node in 1..=3 {
        let c = cluster(&format!("unknown{node}"), 3).await?;
        let server = &c.servers[&node];
        c.manager.isolate(node, true);
        let untold = server.fail_target(id(node), "test").await.unwrap_err();
        assert_eq!(untold.code(), StatusCode::Unavailable);
        server.reopen_target(id(node))?;
        for _ in 0..5 {
            assert!(server.advance().await.is_err());
            assert_eq!(server.status()[0].epoch, None);
            assert!(c.read(node, "k").await.is_err());
        }
        assert_eq!(c.serving().len(), 3, "the lease still counts");
        c.manager.isolate(node, false);
        server.check_disks().await?;
        assert_eq!(c.serving().len(), 2);
        c.settle().await;
        assert_eq!(c.serving().len(), 3);
        c.check("k", Some("one")).await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_target_waits_while_its_chain_is_unknown() -> Result<()> {
    let c = cluster("hidden", 1).await?;
    c.servers[&1].fail_target(id(1), "test").await?;
    c.manager.apply(Command::RemoveChain(CHAIN))?;
    c.servers[&1].reopen_target(id(1))?;
    for _ in 0..5 {
        c.servers[&1].heartbeat().await?;
        let waits = c.servers[&1].advance().await.unwrap_err();
        assert!(waits.message().contains("not in the routing"));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_disabled_target_releases_its_disk_until_it_is_enabled() -> Result<()> {
    let c = cluster("disabled", 3).await?;
    for (sequence, failed) in [(2, false), (3, true)] {
        if failed {
            c.servers[&2].fail_target(id(2), "bad disk").await?;
        }
        c.manager.apply(Command::DisableTarget(id(2)))?;
        c.settle().await;
        assert!(!c.serving().contains(&2));
        assert!(trouble(&c, 2).contains("once it is enabled"));
        assert!(is_free(&c, 2));
        let data = ["two", "six"][usize::from(failed)];
        c.write(c.serving()[0], "k", sequence, data).await?;
        c.manager.apply(Command::EnableTarget(id(2)))?;
        c.settle().await;
        assert_eq!(c.serving().len(), 3);
        c.check("k", Some(data)).await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_or_an_older_disk_is_refused_and_the_others_go_on() -> Result<()> {
    let c = cluster("exchanged", 3).await?;
    let (disk, kept, old) = (c.path(2), c.root.join("kept"), c.root.join("old"));
    c.manager.apply(Command::DisableTarget(id(2)))?;
    c.settle().await;
    copy_dir(&disk, &old);
    c.manager.apply(Command::EnableTarget(id(2)))?;
    c.settle().await;
    c.servers[&2].fail_target(id(2), "test").await?;
    c.settle_except(2).await;
    let _ = c.servers[&2].advance().await;
    copy_dir(&disk, &kept);

    fs::remove_dir_all(&disk)?;
    format_target(&disk, CLUSTER, id(2), LAYOUT)?;
    for reason in ["another disk", "rolled back", "no formatted disk"] {
        c.servers[&2].reopen_target(id(2))?;
        pass(&c, 2 * LIMIT).await;
        assert!(trouble(&c, 2).contains(reason), "{}", trouble(&c, 2));
        assert!(trouble(&c, 2).contains("waits for an operator"));
        assert_eq!(c.serving().len(), 2);
        c.check("k", Some("one")).await;
        match reason {
            "another disk" => copy_dir(&old, &disk),
            _ => fs::remove_dir_all(&disk)?,
        }
        if reason == "rolled back" {
            fs::create_dir(&disk)?;
        }
    }
    copy_dir(&kept, &disk);
    pass(&c, 2 * LIMIT).await;
    assert_eq!(c.serving().len(), 2, "one attempt for each request");
    c.servers[&2].reopen_target(id(2))?;
    c.settle().await;
    assert_eq!(c.serving().len(), 3);
    c.check("k", Some("one")).await;
    Ok(())
}

#[cfg(feature = "fault-injection")]
mod faults {
    use super::*;
    use threefs_core::{ChunkId, NodeId};
    use threefs_storage::WriteFault;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_target_returns_once_it_reaches_the_others_again() -> Result<()> {
        let c = cluster("reunited", 2).await?;
        let cut = |cut| {
            c.servers[&1].cut_off(NodeId(2), cut);
            c.servers[&2].cut_off(NodeId(1), cut);
        };
        cut(true);
        pass(&c, 3 * LIMIT).await;
        assert_eq!(c.serving(), [1]);
        assert!(trouble(&c, 2).contains("reached, returns by itself"));
        let version = c.route().version;
        pass(&c, 20 * LIMIT).await;
        assert_eq!(c.route().version, version, "it does not even try");
        c.write(1, "k", 2, "two").await?;
        cut(false);
        c.settle().await;
        assert_eq!(c.serving(), [1, 2]);
        c.check("k", Some("two")).await;
        Ok(())
    }

    /// Node 2 can reach node 1, but not the other way round. So it always looks
    /// as if it could return.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_target_that_keeps_failing_stays_out_at_last() -> Result<()> {
        let c = cluster("flapping", 2).await?;
        c.servers[&1].cut_off(NodeId(2), true);
        let (mut outages, mut out, mut since) = (Vec::new(), false, 0);
        for step in 0..1000 {
            pass(&c, LEASE / 2).await;
            let now = !trouble(&c, 2).is_empty() && c.route().syncing().is_none();
            if now != out && now {
                since = step;
            } else if now != out {
                outages.push(step - since);
            }
            out = now;
        }
        assert_eq!(outages.len(), 5, "{outages:?}");
        assert!(outages.is_sorted_by(|a, b| a < b), "{outages:?}");
        assert!(trouble(&c, 2).contains("waits for an operator"));
        c.write(1, "k", 2, "two").await?;
        c.servers[&1].cut_off(NodeId(2), false);
        pass(&c, 50 * LIMIT).await;
        assert_eq!(c.serving(), [1]);
        c.servers[&2].reopen_target(id(2))?;
        c.settle().await;
        c.check("k", Some("two")).await;
        assert_eq!(c.serving(), [1, 2]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hung_operation_ends_before_its_disk_is_used_again() -> Result<()> {
        for node in 1..=3 {
            let c = cluster(&format!("hanging{node}"), 3).await?;
            let (release, late) = c.servers[&node].hang(id(node), Some(ChunkId::new("k")))?;
            while c.serving().len() == 3 {
                pass(&c, LEASE / 2).await;
                c.servers[&node].check_disks().await?;
            }
            assert!(trouble(&c, node).contains("in time, returns by itself"));
            c.settle_except(node).await;
            c.write(c.serving()[0], "k", 2, "two").await?;
            // Not even on request while the thread is still there.
            c.servers[&node].reopen_target(id(node))?;
            pass(&c, 20 * LIMIT).await;
            assert_eq!(c.serving().len(), 2);
            assert!(!is_free(&c, node));
            drop(release);
            assert_eq!(late.await, Ok(true), "it could still write");
            c.settle().await;
            assert_eq!(c.serving().len(), 3);
            c.check("k", Some("two")).await;
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_bad_disk_waits_for_an_operator_even_after_a_passing_trouble() -> Result<()> {
        let c = cluster("bad", 2).await?;
        c.servers[&2].fail_writes(id(2), Some(WriteFault::Broken))?;
        assert!(c.write(1, "k", 2, "two").await.is_err());
        // It loses the connection before it looks at its disk.
        c.servers[&1].cut_off(NodeId(2), true);
        pass(&c, 3 * LIMIT).await;
        c.servers[&1].cut_off(NodeId(2), false);
        assert_eq!(c.serving(), [1]);
        pass(&c, 50 * LIMIT).await;
        assert_eq!(c.serving(), [1]);
        let reason = trouble(&c, 2);
        assert!(reason.contains("cannot write") && reason.contains("waits for an operator"));
        c.servers[&2].reopen_target(id(2))?;
        c.settle().await;
        assert_eq!(c.serving(), [1, 2]);
        c.write(1, "k", 2, "two").await?;
        c.check("k", Some("two")).await;
        Ok(())
    }
}
