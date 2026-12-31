//! Metadata reads per second on a running cluster, from all servers and from
//! the primary alone.
//!
//! `meta_load MANAGERS [TASKS] [SECONDS]` creates 1,000 files in `/meta-load`
//! and leaves them behind.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use threefs_client::fs::RemoteMeta;
use threefs_client::{Cluster, ClusterConfig};
use threefs_core::{ClientId, Gid, NodeId, Result, StatusCode, Uid};
use threefs_proto::services::{
    Access, Caller, CreateFile, MakeDirectory, MetaService, PathAt, StatPath,
};

const FILES: u64 = 1000;

fn caller(request: u64) -> Caller {
    Caller {
        uid: Uid(0),
        gid: Gid(0),
        groups: vec![],
        client: ClientId(1),
        request: request.into(),
    }
}

fn path(n: u64) -> PathAt {
    PathAt::root(format!("meta-load/{}", n % FILES))
}

async fn rate(meta: Arc<RemoteMeta>, tasks: usize, time: Duration) -> Result<f64> {
    let next = Arc::new(AtomicU64::new(0));
    let start = Instant::now();
    let workers = (0..tasks).map(|_| {
        let (meta, next) = (meta.clone(), next.clone());
        tokio::spawn(async move {
            while start.elapsed() < time {
                let request = StatPath {
                    caller: caller(0),
                    path: path(next.fetch_add(1, Ordering::Relaxed)),
                    follow: true,
                };
                meta.stat_path(request).await?;
            }
            Result::Ok(())
        })
    });
    for worker in workers.collect::<Vec<_>>() {
        worker.await.expect("load task")?;
    }
    Ok(next.load(Ordering::Relaxed) as f64 / start.elapsed().as_secs_f64())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let managers = args
        .first()
        .expect("usage: meta_load MANAGERS [TASKS] [SECONDS]");
    let number = |at: usize, default| args.get(at).map_or(default, |n| n.parse().expect("number"));
    let (tasks, seconds) = (number(1, 64), number(2, 2));
    let managers = managers.split(',').map(str::to_owned).collect();
    let cluster = Cluster::connect(managers, ClusterConfig::default()).await?;
    let all = Arc::new(cluster.metadata());
    let made = all.make_directory(MakeDirectory {
        caller: caller(1),
        path: PathAt::root("meta-load"),
        mode: 0o755,
        recursive: false,
        layout: None,
        blobs: false,
    });
    if let Err(error) = made.await
        && error.code() != StatusCode::AlreadyExists
    {
        return Err(error);
    }
    for n in 0..FILES {
        let create = CreateFile {
            caller: caller(2 + n),
            path: path(n),
            mode: 0o644,
            access: Access::Read,
            exclusive: false,
            truncate: false,
            layout: None,
            session: None,
        };
        all.create_file(create).await?;
    }
    let view = cluster.managers().group(1, Duration::from_secs(5)).await?;
    let view = view.expect("metadata servers");
    let primary = view.members.iter().find(|m| m.node == view.primary);
    let primary = primary.expect("primary");
    let addr = primary.addr.parse().expect("numeric address");
    let primary = Arc::new(RemoteMeta::new(NodeId(0), vec![(primary.node, addr)])?);
    let time = Duration::from_secs(seconds as u64);
    for round in 1..=5 {
        let one = rate(primary.clone(), tasks, time).await?;
        let spread = rate(all.clone(), tasks, time).await?;
        println!(
            "round {round}: {tasks} tasks, stat from the primary {one:.0}/s, from {} servers {spread:.0}/s",
            view.members.len()
        );
    }
    Ok(())
}
