//! Metadata operations per second and latency of running metadata servers.
//!
//! `meta_net_load MANAGERS PATH WORKERS FILES CONNECTIONS`
//!
//! The phases do what `meta-bench` of the upstream `admin_cli` does, so that
//! both systems can run the same work. See docs/SYSTEM_COMPARISON.md. Every
//! worker has its own directory under PATH, which must not exist, and waits for
//! each reply. In turn all workers create FILES empty files each, stat them,
//! list their directory in pages of 128 with attributes, create, sync and close
//! another FILES files, and remove the first ones.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_client::fs::RemoteMeta;
use threefs_core::{ClientId, Gid, InodeId, NodeId, Result, ThreeFsError, Uid};
use threefs_mgmtd::ManagerClient;
use threefs_net::Security;
use threefs_proto::services::{
    Access, Caller, CloseFile, CreateFile, ListDirectory, MakeDirectory, MetaService, PathAt,
    RemoveEntry, RemoveKind, StatPath, SyncFile, VersionedLength,
};

const BUDGET: Duration = Duration::from_secs(10);
const PAGE: u32 = 128;
const LENGTH: u64 = 4096;

#[derive(Clone, Copy, Debug)]
enum Phase {
    Create,
    Stat,
    List,
    CreateSyncClose,
    Remove,
}

struct Worker {
    meta: Arc<RemoteMeta>,
    client: ClientId,
    requests: u128,
    directory: InodeId,
    files: u64,
}

impl Worker {
    /// Every change gets its own number, as from a client that may retry it.
    fn caller(&mut self) -> Caller {
        self.requests += 1;
        Caller {
            uid: Uid(0),
            gid: Gid(0),
            groups: vec![],
            client: self.client,
            request: self.requests,
        }
    }

    fn create(&mut self, name: String, session: Option<u128>) -> CreateFile {
        let access = match session {
            Some(_) => Access::Write,
            None => Access::Read,
        };
        CreateFile {
            caller: self.caller(),
            path: PathAt::new(self.directory, name),
            mode: 0o644,
            access,
            exclusive: session.is_some(),
            truncate: false,
            layout: None,
            session,
        }
    }

    async fn close_new(&mut self, file: u64) -> Result<()> {
        let session = Some((self.client.0 << 64) | u128::from(file + 1));
        let request = self.create(format!("synced-{file:08}"), session);
        let inode = self.meta.create_file(request).await?.inode;
        let written = Some(VersionedLength {
            length: LENGTH,
            truncate_version: inode.file()?.truncate_version,
        });
        let sync = SyncFile {
            caller: self.caller(),
            inode: inode.id,
            session,
            written: written.clone(),
            truncated: None,
            accessed: None,
            modified: None,
            lazy: false,
        };
        self.meta.sync_file(sync).await?;
        let close = CloseFile {
            caller: self.caller(),
            inode: inode.id,
            session,
            written,
            accessed: None,
            modified: None,
        };
        self.meta.close_file(close).await.map(|_| ())
    }

    async fn list(&mut self) -> Result<()> {
        let mut after = Bytes::new();
        let mut seen = 0;
        loop {
            let request = ListDirectory {
                caller: self.caller(),
                path: PathAt::inode(self.directory),
                after,
                limit: PAGE,
                attributes: true,
            };
            let page = self.meta.list_directory(request).await?;
            seen += page.entries.len() as u64;
            match page.entries.last() {
                Some(last) if page.more => after = last.name.clone(),
                _ => break,
            }
        }
        assert_eq!(seen, self.files);
        Ok(())
    }

    async fn operation(&mut self, phase: Phase, file: u64) -> Result<()> {
        let name = format!("file-{file:08}");
        match phase {
            Phase::Create => {
                let request = self.create(name, None);
                self.meta.create_file(request).await.map(|_| ())
            }
            Phase::Stat => {
                let request = StatPath {
                    caller: self.caller(),
                    path: PathAt::new(self.directory, name),
                    follow: true,
                };
                self.meta.stat_path(request).await.map(|_| ())
            }
            Phase::List => self.list().await,
            Phase::CreateSyncClose => self.close_new(file).await,
            Phase::Remove => {
                let request = RemoveEntry {
                    caller: self.caller(),
                    path: PathAt::new(self.directory, name),
                    kind: RemoveKind::Recursive,
                    expected: None,
                };
                self.meta.remove_entry(request).await.map(|_| ())
            }
        }
    }

    async fn run(mut self, phase: Phase) -> Result<(Self, Vec<Duration>)> {
        let times = match phase {
            Phase::List => 20,
            _ => self.files,
        };
        let mut taken = Vec::new();
        for file in 0..times {
            let begin = Instant::now();
            self.operation(phase, file).await?;
            taken.push(begin.elapsed());
        }
        Ok((self, taken))
    }
}

fn number<T: std::str::FromStr>(text: &str) -> T {
    text.parse().ok().expect("a number")
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [managers, path, workers, files, connections] = &args[..] else {
        eprintln!("usage: meta_net_load MANAGERS PATH WORKERS FILES CONNECTIONS");
        std::process::exit(2);
    };
    let managers = managers.split(',').map(str::to_owned).collect();
    let security = Security::trusted_network();
    let managers = ManagerClient::discover(security, NodeId(0), managers, BUDGET).await?;
    let managers = Arc::new(managers);
    let links: Vec<_> = (0..number::<usize>(connections))
        .map(|_| Arc::new(RemoteMeta::managed(NodeId(0), Arc::clone(&managers))))
        .collect();
    let run = u128::from(std::process::id()) << 32;
    let mut workers: Vec<_> = (0..number::<usize>(workers))
        .map(|index| Worker {
            meta: Arc::clone(&links[index % links.len()]),
            client: ClientId(run | (index as u128 + 1)),
            requests: 0,
            directory: InodeId(0),
            files: number(files),
        })
        .collect();
    for (index, worker) in workers.iter_mut().enumerate() {
        let request = MakeDirectory {
            caller: worker.caller(),
            path: PathAt::root(format!("{path}/dir-{index:08}")),
            mode: 0o755,
            recursive: true,
            layout: None,
            blobs: false,
        };
        worker.directory = worker.meta.make_directory(request).await?.id;
    }
    println!("phase,workers,operations,ops_s,p50_us,p99_us");
    for phase in [
        Phase::Create,
        Phase::Stat,
        Phase::List,
        Phase::CreateSyncClose,
        Phase::Remove,
    ] {
        let begin = Instant::now();
        let tasks: Vec<_> = workers
            .drain(..)
            .map(|worker| tokio::spawn(worker.run(phase)))
            .collect();
        let mut taken = Vec::new();
        for task in tasks {
            let (worker, times) = task.await.map_err(|error| {
                ThreeFsError::new(threefs_core::StatusCode::Internal, error.to_string())
            })??;
            workers.push(worker);
            taken.extend(times);
        }
        let elapsed = begin.elapsed().as_secs_f64();
        taken.sort_unstable();
        let at = |percent: usize| taken[(taken.len() - 1) * percent / 100].as_secs_f64() * 1e6;
        println!(
            "{phase:?},{},{},{:.0},{:.0},{:.0}",
            workers.len(),
            taken.len(),
            taken.len() as f64 / elapsed,
            at(50),
            at(99),
        );
    }
    Ok(())
}
