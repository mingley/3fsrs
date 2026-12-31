//! Large files as three copies against 4+2 stripes, on a cluster of separate
//! processes on this machine. Both survive the loss of two servers.
//!
//! `stripe_load THREEFS DIR [MIB] [WRITERS] [ROUNDS]` starts the program
//! THREEFS as servers below DIR. Nothing else should run meanwhile.

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_client::OpenOptions;
use threefs_core::Result;
use threefs_proto::services::{Access, PathAt, RemoveKind};

#[path = "../tests/stripe_site/mod.rs"]
mod stripe_site;
use stripe_site::{Files, SERVERS, Site, root};

const CHUNK: usize = 512 << 10;
const STEP: usize = 4 << 20;

/// Bytes sent to disks and over the loopback device, and seconds of CPU time
/// of all processes.
#[derive(Clone, Copy)]
struct Usage {
    disk: u64,
    network: u64,
    cpu: f64,
}

fn usage(site: &Site) -> Usage {
    let processes = site.servers.iter().flatten().map(|child| child.id());
    let mut sum = Usage {
        disk: 0,
        network: 0,
        cpu: 0.0,
    };
    for id in processes.clone() {
        let io = fs::read_to_string(format!("/proc/{id}/io")).unwrap();
        let line = io
            .lines()
            .find_map(|line| line.strip_prefix("write_bytes: "));
        sum.disk += line.unwrap().parse::<u64>().unwrap();
    }
    for id in processes.chain([std::process::id()]) {
        let stat = fs::read_to_string(format!("/proc/{id}/stat")).unwrap();
        let fields: Vec<_> = stat.rsplit(") ").next().unwrap().split(' ').collect();
        let ticks = |index: usize| fields[index].parse::<f64>().unwrap();
        sum.cpu += (ticks(11) + ticks(12)) / 100.0;
    }
    let devices = fs::read_to_string("/proc/net/dev").unwrap();
    let line = devices.lines().find(|line| line.trim().starts_with("lo:"));
    let received = line.unwrap().split_whitespace().nth(1).unwrap();
    sum.network = received.parse().unwrap();
    sum
}

fn percentile(times: &mut [Duration], part: f64) -> f64 {
    times.sort_unstable();
    let index = ((times.len() - 1) as f64 * part) as usize;
    times[index].as_secs_f64() * 1000.0
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
        self.0 >> 24
    }
}

fn data() -> Bytes {
    let mut random = Random(1);
    (0..STEP + 64 * 4096).map(|_| random.next() as u8).collect()
}

fn path(name: &str, writer: usize) -> PathAt {
    PathAt::root(format!("{name}-{writer}"))
}

/// Each writer creates one file from start to end. Returns the seconds.
async fn write(files: &Files, name: &str, writers: usize, size: u64) -> Result<f64> {
    let data = data();
    let start = Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for writer in 0..writers {
        let (files, data) = (files.clone(), data.clone());
        let at = path(name, writer);
        tasks.spawn(async move {
            let options = OpenOptions::new(Access::Write).create(0o644);
            let file = files.open(&root(), at, options).await?;
            for at in (0..size).step_by(STEP) {
                let shift = (at as usize / STEP % 64) * 4096;
                file.write_at(at, data.slice(shift..shift + STEP)).await?;
            }
            file.close().await
        });
    }
    while let Some(done) = tasks.join_next().await {
        done.unwrap()?;
    }
    Ok(start.elapsed().as_secs_f64())
}

/// Every reader reads its file once, and checks it. Returns the seconds.
async fn read(files: &Files, name: &str, readers: usize, size: u64) -> Result<f64> {
    let data = Arc::new(data());
    let start = Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for reader in 0..readers {
        let (files, data) = (files.clone(), data.clone());
        let at = path(name, reader);
        tasks.spawn(async move {
            let options = OpenOptions::new(Access::Read);
            let file = files.open(&root(), at, options).await?;
            for at in (0..size).step_by(STEP) {
                let shift = (at as usize / STEP % 64) * 4096;
                let found = file.read_at(at, STEP).await?;
                assert!(found == data[shift..shift + STEP], "wrong data at {at}");
            }
            Ok::<_, threefs_core::ThreeFsError>(())
        });
    }
    while let Some(done) = tasks.join_next().await {
        done.unwrap()?;
    }
    Ok(start.elapsed().as_secs_f64())
}

/// Latencies of single reads at random places.
async fn seek(
    files: &Files,
    name: &str,
    size: u64,
    len: usize,
    count: usize,
) -> Result<Vec<Duration>> {
    let options = OpenOptions::new(Access::Read);
    let file = files.open(&root(), path(name, 0), options).await?;
    let mut random = Random(len as u64);
    let mut times = Vec::new();
    for _ in 0..count {
        let at = random.next() % (size / len as u64) * len as u64;
        let start = Instant::now();
        assert_eq!(file.read_at(at, len).await?.len(), len);
        times.push(start.elapsed());
    }
    Ok(times)
}

/// Change 4 KiB in each of some chunks, twice. Prints the median times.
async fn patch(files: &Files, name: &str, size: u64) -> Result<()> {
    let options = OpenOptions::new(Access::Write);
    let file = files.open(&root(), path(name, 0), options).await?;
    let count = (size / CHUNK as u64).min(40);
    for round in 1..=2 {
        let mut times = Vec::new();
        for chunk in 0..count {
            let at = chunk * CHUNK as u64 + 8192;
            let start = Instant::now();
            file.write_at(at, Bytes::from(vec![round; 4096])).await?;
            times.push(start.elapsed());
        }
        println!(
            "  change {round} of 4 KiB in a chunk: p50 {:.2} ms, p99 {:.2} ms",
            percentile(&mut times, 0.5),
            percentile(&mut times, 0.99),
        );
    }
    file.close().await
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [program, dir, rest @ ..] = &args[..] else {
        panic!("usage: stripe_load THREEFS DIR [MIB] [WRITERS] [ROUNDS]");
    };
    let number = |index: usize, or: u64| rest.get(index).map_or(or, |n| n.parse().unwrap());
    let (total, writers, rounds) = (number(0, 512) << 20, number(1, 8) as usize, number(2, 3));
    let size = total / writers as u64;
    assert!(
        size > 0 && size.is_multiple_of(STEP as u64),
        "files of 4 MiB steps"
    );
    let dir = PathBuf::from(dir).join(format!("stripe-load-{}", std::process::id()));
    let mut site = Site::new(program.as_ref(), dir, CHUNK as u32);
    let kinds = [("copies", None), ("stripes", Some(0))];
    let mut clients = Vec::new();
    for (name, from) in kinds {
        clients.push((name, site.connect(from).await?));
    }
    // Connections, page tables and the first allocation of each target.
    for (name, (files, _)) in &clients {
        write(files, name, writers, STEP as u64 * 2).await?;
        remove(files, name, writers).await?;
    }
    let mib = total as f64 / f64::from(1 << 20);
    for round in 1..=rounds {
        for (name, (files, _)) in &clients {
            // Without removals, which would make the engine move chunks later.
            let (before, held) = (usage(&site), site.occupied());
            let seconds = write(files, &format!("{name}-{round}"), writers, size).await?;
            let after = usage(&site);
            let now = site.occupied();
            let share = |bytes: u64| bytes as f64 / total as f64;
            println!(
                "{name} {round}: write {:.0} MiB/s, per user byte {:.2} written to disk, {:.2} + {:.2} kept by replicated and fragment targets, {:.2} on the network, {:.2} CPU s/GiB",
                mib / seconds,
                share(after.disk - before.disk),
                share(now.0.saturating_sub(held.0)),
                share(now.1.saturating_sub(held.1)),
                share(after.network - before.network),
                (after.cpu - before.cpu) / mib * 1024.0,
            );
        }
    }
    let clients: Vec<_> = clients
        .into_iter()
        .map(|(name, client)| (format!("{name}-{rounds}"), client))
        .collect();
    for (label, lost) in [("all servers", None), ("one server lost", Some(1))] {
        if let Some(server) = lost {
            assert!(server < SERVERS);
            site.kill(server);
        }
        for (name, (files, _)) in &clients {
            if lost.is_some() {
                let start = Instant::now();
                read(files, name, 1, size).await?;
                println!(
                    "{name}, {label}: first file {:.2} s",
                    start.elapsed().as_secs_f64()
                );
            }
        }
        if lost.is_some() {
            tokio::time::sleep(Duration::from_secs(12)).await;
        }
        for (name, (files, _)) in &clients {
            let seconds = read(files, name, writers, size).await?;
            println!("{name}, {label}: read {:.0} MiB/s", mib / seconds);
            for len in [4096, CHUNK] {
                let mut times = seek(files, name, size, len, 400).await?;
                println!(
                    "  {} KiB: p50 {:.2} ms, p99 {:.2} ms",
                    len >> 10,
                    percentile(&mut times, 0.5),
                    percentile(&mut times, 0.99),
                );
            }
        }
        if lost.is_none() {
            for (name, (files, _)) in &clients {
                // A small file of its own, so that the others stay intact.
                write(files, "patched", 1, 6 * STEP as u64).await?;
                println!("{name}:");
                patch(files, "patched", 6 * STEP as u64).await?;
                remove(files, "patched", 1).await?;
            }
        }
    }
    Ok(())
}

async fn remove(files: &Files, name: &str, writers: usize) -> Result<()> {
    for writer in 0..writers {
        files
            .remove(&root(), path(name, writer), RemoveKind::Any)
            .await?;
    }
    Ok(())
}
