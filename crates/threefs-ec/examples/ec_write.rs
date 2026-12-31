//! cargo run --release --locked -p threefs-ec --example ec_write -- [rounds]
//! Three ways to store new 960 KiB chunks durably, then reads of the result.
//!
//! * `replicate`: a write to a three-replica chain, as today.
//! * `convert`: the same write, then conversion by the worker's code path.
//! * `direct`: fragments first, then a small descriptor on the same chain.
//!
//! Every replica and every fragment chain has its own chunk store and TCP
//! endpoint on loopback, but all share one disk and one machine. MB/s counts user
//! bytes. `disk_B` is what the kernel sent to the block device for this process,
//! divided by user bytes. Set EC_WRITE_DIR to choose the filesystem.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use threefs_core::{ChunkId, ChunkVer, Result, StatusCode, ThreeFsError};
use threefs_ec::{
    ChainSet, Chains, Change, EcStore, EncodingArgs, Layout, MatrixKind, Sealed, State,
};
use threefs_net::TcpMesh;
use threefs_storage::Chain;

#[path = "../tests/support/disk.rs"]
mod disk;
use disk::{Disks, SOURCE};

const VALUE: usize = 960 * 1024;
const VALUES: usize = 160;

fn key(index: usize) -> ChunkId {
    ChunkId::new((index as u32).to_be_bytes())
}

fn value(index: usize) -> Bytes {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64 ^ index as u64;
    let mut bytes = vec![0; VALUE];
    for word in bytes.as_chunks_mut::<8>().0 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *word = state.to_be_bytes();
    }
    bytes.into()
}

/// Bytes this process caused to be sent to storage so far.
fn written() -> u64 {
    let io = fs::read_to_string("/proc/self/io").unwrap_or_default();
    let line = io.lines().find_map(|l| l.strip_prefix("write_bytes: "));
    line.and_then(|n| n.parse().ok()).unwrap_or(0)
}

/// Run `work` for every index on `width` tasks. Returns sorted latencies in
/// microseconds and the wall time in seconds.
async fn drive<F, Fut>(count: usize, width: usize, work: F) -> Result<(Vec<u128>, f64)>
where
    F: Fn(usize) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send,
{
    let work = Arc::new(work);
    let start = Instant::now();
    let tasks: Vec<_> = (0..width)
        .map(|lane| {
            let work = work.clone();
            tokio::spawn(async move {
                let mut times = Vec::new();
                for index in (lane..count).step_by(width) {
                    let start = Instant::now();
                    work(index).await?;
                    times.push(start.elapsed().as_micros());
                }
                Ok::<_, ThreeFsError>(times)
            })
        })
        .collect();
    let mut times = Vec::new();
    for task in tasks {
        times.extend(task.await.expect("lane panicked")?);
    }
    times.sort_unstable();
    Ok((times, start.elapsed().as_secs_f64()))
}

fn report(case: &str, width: usize, bytes: usize, times: &[u128], wall: f64, disk: f64) {
    let at = |p: usize| times[(times.len() * p).div_ceil(100) - 1];
    println!(
        "{case},{width},{:.0},{},{},{disk:.2}",
        (times.len() * bytes) as f64 / wall / 1e6,
        at(50),
        at(99)
    );
}

async fn round(root: &Path, mode: &str, width: usize, encoding: EncodingArgs) -> Result<()> {
    let layout: &'static Layout = Box::leak(Box::new(disk::layout(encoding)));
    let slot = (VALUE as u32 / encoding.data_fragments).next_power_of_two();
    let disks: &'static Disks = Box::leak(Box::new(Disks::open(root, layout, slot).await?));
    let store: &'static EcStore<ChainSet<&Chain<TcpMesh>>> =
        Box::leak(Box::new(EcStore::new(disks.chains()?)));
    let values: Arc<[Bytes]> = (0..VALUES).map(value).collect();
    let code = format!("{}+{}", encoding.data_fragments, encoding.parity_fragments);
    let before = written();
    let (direct, convert) = (mode == "direct", mode == "convert");
    let data = values.clone();
    let (times, wall) = drive(VALUES, width, move |i| {
        let data = data[i].clone();
        async move {
            let (id, new) = (key(i), ChunkVer(0));
            if direct {
                let write = store.write_striped(SOURCE, &id, new, &data, layout, i as u64);
                assert_eq!(write.await?, Sealed::Yes);
                return Ok(());
            }
            let put = Change::Put(data.clone());
            let version = store.chains().update(SOURCE, &id, new, put).await?;
            if convert {
                // The worker reads the key back before it encodes.
                let read = store.chains().read(SOURCE, &id, 0, u32::MAX).await?;
                let State::Data(data) = read.state else {
                    panic!("expected data")
                };
                let nonce = i as u64;
                let write = store.write_striped(SOURCE, &id, version, &data, layout, nonce);
                assert_eq!(write.await?, Sealed::Yes);
            }
            Ok(())
        }
    })
    .await?;
    let disk = (written() - before) as f64 / (VALUES * VALUE) as f64;
    report(
        &format!("write,{mode},{code}"),
        width,
        VALUE,
        &times,
        wall,
        disk,
    );
    if convert {
        return Ok(());
    }
    // Read everything once, so that every timed read finds a warm page cache.
    for i in 0..VALUES {
        store.read(SOURCE, &key(i)).await?;
    }
    let losses: &[usize] = if direct { &[0, 1, 2] } else { &[0] };
    for &lost in losses {
        for &chain in &layout.chains[..lost] {
            store.chains().set_available(chain, false);
        }
        for len in [VALUE, 4096] {
            let count = if len == VALUE { VALUES } else { VALUES * 16 };
            let data = values.clone();
            let (times, wall) = drive(count, width, move |i| {
                let expected = data[i % VALUES].clone();
                async move {
                    let offset = i * 7919 * 64 % (VALUE - len + 1);
                    let id = key(i % VALUES);
                    let read = store.read_range(SOURCE, &id, offset as u32, len as u32);
                    assert!(read.await?.data.unwrap() == expected[offset..offset + len]);
                    Ok(())
                }
            })
            .await?;
            let case = format!("read{}_lost{lost},{mode},{code}", len / 1024);
            report(&case, width, len, &times, wall, 0.0);
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let rounds = std::env::args()
        .nth(1)
        .map_or(Ok(3), |n| n.parse::<usize>())
        .map_err(|_| ThreeFsError::new(StatusCode::InvalidArgument, "usage: ec_write [rounds]"))?;
    let base = std::env::var_os("EC_WRITE_DIR").map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join("../../artifacts"),
        std::path::PathBuf::from,
    );
    fs::create_dir_all(&base)?;
    let root = base.join(format!("ec-write-{}", std::process::id()));
    println!("op,mode,code,width,MB_s,p50_us,p99_us,disk_B");
    for _ in 0..rounds {
        for (k, m) in [(4, 2), (8, 3)] {
            let encoding = EncodingArgs {
                matrix: MatrixKind::Cauchy,
                data_fragments: k,
                parity_fragments: m,
            };
            for width in [1, 8] {
                for mode in ["replicate", "convert", "direct"] {
                    fs::create_dir(&root)?;
                    let result = round(&root, mode, width, encoding).await;
                    fs::remove_dir_all(&root)?;
                    result?;
                }
            }
        }
    }
    Ok(())
}
