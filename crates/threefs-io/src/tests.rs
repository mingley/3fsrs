//! Ring reads must agree with ordinary positioned reads, and must never let a
//! buffer or an extent go while the kernel may still use it.

use std::fs::{self, File};
use std::future::Future;
use std::io::ErrorKind;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Waker};
use std::time::{Duration, Instant};

use rustix::fs::{Advice, fadvise};

use crate::{ExtentReader, MAX_READ, open_direct};

const LEN: usize = 6 * MAX_READ + 1000;

struct Fixture {
    path: PathBuf,
    data: Vec<u8>,
}

impl Fixture {
    fn new(name: &str) -> Self {
        // Not in /tmp, which may refuse direct I/O.
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(format!("threefs-io-{name}-{}", std::process::id()));
        let mut state = 7u32;
        let data: Vec<u8> = (0..LEN)
            .map(|_| {
                state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (state >> 24) as u8
            })
            .collect();
        fs::write(&path, &data).unwrap();
        File::open(&path).unwrap().sync_all().unwrap();
        Self { path, data }
    }

    /// `None` where the kernel or container has no io_uring. The callers then
    /// have nothing to compare, exactly as in production.
    fn reader(&self) -> Option<ExtentReader> {
        self.reader_with(true)
    }

    fn reader_with(&self, register: bool) -> Option<ExtentReader> {
        let direct = open_direct(&self.path).ok()?;
        match ExtentReader::with(File::open(&self.path).unwrap(), direct, register) {
            Ok(reader) => Some(reader),
            Err(error) => {
                eprintln!("skipped, no io_uring: {error}");
                None
            }
        }
    }

    fn evict(&self) {
        fadvise(File::open(&self.path).unwrap(), 0, None, Advice::DontNeed).unwrap();
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Whether the page at `offset` is in the page cache.
fn is_cached(file: &Fixture, offset: u64) -> bool {
    crate::cache::copy(&File::open(&file.path).unwrap(), &mut [0; 4096], offset)
}

#[test]
fn small_and_repeated_reads_fill_the_page_cache() {
    let file = Fixture::new("repeat");
    let Some(reader) = file.reader() else { return };
    file.evict();
    block_on(async {
        // Machines without `cachestat` never see a hit.
        let mut probe = [0; 4096];
        std::fs::File::open(&file.path)
            .unwrap()
            .read_exact_at(&mut probe, 1 << 20)
            .unwrap();
        if !is_cached(&file, 1 << 20) {
            return;
        }
        for (offset, len, cached) in [
            (8192, 5000, true),
            (1 << 19, 20_000, false),
            (1 << 19, 20_000, true),
        ] {
            let got = reader.read(offset, len, Arc::new(())).await.unwrap();
            assert!(got[..] == file.data[offset as usize..][..len]);
            assert_eq!(is_cached(&file, offset), cached, "{len} at {offset}");
        }
    });
}

fn block_on<T>(future: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .unwrap()
        .block_on(future)
}

/// Poll once, which starts the read, then drop the future.
fn abandon(future: impl Future) {
    let _ = Box::pin(future)
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
}

fn eventually(condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn reads_match_at_any_offset_and_length_cold_and_cached() {
    reads_match(true);
}

/// As on a server whose limit on locked memory is too low.
#[test]
fn reads_match_without_registered_buffers() {
    reads_match(false);
}

fn reads_match(register: bool) {
    let file = Fixture::new(&format!("match-{register}"));
    let Some(reader) = file.reader_with(register) else {
        return;
    };
    block_on(async {
        for len in [
            0,
            1,
            511,
            4095,
            4096,
            4097,
            8192,
            65_537,
            MAX_READ - 1,
            MAX_READ,
        ] {
            for offset in [0, 1, 512, 4095, 4096, 12_288 + 777, LEN - len] {
                file.evict();
                for _ in 0..2 {
                    let got = reader.read(offset as u64, len, Arc::new(())).await.unwrap();
                    assert!(
                        got[..] == file.data[offset..offset + len],
                        "{len} at {offset}"
                    );
                }
            }
        }
    });
    assert_eq!(reader.available(), ExtentReader::BUFFERS);
}

#[test]
fn a_dirty_neighbour_in_the_same_block_does_not_matter() {
    let file = Fixture::new("dirty");
    let Some(reader) = file.reader() else { return };
    let writer = File::options().write(true).open(&file.path).unwrap();
    block_on(async {
        for round in 0..200u64 {
            let at = 512 * (round % 64);
            writer.write_all_at(&[round as u8; 512], at + 512).unwrap();
            writer
                .write_all_at(&file.data[at as usize..][..512], at)
                .unwrap();
            if round % 2 == 0 {
                file.evict();
            }
            let got = reader.read(at, 512, Arc::new(())).await.unwrap();
            assert!(got[..] == file.data[at as usize..][..512]);
        }
    });
}

#[test]
fn failures_are_errors_and_return_the_buffer() {
    let file = Fixture::new("errors");
    let Some(reader) = file.reader() else { return };
    block_on(async {
        for (offset, len, kind) in [
            (LEN - 10, 11, ErrorKind::UnexpectedEof),
            (LEN.next_multiple_of(4096), 1, ErrorKind::UnexpectedEof),
            (0, LEN, ErrorKind::Unsupported),
        ] {
            let error = reader
                .read(offset as u64, len, Arc::new(()))
                .await
                .err()
                .unwrap();
            assert_eq!(error.kind(), kind);
        }
    });
    assert_eq!(reader.available(), ExtentReader::BUFFERS);
}

#[test]
fn abandoned_reads_keep_their_pin_and_never_share_a_buffer() {
    struct Pinned(Arc<AtomicUsize>);
    impl Drop for Pinned {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let file = Fixture::new("abandon");
    let Some(reader) = file.reader() else { return };
    let pins = Arc::new(AtomicUsize::new(0));
    block_on(async {
        for round in 0..3000usize {
            let offset = round * 7919 % (LEN - 70_000);
            if round % 64 == 0 {
                file.evict();
            }
            pins.fetch_add(1, Ordering::SeqCst);
            abandon(reader.read(offset as u64, 70_000, Arc::new(Pinned(pins.clone()))));
            let got = reader.read(offset as u64, 300, Arc::new(())).await.unwrap();
            assert!(got[..] == file.data[offset..offset + 300]);
        }
    });
    eventually(|| pins.load(Ordering::SeqCst) == 0);
    eventually(|| reader.available() == ExtentReader::BUFFERS);
}

#[test]
fn the_last_pin_may_own_the_reader() {
    let file = Fixture::new("owner");
    for _ in 0..50 {
        let Some(reader) = file.reader() else { return };
        let reader = Arc::new(reader);
        let gone = Arc::downgrade(&reader);
        file.evict();
        // Every handle but the one in flight is dropped, so the ring thread
        // usually drops the reader.
        abandon(reader.read(0, MAX_READ, reader.clone()));
        drop(reader);
        eventually(|| gone.strong_count() == 0);
    }
}
