//! The unsafe path must agree with the portable one, on success and failure.

use std::future::Future;
use std::io::ErrorKind;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::task::{Context, Poll, Waker};

use super::*;
use crate::arena::PAGE;

const SLOT: usize = 64 << 10;
const FILE: usize = 40 * SLOT + 1000;

fn fixture(name: &str) -> (PathBuf, Vec<u8>) {
    // Not in /tmp, which may be a tmpfs without direct I/O.
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{name}-{}", std::process::id()));
    let mut random = Random(7);
    let data: Vec<u8> = (0..FILE).map(|_| random.next() as u8).collect();
    fs::write(&path, &data).unwrap();
    File::open(&path).unwrap().sync_all().unwrap();
    (path, data)
}

fn readers(path: &Path, slots: u16) -> [(Reader, Option<Arc<Arena>>); 4] {
    let [a, b, c] = [(); 3].map(|()| Arena::new(slots, SLOT));
    [
        (Reader::buffered(path).unwrap(), None),
        (Reader::direct(path, a.clone()).unwrap(), Some(a)),
        (Reader::uring(path, b.clone()).unwrap(), Some(b)),
        (Reader::hybrid(path, c.clone()).unwrap(), Some(c)),
    ]
}

fn extent(data: &[u8], offset: usize, len: usize) -> Extent {
    Extent {
        offset: offset as u64,
        len,
        crc: crc32c(&data[offset..offset + len]),
    }
}

/// Make the next buffered read miss, so `Hybrid` takes both of its paths.
fn evict(path: &Path) {
    let file = File::open(path).unwrap();
    // SAFETY: takes no pointers.
    let result = unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    assert_eq!(result, 0);
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .unwrap()
}

#[test]
fn every_reader_returns_the_same_bytes() {
    let (path, data) = fixture("same");
    let tail = FILE / PAGE * PAGE;
    runtime().block_on(async {
        for (reader, _) in readers(&path, 2) {
            for len in [0, 1, 511, 4095, 4096, 4097, SLOT - 1, SLOT] {
                for offset in [0, PAGE, 7 * SLOT] {
                    evict(&path);
                    // Cold, then possibly from the page cache.
                    for _ in 0..2 {
                        let got = reader.read(extent(&data, offset, len)).await.unwrap();
                        assert_eq!(&got[..], &data[offset..offset + len]);
                    }
                }
            }
            // A value may end where the file does, inside a block.
            let got = reader.read(extent(&data, tail, FILE - tail)).await.unwrap();
            assert_eq!(&got[..], &data[tail..]);
        }
    });
    fs::remove_file(path).unwrap();
}

#[test]
fn corruption_and_truncation_are_reported() {
    let (path, data) = fixture("faults");
    let file = File::options().write(true).open(&path).unwrap();
    runtime().block_on(async {
        for (reader, arena) in readers(&path, 1) {
            let good = extent(&data, 2 * SLOT, SLOT);
            let at = good.offset + 5000;
            file.write_all_at(&[data[at as usize] ^ 1], at).unwrap();
            file.sync_all().unwrap();
            let error = reader.read(good).await.err().unwrap();
            assert_eq!(error.kind(), ErrorKind::InvalidData);
            file.write_all_at(&[data[at as usize]], at).unwrap();
            file.sync_all().unwrap();
            for offset in [FILE / PAGE * PAGE, FILE.next_multiple_of(PAGE)] {
                let past = Extent {
                    offset: offset as u64,
                    len: SLOT,
                    crc: 0,
                };
                let error = reader.read(past).await.err().unwrap();
                assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
            }
            // The only buffer came back after each failure.
            assert_eq!(
                &reader.read(good).await.unwrap()[..],
                &data[2 * SLOT..3 * SLOT]
            );
            assert!(arena.is_none_or(|a| a.available() == 1));
        }
    });
    fs::remove_file(path).unwrap();
}

#[test]
fn abandoned_reads_never_share_a_buffer_with_later_ones() {
    let (path, data) = fixture("abandoned");
    let runtime = runtime();
    runtime.block_on(async {
        for (reader, arena) in readers(&path, 4) {
            let reader = Arc::new(reader);
            let tasks: Vec<_> = (0..16)
                .map(|task| {
                    let (reader, data) = (Arc::clone(&reader), data.clone());
                    tokio::spawn(async move {
                        let mut random = Random(task);
                        for _ in 0..500 {
                            let offset = random.next() as usize % 39 * SLOT;
                            let wanted = extent(&data, offset, SLOT);
                            if random.next().is_multiple_of(2) {
                                // Start the read, then drop it in flight.
                                let mut read = Box::pin(reader.read(wanted));
                                let mut context = Context::from_waker(Waker::noop());
                                if let Poll::Ready(done) = read.as_mut().poll(&mut context) {
                                    done.unwrap();
                                }
                            } else {
                                let got = reader.read(wanted).await.unwrap();
                                tokio::task::yield_now().await;
                                assert_eq!(&got[..], &data[offset..offset + SLOT]);
                            }
                        }
                    })
                })
                .collect();
            for task in tasks {
                task.await.unwrap();
            }
            // Shutdown waits for reads still in flight.
            drop(reader);
            if let Some(arena) = arena {
                for _ in 0..1000 {
                    if arena.available() == 4 {
                        break;
                    }
                    thread::sleep(Duration::from_millis(1));
                }
                assert_eq!(arena.available(), 4);
            }
        }
    });
    fs::remove_file(path).unwrap();
}
