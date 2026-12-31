//! File load on any directory, through system calls only. It runs unchanged
//! on a mount of 3fsrs, on one of DeepSeek 3FS, and on a local disk.
//!
//! `mount_load DIR [THREADS] [SECONDS] [MIB] [--direct] [--whole]` creates a
//! new directory in DIR and removes it in the end. Every thread has a file of
//! MIB MiB, 128 by default. Without `--direct`, reads can come from the page
//! cache of this machine. With `--whole`, it puts its files into DIR itself and
//! changes none that exists, for a directory of blobs.

use std::fs::{self, File, OpenOptions};
use std::io::{Error, Result};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Barrier;
use std::time::{Duration, Instant};

const LARGE: usize = 1 << 20;
const SMALL: usize = 4096;

#[cfg(any(target_arch = "aarch64", target_arch = "arm"))]
const O_DIRECT: i32 = 0o200_000;
#[cfg(not(any(target_arch = "aarch64", target_arch = "arm")))]
const O_DIRECT: i32 = 0o40_000;

/// Direct I/O needs memory that starts at a block boundary.
struct Buffer(Vec<u8>, usize);

impl Buffer {
    fn new() -> Self {
        // Content that no layer can compress or skip.
        let mut state = 1_u64;
        let bytes = (0..LARGE + SMALL).map(|_| {
            state = state.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            (state >> 56) as u8
        });
        let bytes: Vec<u8> = bytes.collect();
        let start = bytes.as_ptr().align_offset(SMALL);
        Self(bytes, start)
    }

    fn get(&mut self, len: usize) -> &mut [u8] {
        &mut self.0[self.1..][..len]
    }
}

struct Load {
    dir: PathBuf,
    threads: u64,
    time: Duration,
    /// Bytes in the large file of each thread.
    size: u64,
    direct: bool,
    whole: bool,
}

impl Load {
    fn open(&self, path: &Path, write: bool) -> Result<File> {
        let mut options = OpenOptions::new();
        options.read(true).write(write).create(write);
        if self.direct {
            options.custom_flags(O_DIRECT);
        }
        options.open(path)
    }

    fn data(&self, thread: u64) -> PathBuf {
        self.dir.join(format!("data-{thread}"))
    }

    fn small(&self, thread: u64, n: u64) -> PathBuf {
        self.dir.join(format!("small-{thread}-{n}"))
    }

    /// Repeat `call` on every thread until it returns false or the time is
    /// over, and print the rate. `finish` counts as well. Returns the calls
    /// of each thread.
    fn measure<T: Send>(
        &self,
        name: &str,
        bytes: usize,
        limit: Option<Duration>,
        start: impl Fn(u64) -> Result<T> + Sync,
        call: impl Fn(&mut T, &mut Buffer, u64) -> Result<bool> + Sync,
        finish: impl Fn(T) -> Result<()> + Sync,
    ) -> Result<Vec<u64>> {
        let barrier = Barrier::new(self.threads as usize);
        let work = |thread| -> Result<_> {
            let state = start(thread);
            let mut buffer = Buffer::new();
            let mut times = Vec::new();
            barrier.wait();
            let mut state = state?;
            let began = Instant::now();
            for n in 0.. {
                let from = Instant::now();
                if limit.is_some_and(|limit| from - began >= limit)
                    || !call(&mut state, &mut buffer, n)?
                {
                    break;
                }
                times.push(from.elapsed());
            }
            finish(state)?;
            Ok((times, began.elapsed()))
        };
        let results = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..self.threads)
                .map(|thread| {
                    let work = &work;
                    scope.spawn(move || work(thread))
                })
                .collect();
            let results = workers.into_iter().map(|worker| worker.join().unwrap());
            results.collect::<Result<Vec<_>>>()
        })?;
        let longest = results.iter().map(|(_, time)| *time).max();
        let counts = results.iter().map(|(times, _)| times.len() as u64);
        let counts: Vec<_> = counts.collect();
        let mut times: Vec<_> = results.into_iter().flat_map(|(times, _)| times).collect();
        times.sort_unstable();
        if times.is_empty() {
            return Err(Error::other(format!("{name}: no call finished")));
        }
        let rate = times.len() as f64 / longest.unwrap_or_default().as_secs_f64();
        println!(
            "{name:<22} {rate:>9.0}/s {:>8.1} MB/s  p50 {:>8.0?}  p99 {:>8.0?}",
            rate * bytes as f64 / 1e6,
            times[times.len() / 2],
            times[times.len() * 99 / 100],
        );
        Ok(counts)
    }

    /// All of every thread's own file, in order.
    fn sequential(&self, name: &str, write: bool) -> Result<()> {
        let count = self.size / LARGE as u64;
        self.measure(
            name,
            LARGE,
            None,
            |thread| self.open(&self.data(thread), write),
            |file, buffer, n| {
                if n == count {
                    return Ok(false);
                }
                let (data, at) = (buffer.get(LARGE), n * LARGE as u64);
                if write {
                    file.write_all_at(data, at)?;
                } else {
                    file.read_exact_at(data, at)?;
                }
                Ok(true)
            },
            |file| if write { file.sync_all() } else { Ok(()) },
        )
        .map(|_| ())
    }

    /// Blocks anywhere in the files of all threads.
    fn random(&self, name: &str, write: bool) -> Result<()> {
        let open = |thread| self.open(&self.data(thread), write);
        self.measure(
            name,
            SMALL,
            Some(self.time),
            |thread| {
                Ok((
                    (0..self.threads).map(open).collect::<Result<Vec<_>>>()?,
                    thread,
                ))
            },
            |(files, thread), buffer, n| {
                let mixed = (n * self.threads + *thread).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                let block = (mixed >> 20) % (self.size / SMALL as u64);
                let file = &files[(mixed >> 8) as usize % files.len()];
                let (data, at) = (buffer.get(SMALL), block * SMALL as u64);
                if write {
                    file.write_all_at(data, at)?;
                } else {
                    file.read_exact_at(data, at)?;
                }
                Ok(true)
            },
            |(files, _)| {
                if write {
                    files.iter().try_for_each(File::sync_all)
                } else {
                    Ok(())
                }
            },
        )
        .map(|_| ())
    }

    fn each_small(
        &self,
        name: &str,
        bytes: usize,
        counts: &[u64],
        call: impl Fn(&Path, &mut Buffer) -> Result<()> + Sync,
    ) -> Result<()> {
        self.measure(
            name,
            bytes,
            None,
            Ok,
            |&mut thread, buffer, n| {
                if n == counts[thread as usize] {
                    return Ok(false);
                }
                call(&self.small(thread, n), buffer)?;
                Ok(true)
            },
            |_| Ok(()),
        )
        .map(|_| ())
    }

    fn run(&self) -> Result<()> {
        self.sequential("write 1 MiB", true)?;
        self.sequential("read 1 MiB", false)?;
        self.random("random read 4 KiB", false)?;
        if !self.whole {
            self.random("random write 4 KiB", true)?;
        }
        self.measure(
            "append 4 KiB",
            SMALL,
            Some(self.time),
            |thread| self.open(&self.dir.join(format!("log-{thread}")), true),
            |file, buffer, n| {
                file.write_all_at(buffer.get(SMALL), n * SMALL as u64)?;
                Ok(true)
            },
            |file| file.sync_all(),
        )?;
        let counts = self.measure(
            "create file of 4 KiB",
            SMALL,
            Some(self.time),
            Ok,
            |&mut thread, buffer, n| {
                let file = self.open(&self.small(thread, n), true)?;
                file.write_all_at(buffer.get(SMALL), 0)?;
                file.sync_all()?;
                Ok(true)
            },
            |_| Ok(()),
        )?;
        self.each_small("stat", 0, &counts, |path, _| fs::metadata(path).map(|_| ()))?;
        self.each_small("open and read 4 KiB", SMALL, &counts, |path, buffer| {
            self.open(path, false)?.read_exact_at(buffer.get(SMALL), 0)
        })?;
        self.each_small("remove file", 0, &counts, |path, _| fs::remove_file(path))
    }
}

fn main() -> Result<()> {
    const USAGE: &str = "usage: mount_load DIR [THREADS] [SECONDS] [MIB] [--direct] [--whole]";
    let mut args: Vec<_> = std::env::args().skip(1).collect();
    let direct = args.iter().any(|arg| arg == "--direct");
    let whole = args.iter().any(|arg| arg == "--whole");
    args.retain(|arg| arg != "--direct" && arg != "--whole");
    let number = |at: usize, default| args.get(at).map_or(default, |n| n.parse().expect(USAGE));
    let (threads, seconds, mib) = (number(1, 16), number(2, 3), number(3, 128));
    assert!(threads > 0 && seconds > 0 && mib > 0, "{USAGE}");
    let mut dir = PathBuf::from(args.first().expect(USAGE));
    if !whole {
        dir.push(format!("load-{}", std::process::id()));
    }
    let load = Load {
        dir,
        threads,
        time: Duration::from_secs(seconds),
        size: mib << 20,
        direct,
        whole,
    };
    if !whole {
        fs::create_dir(&load.dir)?;
    }
    let kind = if direct { ", direct" } else { "" };
    println!("{threads} threads{kind}");
    let result = load.run();
    if whole {
        for thread in 0..threads {
            fs::remove_file(load.data(thread))?;
            fs::remove_file(load.dir.join(format!("log-{thread}")))?;
        }
    } else {
        fs::remove_dir_all(&load.dir)?;
    }
    result
}
