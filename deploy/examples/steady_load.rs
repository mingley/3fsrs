//! Changes files and checks every byte of them, while an operator upgrades or
//! repairs the cluster below. It needs no more than a mounted directory.
//!
//! ```sh
//! steady_load /mnt/3fs/load 8          # ends once /mnt/3fs/load/stop exists
//! ```
//!
//! Every thread has files of its own and remembers what they have to contain. It
//! reports each failed or slow call at once, and a summary at the end. The exit
//! code is 1 if data was wrong, or if any call failed.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const FILES: usize = 6;
const LARGEST: usize = 3 << 20;
const SLOW: Duration = Duration::from_millis(500);
/// Between two steps of a thread. Removed data keeps its space for minutes, so a
/// load without pauses fills small disks.
const PAUSE: Duration = Duration::from_millis(20);

#[derive(Default)]
struct Totals {
    calls: AtomicU64,
    failed: AtomicU64,
    wrong: AtomicU64,
    slow: AtomicU64,
    /// The longest call, in microseconds, and what it did.
    longest: Mutex<(u64, String)>,
}

fn clock() -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let seconds = now.map_or(0, |time| time.as_secs()) % 86400;
    let (hours, minutes) = (seconds / 3600, seconds / 60 % 60);
    format!("{hours:02}:{minutes:02}:{:02}", seconds % 60)
}

/// Small and repeatable. Not for anything else.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, limit: usize) -> usize {
        (self.next() % limit.max(1) as u64) as usize
    }

    fn bytes(&mut self, len: usize) -> Vec<u8> {
        let words = std::iter::repeat_with(|| self.next().to_le_bytes());
        let mut bytes: Vec<u8> = words.take(len.div_ceil(8)).flatten().collect();
        bytes.truncate(len);
        bytes
    }
}

struct Tracked {
    path: PathBuf,
    /// Stays open across most calls, as in a real program.
    file: File,
    content: Vec<u8>,
}

struct Worker {
    dir: PathBuf,
    random: Random,
    names: usize,
    totals: Arc<Totals>,
}

impl Worker {
    /// Run and time one call.
    fn call<T>(&self, what: &str, call: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
        let start = Instant::now();
        let result = call();
        let took = start.elapsed();
        self.totals.calls.fetch_add(1, Relaxed);
        if took > SLOW {
            self.totals.slow.fetch_add(1, Relaxed);
            println!("{} slow: {what} took {} ms", clock(), took.as_millis());
        }
        let micros = took.as_micros() as u64;
        let mut longest = self.totals.longest.lock().unwrap();
        if micros > longest.0 {
            *longest = (micros, what.to_owned());
        }
        drop(longest);
        if let Err(error) = &result {
            self.totals.failed.fetch_add(1, Relaxed);
            println!("{} failed: {what}: {error}", clock());
        }
        result
    }

    fn name(&mut self) -> PathBuf {
        self.names += 1;
        self.dir.join(format!("file-{}", self.names))
    }

    fn open(path: &Path) -> io::Result<File> {
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).open(path)
    }

    fn create(&mut self) -> io::Result<Tracked> {
        let path = self.name();
        let file = self.call("create", || Self::open(&path))?;
        Ok(Tracked {
            path,
            file,
            content: Vec::new(),
        })
    }

    fn check(&self, tracked: &Tracked, at: usize, len: usize) -> io::Result<()> {
        let mut found = vec![0; len];
        self.call("read", || tracked.file.read_exact_at(&mut found, at as u64))?;
        if let Some(index) = (0..len).find(|i| found[*i] != tracked.content[at + i]) {
            self.totals.wrong.fetch_add(1, Relaxed);
            println!(
                "{} WRONG DATA: {} at byte {}",
                clock(),
                tracked.path.display(),
                at + index
            );
        }
        Ok(())
    }

    fn step(&mut self, tracked: &mut Tracked) -> io::Result<()> {
        let size = tracked.content.len();
        match self.random.below(100) {
            // Small changes, which storage may keep as patches.
            0..40 if size > 0 => {
                let at = self.random.below(size);
                let len = (1 + self.random.below(8192)).min(size - at);
                let data = self.random.bytes(len);
                self.call("small write", || {
                    tracked.file.write_all_at(&data, at as u64)
                })?;
                tracked.content[at..at + len].copy_from_slice(&data);
            }
            // Grows the file, or replaces whole chunks in it.
            0..60 => {
                let at = self.random.below(size + 1);
                let len = 1 + self.random.below(1 << 20);
                let data = self.random.bytes(len.min(LARGEST - at.min(LARGEST - 1)));
                self.call("large write", || {
                    tracked.file.write_all_at(&data, at as u64)
                })?;
                tracked.content.resize(size.max(at + data.len()), 0);
                tracked.content[at..at + data.len()].copy_from_slice(&data);
            }
            60..65 => {
                let len = self.random.below(size + 1);
                self.call("truncate", || tracked.file.set_len(len as u64))?;
                tracked.content.truncate(len);
            }
            65..70 => {
                let to = self.name();
                self.call("rename", || fs::rename(&tracked.path, &to))?;
                tracked.path = to;
            }
            70..75 => self.call("sync", || tracked.file.sync_all())?,
            75..80 => {
                tracked.file = self.call("open", || Self::open(&tracked.path))?;
                let length = self.call("stat", || tracked.file.metadata())?.len();
                if length != size as u64 {
                    self.totals.wrong.fetch_add(1, Relaxed);
                    let path = tracked.path.display();
                    println!("{} WRONG LENGTH: {path} {length}, not {size}", clock());
                }
                self.check(tracked, 0, size)?;
            }
            80..82 => {
                self.call("remove", || fs::remove_file(&tracked.path))?;
                *tracked = self.create()?;
            }
            _ if size > 0 => {
                let at = self.random.below(size);
                let len = (1 + self.random.below(256 << 10)).min(size - at);
                self.check(tracked, at, len)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn run(mut self, stop: &AtomicBool) {
        let mut files: Vec<Tracked> = Vec::new();
        while !stop.load(Relaxed) {
            if files.len() < FILES {
                match self.create() {
                    Ok(file) => files.push(file),
                    Err(_) => std::thread::sleep(SLOW),
                }
                continue;
            }
            std::thread::sleep(PAUSE);
            let index = self.random.below(FILES);
            if self.step(&mut files[index]).is_err() {
                // Nobody knows what a failed call did, so go on with a new file.
                let file = files.swap_remove(index);
                let _ = fs::remove_file(&file.path);
            }
        }
        for file in &mut files {
            if let Ok(again) = self.call("open", || Self::open(&file.path)) {
                file.file = again;
                let _ = self.check(file, 0, file.content.len());
            }
        }
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [dir, threads] = &args[..] else {
        eprintln!("Usage: steady_load DIR THREADS");
        return ExitCode::from(2);
    };
    let (dir, Ok(threads)) = (PathBuf::from(dir), threads.parse::<u64>()) else {
        eprintln!("THREADS must be a number");
        return ExitCode::from(2);
    };
    let totals = Arc::new(Totals::default());
    let stop = AtomicBool::new(false);
    let start = Instant::now();
    std::thread::scope(|scope| {
        for id in 0..threads {
            let dir = dir.join(format!("worker-{id}"));
            if let Err(error) = fs::create_dir_all(&dir) {
                println!("cannot create {}: {error}", dir.display());
                totals.failed.fetch_add(1, Relaxed);
                continue;
            }
            let worker = Worker {
                dir,
                random: Random(0x9e37_79b9_7f4a_7c15 ^ (id + 1)),
                names: 0,
                totals: Arc::clone(&totals),
            };
            let stop = &stop;
            scope.spawn(move || worker.run(stop));
        }
        while !dir.join("stop").exists() {
            std::thread::sleep(SLOW);
        }
        stop.store(true, Relaxed);
    });
    let count = |number: &AtomicU64| number.load(Relaxed);
    let (wrong, failed) = (count(&totals.wrong), count(&totals.failed));
    let longest = totals.longest.lock().unwrap();
    println!(
        "{} calls in {} s, {failed} failed, {wrong} with wrong data, {} slow, longest {} ms ({})",
        count(&totals.calls),
        start.elapsed().as_secs(),
        count(&totals.slow),
        longest.0 / 1000,
        longest.1
    );
    ExitCode::from(u8::from(wrong + failed > 0))
}
