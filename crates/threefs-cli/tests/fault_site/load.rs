//! Workers that use the mounts like programs do, and remember what the file
//! system confirmed to them.
//!
//! Each worker has its own directory. A name is used for one file only, so an
//! old name that comes back is always an error. Every block of a file says
//! which write it is from. After an error nobody knows whether the change
//! happened, so the model then allows both outcomes, and a name with two
//! possible outcomes is left alone until the end.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use super::{BROKEN, MountState, Rng, Site};

/// Smaller than a page, and a chunk ends where a block does. So a block is
/// either old or new, while longer writes may apply in part.
const BLOCK: usize = 1024;
const MAX_BLOCKS: u64 = 600;
const FILES: usize = 12;

/// Set by a write, or 0 for zeros, as in a hole.
type Serial = u64;

#[derive(Debug, Clone, Copy)]
enum Change {
    Set(u64),
    /// At least this much.
    Grow(u64),
}

/// A value on storage that a program changes, and that an fsync confirms.
#[derive(Debug, Clone)]
struct Register {
    /// What it may be if nothing since then lasted.
    confirmed: BTreeSet<u64>,
    /// Changes since, and whether they succeeded.
    later: Vec<(Change, bool)>,
}

impl Default for Register {
    fn default() -> Self {
        Self {
            confirmed: BTreeSet::from([0]),
            later: Vec::new(),
        }
    }
}

impl Register {
    fn outcomes(&self, lasting: bool) -> BTreeSet<u64> {
        let mut values = self.confirmed.clone();
        for &(change, succeeded) in &self.later {
            let changed = values.iter().map(|&old| match change {
                Change::Set(value) => value,
                Change::Grow(value) => value.max(old),
            });
            let changed: BTreeSet<_> = changed.collect();
            if succeeded && lasting {
                values = changed;
            } else {
                values.extend(changed);
            }
        }
        values
    }

    /// What a read may find while the mount lives.
    fn visible(&self) -> BTreeSet<u64> {
        self.outcomes(true)
    }

    /// What may be left whatever fails.
    fn durable(&self) -> BTreeSet<u64> {
        self.outcomes(false)
    }

    fn sync(&mut self) {
        self.confirmed = self.visible();
        self.later.clear();
    }

    /// The mount that made the changes is gone.
    fn lose(&mut self) {
        self.confirmed = self.durable();
        self.later.clear();
    }
}

#[derive(Debug, Clone, Default)]
struct Model {
    id: u64,
    length: Register,
    blocks: BTreeMap<u64, Register>,
}

impl Model {
    fn each(&mut self, change: impl Fn(&mut Register)) {
        change(&mut self.length);
        self.blocks.values_mut().for_each(change);
    }

    fn write(&mut self, first: u64, count: u64, serial: Serial, succeeded: bool) {
        for block in first..first + count {
            let register = self.blocks.entry(block).or_default();
            register.later.push((Change::Set(serial), succeeded));
        }
        let end = Change::Grow((first + count) * BLOCK as u64);
        self.length.later.push((end, succeeded));
    }

    fn truncate(&mut self, blocks: u64, succeeded: bool) {
        for (_, register) in self.blocks.range_mut(blocks..) {
            register.later.push((Change::Set(0), succeeded));
        }
        let end = Change::Set(blocks * BLOCK as u64);
        self.length.later.push((end, succeeded));
    }

    /// Compare with all that a read returned.
    fn check(&self, data: &[u8], durable: bool) -> Result<(), String> {
        let allowed = |register: &Register| {
            if durable {
                register.durable()
            } else {
                register.visible()
            }
        };
        let lengths = allowed(&self.length);
        if !lengths.contains(&(data.len() as u64)) {
            return Err(format!("length {} instead of {lengths:?}", data.len()));
        }
        let last = self.blocks.keys().next_back().map_or(0, |last| last + 1);
        for index in 0..last.max(data.len().div_ceil(BLOCK) as u64) {
            let start = data.len().min(index as usize * BLOCK);
            let block = &data[start..data.len().min(start + BLOCK)];
            let found = parse(block, self.id, index)?;
            let register = self.blocks.get(&index).cloned().unwrap_or_default();
            let allowed = allowed(&register);
            if !allowed.contains(&found) {
                return Err(format!(
                    "block {index} is from write {found} instead of {allowed:?}"
                ));
            }
        }
        Ok(())
    }
}

fn fill(block: &mut [u8], file: u64, index: u64, serial: Serial) {
    let mut rng = Rng(file << 40 ^ index << 20 ^ serial);
    for word in block.chunks_mut(8) {
        word.copy_from_slice(&rng.next().to_le_bytes());
    }
    for (at, value) in [file, index, serial].into_iter().enumerate() {
        block[at * 8..at * 8 + 8].copy_from_slice(&value.to_le_bytes());
    }
}

fn parse(block: &[u8], file: u64, index: u64) -> Result<Serial, String> {
    if block.iter().all(|&byte| byte == 0) {
        return Ok(0);
    }
    if block.len() < BLOCK {
        return Err(format!("block {index} is cut to {} bytes", block.len()));
    }
    let word = |at: usize| u64::from_le_bytes(block[at * 8..at * 8 + 8].try_into().unwrap());
    let mut expected = vec![0; BLOCK];
    fill(&mut expected, file, index, word(2));
    if block != expected {
        let (file_found, index_found, serial) = (word(0), word(1), word(2));
        let wrong = (0..BLOCK).filter(|&at| block[at] != expected[at]).count();
        return Err(format!(
            "block {index} of file {file} says file {file_found} block {index_found} \
             write {serial}, and {wrong} bytes are wrong"
        ));
    }
    Ok(word(2))
}

/// One possible state of a few names.
type Outcome = Vec<(String, Option<Model>)>;

/// What a worker may find in its directory in the end.
#[derive(Default)]
struct Known {
    live: BTreeMap<String, Model>,
    gone: Vec<String>,
    unsure: Vec<Vec<Outcome>>,
}

struct Counters {
    operations: AtomicU64,
    syncs: AtomicU64,
    /// By the operation and the number of the error.
    errors: Mutex<BTreeMap<(&'static str, i32), u64>>,
    slowest: AtomicU64,
    /// When the cluster started, for times as in `events.log`.
    start: Instant,
}

struct Worker {
    number: usize,
    mount: Arc<MountState>,
    /// Another mount that keeps nothing in memory for long.
    other: Option<Arc<MountState>>,
    rng: Rng,
    known: Known,
    /// Kept open for a while, each with the life of the mount that it is from.
    open: BTreeMap<String, (u64, File)>,
    generation: u64,
    serial: u64,
    counters: Arc<Counters>,
    stop: Arc<AtomicBool>,
    busy: Arc<Mutex<(Instant, String)>>,
}

/// The mount ended or an operation failed, so start over.
struct Interrupted;

type Step = Result<(), Interrupted>;

impl Worker {
    fn path(&self, name: &str) -> PathBuf {
        self.mount.path.join(format!("w{}", self.number)).join(name)
    }

    fn wrong(&self, what: &str) -> ! {
        println!("LOAD wrong: worker {}: {what}", self.number);
        panic!(
            "worker {} on {}: {what}",
            self.number,
            self.mount.path.display()
        )
    }

    /// Run one system call. `None` after an error, which is counted.
    fn call<T>(
        &self,
        name: &'static str,
        file: &str,
        call: impl FnOnce() -> io::Result<T>,
    ) -> Option<T> {
        let start = Instant::now();
        *self.busy.lock().unwrap() = (start, format!("{name} {file}"));
        let result = call();
        let took = start.elapsed().as_millis() as u64;
        self.counters.slowest.fetch_max(took, Ordering::Relaxed);
        self.counters.operations.fetch_add(1, Ordering::Relaxed);
        if took > 3_000 {
            let at = self.counters.start.elapsed().as_secs_f64();
            let (worker, took) = (self.number, took as f64 / 1e3);
            eprintln!("{at:8.2} worker {worker}: {name} {file} took {took:.1} s");
        }
        // What the directory below an absent mount says means nothing.
        let same = self.mount.alive() == Some(self.generation);
        match result {
            Ok(value) if same => Some(value),
            // Perhaps it was the next mount that did this.
            Ok(_) => None,
            Err(error) => {
                let number = error.raw_os_error().unwrap_or(0);
                // Names and handles that exist must not vanish.
                if same && matches!(number, 2 | 9 | 17 | 20 | 21 | 22 | 39 | 116) {
                    self.wrong(&format!("{name} {file}: {error}"));
                }
                let number = if same { number } else { -1 };
                *self
                    .counters
                    .errors
                    .lock()
                    .unwrap()
                    .entry((name, number))
                    .or_default() += 1;
                None
            }
        }
    }

    fn run(mut self) -> Known {
        while !self.stop.load(Ordering::Relaxed) {
            let Some(generation) = self.mount.alive() else {
                std::thread::sleep(Duration::from_millis(20));
                continue;
            };
            if generation != self.generation {
                // Closed first, as they belong to a mount that is gone.
                self.open.clear();
                let models = self.known.live.values_mut();
                models.for_each(|model| model.each(Register::lose));
                self.generation = generation;
            }
            if self.step().is_err() {
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        self.open.clear();
        self.known
    }

    fn step(&mut self) -> Step {
        let live = self.known.live.len();
        if live < FILES / 2 || (live < FILES && self.rng.below(8) == 0) {
            return self.create();
        }
        let index = self.rng.below(live as u64) as usize;
        let name = self.known.live.keys().nth(index).unwrap().clone();
        match self.rng.below(100) {
            0..40 => self.write(&name),
            40..60 => self.sync(&name),
            60..75 => self.read(&name),
            75..80 => self.truncate(&name),
            80..84 => {
                self.open.remove(&name);
                Ok(())
            }
            84..90 => self.rename(&name),
            90..94 => self.replace(&name),
            94..98 => self.remove(&name),
            _ => self.list(),
        }
    }

    fn next_serial(&mut self) -> u64 {
        self.serial += 1;
        self.serial
    }

    fn create(&mut self) -> Step {
        let serial = self.next_serial();
        let name = format!("f{serial}");
        let path = self.path(&name);
        let model = Model {
            id: (self.number as u64) << 32 | serial,
            ..Model::default()
        };
        let mut options = OpenOptions::new();
        options.read(true).write(true).create_new(true);
        let Some(file) = self.call("create", &name, || options.open(&path)) else {
            let outcomes = vec![vec![(name.clone(), None)], vec![(name, Some(model))]];
            self.known.unsure.push(outcomes);
            return Err(Interrupted);
        };
        self.open.insert(name.clone(), (self.generation, file));
        self.known.live.insert(name.clone(), model);
        self.write(&name)?;
        self.sync(&name)
    }

    /// The open file of a name, opened again if it was closed.
    fn file(&mut self, name: &str) -> Result<File, Interrupted> {
        if let Some((generation, file)) = self.open.get(name) {
            assert_eq!(*generation, self.generation);
            return file.try_clone().map_err(|_| Interrupted);
        }
        let path = self.path(name);
        let mut options = OpenOptions::new();
        options.read(true).write(true);
        let file = self
            .call("open", name, || options.open(&path))
            .ok_or(Interrupted)?;
        let copy = file.try_clone().unwrap();
        self.open.insert(name.to_owned(), (self.generation, file));
        Ok(copy)
    }

    /// Copies of a descriptor are closed with the original. An error there
    /// says that data is not safe, which the model does not claim either.
    fn write(&mut self, name: &str) -> Step {
        let file = self.file(name)?;
        let serial = self.next_serial();
        let id = self.known.live[name].id;
        let most = [4, 20, 300][self.rng.below(3) as usize];
        let count = 1 + self.rng.below(most);
        let first = match self.rng.below(4) {
            // At the end, if that is known.
            0 => {
                let lengths = self.known.live[name].length.visible();
                lengths.last().unwrap() / BLOCK as u64
            }
            _ => self.rng.below(MAX_BLOCKS),
        };
        let first = first.min(MAX_BLOCKS);
        let mut data = vec![0; count as usize * BLOCK];
        for (index, block) in (first..).zip(data.chunks_mut(BLOCK)) {
            fill(block, id, index, serial);
        }
        let done = self.call("write", name, || {
            file.write_all_at(&data, first * BLOCK as u64)
        });
        let model = self.known.live.get_mut(name).unwrap();
        model.write(first, count, serial, done.is_some());
        done.ok_or(Interrupted)
    }

    fn truncate(&mut self, name: &str) -> Step {
        let file = self.file(name)?;
        let blocks = self.rng.below(MAX_BLOCKS);
        let done = self.call("truncate", name, || file.set_len(blocks * BLOCK as u64));
        let model = self.known.live.get_mut(name).unwrap();
        model.truncate(blocks, done.is_some());
        done.ok_or(Interrupted)
    }

    fn sync(&mut self, name: &str) -> Step {
        let file = self.file(name)?;
        self.call("fsync", name, || file.sync_all())
            .ok_or(Interrupted)?;
        let model = self.known.live.get_mut(name).unwrap();
        model.each(Register::sync);
        self.counters.syncs.fetch_add(1, Ordering::Relaxed);
        // What is confirmed shows in other mounts when they open the file.
        let other = self.other.clone().filter(|_| self.rng.below(3) == 0);
        if let Some(other) = other
            && let Some(generation) = other.alive()
        {
            let path = other.path.join(format!("w{}", self.number)).join(name);
            *self.busy.lock().unwrap() = (Instant::now(), format!("read elsewhere {name}"));
            let data = fs::read(path);
            if other.alive() == Some(generation) {
                match data {
                    Ok(data) => {
                        if let Err(what) = self.known.live[name].check(&data, false) {
                            self.wrong(&format!("{name} on another mount: {what}"));
                        }
                    }
                    Err(error) if error.raw_os_error() == Some(2) => {
                        self.wrong(&format!("{name} is missing on another mount"));
                    }
                    Err(_) => {}
                }
            }
        }
        Ok(())
    }

    fn read(&mut self, name: &str) -> Step {
        let path = self.path(name);
        let data = self
            .call("read", name, || fs::read(path))
            .ok_or(Interrupted)?;
        if let Err(what) = self.known.live[name].check(&data, false) {
            self.wrong(&format!("{name}: {what}"));
        }
        Ok(())
    }

    fn rename(&mut self, name: &str) -> Step {
        let new = format!("f{}", self.next_serial());
        let (from, to) = (self.path(name), self.path(&new));
        let done = self.call("rename", name, || fs::rename(from, to));
        let model = self.known.live.remove(name).unwrap();
        let open = self.open.remove(name);
        if done.is_none() {
            let before = vec![(name.to_owned(), Some(model.clone())), (new.clone(), None)];
            let after = vec![(name.to_owned(), None), (new, Some(model))];
            self.known.unsure.push(vec![before, after]);
            return Err(Interrupted);
        }
        self.known.gone.push(name.to_owned());
        self.known.live.insert(new.clone(), model);
        if let Some(open) = open {
            self.open.insert(new, open);
        }
        Ok(())
    }

    /// Put a file in the place of another one.
    fn replace(&mut self, name: &str) -> Step {
        let index = self.rng.below(self.known.live.len() as u64) as usize;
        let target = self.known.live.keys().nth(index).unwrap().clone();
        if target == name {
            return Ok(());
        }
        let (from, to) = (self.path(name), self.path(&target));
        let done = self.call("replace", name, || fs::rename(from, to));
        let model = self.known.live.remove(name).unwrap();
        let old = self.known.live.remove(&target).unwrap();
        self.open.remove(&target);
        let open = self.open.remove(name);
        if done.is_none() {
            let before = vec![
                (name.to_owned(), Some(model.clone())),
                (target.clone(), Some(old)),
            ];
            let after = vec![(name.to_owned(), None), (target, Some(model))];
            self.known.unsure.push(vec![before, after]);
            return Err(Interrupted);
        }
        self.known.gone.push(name.to_owned());
        self.known.live.insert(target.clone(), model);
        if let Some(open) = open {
            self.open.insert(target, open);
        }
        Ok(())
    }

    fn remove(&mut self, name: &str) -> Step {
        let path = self.path(name);
        let done = self.call("remove", name, || fs::remove_file(path));
        let model = self.known.live.remove(name).unwrap();
        self.open.remove(name);
        if done.is_none() {
            let before = vec![(name.to_owned(), Some(model))];
            let after = vec![(name.to_owned(), None)];
            self.known.unsure.push(vec![before, after]);
            return Err(Interrupted);
        }
        self.known.gone.push(name.to_owned());
        Ok(())
    }

    fn list(&mut self) -> Step {
        let path = self.path("");
        let found = self.call("list", "", || names(&path)).ok_or(Interrupted)?;
        if let Err(what) = self.known.check_names(&found) {
            self.wrong(&what);
        }
        Ok(())
    }
}

fn names(path: &Path) -> io::Result<BTreeSet<String>> {
    let entries = fs::read_dir(path)?;
    entries
        .map(|entry| Ok(entry?.file_name().into_string().unwrap()))
        .collect()
}

impl Known {
    fn check_names(&self, found: &BTreeSet<String>) -> Result<(), String> {
        if let Some(name) = self.live.keys().find(|name| !found.contains(*name)) {
            return Err(format!("{name} is lost"));
        }
        if let Some(name) = self.gone.iter().find(|name| found.contains(*name)) {
            return Err(format!("{name} is back"));
        }
        let unsure = self.unsure.iter().flatten().flatten();
        let known: BTreeSet<_> = unsure
            .map(|(name, _)| name)
            .chain(self.live.keys())
            .collect();
        match found.iter().find(|name| !known.contains(name)) {
            Some(name) => Err(format!("nobody made {name}")),
            None => Ok(()),
        }
    }

    /// Check a directory in which nothing happens any more.
    fn check(&self, path: &Path) -> Result<(), String> {
        let found = names(path).map_err(|error| format!("listing: {error}"))?;
        self.check_names(&found)?;
        let check = |name: &str, model: &Option<Model>| -> Result<(), String> {
            match (fs::read(path.join(name)), model) {
                (Ok(data), Some(model)) => model.check(&data, true),
                (Ok(_), None) => Err("is there".to_owned()),
                (Err(error), None) if error.kind() == io::ErrorKind::NotFound => Ok(()),
                (Err(error), _) => Err(error.to_string()),
            }
            .map_err(|what| format!("{name}: {what}"))
        };
        for (name, model) in &self.live {
            check(name, &Some(model.clone()))?;
        }
        for outcomes in &self.unsure {
            let results: Vec<Result<(), String>> = outcomes
                .iter()
                .map(|names| {
                    names
                        .iter()
                        .try_for_each(|(name, model)| check(name, model))
                })
                .collect();
            if results.iter().all(Result::is_err) {
                return Err(format!("no possible outcome fits: {results:?}"));
            }
        }
        Ok(())
    }
}

/// Workers in a process of their own.
pub struct Load {
    child: Child,
    /// What the process says.
    lines: Receiver<String>,
}

impl Drop for Load {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Load {
    /// Spread workers over all mounts.
    pub fn start(site: &Site, seed: u64, workers: usize) -> Self {
        let mounts = site.mounts.iter().map(|mount| mount.path.to_str().unwrap());
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "fault_site::load::load_process", "--nocapture"])
            .env(MOUNTS, mounts.collect::<Vec<_>>().join(":"))
            .env("THREEFS_LOAD", format!("{seed} {workers}"))
            .env(AGE, site.start.elapsed().as_secs_f64().to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(File::create(site.root.join("load.log")).unwrap())
            .spawn()
            .unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        let (sender, lines) = channel();
        std::thread::spawn(move || {
            for line in output.lines().map_while(Result::ok) {
                if let Some((_, said)) = line.split_once("LOAD ") {
                    if said.starts_with("wrong") {
                        BROKEN.store(true, Ordering::SeqCst);
                    }
                    let _ = sender.send(said.to_owned());
                }
            }
        });
        let mut load = Self { child, lines };
        load.ask("", Duration::from_secs(60)).unwrap();
        load
    }

    /// Send a line and wait for the answer. Errors are what workers found.
    fn ask(&mut self, line: &str, limit: Duration) -> Result<String, String> {
        // It may have ended, and then it said why.
        let _ = writeln!(self.child.stdin.as_ref().unwrap(), "{line}");
        match self.lines.recv_timeout(limit) {
            Ok(said) => match said.strip_prefix("ok ") {
                Some(answer) => Ok(answer.to_owned()),
                None => Err(said),
            },
            Err(_) => Err(format!("no answer to {line:?}, see load.log")),
        }
    }

    /// End all workers. Everything they wait for has to be there by now.
    /// Returns what they did.
    pub fn finish(&mut self, limit: Duration) -> Result<String, String> {
        self.ask(&format!("finish {}", limit.as_secs()), limit * 2)
    }

    /// After the end, compare everything that was confirmed with what a mount
    /// shows.
    pub fn check(&mut self, mount: &Path) -> Result<String, String> {
        let line = format!("check {}", mount.display());
        self.ask(&line, Duration::from_secs(600))
    }
}

const MOUNTS: &str = "THREEFS_LOAD_MOUNTS";
const AGE: &str = "THREEFS_LOAD_AGE";

/// Not a test, but the process that [`Load`] starts.
#[test]
fn load_process() {
    let Ok(mounts) = std::env::var(MOUNTS) else {
        return;
    };
    let mounts: Vec<_> = mounts
        .split(':')
        .map(|path| Arc::new(MountState::open(path.into())))
        .collect();
    let plan = std::env::var("THREEFS_LOAD").unwrap();
    let (seed, count) = plan.split_once(' ').unwrap();
    let (seed, count): (u64, usize) = (seed.parse().unwrap(), count.parse().unwrap());
    let age: f64 = std::env::var(AGE).unwrap().parse().unwrap();
    let counters = Arc::new(Counters {
        operations: AtomicU64::new(0),
        syncs: AtomicU64::new(0),
        slowest: AtomicU64::new(0),
        start: Instant::now() - Duration::from_secs_f64(age),
        errors: Mutex::default(),
    });
    let stop = Arc::new(AtomicBool::new(false));
    let mut workers = Vec::new();
    for number in 0..count {
        let mount = Arc::clone(&mounts[number % mounts.len()]);
        fs::create_dir(mount.path.join(format!("w{number}"))).unwrap();
        // The first mount keeps names for a while, so it may be behind.
        let other = mounts
            .iter()
            .skip(1)
            .find(|other| !Arc::ptr_eq(other, &mount));
        let busy = Arc::new(Mutex::new((Instant::now(), String::new())));
        let worker = Worker {
            number,
            generation: mount.alive().unwrap(),
            mount,
            other: other.cloned(),
            rng: Rng(seed ^ (number as u64) << 48),
            known: Known::default(),
            open: BTreeMap::new(),
            serial: 0,
            counters: Arc::clone(&counters),
            stop: Arc::clone(&stop),
            busy: Arc::clone(&busy),
        };
        workers.push((std::thread::spawn(move || worker.run()), busy));
    }
    let mut known = Vec::new();
    for line in std::io::stdin().lines() {
        let line = line.unwrap();
        let answer = match line.split_once(' ') {
            Some(("finish", limit)) => {
                stop.store(true, Ordering::Relaxed);
                let limit = Duration::from_secs(limit.parse().unwrap());
                finish(std::mem::take(&mut workers), limit).map(|done| {
                    known = done;
                    counters.summary()
                })
            }
            Some(("check", mount)) => check(&known, Path::new(mount)),
            _ => Ok("started".to_owned()),
        };
        match answer {
            Ok(answer) => println!("LOAD ok {answer}"),
            Err(what) => println!("LOAD wrong: {what}"),
        }
    }
}

type Running = (JoinHandle<Known>, Arc<Mutex<(Instant, String)>>);

fn finish(workers: Vec<Running>, limit: Duration) -> Result<Vec<Known>, String> {
    let deadline = Instant::now() + limit;
    let mut known = Vec::new();
    for (worker, busy) in workers {
        while !worker.is_finished() {
            if Instant::now() > deadline {
                let (since, what) = busy.lock().unwrap().clone();
                return Err(format!("stuck for {:.0?}: {what}", since.elapsed()));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        known.push(
            worker
                .join()
                .map_err(|_| "a worker ended early, see load.log")?,
        );
    }
    Ok(known)
}

fn check(known: &[Known], mount: &Path) -> Result<String, String> {
    let (mut live, mut gone, mut unsure) = (0, 0, 0);
    for (number, known) in known.iter().enumerate() {
        let result = known.check(&mount.join(format!("w{number}")));
        result.map_err(|what| format!("worker {number}: {what}"))?;
        live += known.live.len();
        gone += known.gone.len();
        unsure += known.unsure.len();
    }
    Ok(format!(
        "{live} files as confirmed, {gone} names gone for good, {unsure} changes with an unknown outcome"
    ))
}

impl Counters {
    fn summary(&self) -> String {
        let count = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        format!(
            "{} operations, {} confirmed syncs, slowest {} ms, errors {:?}",
            count(&self.operations),
            count(&self.syncs),
            count(&self.slowest),
            self.errors.lock().unwrap()
        )
    }
}
