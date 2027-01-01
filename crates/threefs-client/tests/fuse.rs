//! A real mount. Needs `/dev/fuse` and the right to mount. Without them, the
//! tests say so and check nothing else.
#![cfg(all(target_os = "linux", feature = "fuse"))]

mod support;

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{
    FileExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt, symlink,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use support::{Rng, chains, pattern};
use threefs_client::fs::{ChainTables, StoredFiles};
use threefs_client::fuse::{Batches, MAX_BATCH, Mount, MountOptions, Transfer};
use threefs_client::{FsClient, FsConfig, MemoryStore};
use threefs_core::{ChainTableId, ChainTableVersion, Gid, Uid, UserInfo};
use threefs_meta::{FixedChains, MetaStore, PartitionedKv, StoreOptions, SystemClock};
use threefs_proto::services::{Layout, PathAt};

type Data = Arc<MemoryStore>;
type Fs = FsClient<MetaStore<PartitionedKv, StoredFiles<Data>>, Data>;

struct Cluster {
    runtime: tokio::runtime::Runtime,
    client: Box<dyn Fn() -> Fs>,
    data: Data,
    root: PathBuf,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn may_mount() -> bool {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    let mask = status.lines().find_map(|line| line.strip_prefix("CapEff:"));
    let mask = u64::from_str_radix(mask.unwrap().trim(), 16).unwrap();
    let able = mask & (1 << 21) != 0 && Path::new("/dev/fuse").exists();
    if !able {
        eprintln!("not run: this needs /dev/fuse and CAP_SYS_ADMIN");
    }
    able
}

impl Cluster {
    fn new(name: &str) -> Option<Self> {
        if !may_mount() {
            return None;
        }
        let root = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("fuse-{name}-{}", std::process::id()));
        fs::create_dir_all(&root).unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let data = Data::default();
        let tables = ChainTables::default();
        let (table, version) = (ChainTableId(1), ChainTableVersion(1));
        tables.insert(table, version, chains(1..=4));
        let fixed = FixedChains {
            table,
            version,
            chains: 4,
        };
        let meta = runtime.block_on(MetaStore::open(
            PartitionedKv::in_memory(16).unwrap(),
            StoredFiles::new(data.clone(), tables.clone(), 8),
            fixed,
            SystemClock,
            Layout::template(table, 64 << 10, 4),
            StoreOptions::default(),
        ));
        let meta = meta.unwrap();
        let store = data.clone();
        let client = Box::new(move || {
            FsClient::new(
                meta.clone(),
                store.clone(),
                tables.clone(),
                FsConfig::default(),
            )
        });
        Some(Self {
            runtime,
            client,
            data,
            root,
        })
    }

    fn mount(&self, name: &str, options: MountOptions) -> Mount {
        let path = self.root.join(name);
        fs::create_dir_all(&path).unwrap();
        let _entered = self.runtime.enter();
        Mount::new((self.client)(), &path, options).unwrap()
    }

    fn unmount(&self, mut mount: Mount) {
        // Programs that other tests start hold copies of all descriptors for a
        // moment.
        let mut tries = 0;
        while let Err(error) = self.runtime.block_on(mount.unmount()) {
            tries += 1;
            assert!(tries < 100, "{error}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

/// No caching of names and attributes, to see other mounts at once.
fn strict() -> MountOptions {
    MountOptions {
        entry_timeout: Duration::ZERO,
        attribute_timeout: Duration::ZERO,
        ..MountOptions::default()
    }
}

fn names(path: &Path) -> Vec<String> {
    let entries = fs::read_dir(path).unwrap();
    let mut names: Vec<_> = entries
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[test]
fn ordinary_programs_work() {
    let Some(cluster) = Cluster::new("ordinary") else {
        return;
    };
    let mount = cluster.mount("with a blank", MountOptions::default());
    let at = |name: &str| mount.path().join(name);
    let device = fs::metadata(mount.path()).unwrap().dev();
    let (major, minor) = (device >> 8, device & 0xff | (device >> 12) & 0xfff00);
    let setting = format!("/sys/class/bdi/{major}:{minor}/read_ahead_kb");
    if OpenOptions::new().write(true).open(&setting).is_ok() {
        assert_eq!(fs::read_to_string(setting).unwrap().trim(), "4096");
    }
    assert!(names(mount.path()).is_empty());

    let data = pattern(3_000_000, 1);
    fs::write(at("f"), &data).unwrap();
    assert_eq!(fs::read(at("f")).unwrap(), data);
    let info = fs::metadata(at("f")).unwrap();
    assert_eq!(info.len(), data.len() as u64);
    assert!(info.modified().unwrap().elapsed().unwrap() < Duration::from_secs(60));

    // Overwrite with less.
    fs::write(at("f"), b"short").unwrap();
    assert_eq!(fs::read(at("f")).unwrap(), b"short");
    let mut file = OpenOptions::new().append(true).open(at("f")).unwrap();
    file.write_all(b" tail").unwrap();
    // Visible through the path before anything was closed.
    assert_eq!(fs::metadata(at("f")).unwrap().len(), 10);
    assert_eq!(fs::read(at("f")).unwrap(), b"short tail");
    drop(file);

    fs::create_dir_all(at("a/b/c")).unwrap();
    fs::rename(at("f"), at("a/b/g")).unwrap();
    fs::hard_link(at("a/b/g"), at("h")).unwrap();
    assert_eq!(fs::metadata(at("h")).unwrap().nlink(), 2);
    assert_eq!(
        fs::metadata(at("h")).unwrap().ino(),
        fs::metadata(at("a/b/g")).unwrap().ino()
    );
    symlink("a/b", at("s")).unwrap();
    assert_eq!(fs::read_link(at("s")).unwrap(), Path::new("a/b"));
    assert_eq!(fs::read(at("s/g")).unwrap(), b"short tail");
    assert!(fs::symlink_metadata(at("s")).unwrap().is_symlink());
    assert_eq!(names(mount.path()), ["a", "h", "s"]);

    let error = fs::remove_dir(at("a")).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::DirectoryNotEmpty);
    let error = File::create_new(at("h")).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    assert_eq!(
        fs::metadata(at("x")).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    let error = fs::read_dir(at("h")).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotADirectory);

    fs::set_permissions(at("h"), fs::Permissions::from_mode(0o640)).unwrap();
    assert_eq!(fs::metadata(at("a/b/g")).unwrap().mode(), 0o100_640);
    let time = SystemTime::UNIX_EPOCH + Duration::from_micros(1_234_567_890_123_456);
    let file = File::options().write(true).open(at("h")).unwrap();
    file.set_modified(time).unwrap();
    drop(file);
    assert_eq!(fs::metadata(at("h")).unwrap().modified().unwrap(), time);
    let made = std::process::Command::new("mkfifo").arg(at("p")).status();
    assert!(made.unwrap().success());
    assert!(fs::metadata(at("p")).unwrap().file_type().is_fifo());

    fs::remove_file(at("h")).unwrap();
    fs::remove_dir_all(at("a")).unwrap();
    assert_eq!(names(mount.path()), ["p", "s"]);
    cluster.unmount(mount);
}

/// The same operations on a mounted file and a local one.
#[test]
fn random_io_matches_a_local_file() {
    let Some(cluster) = Cluster::new("random") else {
        return;
    };
    for (round, direct_io) in [(0, false), (1, true), (2, false)] {
        let options = MountOptions {
            direct_io,
            ..MountOptions::default()
        };
        let mount = cluster.mount("m", options);
        let mut rng = Rng(round);
        let path = mount.path().join(format!("f{round}"));
        let open = |path: &Path| {
            let mut options = OpenOptions::new();
            options.read(true).write(true).create(true).truncate(false);
            options.open(path).unwrap()
        };
        let local_path = cluster.root.join("local");
        let _ = fs::remove_file(&local_path);
        let mut files = [open(&path), open(&path)];
        let local = open(&local_path);
        for step in 0..600 {
            let offset = rng.below(400_000);
            let len = rng.below(150_000) as usize;
            let file = &mut files[step % 2];
            match rng.below(10) {
                0..=3 => {
                    let data = pattern(len, rng.next());
                    file.write_all_at(&data, offset).unwrap();
                    local.write_all_at(&data, offset).unwrap();
                }
                4 => {
                    file.set_len(offset).unwrap();
                    local.set_len(offset).unwrap();
                }
                5 => {
                    assert_eq!(
                        fs::metadata(&path).unwrap().len(),
                        local.metadata().unwrap().len()
                    );
                }
                6 => {
                    file.sync_all().unwrap();
                    *file = open(&path);
                }
                _ => {
                    let (mut a, mut b) = (vec![1; len], vec![1; len]);
                    let n = file.read_at(&mut a, offset).unwrap();
                    let m = local.read_at(&mut b, offset).unwrap();
                    assert_eq!((n, &a[..n]), (m, &b[..m]), "round {round} step {step}");
                }
            }
        }
        drop(files);
        assert_eq!(fs::read(&path).unwrap(), fs::read(&local_path).unwrap());
        cluster.unmount(mount);
    }
}

#[test]
fn large_directories_list_completely() {
    let Some(cluster) = Cluster::new("listing") else {
        return;
    };
    let mount = cluster.mount("m", MountOptions::default());
    let expected: Vec<_> = (0..1500).map(|n| format!("entry-{n:05}")).collect();
    for name in &expected {
        File::create(mount.path().join(name)).unwrap();
    }
    assert_eq!(names(mount.path()), expected);
    // Removal while listing, as `rm -r` does it.
    for entry in fs::read_dir(mount.path()).unwrap() {
        let entry = entry.unwrap();
        assert!(entry.metadata().unwrap().is_file());
        fs::remove_file(entry.path()).unwrap();
    }
    assert!(names(mount.path()).is_empty());
    cluster.unmount(mount);
}

#[test]
fn mounts_see_each_other_after_a_close() {
    let Some(cluster) = Cluster::new("two") else {
        return;
    };
    let (a, b) = (cluster.mount("a", strict()), cluster.mount("b", strict()));
    let mut rng = Rng(5);
    for round in 0..40 {
        let (from, to) = if round % 2 == 0 { (&a, &b) } else { (&b, &a) };
        let data = pattern(rng.below(300_000) as usize, round);
        fs::write(from.path().join("f"), &data).unwrap();
        assert_eq!(
            fs::read(to.path().join("f")).unwrap(),
            data,
            "round {round}"
        );
    }
    // A reader that stays open sees growth.
    let mut reader = File::open(b.path().join("f")).unwrap();
    let end = reader.seek(SeekFrom::End(0)).unwrap();
    let mut writer = OpenOptions::new()
        .append(true)
        .open(a.path().join("f"))
        .unwrap();
    writer.write_all(b"more").unwrap();
    writer.sync_all().unwrap();
    assert_eq!(reader.metadata().unwrap().len(), end + 4);
    let mut more = String::new();
    reader.read_to_string(&mut more).unwrap();
    assert_eq!(more, "more");
    drop((reader, writer));
    cluster.unmount(a);
    cluster.unmount(b);
}

#[test]
fn threads_share_files_and_a_mount() {
    let Some(cluster) = Cluster::new("threads") else {
        return;
    };
    let mount = cluster.mount("m", MountOptions::default());
    let shared = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(mount.path().join("shared"))
        .unwrap();
    std::thread::scope(|scope| {
        for thread in 0..8_u64 {
            let (shared, root) = (&shared, mount.path());
            scope.spawn(move || {
                for n in 0..30 {
                    let data = pattern(20_000, thread * 100 + n);
                    let offset = (n * 8 + thread) * 20_000;
                    shared.write_all_at(&data, offset).unwrap();
                    let own = root.join(format!("own-{thread}-{n}"));
                    fs::write(&own, &data).unwrap();
                    let mut back = vec![0; data.len()];
                    shared.read_exact_at(&mut back, offset).unwrap();
                    assert_eq!(back, data);
                    assert_eq!(fs::read(&own).unwrap(), data);
                    fs::remove_file(&own).unwrap();
                }
            });
        }
    });
    let whole = fs::read(mount.path().join("shared")).unwrap();
    assert_eq!(whole.len(), 8 * 30 * 20_000);
    for (index, block) in whole.chunks(20_000).enumerate() {
        let (n, thread) = (index as u64 / 8, index as u64 % 8);
        assert_eq!(block, pattern(20_000, thread * 100 + n));
    }
    // A mount in use refuses to go. Nothing is lost by that.
    let mut mount = mount;
    assert!(cluster.runtime.block_on(mount.unmount()).is_err());
    drop(shared);
    cluster.unmount(mount);
    assert!(!cluster.data.is_empty());
}

#[test]
fn other_users_get_their_own_permissions() {
    let Some(cluster) = Cluster::new("users") else {
        return;
    };
    let mount = cluster.mount("m", strict());
    // The path to the mount can be closed to others, so enter it as root.
    let shell = |script: &str, groups: &str| {
        let mut command = std::process::Command::new("setpriv");
        command.args(["--reuid=1234", "--regid=1234", groups, "sh", "-c", script]);
        command.current_dir(mount.path());
        command.stderr(std::process::Stdio::null());
        command.status().map(|status| status.success())
    };
    if shell("true", "--clear-groups").is_err() {
        eprintln!("not run: this needs setpriv");
        cluster.unmount(mount);
        return;
    }
    let at = |name: &str| mount.path().join(name);
    fs::write(at("secret"), "x").unwrap();
    fs::set_permissions(at("secret"), fs::Permissions::from_mode(0o640)).unwrap();
    std::os::unix::fs::chown(at("secret"), Some(0), Some(777)).unwrap();
    fs::create_dir(at("open")).unwrap();
    fs::set_permissions(at("open"), fs::Permissions::from_mode(0o777)).unwrap();
    assert!(!shell("cat secret", "--clear-groups").unwrap());
    assert!(shell("cat secret", "--groups=777").unwrap());
    assert!(!shell("echo y > secret", "--groups=777").unwrap());
    assert!(!shell("echo y > new", "--clear-groups").unwrap());
    assert!(shell("echo y > open/new && chmod 600 open/new", "--clear-groups").unwrap());
    let info = fs::metadata(at("open/new")).unwrap();
    assert_eq!(
        (info.uid(), info.gid(), info.mode()),
        (1234, 1234, 0o100_600)
    );
    cluster.unmount(mount);
}

impl Cluster {
    fn blob_directory(&self, name: &str) {
        let root = UserInfo {
            uid: Uid(0),
            gid: Gid(0),
            groups: vec![],
        };
        let fs = (self.client)();
        let made = fs.make_blob_directory(&root, PathAt::root(name.to_owned()), 0o755, None);
        self.runtime.block_on(made).unwrap();
    }
}

fn errno<T>(result: io::Result<T>) -> Option<i32> {
    result.err().and_then(|error| error.raw_os_error())
}

const EPERM: Option<i32> = Some(1);
const EXDEV: Option<i32> = Some(18);

/// A child gets a copy of every descriptor, and closes it when it starts
/// another program or ends.
#[test]
fn a_child_does_not_publish_what_its_parent_still_writes() {
    let Some(cluster) = Cluster::new("blobs-child") else {
        return;
    };
    cluster.blob_directory("b");
    let mount = cluster.mount("m", MountOptions::default());
    let at = |name: &str| mount.path().join("b").join(name);
    let child = || {
        let status = std::process::Command::new("true").status();
        assert!(status.unwrap().success());
    };
    let mut file = File::create(at("new")).unwrap();
    child();
    assert_eq!(names(&at("")), [""; 0], "created");
    file.write_all(b"one").unwrap();
    child();
    assert_eq!(names(&at("")), [""; 0], "written");
    // Any copy and any thread of the one who writes counts.
    let copy = file.try_clone().unwrap();
    std::thread::spawn(move || drop(copy)).join().unwrap();
    assert_eq!(fs::read(at("new")).unwrap(), b"one");
    file.write_all(b" two").unwrap();
    child();
    assert_eq!(fs::read(at("new")).unwrap(), b"one");
    file.sync_all().unwrap();
    assert_eq!(fs::read(at("new")).unwrap(), b"one two");
    drop(file);

    // Created in one thread and closed in another, without any data.
    let file = File::create(at("empty")).unwrap();
    std::thread::spawn(move || drop(file)).join().unwrap();
    assert_eq!(names(&at("")), ["empty", "new"]);

    // A child that writes publishes, and its parent does not do so before.
    let file = File::create(at("out")).unwrap();
    let copy = file.try_clone().unwrap();
    let mut writer = std::process::Command::new("sh")
        .args(["-c", "echo a; read line; echo b"])
        .stdin(std::process::Stdio::piped())
        .stdout(file)
        .spawn()
        .unwrap();
    while copy.metadata().unwrap().len() < 2 {
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(copy);
    // The parent closed the first one before there was any data.
    assert_eq!(fs::read(at("out")).unwrap(), b"");
    drop(writer.stdin.take());
    assert!(writer.wait().unwrap().success());
    assert_eq!(fs::read(at("out")).unwrap(), b"a\nb\n");
}

#[test]
fn programs_use_directories_of_blobs() {
    let Some(cluster) = Cluster::new("blobs") else {
        return;
    };
    cluster.blob_directory("b");
    let mount = cluster.mount("m", MountOptions::default());
    let at = |name: &str| mount.path().join("b").join(name);
    let shell = |script: &str| {
        let mut command = std::process::Command::new("sh");
        command.args(["-ec", script]).current_dir(at(""));
        assert!(command.status().unwrap().success(), "{script}");
    };
    let data = pattern(3_000_000, 1);
    fs::write(at("f"), &data).unwrap();
    assert_eq!(fs::read(at("f")).unwrap(), data);
    let info = fs::metadata(at("f")).unwrap();
    assert_eq!((info.len(), info.mode()), (3_000_000, 0o100_644));
    assert!(info.modified().unwrap().elapsed().unwrap() < Duration::from_secs(60));

    // Nothing shows before the end, except to the one who writes.
    let mut file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(at("new"))
        .unwrap();
    file.write_all(&data[..200_001]).unwrap();
    assert_eq!(file.metadata().unwrap().len(), 200_001);
    assert_eq!(file.stream_position().unwrap(), 200_001);
    let mut back = vec![0; 150_000];
    file.read_exact_at(&mut back, 50_001).unwrap();
    assert_eq!(back, data[50_001..200_001]);
    assert_eq!(names(&at("")), ["f"]);
    drop(file);
    assert_eq!(names(&at("")), ["f", "new"]);
    assert_eq!(fs::read(at("new")).unwrap(), data[..200_001]);

    // Overwriting shows at once in this mount, with length and time.
    fs::write(at("f"), b"short").unwrap();
    assert_eq!(fs::metadata(at("f")).unwrap().len(), 5);
    assert_eq!(fs::read(at("f")).unwrap(), b"short");
    let mut file = File::options().append(true).open(at("f")).unwrap();
    file.write_all(b" tail").unwrap();
    file.write_all(b" end").unwrap();
    assert_eq!(fs::read(at("f")).unwrap_or(b"short".into()), b"short");
    drop(file);
    assert_eq!(fs::read(at("f")).unwrap(), b"short tail end");
    // Each command closes the same open file.
    shell("(echo a; /bin/echo b; /bin/echo c) > g; echo d >> g");
    assert_eq!(fs::read(at("g")).unwrap(), b"a\nb\nc\nd\n");
    shell(
        "mv g h; cp h i; cmp h i; rm h; touch j; tar cf ../t . ; mkdir ../x; tar xf ../t -C ../x",
    );
    assert_eq!(names(&at("")), ["f", "i", "j", "new"]);
    assert_eq!(names(&at("../x")), ["f", "i", "j", "new"]);

    assert_eq!(errno(fs::rename(at("i"), at("k"))), EXDEV);
    assert_eq!(errno(fs::rename(at("i"), at("../k"))), EXDEV);
    assert_eq!(errno(fs::rename(at("../t"), at("k"))), EXDEV);
    assert_eq!(errno(fs::create_dir(at("k"))), EPERM);
    assert_eq!(errno(symlink("x", at("k"))), EPERM);
    assert_eq!(errno(fs::hard_link(at("i"), at("k"))), EPERM);
    assert_eq!(errno(fs::hard_link(at("i"), at("../k"))), EPERM);
    let mode = fs::Permissions::from_mode;
    assert_eq!(errno(fs::set_permissions(at("i"), mode(0o600))), EPERM);
    fs::set_permissions(at("i"), mode(0o644)).unwrap();
    let error = File::create_new(at("i")).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    let error = File::open(at("none")).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    let error = fs::remove_dir(at("")).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::DirectoryNotEmpty);

    // Times, of a published file and of one that is being written.
    let time = SystemTime::UNIX_EPOCH + Duration::from_micros(1_234_567_890_123_456);
    fs::write(at("big"), &data).unwrap();
    let reader = File::open(at("big")).unwrap();
    let file = File::options().write(true).open(at("big")).unwrap();
    file.set_modified(time).unwrap();
    drop(file);
    assert_eq!(fs::metadata(at("big")).unwrap().modified().unwrap(), time);
    assert_eq!(fs::read(at("big")).unwrap(), data);
    let mut back = vec![0; data.len()];
    reader.read_exact_at(&mut back, 0).unwrap();
    assert_eq!(back, data);
    let mut file = File::create(at("k")).unwrap();
    file.write_all(b"x").unwrap();
    file.set_modified(time).unwrap();
    drop(file);
    assert_eq!(fs::metadata(at("k")).unwrap().modified().unwrap(), time);

    // Removed while open, also before the first close.
    fs::remove_file(at("big")).unwrap();
    assert_eq!(reader.metadata().unwrap().nlink(), 0);
    let mut file = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(at("temporary"))
        .unwrap();
    assert!(at("temporary").exists());
    assert!(File::create_new(at("temporary")).is_err());
    file.write_all(&data).unwrap();
    fs::remove_file(at("temporary")).unwrap();
    file.write_all(b"more").unwrap();
    file.read_exact_at(&mut back, 0).unwrap();
    assert_eq!(back, data);
    drop((file, reader));
    assert_eq!(names(&at("")), ["f", "i", "j", "k", "new"]);

    for name in names(&at("")) {
        fs::remove_file(at(&name)).unwrap();
    }
    for name in ["x", "t"] {
        shell(&format!("rm -r ../{name}"));
    }
    fs::remove_dir(at("")).unwrap();
    cluster.unmount(mount);
}

/// Files that are opened, changed and closed on two mounts, against local ones.
#[test]
fn random_blob_files_match_local_ones() {
    let Some(cluster) = Cluster::new("blob-files") else {
        return;
    };
    cluster.blob_directory("b");
    let local = cluster.root.join("local");
    fs::create_dir(&local).unwrap();
    let mounts = [
        cluster.mount("a", strict()),
        cluster.mount(
            "b",
            MountOptions {
                direct_io: true,
                ..strict()
            },
        ),
    ];
    let mut rng = Rng(9);
    for step in 0..300 {
        let name = format!("n{}", rng.below(4));
        let paths = [
            mounts[rng.below(2) as usize].path().join("b"),
            local.clone(),
        ];
        let paths = paths.map(|path| path.join(&name));
        if rng.below(8) == 0 {
            let removed = [&paths[0], &paths[1]].map(|path| errno(fs::remove_file(path)));
            assert_eq!(removed[0], removed[1], "step {step}");
            continue;
        }
        let (append, truncate, new) = (rng.below(4) == 0, rng.below(3) == 0, rng.below(6) == 0);
        let mut options = File::options();
        options.read(true).create(true).create_new(new);
        options
            .write(true)
            .append(append)
            .truncate(truncate && !append);
        let files = [&paths[0], &paths[1]].map(|path| options.open(path));
        let [Ok(file), Ok(copy)] = files else {
            let codes = files.map(errno);
            assert_eq!(codes[0], codes[1], "step {step}");
            continue;
        };
        for _ in 0..rng.below(8) {
            let offset = rng.below(300_000);
            let most = [5000, 150_000][rng.below(2) as usize];
            let len = rng.below(most) as usize;
            match rng.below(8) {
                0 => {
                    file.set_len(offset).unwrap();
                    copy.set_len(offset).unwrap();
                }
                1 => {
                    file.sync_all().unwrap();
                }
                2 => {
                    let (a, b) = (file.metadata().unwrap(), copy.metadata().unwrap());
                    assert_eq!(a.len(), b.len(), "step {step}");
                }
                3 | 4 => {
                    let (mut a, mut b) = (vec![1; len], vec![1; len]);
                    let n = file.read_at(&mut a, offset).unwrap();
                    let m = copy.read_at(&mut b, offset).unwrap();
                    assert!((n, &a[..n]) == (m, &b[..m]), "step {step}");
                }
                _ => {
                    let data = pattern(len, rng.next());
                    file.write_all_at(&data, offset).unwrap();
                    copy.write_all_at(&data, offset).unwrap();
                }
            }
        }
        drop((file, copy));
        for mount in &mounts {
            let path = mount.path().join("b");
            assert_eq!(names(&path), names(&local));
            let expected = fs::read(&paths[1]).unwrap();
            assert_eq!(
                fs::metadata(path.join(&name)).unwrap().len(),
                expected.len() as u64
            );
            assert!(
                fs::read(path.join(&name)).unwrap() == expected,
                "step {step}"
            );
        }
    }

    // Rights are those of the directory, as soon as they change here.
    let directory = mounts[0].path().join("b");
    fs::write(directory.join("y"), "").unwrap();
    for (mode, shown) in [(0o500, 0o400), (0o755, 0o644)] {
        fs::set_permissions(&directory, fs::Permissions::from_mode(mode)).unwrap();
        let info = fs::metadata(directory.join("y")).unwrap();
        assert_eq!(info.mode() & 0o777, shown);
    }

    // Someone who has a file open keeps its version, or gets an error.
    let [a, b] = [&mounts[0], &mounts[1]].map(|mount| mount.path().join("b/x"));
    fs::write(&a, "old").unwrap();
    let reader = File::open(&a).unwrap();
    let late = File::options().append(true).open(&a).unwrap();
    fs::write(&b, "a new version").unwrap();
    assert_eq!(fs::read(&a).unwrap(), b"a new version");
    assert_eq!(reader.metadata().unwrap().len(), 3);
    let mut old = [0; 3];
    reader.read_exact_at(&mut old, 0).unwrap();
    assert_eq!(&old, b"old");
    // Its bytes belong to a version that is no more.
    (&late).write_all(b"er").unwrap();
    assert!(late.sync_all().is_err());
    drop((reader, late));
    assert_eq!(fs::read(&a).unwrap(), b"a new version");
    for name in names(&mounts[0].path().join("b")) {
        fs::remove_file(mounts[1].path().join("b").join(name)).unwrap();
    }
    assert_eq!(cluster.data.len(), 0, "chunks were left behind");
    mounts.into_iter().for_each(|mount| cluster.unmount(mount));
}

#[test]
fn an_open_shows_what_another_mount_closed() {
    let Some(cluster) = Cluster::new("reopen") else {
        return;
    };
    // The kernel remembers lengths for a second, and has just learned one.
    let mounts = ["a", "b"].map(|name| cluster.mount(name, MountOptions::default()));
    let [a, b] = [&mounts[0], &mounts[1]].map(|mount| mount.path().join("f"));
    fs::write(&a, "").unwrap();
    for round in 0..20 {
        let data = pattern(1 + round * 9000, round as u64);
        fs::metadata(&b).unwrap();
        fs::write(&a, &data).unwrap();
        let mut found = Vec::new();
        File::open(&b).unwrap().read_to_end(&mut found).unwrap();
        assert!(found == data, "round {round}");
    }
    mounts.into_iter().for_each(|mount| cluster.unmount(mount));
}

#[test]
fn flags_locks_and_holes_work() {
    use rustix::fs::{
        FallocateFlags, IFlags, OFlags, XattrFlags, fallocate, getxattr, ioctl_getflags,
        ioctl_setflags, listxattr, removexattr, setxattr,
    };
    let Some(cluster) = Cluster::new("extras") else {
        return;
    };
    cluster.blob_directory("blobs");
    let mounts = ["a", "b"].map(|name| cluster.mount(name, strict()));
    let [a, b] = [mounts[0].path(), mounts[1].path()];

    let path = a.join("f");
    let data = pattern(400_000, 3);
    fs::write(&path, &data).unwrap();
    let file = File::options().read(true).write(true).open(&path).unwrap();
    let old = file.metadata().unwrap().modified().unwrap();
    assert_eq!(fs::read(&path).unwrap(), data);
    let hole = FallocateFlags::PUNCH_HOLE | FallocateFlags::KEEP_SIZE;
    fallocate(&file, hole, 1000, 300_000).unwrap();
    fallocate(&file, hole, 399_000, 50_000).unwrap();
    let mut expected = data.to_vec();
    expected[1000..301_000].fill(0);
    expected[399_000..].fill(0);
    assert!(fs::read(&path).unwrap() == expected);
    file.sync_all().unwrap();
    assert!(fs::read(b.join("f")).unwrap() == expected);
    assert!(file.metadata().unwrap().modified().unwrap() > old);
    let reserve = fallocate(&file, FallocateFlags::empty(), 0, 1 << 20);
    assert_eq!(reserve.unwrap_err(), rustix::io::Errno::OPNOTSUPP);

    // Direct reads of a file that grows on another mount.
    let direct = OFlags::DIRECT.bits() as i32;
    let mut options = File::options();
    let reader = options
        .read(true)
        .custom_flags(direct)
        .open(b.join("f"))
        .unwrap();
    file.write_all_at(&data, 400_000).unwrap();
    file.sync_all().unwrap();
    let mut buffer = vec![9_u8; (1 << 20) + 4096];
    let start = buffer.as_ptr().align_offset(4096);
    let read = reader.read_at(&mut buffer[start..][..1 << 20], 0).unwrap();
    assert_eq!(read, 800_000);
    assert!(buffer[start..][400_000..800_000] == data[..]);

    ioctl_setflags(&file, IFlags::IMMUTABLE).unwrap();
    assert_eq!(ioctl_getflags(&file).unwrap(), IFlags::IMMUTABLE);
    assert!(fs::remove_file(b.join("f")).is_err());
    ioctl_setflags(&file, IFlags::empty()).unwrap();
    drop((file, reader));
    fs::remove_file(b.join("f")).unwrap();

    // A lock keeps other mounts from changing the entries of a directory.
    let (ours, theirs) = (a.join("d"), b.join("d"));
    fs::create_dir(&ours).unwrap();
    let lock = |path: &Path, value: &str| {
        setxattr(path, "hf3fs.lock", value.as_bytes(), XattrFlags::empty())
    };
    let mut value = [0; 256];
    let unlocked = getxattr(&ours, "hf3fs.lock", &mut value);
    assert_eq!(unlocked.unwrap_err(), rustix::io::Errno::NODATA);
    lock(&ours, "try_lock").unwrap();
    let len = getxattr(&theirs, "hf3fs.lock", &mut value).unwrap();
    assert!(value[..len].starts_with(br#"{"client":{"uuid":""#));
    let mut list = [0; 256];
    let len = listxattr(&theirs, &mut list).unwrap();
    assert_eq!(&list[..len], b"hf3fs.lock\0");
    assert!(lock(&theirs, "try_lock").is_err());
    assert!(File::create(theirs.join("x")).is_err());
    File::create(ours.join("x")).unwrap();
    lock(&theirs, "preempt_lock").unwrap();
    assert!(File::create(ours.join("y")).is_err());
    removexattr(&ours, "hf3fs.lock").unwrap();
    File::create(ours.join("y")).unwrap();
    assert!(lock(&ours, "nonsense").is_err());
    assert!(setxattr(&ours, "user.x", b"1", XattrFlags::empty()).is_err());

    let blobs = a.join("blobs");
    let len = getxattr(&blobs, "hf3fs.blob_dir", &mut value).unwrap();
    assert_eq!(&value[..len], b"1");
    assert!(removexattr(&blobs, "hf3fs.blob_dir").is_err());
    fs::write(blobs.join("x"), "x").unwrap();
    assert_eq!(listxattr(blobs.join("x"), &mut list).unwrap(), 0);
    mounts.into_iter().for_each(|mount| cluster.unmount(mount));
}

#[test]
fn direct_reads_of_a_growing_file_never_end_in_zeros() {
    const PIECE: usize = 100_000;
    let Some(cluster) = Cluster::new("growing") else {
        return;
    };
    let mount = cluster.mount("m", MountOptions::default());
    for round in 0..5 {
        let path = mount.path().join(format!("f{round}"));
        let mut writer = File::create(&path).unwrap();
        let mut options = File::options();
        let direct = rustix::fs::OFlags::DIRECT.bits() as i32;
        let reader = options.read(true).custom_flags(direct).open(&path).unwrap();
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for n in 0..40 {
                    writer.write_all(&vec![b'a' + n % 26; PIECE]).unwrap();
                }
                done.store(true, std::sync::atomic::Ordering::Relaxed);
            });
            let mut buffer = vec![0_u8; (5 << 20) + 4096];
            let start = buffer.as_ptr().align_offset(4096);
            let buffer = &mut buffer[start..][..5 << 20];
            let mut last = 0;
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                let len = reader.read_at(buffer, 0).unwrap();
                let zero = buffer[..len].iter().position(|&byte| byte == 0);
                assert_eq!(zero, None, "in {len} bytes of round {round}");
                assert!(len >= last, "{len} bytes after {last}");
                last = len;
            }
        });
    }
    cluster.unmount(mount);
}

fn with_socket(cluster: &Cluster) -> (PathBuf, MountOptions) {
    let path = cluster.root.join("socket");
    let options = MountOptions {
        socket: Some(path.clone()),
        ..MountOptions::default()
    };
    (path, options)
}

/// Wait for a batch and return its lengths and error numbers.
fn finish(batches: &mut Batches) -> Vec<std::result::Result<u64, i32>> {
    let done = batches.wait().unwrap().expect("a batch is under way");
    let number = |error: io::Error| error.raw_os_error().unwrap();
    done.results
        .into_iter()
        .map(|r| r.map_err(number))
        .collect()
}

#[test]
fn programs_send_batches_through_a_socket() {
    let Some(cluster) = Cluster::new("batches") else {
        return;
    };
    let (socket, options) = with_socket(&cluster);
    let mount = cluster.mount("m", options);
    let path = mount.path().join("f");
    let file = File::create_new(&path).unwrap();
    drop(file);
    let file = File::options().read(true).write(true).open(&path).unwrap();
    file.write_all_at(&[1; 200_000], 0).unwrap();
    // Fills the page cache.
    assert_eq!(fs::read(&path).unwrap(), [1; 200_000]);

    let mut batches = Batches::connect(&socket).unwrap();
    let memory = Batches::memory(1 << 20).unwrap();
    let shared = batches.add_memory(&memory).unwrap();
    let id = batches.add_file(&file).unwrap();
    // The mount has its own by now.
    drop(file);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o000)).unwrap();
    let transfer = |at, offset, len| Transfer {
        file: id,
        memory: shared,
        at,
        offset,
        len,
    };
    memory.write_all_at(&[2; 5000], 0).unwrap();
    memory.write_all_at(&[3; 5000], 5000).unwrap();
    let writes = [
        transfer(0, 100, 5000),
        transfer(5000, 199_000, 5000),
        transfer(0, 0, 0),
    ];
    batches.write(7, &writes).unwrap();
    assert_eq!(finish(&mut batches), [Ok(5000), Ok(5000), Ok(0)]);
    assert!(batches.wait().unwrap().is_none());

    // Everyone in this mount sees it at once.
    let mut expected = vec![1; 204_000];
    expected[100..5100].fill(2);
    expected[199_000..].fill(3);
    assert_eq!(fs::metadata(&path).unwrap().len(), 204_000);
    assert!(fs::read(&path).unwrap() == expected);

    let reads = [
        transfer(10_000, 4000, 2000),
        transfer(20_000, 203_990, 100),
        transfer(30_000, 300_000, 100),
    ];
    batches.read(8, &reads).unwrap();
    // Other calls can come in between.
    batches.sync(id).unwrap();
    assert_eq!(finish(&mut batches), [Ok(2000), Ok(10), Ok(0)]);
    let mut found = vec![0; 2000];
    memory.read_exact_at(&mut found, 10_000).unwrap();
    assert!(found == expected[4000..6000]);
    memory.read_exact_at(&mut found[..12], 20_000).unwrap();
    assert_eq!(found[..12], [3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 0, 0]);

    // A program that takes its memory back hurts only itself.
    memory.set_len(0).unwrap();
    batches.write(9, &[transfer(0, 0, 100)]).unwrap();
    assert_eq!(finish(&mut batches), [Err(14)]);

    batches.remove_file(id).unwrap();
    batches.read(10, &[transfer(0, 0, 100)]).unwrap();
    assert_eq!(finish(&mut batches), [Err(9)]);
    assert_eq!(errno(batches.remove_file(id)), Some(9));

    // A connection does not hold up an unmount, and leaves no socket behind.
    cluster.unmount(mount);
    assert!(!socket.exists());
    assert!(batches.sync(id).is_err());
}

#[test]
fn a_descriptor_gives_only_its_own_rights() {
    let Some(cluster) = Cluster::new("rights") else {
        return;
    };
    let (socket, options) = with_socket(&cluster);
    // A socket that a killed process left behind.
    drop(std::os::unix::net::UnixListener::bind(&socket).unwrap());
    let mount = cluster.mount("m", options.clone());
    let path = mount.path().join("f");
    fs::write(&path, b"secret").unwrap();
    let mut batches = Batches::connect(&socket).unwrap();
    let memory = Batches::memory(1 << 20).unwrap();
    let shared = batches.add_memory(&memory).unwrap();

    let only_path = File::options()
        .read(true)
        .custom_flags(0o10_000_000)
        .open(&path)
        .unwrap();
    assert_eq!(errno(batches.add_file(&only_path)), Some(9));
    let directory = File::open(mount.path()).unwrap();
    assert_eq!(errno(batches.add_file(&directory)), Some(22));
    // They would keep the mount busy.
    drop((only_path, directory));
    let elsewhere = File::create(cluster.root.join("disk")).unwrap();
    assert_eq!(errno(batches.add_file(&elsewhere)), Some(18));
    assert_eq!(errno(batches.add_memory(&elsewhere)), Some(95));
    let only_read = format!("/proc/self/fd/{}", std::os::fd::AsRawFd::as_raw_fd(&memory));
    let only_read = File::open(only_read).unwrap();
    assert_eq!(errno(batches.add_memory(&only_read)), Some(13));

    let reader = batches.add_file(&File::open(&path).unwrap()).unwrap();
    let file = File::options().write(true).open(&path).unwrap();
    let writer = batches.add_file(&file).unwrap();
    drop(file);
    let transfer = |file, memory, at, len| Transfer {
        file,
        memory,
        at,
        offset: 0,
        len,
    };
    let each = [
        transfer(reader, shared, 0, 6),
        transfer(writer, shared, 0, 6),
        transfer(reader, 99, 0, 6),
        transfer(99, shared, 0, 6),
        transfer(reader, shared, 1 << 20, 1),
        transfer(reader, shared, u64::MAX, 2),
    ];
    batches.read(1, &each).unwrap();
    let expected = [Ok(6), Err(13), Err(9), Err(9), Err(14), Err(14)];
    assert_eq!(finish(&mut batches), expected);
    batches.write(2, &each).unwrap();
    let expected = [Err(13), Ok(6), Err(9), Err(9), Err(14), Err(14)];
    assert_eq!(finish(&mut batches), expected);
    batches
        .read(3, &[transfer(reader, shared, 0, 1 << 40)])
        .unwrap();
    assert_eq!(finish(&mut batches), [Err(90)]);
    let too_many = vec![each[0]; MAX_BATCH + 1];
    assert_eq!(errno(batches.read(4, &too_many)), Some(90));

    // This one never looks at its answers. It holds up only itself.
    let mut deaf = Batches::connect(&socket).unwrap();
    let shared = deaf.add_memory(&memory).unwrap();
    let file = deaf.add_file(&File::open(&path).unwrap()).unwrap();
    for tag in 0..100 {
        let batch = vec![transfer(file, shared, 0, 6); MAX_BATCH];
        deaf.read(tag, &batch).unwrap();
    }
    batches.read(5, &each[..1]).unwrap();
    assert_eq!(finish(&mut batches), [Ok(6)]);
    // The name is taken while someone listens there.
    let other = cluster.root.join("other");
    fs::create_dir(&other).unwrap();
    let entered = cluster.runtime.enter();
    assert!(Mount::new((cluster.client)(), &other, options).is_err());
    drop(entered);
    cluster.unmount(mount);
}

#[test]
fn random_batches_match_a_local_file() {
    let Some(cluster) = Cluster::new("random-batches") else {
        return;
    };
    let (socket, options) = with_socket(&cluster);
    let mount = cluster.mount("m", options);
    let work = |seed: u64| {
        let mut rng = Rng(seed);
        let path = mount.path().join(seed.to_string());
        let file = File::create_new(&path).unwrap();
        drop(file);
        let file = File::options().read(true).write(true).open(&path).unwrap();
        let mut batches = Batches::connect(&socket).unwrap();
        let memory = Batches::memory(4 << 20).unwrap();
        let shared = batches.add_memory(&memory).unwrap();
        let id = batches.add_file(&file).unwrap();
        let mut model = Vec::new();
        for round in 0..60 {
            // No two of a batch overlap, because their order is open.
            let count = 1 + rng.below(8);
            let mut transfers = Vec::new();
            for n in 0..count {
                transfers.push(Transfer {
                    file: id,
                    memory: shared,
                    at: n * 40_000 + rng.below(1000),
                    offset: n * 40_000 + rng.below(20_000),
                    len: rng.below(20_000),
                });
            }
            match rng.below(3) {
                0 => {
                    for transfer in &transfers {
                        let data = pattern(transfer.len as usize, rng.below(1 << 40) + 1);
                        memory.write_all_at(&data, transfer.at).unwrap();
                        let end = (transfer.offset + transfer.len) as usize;
                        if !data.is_empty() {
                            model.resize(model.len().max(end), 0);
                            model[transfer.offset as usize..end].copy_from_slice(&data);
                        }
                    }
                    batches.write(round, &transfers).unwrap();
                    let lengths: Vec<_> = transfers.iter().map(|t| Ok(t.len)).collect();
                    assert_eq!(finish(&mut batches), lengths, "seed {seed}");
                }
                1 => {
                    batches.read(round, &transfers).unwrap();
                    for (transfer, len) in transfers.iter().zip(finish(&mut batches)) {
                        let mut found = vec![0; len.unwrap() as usize];
                        memory.read_exact_at(&mut found, transfer.at).unwrap();
                        let start = model.len().min(transfer.offset as usize);
                        let end = model.len().min((transfer.offset + transfer.len) as usize);
                        assert!(found == model[start..end], "seed {seed}, round {round}");
                    }
                }
                _ => assert!(
                    fs::read(&path).unwrap() == model,
                    "seed {seed}, round {round}"
                ),
            }
        }
        drop(batches);
        assert!(fs::read(&path).unwrap() == model, "seed {seed}");
    };
    std::thread::scope(|scope| {
        for seed in 1..=8 {
            let work = &work;
            scope.spawn(move || work(seed));
        }
    });
    cluster.unmount(mount);
}
