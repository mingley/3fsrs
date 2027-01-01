//! Upgrades a cluster of one build to another and takes it back, one process at a
//! time as in the operator's guide, while `steady_load` checks files through a
//! client of each build.
//!
//! ```sh
//! docker build -t threefs-trial-host deploy/trial
//! cargo build --release -p threefs-deploy --examples
//! target/release/examples/rolling_upgrade OLD NEW     # two `threefs` programs
//! ```
//!
//! Each host is a privileged container with systemd, the units of this directory,
//! certificates and its own address. Three are servers and two are clients. All
//! share one kernel and one disk, so this says nothing about real hosts.
//!
//! The commands of the operator come from NEW, which has to know
//! `mgmtd check MANAGERS SECONDS`. Both programs must run on Ubuntu 24.04. The
//! containers stay after a failure, so that you can look at them.

use std::fmt::Write as _;
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

const IMAGE: &str = "threefs-trial-host";
const NETWORK: &str = "threefs-trial";
const MANAGERS: &str = "10.77.0.11:7700,10.77.0.12:7700,10.77.0.13:7700";
const META: &str = "1=10.77.0.11:7900,2=10.77.0.12:7900,3=10.77.0.13:7900";
const SERVERS: [u32; 3] = [1, 2, 3];
/// The first starts with the old build and the second with the new one.
const CLIENTS: [u32; 2] = [4, 5];
const MOUNT: &str = "/mnt/3fs";
/// Seconds that a step may take until the cluster is whole again.
const PATIENCE: &str = "600";

type Result<T> = std::result::Result<T, String>;

/// Run a command to its end and return what it printed.
fn run(command: &mut Command, input: &str) -> Result<String> {
    let fail = |error: std::io::Error| error.to_string();
    command.stdin(Stdio::piped());
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn().map_err(fail)?;
    let mut stdin = child.stdin.take().expect("piped");
    stdin.write_all(input.as_bytes()).map_err(fail)?;
    drop(stdin);
    let output = child.wait_with_output().map_err(fail)?;
    let printed = String::from_utf8_lossy(&output.stdout).into_owned();
    if output.status.success() {
        return Ok(printed);
    }
    let errors = String::from_utf8_lossy(&output.stderr);
    Err(format!("{command:?} failed: {printed}{errors}"))
}

fn docker(args: &[&str]) -> Result<String> {
    run(Command::new("docker").args(args), "")
}

fn name(host: u32) -> String {
    format!("{NETWORK}-{host}")
}

/// Run a shell script on a host.
fn on(host: u32, script: &str) -> Result<String> {
    docker(&["exec", &name(host), "sh", "-ec", script])
}

fn copy(from: &Path, host: u32, to: &str) -> Result<()> {
    let from = from.to_str().ok_or("a path is not UTF-8")?;
    docker(&["cp", "-q", from, &format!("{}:{to}", name(host))]).map(drop)
}

/// Replace the values of some variables in an environment file.
fn configure(text: &str, values: &[(&str, String)]) -> String {
    let mut out = String::new();
    for line in text.lines() {
        let key = line.split_once('=').map(|(key, _)| key);
        match values.iter().find(|(name, _)| Some(*name) == key) {
            Some((name, value)) => writeln!(out, "{name}={value}"),
            None => writeln!(out, "{line}"),
        }
        .expect("writing to a string");
    }
    out
}

/// The number of the line that ends in `role`, as in `2=10.77.0.12:7900 primary`.
fn numbered(text: &str, role: &str) -> Option<u32> {
    let line = text.lines().find(|line| line.contains(role))?;
    line.split_once('=')?.0.trim().parse().ok()
}

/// All servers, with the one that leads at the end.
fn leader_last(leader: u32) -> Vec<u32> {
    let others = SERVERS.into_iter().filter(|host| *host != leader);
    others.chain([leader]).collect()
}

struct Trial {
    /// Certificates and configuration.
    dir: PathBuf,
    old: PathBuf,
    new: PathBuf,
    load: PathBuf,
    start: Instant,
}

impl Trial {
    fn say(&self, what: &str) {
        println!("{:4} s  {what}", self.start.elapsed().as_secs());
    }

    /// A command of the operator.
    fn admin(&self, args: &[&str], input: &str) -> Result<String> {
        let mut command = Command::new(&self.new);
        command.args(args).current_dir(&self.dir);
        command.env("THREEFS_CERTIFICATE_DIR", self.dir.join("admin"));
        run(&mut command, input)
    }

    fn healthy(&self) -> Result<()> {
        let check = ["mgmtd", "check", MANAGERS, PATIENCE];
        self.admin(&check, "").map(drop)
    }

    fn certificate(&self, role: &str, id: u32, to: &str) -> Result<()> {
        let id = id.to_string();
        let args = ["auth", "issue", "authority", role, &id, to];
        self.admin(&args, "").map(drop)
    }

    /// Start a host and install a build on it, as in the guide.
    fn host(&self, id: u32, build: &Path) -> Result<()> {
        let (ip, name) = (format!("10.77.0.1{id}"), name(id));
        docker(&[
            "run",
            "-d",
            "--privileged",
            "--cgroupns=private",
            "--hostname",
            &name,
            "--name",
            &name,
            "--network",
            NETWORK,
            "--ip",
            &ip,
            IMAGE,
        ])?;
        let source = Path::new(env!("CARGO_MANIFEST_DIR"));
        let etc = self.dir.join(format!("etc-{id}"));
        let certificates = etc.join("certificates");
        fs::create_dir_all(&certificates).map_err(|e| e.to_string())?;
        let targets =
            format!("\"{id}01=/srv/threefs/disk1/{id}01 {id}02=/srv/threefs/disk2/{id}02\"");
        let files = [
            ("cluster", vec![("MANAGERS", MANAGERS.to_owned())]),
            ("manager", vec![("LISTEN", format!("{ip}:7700"))]),
            (
                "storage",
                vec![
                    ("NODE", id.to_string()),
                    ("TARGETS", targets),
                    ("CLIENT", format!("{ip}:7800")),
                    ("PEER", format!("{ip}:7801")),
                ],
            ),
            (
                "meta",
                vec![("ID", id.to_string()), ("SERVERS", META.to_owned())],
            ),
            ("mount", vec![]),
        ];
        for (file, values) in files {
            let file = format!("{file}.env");
            let text = fs::read_to_string(source.join("etc/threefs").join(&file));
            let text = configure(&text.map_err(|e| e.to_string())?, &values);
            fs::write(etc.join(file), text).map_err(|e| e.to_string())?;
        }
        let roles: &[&str] = match SERVERS.contains(&id) {
            true => &["manager", "storage", "meta"],
            false => &["client"],
        };
        for role in roles {
            let to = certificates.join(role);
            self.certificate(role, id, to.to_str().ok_or("a path is not UTF-8")?)?;
        }
        on(id, "mkdir -p /etc/threefs /etc/sysusers.d /etc/tmpfiles.d")?;
        copy(&etc.join("."), id, "/etc/threefs")?;
        copy(&source.join("systemd/."), id, "/etc/systemd/system")?;
        copy(&source.join("sysusers.d/."), id, "/etc/sysusers.d")?;
        copy(&source.join("tmpfiles.d/."), id, "/etc/tmpfiles.d")?;
        copy(build, id, "/usr/local/bin/threefs")?;
        on(
            id,
            "for i in $(seq 100); do
               systemctl is-system-running | grep -qE 'running|degraded' && break
               sleep 0.2
             done
             systemd-sysusers
             systemd-tmpfiles --create threefs.conf
             chown -R threefs:threefs /etc/threefs/certificates
             chmod -R go= /etc/threefs/certificates/*
             systemctl daemon-reload",
        )?;
        Ok(())
    }

    fn create(&self) -> Result<()> {
        docker(&["network", "create", "--subnet", "10.77.0.0/24", NETWORK])?;
        self.admin(&["auth", "create", "authority"], "")?;
        self.certificate("admin", 1, "admin")?;
        for id in SERVERS {
            self.host(id, &self.old)?;
            let members = MANAGERS.split(',').zip(SERVERS);
            let members: Vec<_> = members.map(|(at, id)| format!("{id}={at}")).collect();
            let members = members.join(" ");
            on(
                id,
                &format!(
                    "sudo -u threefs threefs mgmtd format /var/lib/threefs/manager 77 {id} {members}
                     for d in 1 2; do
                       install -d -o threefs -g threefs /srv/threefs/disk$d
                       sudo -u threefs threefs storage format \\
                         /srv/threefs/disk$d/{id}0$d 77 {id}0$d --gib 3
                     done
                     systemctl enable -q --now threefs-manager"
                ),
            )?;
        }
        self.admin(&["mgmtd", "managers", MANAGERS], "")?;
        for id in SERVERS {
            on(id, "systemctl enable -q --now threefs-storage")?;
        }
        self.until("all disks to register", || {
            let show = self.admin(&["mgmtd", "show", MANAGERS], "")?;
            let show: serde_json::Value = serde_json::from_str(&show).map_err(|e| e.to_string())?;
            Ok(show["targets"]
                .as_object()
                .is_some_and(|all| all.len() == 6))
        })?;
        for command in [
            r#"{"SetChain":{"id":1,"targets":[101,201,301]}}"#,
            r#"{"SetChain":{"id":2,"targets":[202,302,102]}}"#,
            r#"{"SetTable":{"id":1,"chains":[1,2]}}"#,
        ] {
            self.admin(&["mgmtd", "send", MANAGERS], command)?;
        }
        let first = META.split(',').next().expect("not empty");
        self.admin(&["meta", "format", MANAGERS, first], "")?;
        for id in SERVERS {
            on(id, "systemctl enable -q --now threefs-meta")?;
        }
        self.metadata_complete()?;
        self.healthy()?;
        for (id, build) in CLIENTS.into_iter().zip([&self.old, &self.new]) {
            self.host(id, build)?;
            copy(&self.load, id, "/root/load")?;
            self.mount(id)?;
        }
        Ok(())
    }

    fn mount(&self, id: u32) -> Result<()> {
        // Without the last check, a load would test the directory below.
        let start = "systemctl restart threefs-mount@mnt-3fs";
        on(
            id,
            &format!("mkdir -p {MOUNT}; {start}; mountpoint -q {MOUNT}"),
        )
        .map(drop)
    }

    fn until(&self, what: &str, done: impl Fn() -> Result<bool>) -> Result<()> {
        let start = Instant::now();
        loop {
            let result = done();
            if result == Ok(true) {
                return Ok(());
            }
            if start.elapsed() > Duration::from_secs(60) {
                return Err(format!("waited a minute for {what}: {result:?}"));
            }
            sleep(Duration::from_millis(300));
        }
    }

    fn metadata_complete(&self) -> Result<()> {
        self.until("all metadata servers", || {
            let show = self.admin(&["meta", "show", MANAGERS], "")?;
            let there = |line: &&str| line.contains("primary") || line.contains("backup");
            Ok(show.lines().filter(there).count() == SERVERS.len())
        })
    }

    /// Restart a service, and make sure that it runs the installed program. For
    /// a moment, systemd's own program has the process.
    fn restart(&self, id: u32, service: &str) -> Result<()> {
        on(id, &format!("systemctl restart {service}"))?;
        let process = format!("$(systemctl show -p MainPID --value {service})");
        let same = format!("cmp /proc/{process}/exe /root/next");
        self.until("the new program to run", || on(id, &same).map(|_| true))
    }

    /// The steps of the guide.
    fn upgrade(&self, build: &Path) -> Result<()> {
        for id in SERVERS {
            copy(build, id, "/root/next")?;
        }
        let managers = self.admin(&["mgmtd", "managers", MANAGERS], "")?;
        let leader = numbered(&managers, "leader").ok_or("no manager leads")?;
        for id in leader_last(leader) {
            on(id, "install /root/next /usr/local/bin/threefs")?;
            self.restart(id, "threefs-manager")?;
            self.healthy()?;
        }
        self.say("managers done");
        for id in SERVERS {
            let start = Instant::now();
            self.restart(id, "threefs-storage")?;
            self.healthy()?;
            let took = start.elapsed().as_secs();
            self.say(&format!("storage server {id} done, settled after {took} s"));
        }
        let show = self.admin(&["meta", "show", MANAGERS], "")?;
        let primary = numbered(&show, "primary").ok_or("no metadata primary")?;
        for id in leader_last(primary) {
            self.restart(id, "threefs-meta")?;
            sleep(Duration::from_secs(2));
            self.metadata_complete()?;
        }
        self.say("metadata done");
        Ok(())
    }

    /// Upgrade under load, then compare all files without each storage server.
    fn step(&self, what: &str, build: &Path) -> Result<()> {
        self.say(what);
        let dir = |id| format!("{MOUNT}/{what}-{id}");
        for id in CLIENTS {
            let dir = dir(id);
            on(id, &format!("mkdir {dir}"))?;
            let load =
                format!("/root/load {dir} 3 > /root/{what}.log 2>&1; echo $? > /root/{what}");
            docker(&["exec", "-d", &name(id), "sh", "-c", &load])?;
        }
        sleep(Duration::from_secs(5));
        let result = self.upgrade(build);
        for id in CLIENTS {
            on(id, &format!("touch {}/stop", dir(id)))?;
        }
        let mut good = true;
        for id in CLIENTS {
            self.until("the load to end", || {
                on(id, &format!("test -s /root/{what}")).map(|_| true)
            })?;
            good &= on(id, &format!("cat /root/{what}"))?.trim() == "0";
            let log = on(
                id,
                &format!("head -20 /root/{what}.log; tail -1 /root/{what}.log"),
            )?;
            println!("client {id}:\n{log}");
        }
        result?;
        if !good {
            return Err("calls failed or returned wrong data, see above".into());
        }
        let list = format!("cd {MOUNT}; find . -type f ! -name stop -exec sha256sum {{}} +");
        let sums = on(CLIENTS[0], &list)?;
        if sums.is_empty() {
            return Err("the load left no files".into());
        }
        let file = self.dir.join("sums");
        fs::write(&file, &sums).map_err(|e| e.to_string())?;
        for id in CLIENTS {
            copy(&file, id, "/root/sums")?;
        }
        for id in SERVERS {
            on(id, "systemctl stop threefs-storage")?;
            self.compare(CLIENTS[1])?;
            on(id, "systemctl start threefs-storage")?;
            self.healthy()?;
        }
        let count = sums.lines().count();
        self.say(&format!(
            "{count} files are the same without any one storage server"
        ));
        Ok(())
    }

    fn compare(&self, client: u32) -> Result<()> {
        let check = "sha256sum --quiet -c /root/sums";
        let script = format!("echo 3 > /proc/sys/vm/drop_caches; cd {MOUNT}; {check}");
        on(client, &script).map(drop)
    }

    fn run(&self) -> Result<()> {
        self.create()?;
        self.say("the old build runs on three servers");
        self.step("upgrade", &self.new)?;
        self.step("back", &self.old)?;
        // Each client with the other build.
        for (id, build) in CLIENTS.into_iter().zip([&self.new, &self.old]) {
            copy(build, id, "/root/next")?;
            on(id, "install /root/next /usr/local/bin/threefs")?;
            self.mount(id)?;
            self.compare(id)?;
        }
        self.say("clients changed builds and read the same");
        Ok(())
    }
}

fn prepare() -> Result<Trial> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [old, new] = &args[..] else {
        return Err("Usage: rolling_upgrade OLD NEW".into());
    };
    let program = |path: &str| fs::canonicalize(path).map_err(|e| format!("{path}: {e}"));
    let (old, new) = (program(old)?, program(new)?);
    let this = std::env::current_exe().map_err(|e| e.to_string())?;
    let load = this.with_file_name("steady_load");
    if !load.exists() {
        return Err("build all examples first, steady_load is missing".into());
    }
    let dir = std::env::temp_dir().join(format!("{NETWORK}-{}", std::process::id()));
    fs::create_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let start = Instant::now();
    Ok(Trial {
        dir,
        old,
        new,
        load,
        start,
    })
}

fn main() -> ExitCode {
    let names = SERVERS.into_iter().chain(CLIENTS).map(name);
    let names: Vec<String> = names.collect();
    let remove = format!(
        "docker rm -f {}; docker network rm {NETWORK}",
        names.join(" ")
    );
    let result = prepare().and_then(|trial| trial.run());
    if let Err(error) = result {
        eprintln!("{error}\nTo remove what this trial started:\n{remove}");
        return ExitCode::FAILURE;
    }
    let mut containers = vec!["rm", "-f"];
    containers.extend(names.iter().map(String::as_str));
    let removed = docker(&containers).and_then(|_| docker(&["network", "rm", NETWORK]));
    if let Err(error) = removed {
        eprintln!("{error}");
    }
    println!("passed");
    ExitCode::SUCCESS
}
