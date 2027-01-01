# Operator's guide

How to install 3fsrs, and how to keep it running. Files named here are in
[`deploy/`](../deploy). 3fsrs is young: read [What is missing](#what-is-missing)
before you trust it with data that you have nowhere else.

- [Plan](#plan) · [Install](#install) · [Everyday checks](#everyday-checks)
- [Grow the cluster](#grow-the-cluster) · [Replace a disk](#replace-a-disk) ·
  [Replace a host](#replace-a-host) · [Take a host out](#take-a-host-out)
- [Back up and restore](#back-up-and-restore) · [Upgrade](#upgrade) ·
  [Erasure coding](#erasure-coding) · [Containers](#containers)
- [What is missing](#what-is-missing) · [What was tried](#what-was-tried)

## Plan

| Process | How many | Port in the examples | Who connects |
| --- | --- | --- | --- |
| Manager | 3 or 5 | 7700 | Everyone |
| Metadata server | 3 | 7900 | Clients, workers, each other |
| Storage server | One per host, at least 3 | 7800 and 7801 | Clients to the first, storage servers to the second |
| Erasure-coding and collection workers | 1 of each that you need | none | |
| Metrics of each process, if turned on | | 9401 to 9406 | Prometheus |

One host can run a manager, a metadata server and a storage server.

- **Losing one of three.** Three managers and three metadata servers survive the
  loss of one. With two metadata servers, writes wait as soon as one is gone.
- **Memory.** A metadata server keeps metadata in memory up to half of what the machine
  has, and reads the rest from its disk, [more slowly](METADATA.md#more-metadata-than-memory).
  A file with a short name takes up to 550 bytes in memory and about 200 on disk. If
  other services share the machine, set a limit with `--memory MIB` in `OPTIONS` of
  `meta.env`.
- **Targets.** A target is a directory on one disk, and belongs to one chain. A
  chain keeps the same data on all its targets, each on another host. Several
  targets per disk let more hosts share the repair of a lost one. The targets of
  a chain should have the same size, as the smallest one limits it.
- **Addresses** are numeric. A storage server must keep its addresses. Managers
  and metadata servers are listed by address in every configuration.
- **Clocks** need no common time, but must run at about the same rate. Do not
  suspend virtual machines that run a manager, metadata or storage server.
- **Processors** need AES and AVX2, or the AES extensions of 64-bit Arm, for
  [certificates](SECURITY.md).

## Install

The example has three hosts, 10.0.0.1 to 10.0.0.3, which run everything, with two
disks each. `$M` stands for the list of managers:

```sh
M=10.0.0.1:7700,10.0.0.2:7700,10.0.0.3:7700
```

### 1. Build and copy

Build with the Rust version of `rust-toolchain.toml` on the oldest Linux
distribution you use, because the program links to its C library.

```sh
cargo build --release --locked -p threefs-cli --features fuse
cargo build --release --locked -p threefs-deploy
```

On every host, from a copy of `deploy/` and the program:

```sh
sudo install threefs /usr/local/bin/
sudo install -D -m 644 sysusers.d/threefs.conf /etc/sysusers.d/threefs.conf
sudo install -D -m 644 tmpfiles.d/threefs.conf /etc/tmpfiles.d/threefs.conf
sudo systemd-sysusers && sudo systemd-tmpfiles --create threefs.conf
sudo install -m 644 systemd/* /etc/systemd/system/
sudo install -m 644 etc/threefs/* /etc/threefs/
sudo systemctl daemon-reload
```

`threefs-deploy` is only needed where you administer the cluster.

Edit the files in `/etc/threefs`. `cluster.env` is the same everywhere. Comments
in each file explain it. Set `NODE`, `TARGETS`, `CLIENT` and `PEER` in
`storage.env`, `LISTEN` in `manager.env`, and `ID` and `SERVERS` in `meta.env`.

### 2. Certificates

Do this on a machine outside of the cluster. Whoever has the directory
`authority` can do anything, so keep it offline, with a copy.

```sh
threefs auth create authority
threefs auth issue authority admin 1 admin-1
for n in 1 2 3; do
  threefs auth issue authority manager $n host-$n/manager
  threefs auth issue authority storage $n host-$n/storage
  threefs auth issue authority meta $n host-$n/meta
done
threefs auth issue authority worker 1 host-1/worker
threefs auth issue authority client 1 host-1/client
```

The number must be that of the process: the manager's ID, `NODE` or `ID`. Copy
each directory to `/etc/threefs/certificates/` on its host, such as
`/etc/threefs/certificates/storage`, and let only the service read it:

```sh
sudo chown -R threefs:threefs /etc/threefs/certificates
sudo chmod -R go= /etc/threefs/certificates
```

Certificates last 365 days. An expired one stops its process from taking part. To
renew, issue into the same directory and copy the files again. Running processes
pick them up within 30 seconds. Write the date in your calendar.

Your own commands need the admin certificate:

```sh
export THREEFS_CERTIFICATE_DIR=$PWD/admin-1
```

To run without certificates on a network you trust, remove `THREEFS_PROTECTION` and
`THREEFS_CERTIFICATE_DIR` from all files, and add `--allow-remote` to `OPTIONS` in
`storage.env`. Then everyone on that network can read and delete everything.

### 3. Managers

On each host, with its own number in place of `1` after the cluster number 77:

```sh
sudo -u threefs threefs mgmtd format /var/lib/threefs/manager 77 1 \
  1=10.0.0.1:7700 2=10.0.0.2:7700 3=10.0.0.3:7700
sudo systemctl enable --now threefs-manager
```

`threefs mgmtd managers $M` shows a leader a few seconds after the second one
started. Format a manager once. Never format again for a number that was in use,
except after [losing all of them](#all-managers-are-lost).

### 4. Storage

Mount each disk below `/srv/threefs`, such as `/srv/threefs/disk1`. Then format every
target that `TARGETS` lists for the host:

```sh
sudo chown threefs:threefs /srv/threefs/disk1
sudo -u threefs threefs storage format /srv/threefs/disk1/101 77 101 --gib 3000
sudo systemctl enable --now threefs-storage
```

`--gib` cannot be changed later. Leave some percent of the disk free. When all
storage servers run, put their targets on chains:

```sh
threefs mgmtd show $M | threefs-deploy chains > commands
cat commands
while read -r line; do echo "$line" | threefs mgmtd send $M || break; done < commands
threefs mgmtd check $M      # healthy: 4 chains serve
```

`threefs-deploy` changes nothing itself. It keeps the replicas of a chain on
different hosts and spreads neighbours evenly. To keep them in different racks as
well, tag the nodes first and add `--spread=rack`:

```sh
echo '{"TagNode":{"id":1,"set":{"rack":"a"}}}' | threefs mgmtd send $M
```

### 5. Metadata

Once in the life of the cluster, name the server that starts first. Then start
all of them:

```sh
threefs meta format $M 1=10.0.0.1:7900
sudo systemctl enable --now threefs-meta      # on each host
threefs meta show $M                          # one primary and two backups
```

### 6. Workers and mounts

On one host, with a `worker` and a `client` certificate:

```sh
sudo systemctl enable --now threefs-gc@files threefs-trash
```

`threefs-gc@files` removes chunks that belong to no file. `threefs-trash` empties
the trash of users. For a cache or a BlobKV table, write `/etc/threefs/gc-NAME.env`
and start `threefs-gc@NAME`.

On each client, with a `client` certificate of its own number:

```sh
sudo mkdir -p /mnt/3fs
sudo systemctl enable --now threefs-mount@mnt-3fs
df -h /mnt/3fs
```

`systemd-escape --path /some/path` prints the name for another directory. The mount
returns by itself after a crash. Programs with open files there get errors.

### 7. Monitoring

Every service can serve [metrics](MONITORING.md) to Prometheus. Uncomment
`THREEFS_METRICS_ADDR` in its file, set the address of the host, and restart it. Each
process on a host needs its own port. A service does not start with an address that it
cannot use. Prometheus needs a certificate:

```sh
threefs auth issue authority monitor 1 monitor-1
```

[`prometheus.yml`](../deploy/prometheus/prometheus.yml) is an example to start from,
and uses these [alerts](monitoring/alerts.yml). `threefs-trash` has no metrics.

Keep an export now, see [Back up](#back-up-and-restore).

## Everyday checks

```sh
threefs mgmtd check $M       # nodes, disks and chains that need attention
threefs mgmtd managers $M    # the leader and all voters
threefs meta show $M         # the primary and the active backups
journalctl -u 'threefs-*' -p warning --since today
journalctl -u threefs-storage -n 20
```

With [Prometheus](#7-monitoring), alerts tell you most of this.

`check` prints `healthy` and exits with 0 when all is well. It exits with 1 if a node,
disk or chain does not work, and with 2 if it could not find out, so scripts can use
it. Right after a restart, let it wait with `check $M 300`. Spare targets are listed but are no problem. It does not know about managers and metadata servers. A missing line in
`meta show` is a server that does not take part. Storage servers log damaged
chunks, which they restore from another replica by themselves.

| What you see | What it means |
| --- | --- |
| `NodeId(3): offline` | The storage server of node 3 has not answered for ten seconds |
| `ChainId(7): 2 of 3 serve. TargetId(301) offline.` | The data is safe on two targets. Bring the third back or replace it |
| `ChainId(7): 2 of 3 serve. TargetId(301) Syncing.` | It is catching up. Wait before you stop another server |
| `0 of 3 serve. Needs TargetId(101), which was the last one.` | Writes reached only target 101 in the end. Start that server |
| `disk refused, Missing` | The server runs without a target that it used to have. Its log says why |
| `disk refused, OtherDisk` | A new disk is in place of the old one. See [Replace a disk](#replace-a-disk) |
| `disk refused, RolledBack` | The disk lost writes that it had confirmed. Replace it |
| `in no chain` | An unused target. See [Grow the cluster](#grow-the-cluster) |

If the last target of a chain is gone for good, `{"AdoptStale":{"chain":7,"target":201}}`
makes an older one serve. **Every write that only the lost target had is lost**, and
nothing tells you which. Use it only when that disk cannot be read any more.

## Grow the cluster

Install the new hosts up to the storage step, with new numbers for `NODE` and
targets. When `check` lists the new targets as `in no chain`:

```sh
threefs mgmtd show $M | threefs-deploy chains > commands
while read -r line; do echo "$line" | threefs mgmtd send $M || break; done < commands
threefs mgmtd export $M > export.json
```

The table now has the old and the new chains, and new files use both. Running
mounts and metadata servers follow without a restart. **Existing files stay where
they are.** Nothing rebalances them, so the old disks remain fuller. To move one
file, use `threefs fs migrate cluster:$M PATH 1 CHUNK_SIZE STRIPE_SIZE`.

New targets need as many hosts as a chain has replicas. If you add fewer hosts
than that, give new targets to existing hosts as well. A cluster with an
erasure-coding mapping needs [two more steps](#erasure-coding).

More metadata servers add read speed and safety, not write speed. See
[how to change the list](#the-metadata-server).

## Replace a disk

A server stops using a disk that fails or hangs, and the other replicas go on. In
the example, disk 1 of node 2 held target 201.

If the disk turns out to be good, for instance after you fixed a cable, the same
disk can go on without a restart. `sudo systemctl kill -s USR1 threefs-storage`
makes the server open all targets again that left, and they copy what they missed.
After a broken connection or a short hang this happens by itself. The log of the
server says which targets wait for you.

After a start the log can say `still being opened, returns by itself`. Then the disk
hangs, or it has a long log to read, which `iostat` can tell you. The other targets
serve already, and this one joins when it is ready. `USR1` cannot speed that up. If
the disk never answers, replace it, but restart the server before you mount another
one in its place. If the server does not even end then, because the kernel waits
for the disk, restart the machine.

Otherwise replace the disk:

1. Unmount or pull the old disk, and restart the server. It starts without the
   target and serves with its other disks. After a reboot with a dead disk this is
   already done. An empty directory in the place of the disk stays empty.

   ```sh
   sudo systemctl restart threefs-storage
   journalctl -u threefs-storage -n 20   # target 201: does not serve (... no formatted disk at ...)
   threefs mgmtd check $M      # TargetId(201) ... disk refused, Missing
   ```

   If the old disk has to stay where it is, take the target out of `TARGETS` in
   `storage.env` before the restart, and put it back in step 3. If it was only
   loose, mount it again and send `USR1` as above. Nothing else is needed.

2. Take it out of its chain:

   ```sh
   threefs mgmtd show $M | threefs-deploy remove 201 > commands
   while read -r line; do echo "$line" | threefs mgmtd send $M || break; done < commands
   ```

3. Mount the new disk, format the target with the same size as before, and let the
   server look for it. The number can be the same. A restart instead of `USR1`
   does the same.

   ```sh
   sudo chown threefs:threefs /srv/threefs/disk1
   sudo -u threefs threefs storage format /srv/threefs/disk1/201 77 201 --gib 3000
   sudo systemctl kill -s USR1 threefs-storage
   ```

4. Fill the chain again, and wait until `check` says `healthy`:

   ```sh
   threefs mgmtd show $M | threefs-deploy refill > commands
   while read -r line; do echo "$line" | threefs mgmtd send $M || break; done < commands
   ```

If a spare target exists elsewhere, do step 4 right after step 2. Keep the old disk
until the chain is complete.

## Replace a host

In the example, host 3 is lost, and host 4 at 10.0.0.4 takes over. Writes to its
chains stop for about ten seconds until the managers give up on it. After that
nothing is urgent, but a second loss would be.

### The storage server

Wait until `check` says `NodeId(3): offline`. Then:

```sh
threefs mgmtd show $M | threefs-deploy remove node:3 > commands
while read -r line; do echo "$line" | threefs mgmtd send $M || break; done < commands
```

Install storage on the new host as node 4 with new target numbers, and run
`threefs-deploy refill` as above. If the disks survived, move them to the new host
instead: keep `NODE=3`, the targets and the certificate, and set the new
addresses. The managers accept them once the old lease has ended. This variant was
not tried.

### The manager

Use a new number. Give no list to `format`:

```sh
sudo -u threefs threefs mgmtd format /var/lib/threefs/manager 77 4    # new host
sudo systemctl enable --now threefs-manager                          # new host
threefs mgmtd add $M 4=10.0.0.4:7700
threefs mgmtd promote $M 4=10.0.0.4:7700
threefs mgmtd remove $M 3
```

Then change `MANAGERS` in `cluster.env` on every machine, clients included. Running
processes find the new manager through the others, so a restart can wait. Do not
forget it: a process that starts with only dead addresses cannot find the cluster.

### The metadata server

The list of servers is fixed when a server starts. Use a new number, and change
`SERVERS` on all of them, without the lost one. Then, one at a time:

1. Restart the remaining backup. Wait until `threefs meta show $M` lists it again.
2. Start the new server. It is not listed yet.
3. Restart the primary. After some seconds, all three are listed.

Clients find the servers through the managers and need no change.

## Take a host out

To keep the full number of copies, add the new targets before you remove the old
ones. For a chain 1 on targets 101, 201 and 301, where 401 replaces 201:

```sh
echo '{"SetChain":{"id":1,"targets":[101,201,301,401]}}' | threefs mgmtd send $M
```

When `check` no longer mentions the chain, stop the storage server of target 201.
Wait for `NodeId(2): offline`, and remove the node as [above](#the-storage-server).

A chain that files have used cannot be deleted. So a cluster can move to other
hosts, but the number of its chains never shrinks.

To only restart a host for maintenance, stop `threefs-storage` first. It hands
over within a second or so, where a crash would stall writes for ten. Afterwards,
run `threefs mgmtd check $M 300` and go on to the next host when it succeeds.

## Back up and restore

Replicas do not protect against deleted files, mistakes or the loss of a site.

| What | How | How often |
| --- | --- | --- |
| Files | Copy them from a mount to another system with a backup program. There are no snapshots, so pause writers that need a consistent copy | As you need |
| The state of the managers | `threefs mgmtd export $M > export.json` | After every change of chains, tables, nodes or managers, and daily |
| Metadata | On a backup server, see below | Daily, or more often: what changed since is lost |
| `authority`, `/etc/threefs` | Copy to a safe place | After every change |
| The admin secret, if you use one | Likewise | Once |

Copy metadata from a server that is stopped. `threefs meta show $M` tells which one is
a backup. The others go on meanwhile:

```sh
sudo systemctl stop threefs-meta
sudo tar -C /var/lib/threefs -cf meta-$(date +%F).tar meta
sudo systemctl start threefs-meta
```

Copies of the disks of managers and storage servers are of no use. Old ones are
refused, and the export and the other replicas take their place.

### All managers are lost

If at least one of three is intact but has no majority, try to bring back the disk
of a second one first. Otherwise make sure that **no old manager ever runs again**.
Then format all managers as on the first day, with the same cluster number, the
current list and the current numbers. Start them, and import before anything else:

```sh
threefs mgmtd import $M < export.json
threefs mgmtd check $M
```

Leave storage servers running. They show what they have, and each chain goes on
with its newest complete copy within about 15 seconds. If a chain keeps waiting,
`check` says which disk it needs. See [the limits](MANAGEMENT.md#losing-all-managers)
of an old export. Afterwards `threefs meta show $M` must name the metadata primary.
If metadata servers refuse to start because the record is older than their data,
use [`threefs meta recover`](METADATA.md#when-the-managers-forget).

### All metadata servers are lost

First look for the newest copy. `sudo -u threefs threefs meta inspect /var/lib/threefs/meta`
on each stopped server prints an epoch and a position, and the greatest pair wins. A
server that fell behind is often newer than your backup. **Everything that changed
after that copy is lost.**

1. Stop `threefs-meta` on all hosts. If you use the backup, move what is left of
   `/var/lib/threefs/meta` aside on one host, and unpack the backup there. Here
   this is server 2:

   ```sh
   sudo tar -C /var/lib/threefs -xf meta-2027-01-01.tar
   ```

2. Make it the primary, on the same host and with the admin certificate. Without
   the flag, the command only says what it would give up.

   ```sh
   sudo THREEFS_CERTIFICATE_DIR=$PWD/admin-1 threefs meta recover $M \
     2=10.0.0.2:7900 /var/lib/threefs/meta --accept-loss
   ```

3. Start `threefs-meta` there, then on the others. They copy its state, also if they
   had a newer one. Wait until `threefs meta show $M` lists all.
4. Restart every mount. Until then they report errors or hang.

Files created after the copy are gone, and `threefs-gc@files` removes their chunks.
Files deleted after it return, but without their data if the storage servers have
already removed it, which starts five minutes after the deletion. See
[the details](METADATA.md#going-back-to-an-older-copy).

## Upgrade

Neighbouring versions work together, in both directions, so the cluster stays up.
See [Compatibility](COMPATIBILITY.md) for what you can rely on. There are no releases
or release notes yet, so look in the commits for changes of stored formats. Such a
change can keep you from going back.

Upgrade one host at a time in this order. After each restart,
`threefs mgmtd check $M 300` must succeed. The number lets it wait up to five
minutes until all was well for 12 seconds, because managers need up to 10 seconds to
notice that a server is gone. Without it, `check` can say `healthy` too early.

1. Take an export, and keep the old program.
2. **All managers**, the leader last:
   `sudo install threefs /usr/local/bin/ && sudo systemctl restart threefs-manager`.
3. **Storage servers**: the same with `threefs-storage`, and wait for `check $M 300`. It
   takes little longer than the 12 seconds, also while clients write. With a build
   from before 7723f17 on either side, catching up under load can take minutes.
4. **Metadata servers**: backups first, then the primary. Wait for `meta show` to
   list all of them in between.
5. Workers, then mounts. Restarting a mount fails for programs that use it.

`install` replaces the file, so services on a host that were not restarted go on
with the old program. But they start with the new one after a crash. Managers
therefore go first everywhere.

**Builds from before 824d693** cannot talk to later ones, in either direction. That
includes f0d9351 and the builds after it, although they have protocol numbers too:
the greeting of servers changed in 824d693. Commands of the other build then hang
without a message, or report `TCP peer disconnected`. For this one step, and if an
error says that a version is not supported: unmount everywhere, stop
workers, metadata servers, storage servers and managers in this order, install, and
start them in reverse.

**To go back**, do the same steps in the same order with the old program. Take an
export first, because an older manager may not be able to read what a newer one
wrote. This worked to 824d693 from c4ca0dc, b2a13ce and 7723f17, of which the last one
has a higher protocol number. Builds with different stored formats were not tried. Going
back to a build from before 824d693 needs the full stop above, and was not tried.

To see what an upgrade does to programs, run a load on a mount meanwhile. It changes
files, checks every byte, and reports failed and slow calls:

```sh
cargo run --release -p threefs-deploy --example steady_load -- /mnt/3fs/load 3
touch /mnt/3fs/load/stop        # from another shell, to end it
```

To rehearse these steps with two builds before you use them, in both directions, on
a machine of your own with Docker and about ten minutes:

```sh
docker build -t threefs-trial-host deploy/trial
cargo build --release -p threefs-deploy --examples
target/release/examples/rolling_upgrade OLD NEW     # paths of two threefs programs
```

## Erasure coding

[Erasure coding](ERASURE_CODING.md) turns cold data into stripes that take less
space. It needs a second chain table with chains of one target. For 4+2, on at
least six hosts with unused targets:

```sh
threefs mgmtd show $M | threefs-deploy chains --fragments=6 --table=2 > commands
```

Pass target numbers to leave others unused. After you sent the commands, connect
the tables and start the worker:

```sh
echo '{"CreateMapping":{"id":1,"cr":1,"ec":2,"cr_group_size":2,
  "encoding":{"k":4,"m":2,"word_size":8,"codec":"Cauchy"}}}' | threefs mgmtd send $M
sudo systemctl enable --now threefs-ec-worker
```

Each `cr_group_size` chains of table 1 share one group of `k + m` chains of table 2.
Both tables must have the same number of groups, or the managers refuse the mapping.

A mapping fixes both tables. To grow, send `{"DeleteMapping":1}`, add chains to both
tables in matching numbers, and create the mapping again. Stripes stay readable
meanwhile. A lost fragment chain has no other replica, so a lost host needs the
steps in [ERASURE_CODING.md](ERASURE_CODING.md#running-the-worker).
`threefs-deploy remove` refuses such targets.

## Containers

```sh
docker build -f deploy/container/Dockerfile -t threefs .
```

The image contains `threefs` and `threefs-deploy`, no shell, and runs as user 65532.
In production, run it with the host's network, the same arguments as in the units,
the disks as volumes that this user owns, and a time to stop of 60 seconds. Docker's
default security profile refuses io_uring. Storage then reads through ordinary threads,
which is slower for data that is not in memory.

[`compose.yaml`](../deploy/container/compose.yaml) starts a trial cluster on one
machine. It has no certificates, and all replicas are on one disk.

```sh
cd deploy/container
M=10.99.0.11:7700,10.99.0.12:7700,10.99.0.13:7700
run() { docker compose run --rm -T "$@"; }
docker compose build
for n in 1 2 3; do
  run manager-$n mgmtd format /data/manager 77 $n \
    1=10.99.0.11:7700 2=10.99.0.12:7700 3=10.99.0.13:7700
  run storage-$n storage format /data/${n}01 77 ${n}01 --gib 1
done
docker compose up -d manager-{1,2,3} storage-{1,2,3}
sleep 5
run cli mgmtd show $M | run --entrypoint threefs-deploy cli chains > commands
while read -r line; do echo "$line" | run cli mgmtd send $M; done < commands
run cli meta format $M 1=10.99.0.31:7900
docker compose up -d
echo hello | run cli fs write cluster:$M /greeting
run cli fs read cluster:$M /greeting
```

`docker compose down` keeps the data, and `docker compose down --volumes` deletes it.

## What is missing

- Snapshots of files, and a backup of metadata and data of the same moment.
- An upgrade between two real builds with different stored formats. See [Compatibility](COMPATIBILITY.md#what-was-tried) for what was tried.
- Starting a storage server while a disk hangs as it is opened. A missing or broken one
  does not matter.
- Rebalancing after growth, and removing chains that were in use.
- Adding a target that `TARGETS` did not list, without restarting its server.
- Changing the list of metadata servers without restarting them.
- Packages for distributions. Nothing is published, so you build it yourself.

## What was tried

On 2027-01-01, on one machine. Each host was a container with its own address, its
own systemd, these units, and certificates. All shared one kernel and one disk.
Real hosts, real power loss and real disk failures were not tried. During the first
six, a loop on a mount wrote and read back a small file, and reported mismatches
and writes over 0.5 seconds.

| Step | Result |
| --- | --- |
| Install with three hosts | Ready in 17 seconds |
| Disk emptied while in use, then replaced | No slow write, no mismatch |
| The steps under Replace a disk, with the build of f0d9351, without writes | Complete one second after the last step. |
| Full stop and upgrade of three hosts from b8c7780 to f0d9351 | All data readable, all chains healthy |
| Growth from three to six storage servers | New files used all chains |
| Loss of a host with one process of each kind | One write took 10.8 seconds. Replaced as above |
| Change of the metadata list | No slow write |
| Restart of all managers and five of six storage servers, one host at a time | No slow write |
| Mount process killed | Back within four seconds, data intact |
| Upgrade from 24becf2 to d90819f in the order above | Worked. Storage servers of the other version could not start meanwhile. [Protocol numbers](COMPATIBILITY.md) prevent this from now on |
| All managers lost, import of an export from before the last changes | All chains served within 15 seconds |
| Metadata of three lost servers restored from a backup, with d3a45ea | Files from before the backup intact, later changes gone, new writes accepted |
| The same while two servers still had newer metadata | They took over the older state |
| Erasure-coding tables and mapping, and their growth | Accepted. No data was striped in this trial |
| The commands under Containers, without certificates | A cluster that stores and returns a file in 13 seconds, after the build |
| Metrics of all services except mounts, read by Prometheus with the example configuration | All five answered |
| A fourth replica before one is removed, without certificates | Data intact |
| Upgrade from 824d693 to c4ca0dc in the order above and back again, with a client of each build running `steady_load` | 56,038 calls, none failed, no wrong data, the slowest 0.52 seconds. All files were the same with any one storage server stopped. Storage servers took up to 54 seconds each to catch up |
| The same from 824d693 to b2a13ce and back with `rolling_upgrade` | 93,530 calls, none failed, no wrong data, none over 0.5 seconds. The cluster had settled 15 to 63 seconds after each restart of a storage server |
| The same from 824d693 to 7723f17 and back, protocol numbers 2 and 3 | 55,919 calls, none failed, no wrong data, none over 0.5 seconds. Settled after 12 seconds on the way up and 17 to 24 on the way back |
| The same with 7723f17 as both builds | Settled 12 to 13 seconds after each restart of a storage server, under about 280 file calls per second |
