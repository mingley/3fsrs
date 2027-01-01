# Replicated management

Three or five managers share the routing table. They agree on every change
through Raft, and the consensus leader is the management primary. Losing a
minority costs one election and no data.

## Why not a separate database

Upstream elects its primary with a lease in FoundationDB. By default the
[lease lasts 60 s and is renewed every 10 s][config], so a crashed primary can
block changes for up to a minute, and the database is a second cluster to run.
Here the log, the election and the lease are one mechanism in one process.

We considered existing crates. The `raft` crate had its last release in 2023
and seeds its timeouts from a global generator. `openraft` brings its own
asynchronous runtime layer. Both would weaken the rule that one seed replays
an entire run. The [core](../crates/threefs-mgmtd/src/consensus/core.rs) is
therefore our own, and takes messages and the time as arguments. It includes
pre-votes, a leader that resigns without a majority, single-member changes and
snapshots. The cost is that we have to test it as hard as its users would.

## Rules

- **Durability.** A manager answers only after its term, vote and entries are
  synced. Each sync appends one checksummed record. Damage before a valid
  record stops the manager. A failed write or sync also stops it.
- **Reads.** A leader answers from memory while it holds a lease, which counts
  from when it sent a request that a majority answered. It lasts three quarters
  of the election timeout. Members refuse votes for the full timeout after
  they heard a leader, and after a restart.
- **Storage nodes.** A heartbeat grants a serving lease for three quarters of
  the node timeout (7.5 of 10 s). The node counts from before it sent the
  heartbeat. The leader waits for the full timeout from when it arrived, gives
  no lease while an expiry is being committed, and after an election first
  gives every node a full interval. A node is thus never offline in any
  routing table while it may still serve.
- **Processes.** Registration returns an incarnation that fences earlier
  processes with the same ID. Another address is refused until the old lease
  has ended.
- **Lost disks.** A registration without a target that the node still serves is
  refused, as it may be a late copy or the earlier process may still run. A
  process that knows better first reports the target offline with the earlier
  incarnation. That is an ordinary heartbeat, which has no effect once anybody
  has registered or the chain has changed.
- **Disks.** Each target is bound to a random ID on its disk, and heartbeats
  record the newest chain version that is durable there. At registration the
  managers refuse a disk with another ID or an older version, and mark the
  target with a `fault`. If the previous process may still serve the target,
  the registration waits until its lease ends. A replacement is accepted after the
  target has left its chain and was removed.
- **Broken connections.** A heartbeat also lists chain members that the sender
  cannot reach. The leader picks one of the two targets and asks its server in
  the reply to stop it and report it offline. This never picks the last serving
  target. See [ARCHITECTURE.md](ARCHITECTURE.md).
- **Disabling.** A disabled node gets no further lease and goes offline when
  its last one ends. A disabled target stops counting once its node reports
  that it stopped. Its server then closes the directory, and opens it again when
  the target is enabled, also if the target had failed. The routing table keeps
  the version in which a target was last enabled. So the server brings back a
  failed target even if it was disabled and enabled between two heartbeats. A
  target that serves may not notice such a short change, so wait until it is
  offline before you touch its disk.
- **Chains.** A target must be offline before it can leave a chain, as it
  could otherwise answer reads from the old epoch.
- **Chain tables.** Files record the table version that placed them, so the
  routing table keeps every version, and a table cannot be deleted. A chain can
  be deleted only if no version of any table names it and all its targets are
  offline. A later chain with its ID continues its version numbers.
- **Commands.** The client attaches the routing version it expects, so a retry
  cannot apply a command twice. After an unknown outcome it reports
  `TimedOut` instead of guessing.

These guarantees need clocks whose rates differ by less than a quarter. Their
readings are never compared. Linux clocks include time in suspend. A virtual
machine that is paused without its clock advancing breaks this assumption.

## Shared configuration and clients

Configuration is versioned text per kind of process, and publishing one names
the version that it replaces. Heartbeat replies tell storage nodes the current
version of the kind `storage`. Clients get theirs when they extend their
session. The last 8 versions stay available. None of this changes the routing
version, so clients do not fetch the table again.

Client sessions live in the leader's memory, like upstream's, for 20 minutes
after the last contact. For two minutes after an election the list is marked
incomplete, so that nobody mistakes an unreported client for a dead one.

## Upgrades

[Compatibility](COMPATIBILITY.md) describes what builds promise each other.
Managers have one more rule, because all of them apply the same log. A
manager that finds a command, or a detail of one, that it does not know stops with
`VERSION_MISMATCH` instead of guessing, so it can never come to another state than
the rest. A release therefore only reads a new kind of command, and the next
one may write it. Commands from an administrator are checked in the same way, so
a misspelled field is an error.

After an import, chains on storage servers that do not say whether their disks are
complete wait for `AdoptStale`.

## Breaking real managers

[This test](../crates/threefs-cli/tests/manager_faults.rs) runs three manager
processes, each in its own network namespace and on its own 64 MiB disk. About 80
clients write, read, hold node leases and give up on requests after a random time
of up to 60 ms. Each round breaks one manager, or sometimes two, for 4 to 20
seconds: messages lost in one direction, a flapping network, a kill, a pause, or a
slow, stuck or full disk.

On 2027-01-01, 157 rounds passed on one machine with 4 virtual CPUs, mostly three
runs at a time. No confirmed change was lost, no read was outdated, and no node
went offline during its lease. All managers were up to date again after each
repair. When we put an earlier bug back, where a leader stopped committing after a
request had timed out, two of two runs found it within three rounds.

The first 124 rounds showed two needless delays, which are fixed. In the 33 rounds
since then, one broken manager stopped writes for 3.7 seconds at most, and the last
manager had caught up 2.8 seconds after a repair.

`ManagerClient::apply` starts over when the routing table changed in between. With
48 clients changing the table without a pause, it hardly ever got through.
Operators should not expect to make changes during such a storm.

The test does not cover power loss, damaged data, delayed packets or several
machines. It needs root, so it runs only by hand:
`cargo test -p threefs-cli --test manager_faults -- --ignored --nocapture`.

## Telling clients about a change

A change touches a few entries of the routing table, but every client needs it.
A client therefore keeps the last table and sends its version and checksum. The
manager compares that version with the current one and answers with the entries
that differ. It keeps up to 64 earlier tables, fewer in a very large cluster.
Followers keep them too, so a new leader can also answer this way. Anyone whose
version is too old, or whose checksum shows a table of other managers, gets the
whole table.

[This example](../crates/threefs-mgmtd/examples/crowd.rs) measures it with
three manager processes, 1,000 chains (416 KiB of JSON) and 3,000 clients with
their own connections, all asking at once after each of 6 changes. Everything
ran on one machine with 4 virtual CPUs. The ranges are from two runs each, in
which clients did not decode the reply:

| | Whole table | Changes only |
| --- | --- | --- |
| Sent for each change, with heartbeats | 196 MB | 1.1 MB |
| Slowest client has the reply | 168 to 192 ms | 25 to 29 ms |
| CPU time of the leader for each change | 73 to 77 ms | 35 to 37 ms |
| 99th percentile of heartbeats meanwhile | 122 to 124 ms | 7 ms |

With decoding, the 3,000 clients share those 4 CPUs, and the slowest was ready
after 1.9 s both before and after this change. Applying changes still copies
and validates the table, which costs a client about as much as decoding it.
This is around 2 ms for each client and change.

## Losing all managers

`threefs mgmtd export` writes everything that the managers know to a file, and
`import` gives it to newly formatted ones. An export is always outdated, so an
import moves every version number far ahead, keeps each exported version of a
chain table under its number, and lets no chain serve yet. Each disk records
the last chain version it took part in and whether it has every write up to
then. Once all targets of a chain have registered, a complete one with the
newest version becomes the authority and the others synchronize. If the newest
data is missing or incomplete, the chain waits for the operator, and
`threefs mgmtd check` says why. That command exits with 1 until every node, disk
and chain works.

A [test with real processes](../crates/threefs-cli/tests/cluster.rs) exports
right after the first write, kills servers and managers in turn, destroys all
managers and imports that first export. Every replica then holds every
acknowledged write. What was created after the export is unknown afterwards:
files that use a newer chain table version fail to open, and a disk that joined
a chain later and is also gone goes unnoticed. Export after each change of
chains or tables. The old managers must never run again.

## Leaders of other services

Managers also store who leads a group of other servers, with an epoch and the
members' addresses. A change must name the epoch after the current one, so of
two candidates only one wins, and a group of two can fail over without a
majority of its own. The leader answers reads under its lease. The metadata
servers are the intended user.

## Administrator secret

With a secret, managers demand proof of it for every command that changes
routing, managers, configuration or labels: an HMAC-SHA256 over the request and
a nonce that works once. Nodes must then be added before they can register. The
secret authenticates requests only. It does not hide them, prove who answered,
or protect heartbeats and consensus messages. [Certificates](SECURITY.md) do.
With them, these requests need an admin certificate, and the secret as well if
there is one. The certificate of a storage node also admits it, so without a
secret nobody has to add it first. All roles can read configurations, so keep
secrets out of them.

## Tests

The [simulation](../crates/threefs-mgmtd/tests/consensus.rs) runs managers and
storage nodes with drifting clocks, lost, delayed and reordered messages,
one-way partitions, crashes before and after a disk write, and membership
changes. After every event it checks for a second active leader, stale reads,
different content for one version, a node or target that goes offline during
its lease, and a rolled back disk that is used again. Registrations are also
delivered a second time up to three seconds later. 16,000 schedules passed on
2026-12-31. `THREEFS_SEEDS=16000 cargo test --release -p threefs-mgmtd --test consensus`
searches further than the default of 12 schedules.

To check the tests, we broke the code in twelve ways, such as a longer lease,
a vote that is not synced, or an old entry committed by counting copies. The
simulation found six. The other six need rare interleavings and have direct
tests, which found them all. Six more breaks in the rules for disks and
disabled nodes were each found by at least one test.

[Process tests](../crates/threefs-cli/tests/managers.rs) kill managers with
SIGKILL and replace one. [TCP tests](../crates/threefs-mgmtd/tests/cluster.rs)
check that storage nodes keep their leases through failovers and lose them
without a majority. No test ran on several machines or cut power to a disk.

## Measurements

`cargo run --release -p threefs-mgmtd --example failover -- DIRECTORY` on
2026-12-31, with three managers, their disks and all callers on one 4-vCPU
virtual machine, one run:

| Operation | Callers | Rate | Median | p99 |
| --- | ---: | ---: | ---: | ---: |
| Durable command on a majority | 1 | 1,049/s | 0.86 ms | 2.4 ms |
| Durable command on a majority | 16 | 8,222/s | 1.7 ms | 6.0 ms |
| Heartbeat with a lease | 16 | 114,493/s | 0.13 ms | 0.29 ms |
| Leader stopped until the next command commits | 1 | 15 rounds | 1.9 s | 2.6 s (max) |

The command here registers one of 16 nodes. Every change copies and validates
the whole table, so commands get slower as it grows. Upstream was not run. Its
60 s is a configured default, not a measurement.

## Not implemented

Followers do not answer routing reads, unlike in [upstream's service][service].
The leader spends so little on them that this was not needed for 3,000 clients.
A manager accepts up to 4,096 connections. Three managers were tested with
3,000 clients, each of which connects to all of them.

[config]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/mgmtd/service/MgmtdConfig.h#L12-L17
[service]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/fbs/mgmtd/MgmtdServiceDef.h
