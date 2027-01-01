# File metadata against DeepSeek's whole system

**On one machine the 3fsrs metadata service creates files 11 to 13 times as fast as
DeepSeek's service on FoundationDB, with one durable copy on each side, and answers
`stat` 8 times as fast. With three copies of our metadata against their one, it is
still 5 to 7 times as fast at creating files.** File data could not be compared:
DeepSeek's storage client refuses to work without RDMA hardware.

Both ran as real processes: managers, a metadata service, a storage server, and
FoundationDB 7.1.11 on their side. Their programs were built from the
[pinned revision](../upstream/3fs.lock.json) without any change to the source.
Their load came from their own `admin_cli meta-bench`, ours from
[`meta_net_load`](../crates/threefs-client/examples/meta_net_load.rs), which does
the same operations.

## Results

Operations per second, the median of three rounds that alternated between the
systems with fresh data each time. In parentheses is the median latency in µs,
where their tool prints it. Each worker waits for every reply and has its own
directory with 1000 files. At 3fsrs revision `7b211e7`.

| Operation | Workers | DeepSeek, one copy | 3fsrs, one copy | Ratio | 3fsrs, three copies |
| --- | ---: | ---: | ---: | ---: | ---: |
| Create a file | 16 | 3,884 | 44,500 | 11.5 | 20,809 |
| | 64 | 6,238 | 80,307 | 12.9 | 45,227 |
| Stat | 1 | 1,352 (705) | 22,908 (40) | 16.9 | 22,101 (42) |
| | 16 | 12,211 (1,278) | 102,936 (129) | 8.4 | 102,878 (122) |
| | 64 | 18,652 (3,408) | 157,068 (342) | 8.4 | 96,763 (516) |
| List 1000 files with attributes | 16 | 100 | 2,059 | 21 | 1,760 |
| | 64 | 86 | 2,342 | 27 | 1,917 |
| Create, sync and close | 1 | 133 (7,471) | 2,027 (468) | 15.2 | 985 (972) |
| | 16 | 1,382 (11,272) | 15,844 (953) | 11.5 | 6,857 (2,177) |
| | 64 | 2,487 (25,690) | 27,014 (2,232) | 10.9 | 15,234 (3,870) |
| Remove a file | 16 | 2,354 | 43,923 | 18.7 | 19,576 |
| | 64 | 3,712 | 61,115 | 16.5 | 36,811 |

Rounds differed by about 20% at most, except one of ours for listing with 64 workers,
which reached only 736 per second.

## Is it fair?

We looked for settings that help DeepSeek's side:

| Tried | Effect on DeepSeek's side |
| --- | --- |
| 256 workers, one run | Creates 5,618/s and stat 23,636/s. Ours: 91,605/s and 186,593/s |
| FoundationDB's `memory` engine, one run | At best 8,204 creates/s and 24,845 stats/s, both with 256 workers |
| FoundationDB in four processes | No faster on these four cores |

- Both sides have a change on disk before they reply. `strace` showed `fdatasync`
  calls under load in both, about 150 per second in FoundationDB and 2,700 in ours.
- Both use TCP and default settings, apart from addresses and a limit of open
  files. DeepSeek's service normally uses RDMA. That would shorten each call, but
  a create takes about 4 ms with 16 workers, far more than a round trip here.
- The metadata service and FoundationDB each used about one core. All processes
  of each system and its load shared four.
- `meta-bench` prints no rate for create, remove and list. We took the time of a
  whole run, less that of a run with one file per worker.
- Their list makes two calls for each page of 128 names, ours makes one.

What this does not show:

- **Scale.** FoundationDB spreads over many machines, and any number of DeepSeek's
  metadata servers can share it. 3fsrs has one primary. A large enough
  FoundationDB cluster will pass it.
- **More metadata than memory.** At this revision ours had to fit in memory. It no
  longer has to, but these runs say nothing about the speed of either side then.
- **Other hardware.** One virtual machine with 4 vCPUs (Intel Xeon, 2.1 GHz), 15 GiB
  of memory and ext4 on a virtual disk, Linux 6.18. All three copies of ours shared
  the same disk and processors.
- **Maturity.** DeepSeek's service and FoundationDB run in production. 3fsrs does not.

## Why file data is missing

DeepSeek's services talk over TCP if they are configured to, but the address of a
storage server must be an RDMA one (`StorageMessenger::selectAddresses`). With TCP
only, even `admin_cli create-target` ends with `StorageClient::NoRDMAInterface`.
This machine has no RDMA device, and its kernel has neither InfiniBand support nor
loadable modules, so software RDMA (`rdma_rxe`) is not possible either. Changing
their code to send data over TCP would measure a system that nobody runs.

A fair comparison of file data needs hosts with RDMA cards and NVMe disks, or at
least a kernel with `rdma_rxe`. Until then there is only the
[chunk engine](ENGINE_COMPARISON.md), which was compared on its own.

## Repeat it

1. Check out the pinned revision with all submodules into `$UPSTREAM/src`, and build
   `mgmtd_main`, `meta_main`, `storage_main` and `admin_cli` into `$UPSTREAM/build`:
   clang 18, `-DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF`. It took 70 minutes here.
2. Put `fdbserver` and `fdbcli` 7.1.11 into `$UPSTREAM/fdb`. Their checksums are in
   `cmake/FoundationDB.cmake`.
3. Without RDMA, compile [`noverbs.rs`](../bench/system/noverbs.rs) with
   `rustc -O --edition 2024 --crate-type cdylib` to `$UPSTREAM/shim/libnoverbs.so`.
   It is preloaded and lists one device that cannot be opened. Their programs skip
   it, but refuse to start without any.
4. Build 3fsrs: `cargo build --release -p threefs-cli` and
   `cargo build --release -p threefs-client --example meta_net_load`.
5. `UPSTREAM=... WORK=... bench/system/rounds.sh 3 1000 "1 16 64"`. Every round
   leaves its data in `WORK`, up to 9 GB for DeepSeek's side.
