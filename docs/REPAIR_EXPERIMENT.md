# Repair pages with pending writes

At 4,096 pending keys and 16 rows per page, the Rust chunk engine swept the
metadata in **187.8 µs** versus **7,674.0 µs** for a Rust control that filters
the full pending list on every page. With no pending writes the simpler
control won, taking **13.7 µs** versus **33.8 µs** for the engine at the same
page size. Both paths produced identical pages and cursors in all eight cases.

This tests the [ordered repair scan hypothesis](RESEARCH.md)
on a static index. It measures local metadata enumeration only. Upstream 3FS
(`690c46a99e692b3ed167db959214253db160feb0`) was the design reference.
No upstream code ran. The [comparative benchmark requirements](EVIDENCE.md)
still apply to any claim about DeepSeek's system.

## Results

Times are microseconds per complete sweep, computed as the median of six
batch means. Each batch contains 100 sweeps. Row counts include pending
overrides exactly once. Visits count pending candidates tested by the
control per sweep, calculated as pending keys × pages.

| Pending | Page limit | Rows | Pages | Control visits | Engine µs | Control µs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 16 | 1,024 | 64 | 0 | 33.8 | 13.7 |
| 0 | 128 | 1,024 | 8 | 0 | 23.4 | 9.7 |
| 128 | 16 | 1,120 | 70 | 8,960 | 51.0 | 109.8 |
| 128 | 128 | 1,120 | 9 | 1,152 | 30.6 | 92.1 |
| 1,024 | 16 | 1,792 | 112 | 114,688 | 100.2 | 924.9 |
| 1,024 | 128 | 1,792 | 14 | 14,336 | 58.9 | 304.0 |
| 4,096 | 16 | 4,096 | 256 | 1,048,576 | 187.8 | 7,674.0 |
| 4,096 | 128 | 4,096 | 32 | 131,072 | 133.8 | 2,330.6 |

With 4,096 pending keys, increasing the page size to 128 cuts the control's
visits by a factor of eight. Filtering is only part of its cost. The control
also sorts matching references and clones output rows. The engine seeks
into both ordered indexes once per page and merges until the next cursor.
It emits each pending row once per sweep, with additional tree seeks and
lookahead. We did not instrument individual tree comparisons.

The control uses contiguous vectors with no locks. The real engine pays for
the read lock, B-tree traversal and shared chunk handles. The control can
copy a committed slice directly when no pending rows match. These differences
make the zero-pending case informative. Before adding a fast path, measure
how often that case occurs in live repair and account for ordered-index
maintenance on writes.

## Reproduce

Run the [example](../crates/threefs-chunk/examples/repair_bench.rs) from the
repository root.

```sh
cargo run --locked --release -p threefs-chunk --example repair_bench
```

* The recorded build used an archive of
  `09cf3730e5f61870134e49f705316874a8e2dfa4` with just the example added
  (SHA-256 `8e1856c43cffc6d0f36c33bfdab4b524b6e3651849ff4c5a931093e33f86f255`).
  Rust and Cargo 1.100.1 used the release profile with thin LTO, one codegen
  unit and default features.
* The Linux 6.18.64 x86-64 KVM guest reported AMD EPYC 9V74, five virtual
  CPUs, a four-CPU quota and a 32 GiB memory limit. The process used one
  thread with no CPU pinning. The setup files used overlayfs with
  `rw,nosuid,nodev,relatime`. No NVMe or RDMA device was used directly.
* Setup durably writes 1,024 committed chunks at IDs `4i` and stages
  updates at IDs `1597i mod 4096` in checkpoints of 0, 128, 1,024 and
  4,096 cumulative writes. Each ID is a big-endian u16 after byte `0xf5`.
  A quarter of staged IDs replace committed entries in the scan. The rest
  introduce new keys. Three-byte payloads occupy eight-byte slots in 20
  groups of 256. Each write is read back with CRC32C and byte comparisons.
* Each row costs 20 logical bytes. The page budget is 320 or 2,560 bytes.
  The [engine](../crates/threefs-chunk/src/scan.rs) uses `sync_page`. The
  control binary-searches the committed vector at the cursor, bounds the
  candidate interval by the first extra committed ID, then filters all
  pending rows in insertion order. Merging gives precedence to pending
  rows. Both methods return owned metadata and the first unconsumed ID.
* Before each case, a complete untimed sweep checks both against a third,
  fully materialized overlay, including versions, positions, lengths,
  checksums, pending flags, row order, byte counts and every next cursor.
  Timing includes page construction and disposal. Timed sweeps check row
  totals and termination. The engine runs first on odd pairs, the control
  first on even pairs. No outliers were removed.

The sweeps share a warm process and one underlying dataset. Wall times can
include scheduling delays. These batch means cannot estimate individual request
tail latency. Measure concurrent mutations, lock hold times, network
transfer and actual time to rejoin before choosing production page budgets.

<details>
<summary>Raw paired runs</summary>

Times in the final two columns are wall nanoseconds for each entire batch.
Counts before the run number refer to one sweep.

```csv
pending,limit,rows,pages,control_pending_visits,run,sweeps,ordered_ns,control_ns
0,16,1024,64,0,1,100,3394874,1332718
0,16,1024,64,0,2,100,3373371,1276253
0,16,1024,64,0,3,100,3329635,1462773
0,16,1024,64,0,4,100,3410647,1226398
0,16,1024,64,0,5,100,3465480,1490405
0,16,1024,64,0,6,100,3362144,1398167
0,128,1024,8,0,1,100,4905670,993136
0,128,1024,8,0,2,100,2656962,893166
0,128,1024,8,0,3,100,2182528,1008950
0,128,1024,8,0,4,100,2252654,931934
0,128,1024,8,0,5,100,2189639,969350
0,128,1024,8,0,6,100,2419926,968389
128,16,1120,70,8960,1,100,14947115,13655860
128,16,1120,70,8960,2,100,5727438,10336120
128,16,1120,70,8960,3,100,3297957,9893974
128,16,1120,70,8960,4,100,5083157,8481636
128,16,1120,70,8960,5,100,5056487,13756021
128,16,1120,70,8960,6,100,5115816,11615787
128,128,1120,9,1152,1,100,5707497,11880637
128,128,1120,9,1152,2,100,7457403,10621029
128,128,1120,9,1152,3,100,3022413,7983185
128,128,1120,9,1152,4,100,2777884,7921893
128,128,1120,9,1152,5,100,2567668,10092101
128,128,1120,9,1152,6,100,3091657,8332912
1024,16,1792,112,114688,1,100,11568836,91031262
1024,16,1792,112,114688,2,100,8961028,88816817
1024,16,1792,112,114688,3,100,8336758,83486858
1024,16,1792,112,114688,4,100,12675524,114864763
1024,16,1792,112,114688,5,100,9560021,93951241
1024,16,1792,112,114688,6,100,10485264,104561743
1024,128,1792,14,14336,1,100,6183284,39981876
1024,128,1792,14,14336,2,100,5876462,29850755
1024,128,1792,14,14336,3,100,6003443,41028562
1024,128,1792,14,14336,4,100,5907739,29048817
1024,128,1792,14,14336,5,100,5880287,29490843
1024,128,1792,14,14336,6,100,5700627,30940697
4096,16,4096,256,1048576,1,100,21008275,804294613
4096,16,4096,256,1048576,2,100,17631149,1059778030
4096,16,4096,256,1048576,3,100,16807688,730498205
4096,16,4096,256,1048576,4,100,19377489,667309107
4096,16,4096,256,1048576,5,100,18862482,724065131
4096,16,4096,256,1048576,6,100,18702772,821907984
4096,128,4096,32,131072,1,100,13421547,211244312
4096,128,4096,32,131072,2,100,12511728,227637625
4096,128,4096,32,131072,3,100,13329979,225448102
4096,128,4096,32,131072,4,100,12791728,281828440
4096,128,4096,32,131072,5,100,15361554,238488988
4096,128,4096,32,131072,6,100,13968611,334437801
```

</details>
