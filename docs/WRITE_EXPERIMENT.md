# What a full overwrite needs from the chain

A 512 KiB write at offset zero can replace every byte of the old value.
It still needs the old version and the outcomes of other writers' requests.
Losing a receipt can turn a retry into a second update. With one receipt,
the head's reply now takes **84 bytes**. Returning the old data as well
took 524,372 bytes. This is a measurement of one reply on the Rust protocol.

For 32 serial 512 KiB writes the median time in this run fell from 710 ms
to 604 ms. Four concurrent 4 KiB streams took 199 ms, up from 186 ms.
Workload and host noise matter. The byte counts are more reliable than the
timings. All three builds are Rust revisions. There is no matched upstream
performance result.

## Separate forwarding from the overwrite decision

* **[A, coordinator][a].** Query the head, send the next image three times
  from the coordinator, then send two commit RPCs in reverse order.
* **[B, peers][b].** Query the head and send one image to it. The head and
  middle each stage and forward it. The tail publishes. Each predecessor
  commits after checking its successor's reply. This redistributes traffic.
  The same three full images still cross TCP.
* **[C, peers and compact replies][c].** Also send the planned length on a
  write starting at offset zero. Under the key lock, a clean head can omit
  fully covered data. Preserve the original header including the logical
  length, and all receipts. The coordinator checks coverage again against
  the actual write. A pending head sends the full view for replay. A shorter
  write needs the suffix and takes the full path as well.

These decisions follow the [chain protocol][craq]. The pinned [3FS
implementation][upstream] already persists locally, forwards, checks
successor results and commits. It supports batches, conditions and a
different update protocol. Its behavior gives us no estimate of the cost
of sending prior values in this Rust design.

### Accounting for a single successful update

Let D be both the previous and new logical byte count. Use one-byte keys
and one existing receipt, as in the timed runs. Count application payload
in both directions. Exclude frame headers, kernel traffic and disk I/O.
The following values follow from the [codec][wire] for an uncompressed
overwrite without retries.

| Build | Coordinator RPCs | Total RPCs | Coordinator bytes | All links combined |
|---|---:|---:|---:|---:|
| A | 6 | 6 | 4D + 415 | 4D + 415 |
| B | 2 | 4 | 2D + 191 | 4D + 381 |
| C | 2 | 4 | D + 195 | 3D + 385 |

The head query takes 12 bytes in A and B, 16 in C. The reply has two tag
bytes, eight bytes of version and image length, a 12-byte value header
and one 62-byte receipt. A and B also return D data bytes. Each image
request takes D + 94 bytes and receives one byte back. A's two commits each
take 16 bytes plus a one-byte reply. Add 128 bytes of RPC headers per call.
A partial overwrite starting at zero spends the four extra query bytes
without getting the saving. All builds still read the old image at the
head on a cache miss and write the full new record at every replica.

The [integration test][test] counts responses on the coordinator-driven
simulator using real stores. It checks 84 bytes with one receipt and 146
with two. A write one byte short receives 524,434 bytes with two receipts
and preserves the last byte. The test also loses a tail reply and retries
with both correct and conflicting inputs. Unit tests compare the new path
with ordinary full-image application for all 1 to 256 receipt counts.

## Local wall times

| Value | Keys | Build | Wall ms | Logical IOPS | GiB/s | p50 ms | p95 ms | p99 = max ms |
|---|---:|:---:|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | A | 319.958 | 100.04 | 0.000382 | 9.464 | 15.548 | 18.375 |
| 4 KiB | 1 | B | 277.437 | 115.37 | 0.000440 | 8.258 | 12.584 | 12.872 |
| 4 KiB | 1 | C | 303.222 | 106.28 | 0.000405 | 9.295 | 15.477 | 17.601 |
| 4 KiB | 4 | A | 185.580 | 172.52 | 0.000658 | 19.402 | 26.781 | 27.564 |
| 4 KiB | 4 | B | 177.191 | 180.80 | 0.000690 | 18.093 | 31.100 | 32.448 |
| 4 KiB | 4 | C | 198.506 | 162.15 | 0.000619 | 19.575 | 35.062 | 36.203 |
| 512 KiB | 1 | A | 710.426 | 45.08 | 0.022010 | 20.570 | 33.452 | 56.340 |
| 512 KiB | 1 | B | 694.694 | 46.19 | 0.022553 | 19.659 | 34.894 | 40.552 |
| 512 KiB | 1 | C | 603.543 | 53.02 | 0.025889 | 17.886 | 25.405 | 27.163 |
| 512 KiB | 4 | A | 448.946 | 71.30 | 0.034813 | 47.616 | 66.936 | 67.801 |
| 512 KiB | 4 | B | 430.763 | 74.33 | 0.036296 | 44.560 | 75.927 | 79.959 |
| 512 KiB | 4 | C | 434.728 | 73.64 | 0.035956 | 45.648 | 71.628 | 74.300 |

Each cell is the median of six process-level results. Logical IOPS =
32 / timed seconds. GiB/s counts the same 32 logical writes, once each.
The rates are medians of rates, so reciprocals of median times can differ.
Latency percentiles are nearest ranks per process. With only 32 writes,
p99 is the maximum. This sample is too small to estimate rare stalls.

C finished the serial 512 KiB case ahead of A in five of six blocks. With
four keys of that size, C finished ahead of A in five blocks and ahead of B
in two. With four 4 KiB keys, C beat A in three blocks and its median p95
increased. The six blocks do not establish a general latency improvement.
An earlier two-build pilot even showed *slower* serial large writes after
forwarding alone. To understand the variation, repeat under controlled
offered load on dedicated hardware and separate sync time, socket queue
delay and CPU time. Avoid picking a size threshold from these six runs.

## Method

The [benchmark][bench] opens a fresh three-store local chain per case.
Two Tokio worker threads drive private TCP loopback connections. One
writer per key submits a full replacement at a time, using a fixed channel
per lane and monotonic sequence numbers. Each process runs four cases in
the order shown above with eight warmup writes and 32 timed writes each.
Width four runs eight timed waves. The clock covers update calls including
checksums and durable log operations. Payload generation, startup, warmup,
checks of every version, reads of every replica after each wave and a
final physical scrub are outside the clock. Those reads warm the next
wave. All 2,304 timed writes across 18 processes passed validation.

Rust 1.100.1, release, thin LTO, one codegen unit, default features. Linux
6.18.64 guest, Intel Xeon Platinum 8573C, five visible CPUs, four CPUs of
quota, 32 GiB memory, overlayfs mounted rw with relatime. Shared host, no
CPU pinning, no dedicated NVMe or RDMA fabric. Each replica uses the same
local filesystem. These closed-loop timings exclude network congestion,
multi-host failures, queueing at an imposed arrival rate and large working
sets. The upstream reference was read as source only.

### Reproduce in Bash

Use a fresh archive for each revision and every permutation of their order.
The executable creates and removes its own cluster under the archived
checkout. Keep the CSV files under the ignored artifacts directory.

```bash
set -euo pipefail
mkdir -p artifacts
work=$(mktemp -d "$PWD/artifacts/write.XXXXXXXX")
A=1ddd6bfdd7a8a6a989349644603568b80fd09ae2
B=6b207952dfcc0129a92419d9cf734f542ee2444d
C=3cfcf49ff4b1ed96d3ccd240d90fd99a703ebe8f
for tag in A B C; do
  mkdir "$work/$tag"
  git archive "${!tag}" | tar -xf - -C "$work/$tag"
  (cd "$work/$tag" && cargo build --release --locked -p threefs-storage --example chain_write)
done
n=0
for order in 'A B C' 'B C A' 'C A B' 'C B A' 'B A C' 'A C B'; do
  n=$((n+1))
  for tag in $order; do
    "$work/$tag/target/release/examples/chain_write" > "$work/$n-$tag.csv"
  done
done
echo "$work"
```

<details>
<summary>Raw measurements in nanoseconds, grouped by case and build</summary>

```csv
value_B,keys,build,block,update_wall_ns,p50_ns,p95_ns,max_ns
4096,1,A,1,408332285,11052768,22431518,43260967
4096,1,A,2,304130339,9063040,14747445,17732835
4096,1,A,3,476421532,11403704,33016284,96020617
4096,1,A,4,314691102,9556116,15220783,15436454
4096,1,A,5,311575465,8968243,13988061,15257736
4096,1,A,6,325225840,9371256,15874886,19016498
4096,1,B,1,306700208,8973402,13402129,13444900
4096,1,B,2,244931537,7560100,13125493,13393978
4096,1,B,3,273379917,8488147,11879376,12199945
4096,1,B,4,212155525,6140224,10826584,11296085
4096,1,B,5,281494964,8516651,12041588,12349354
4096,1,B,6,291460872,8027819,13824308,25402598
4096,1,C,1,277735406,8740775,11193248,16986546
4096,1,C,2,256851045,7221667,15119822,18216207
4096,1,C,3,354307288,9849009,22419431,25627834
4096,1,C,4,456187701,12886301,24860480,25875857
4096,1,C,5,328709295,9948392,15834883,15869059
4096,1,C,6,274500432,7997537,14947951,15300272
4096,4,A,1,231787813,23776523,49378330,52393631
4096,4,A,2,193871749,21473866,26714321,26907957
4096,4,A,3,181330948,18596227,26848451,27895303
4096,4,A,4,164658400,16089887,23548207,29952381
4096,4,A,5,167392331,17963433,25767623,26506674
4096,4,A,6,189828740,20208651,27148616,27233636
4096,4,B,1,183184263,17973910,32213663,33846884
4096,4,B,2,171198278,16927206,35426267,36868240
4096,4,B,3,227742881,24299455,39145489,41572906
4096,4,B,4,151335942,15830196,24471174,25057257
4096,4,B,5,166243269,18211215,23183779,24937701
4096,4,B,6,188952341,20320825,29985915,31049001
4096,4,C,1,173810630,17686124,25875687,27238614
4096,4,C,2,164609316,17580612,25726333,28280376
4096,4,C,3,253547495,26945548,39707950,43818665
4096,4,C,4,226682459,22543222,36264607,40226518
4096,4,C,5,213695712,21464438,34622953,35893593
4096,4,C,6,183316953,17000623,35501760,36513131
524288,1,A,1,691155863,21214319,26819343,30474598
524288,1,A,2,736050249,20408854,45121746,82964361
524288,1,A,3,665870550,19696873,32879252,44206281
524288,1,A,4,759818773,21278881,34024325,81509122
524288,1,A,5,678785802,19442818,28296846,54162645
524288,1,A,6,729696199,20731567,42689515,58517051
524288,1,B,1,658411469,19062773,27781289,33070860
524288,1,B,2,802903832,20310399,59662809,80837295
524288,1,B,3,730975583,19993662,42085603,67050899
524288,1,B,4,607031025,17955174,24432473,26415632
524288,1,B,5,743619435,20643105,42007535,44275113
524288,1,B,6,646549826,19324443,25506586,36827992
524288,1,C,1,582319150,16931366,24734171,27513086
524288,1,C,2,604160263,18147753,23362701,25666141
524288,1,C,3,921346105,26446526,40972760,70543357
524288,1,C,4,619156275,17784764,35820684,43806213
524288,1,C,5,593552541,17588431,24419088,24777408
524288,1,C,6,602926199,17988129,26074895,26813866
524288,4,A,1,396822676,46109839,51769795,56523736
524288,4,A,2,456369672,47649332,67641349,67757452
524288,4,A,3,472497357,49270112,74434683,75862403
524288,4,A,4,436772058,47582794,66231108,67844615
524288,4,A,5,441523195,50336866,63873365,64405445
524288,4,A,6,471996024,47148963,82490404,83715707
524288,4,B,1,406107068,44788537,57067325,60129654
524288,4,B,2,403956619,43186384,62851949,65784726
524288,4,B,3,441666862,46214125,75990608,79190870
524288,4,B,4,500672310,44331497,122261100,127128105
524288,4,B,5,457153850,48383457,75863961,80726417
524288,4,B,6,419860089,39903872,91482159,93699894
524288,4,C,1,443219886,45364201,74442126,77568327
524288,4,C,2,426235720,45932476,66840638,72455229
524288,4,C,3,469240037,47626500,75378425,75831044
524288,4,C,4,383338285,39948020,52034662,55845388
524288,4,C,5,424741048,43915772,71534790,73256002
524288,4,C,6,449488070,48067684,71722165,75344039
```

</details>

[a]: https://github.com/mingley/3fsrs/tree/1ddd6bfdd7a8a6a989349644603568b80fd09ae2
[b]: https://github.com/mingley/3fsrs/tree/6b207952dfcc0129a92419d9cf734f542ee2444d
[c]: https://github.com/mingley/3fsrs/tree/3cfcf49ff4b1ed96d3ccd240d90fd99a703ebe8f
[bench]: ../crates/threefs-storage/examples/chain_write.rs
[test]: ../crates/threefs-storage/tests/overwrite.rs
[wire]: ../crates/threefs-storage/src/wire.rs
[craq]: https://www.cs.princeton.edu/~mfreed/docs/craq-usenix09.pdf
[upstream]: https://github.com/deepseek-ai/3FS/blob/690c46a99e692b3ed167db959214253db160feb0/src/storage/service/StorageOperator.cc#L1866-L1988
