# Monitoring

Every `threefs` process that keeps running can show its numbers to
[Prometheus](https://prometheus.io): managers, storage and metadata servers,
both workers, and mounts. The code is in
[`threefs-net/src/metrics.rs`](../crates/threefs-net/src/metrics.rs) for RPCs
and the endpoint, and in
[`threefs-cli/src/metrics.rs`](../crates/threefs-cli/src/metrics.rs) for the
rest.

## Setting it up

The endpoint is off until `THREEFS_METRICS_ADDR` names a numeric address with a
port. A process that cannot use the address does not start.

```sh
THREEFS_METRICS_ADDR=127.0.0.1:9401 threefs storage run ...
curl http://127.0.0.1:9401/metrics
```

Without a certificate this is plain HTTP that anyone who can connect can read,
so it accepts only addresses on the loopback interface. With a
[certificate](SECURITY.md) it is HTTPS on any address, also if
`THREEFS_PROTECTION=handshake` leaves the RPCs unencrypted. The reader needs a
certificate of the same cluster, with the role `monitor` or `admin`. A `monitor`
can call nothing else.

```sh
threefs auth issue /safe/authority monitor 1 certs/monitor-1
```

```yaml
scrape_configs:
  - job_name: threefs-storage
    scheme: https
    tls_config:
      ca_file: certs/monitor-1/ca.pem
      cert_file: certs/monitor-1/cert.pem
      key_file: certs/monitor-1/key.pem
      server_name: storage.threefs.internal # ROLE.threefs.internal
    static_configs:
      - targets: [10.0.0.1:9401, 10.0.0.2:9401]
```

Use one job for each role, because `server_name` has to be that of the process.
[`monitoring/alerts.yml`](monitoring/alerts.yml) has alerts to start from.

## What there is

Each metric explains itself in its `# HELP` line. All counters start at zero
with the process.

| Prefix | Process | Content |
| --- | --- | --- |
| `threefs_rpc_server_` | all servers | Requests answered, by `service` and `method`: duration, in progress, bytes, errors by `code`, cancelled. Connections. |
| `threefs_rpc_client_` | all | The same for requests made to others, with the time to wait for a connection. This is where a slow peer shows. |
| `threefs_manager_` | managers | Whether it leads, its term, its commit index and the requests waiting for a commit |
| `threefs_cluster_` | the leading manager | Nodes, targets and chains by state, refused disks, routing version |
| `threefs_storage_target_` | storage | By `target`: chain version, what it serves, whether it waits for an operator, how often it returned, room, log size, damage, repairs, scrubs, tombstones |
| `threefs_meta_` | metadata | Role, position in the log, conflicts, memory and file sizes, and what the background cleanup removed |
| `threefs_ec_`, `threefs_gc_` | workers | By `pass`: results, time of the last complete one, and what it converted, repaired, evicted or removed |
| `process_`, `threefs_build_info` | all | CPU, memory, open files (Linux only), start time, version |

Some are easy to misread:

- **Chains.** `degraded` chains have at least two serving targets but not all,
  `single_copy` chains have one of several. Only the leader reports
  `threefs_cluster_`, so these metrics are missing while there is none. Alert on
  that separately.
- **Errors are part of normal work.** `NOT_FOUND`, `PRECONDITION_FAILED` and
  `VERSION_MISMATCH` are answers that clients expect. `INTERNAL` and
  `CHECKSUM_MISMATCH` are not.
- **Durations** include failed requests. Routing requests of the managers wait
  for a change on purpose. Buckets double from 1 µs to 16.8 s, so a quantile can
  be off by up to a factor of two.
- **Room** is what the engine was formatted with. If the file system below is
  smaller or shared, watch that as well. `full` takes both into account.
- **Metadata backups** are behind by the difference between the primary's
  `threefs_meta_applied_position` and theirs. Scrapes happen at different times,
  so a busy backup always seems a little behind. The positions, conflicts and
  sizes are missing while a server has no current copy.
- **Storage numbers** are up to half a second old. Room and log size are missing
  while the target is closed.

## Cost

Counting takes no locks. Each thread adds to its own numbers, and only a scrape
visits all of them. One call costs about 9 ns to count on each side, and the
server also reads the clock once more, which took 19 ns.

On RPCs as a whole, the share was measured on 2027-01-01 with the echo of
`rpc_bench` over loopback, on 4 virtual cores of an Intel Xeon at 2.60 GHz. One
process switched counting on and off every 1000 calls, so that both halves ran
the same program under the same conditions. That switch is not in the code.

| Echo | Time added, median | Middle half of the pairs | Pairs |
| --- | --- | --- | --- |
| 64 bytes, 32 at once, one thread | 1.13%, repeated 1.10% | -0.13% to 2.39% | 1000 |
| 64 bytes, one at a time, one thread | 0.75% | 0.29% to 1.22% | 400 |
| 4 KiB, 32 at once, 4 threads and connections | -0.10% | -3.54% to 3.29% | 1000 |

In each of these, one process is both the client and the server, so it counts
every call twice. Neither side alone was measured. These are the cheapest
possible requests. Any that touches data does more work and pays a smaller
share. To time the counting itself, run

```sh
cargo test --release -p threefs-net --lib cost_of_one_call -- --ignored --nocapture
```

## Not covered

- How far a storage replica that catches up is behind. A chain stays `degraded`
  or `single_copy` until its replica has caught up.
- Hit rates of caches, and the time of disk operations by themselves.
- Traces of single requests.
- The commands that end by themselves, such as `threefs fs`.
