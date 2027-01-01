# Certificates and permissions

A process of a cluster can prove who it is, refuse requests that its peer may
not make, and encrypt its traffic. This is off until every process gets a
certificate. Without one, a process believes everyone on its network. The code
is in [`threefs-net/src/auth.rs`](../crates/threefs-net/src/auth.rs).

## Setting it up

```sh
threefs auth create /safe/authority
threefs auth issue /safe/authority manager 1 certs/manager-1
threefs auth issue /safe/authority storage 1 certs/storage-1
threefs auth issue /safe/authority admin 1 certs/me
THREEFS_CERTIFICATE_DIR=certs/manager-1 threefs mgmtd run DIR LISTEN
THREEFS_CERTIFICATE_DIR=certs/me threefs mgmtd show MANAGERS
```

`threefs auth --help` covers renewal and revocation. The authority's `key.pem`
admits anyone in any role. Keep it off the servers. All processes switch at
once: a server with a certificate refuses callers without one, and the reverse.

## Design

**Handshake.** Both sides present an X.509 certificate in a TLS 1.3 handshake.
Its only names are `ID.ROLE.threefs.internal` and `ROLE.threefs.internal`. A
client demands the exact node when it knows the ID, and otherwise the role.
Standard verification does the rest. One authority serves one cluster, so a
certificate means nothing in another. Session resumption is off, because it
would skip the check of the certificate. Both sides also exchange their
[protocol number](COMPATIBILITY.md) inside TLS. It never affects permissions.

**Permissions.** [One table](../crates/threefs-net/src/auth/policy.rs) lists
who may call each method. What it does not list is refused, so a new method
stays closed until somebody decides. A request that names its sender must name
the node of the certificate: heartbeats, node registration, the metadata log,
votes and log entries between managers. A metadata server can make only itself
the primary.

| Role | May call |
| --- | --- |
| `manager` | Consensus, routing |
| `storage` | Registration and heartbeats as itself, replication, routing |
| `meta` | Metadata replication, files, chunks, its own group record, client sessions, routing |
| `worker` | Files, chunks, read times, workers, routing |
| `client` | Files, chunks, its session, routing |
| `admin` | Everything that changes the cluster, and all that a client or worker may |
| `monitor` | Nothing. It only reads [metrics](MONITORING.md), as `admin` can too |

"Routing" includes the manager list, group records and configuration. Every
role can read the configuration, so never put a secret there.

**Changes while running.** A process looks at its files every 30 seconds. It
then uses a renewed certificate for new connections, and checks the peer of
every open connection again. A connection ends when the peer's certificate has
expired, was revoked, or comes from an authority that `ca.pem` no longer lists.
A damaged file, or a certificate for another node, changes nothing and is
reported once. To move to another authority, list both in `ca.pem` everywhere,
renew all certificates, then remove the old one.

**Admin secret.** The managers' [older secret](MANAGEMENT.md#administrator-secret)
still works, as a second factor for administrative requests.

**Libraries.** [rustls](https://github.com/rustls/rustls) with
[Graviola](https://github.com/ctz/graviola) for the cryptography. Both build
with rustc alone, without C or an external assembler. `Cargo.lock` also names
`ring`, an optional dependency that no build uses. Graviola calls itself very
new and advises caution. It is a provider behind one line, so another can
replace it. It needs AES and AVX2 on x86-64, or the AES extensions on 64-bit
Arm. Elsewhere, opening a certificate fails.

## Cost

`rpc_bench` on loopback, 4 virtual CPUs of a Xeon with AVX-512, client and
server in one process, release build, medians of 3 runs. Thousands of calls per
second, where each call carries its bytes in both directions:

| Bytes, calls in flight, connections | No certificates | `handshake` | `encrypted` |
| --- | ---: | ---: | ---: |
| 0, 1, 1 | 184 | 181 | 137 |
| 4 KiB, 16, 1 | 326 | 322 | 196 |
| 64 KiB, 8, 1 | 34.2 | 36.8 | 21.1 |
| 1 MiB, 8, 1 | 1.83 | 1.82 | 0.89 |
| 1 MiB, 8, 4 | 3.96 | 3.51 | 2.02 |

Encryption roughly halves throughput here, where the processor is the limit and
nothing waits for a network or disk. Four connections still carried about
4 GB/s of payload, both directions added. That is why `handshake` exists: it
costs nothing per request, and its rows differ by no more than repeated runs do.
Connections without certificates are as fast as before this change: 353 against
355 hundred calls per second at 64 KiB, medians of 14 alternating runs. Losing
the leading manager interrupted commands for 1.5 to 1.9 s with encryption and
for 1.7 to 2.0 s without, medians of 8 to 10 failovers.

Not measured: separate machines, real network cards, kernel or card offload.

## Limits

- `handshake` protects the start of a connection only. Someone who can read or
  inject packets can still read data or take over a connection.
- A client certificate stands for a whole machine. Metadata servers believe the
  user IDs it sends, and storage serves it any chunk, without looking at file
  permissions. Do not give one to a machine whose administrator you do not trust.
- Storage nodes trust each other's replication requests, whatever the chain.
- A lost or late `crl.pem` is not noticed. Certificates that expire soon limit
  the damage.
- Strangers can hold connections for 10 seconds each, and so use up a server's
  connection limit. Use a firewall as well.

## Tests

[`threefs-net/tests/auth.rs`](../crates/threefs-net/tests/auth.rs) covers wrong
clusters, roles, nodes and protection, plain peers, recorded and damaged
traffic, renewal, revocation and careless files. The
[manager tests](../crates/threefs-mgmtd/tests/cluster.rs) try to act as another
node. The [process test](../crates/threefs-cli/tests/cluster.rs) runs three
managers and three storage servers with certificates, and kills a storage server
together with the leading manager under load.
