# File client

`threefs_client::FsClient` opens files and manages names on a metadata service
(`MetaService`) and chunk storage (`FileStore`). Data never passes through the
metadata service.

| Part | Role |
| --- | --- |
| `FsClient` | Names, attributes, locks, opening files, session leases |
| `File` | Reads, writes, appends, truncation, sync and close of one open file |
| `RemoteMeta` | A metadata service over TCP, with reconnects and several servers |
| `StoredFiles` | The storage access that a metadata service needs |

## Guarantees

- A completed write is as durable as the storage below. Its own handle sees it
  at once. Other clients are sure to see it after a sync or close.
- `append` finds the end of the file itself. Appends of one handle never
  overlap. Appends of different handles can.
- A write that spans chunks is not atomic, as in DeepSeek's implementation.
- After a failed or cancelled write, the next sync takes the length from
  storage. No data stays hidden behind the end of the file.
- A metadata call is repeated for up to 60 s with the same request ID. A lost
  reply does not repeat its effect.
- An expired write session is opened again. If another client cut the file
  meanwhile, the length comes from storage.
- A file dropped without a close is settled at the next lease renewal, at most
  a third of the lease later.

## Costs

A read that finds all its bytes makes no metadata call. A read of a hole or of
the end of the file makes one, because only the current length tells them
apart. Writes make none until a sync. `sync_lazy` lets the service skip the
durable update while the file grows within its last chunk.

## Limits

- `ReplicatedStore` keeps data on three-way replicated chains, but only on
  chains that run in the client's own process. No speed was measured.
- An exact length costs a listing of all chunks of the file until storage can
  list backwards. Free space is not reported for replicated chains.
- Access times are not updated by reads.
- A cancelled `open` with write access, or one whose outcome stays unknown for
  60 s, can leave a session until the client stops. It delays the removal of an
  unlinked file.
- An expired session is opened with a new permission check. If the mode of the
  file changed to deny it, the next sync fails.
- If a client cuts a file to a length that hides another client's writes, and
  those were never synced, the file can keep that length with zeros.
- The metadata service trusts the user ID that the client sends.
