# Compatibility between builds

Servers, managers and clients of neighbouring builds work together, in both
directions. That starts with 824d693, the first build with today's greeting. Earlier
ones cannot talk to it at all, see [Operations](OPERATIONS.md#upgrade).

- [What operators can rely on](#what-operators-can-rely-on)
- [How it works](#how-it-works)
- [Rules for developers](#rules-for-developers)
- [What was tried](#what-was-tried)

## What operators can rely on

- **Upgrade one process at a time, in any order.** The cluster keeps working. The
  order in [Operations](OPERATIONS.md#upgrade) is still the best one, because it
  asks for the most important things first.
- **New features wait.** What needs a new build at both ends either falls back to the
  old way or fails with `UNIMPLEMENTED` and the two numbers, before it has any
  effect. While a chain is mixed, servers of the older build get whole chunks where
  newer ones get patches, so small overwrites cost more until the upgrade is done.
- **Unsupported builds are refused at once.** The error names both numbers. Nothing
  else happens. Go through a build in between.
- **Going back** to the build before the upgrade is possible as long as that one
  can read the disks. A build that cannot says so when it starts, and changes nothing:

| Stored data | After an upgrade, can the previous build read it? |
|---|---|
| Metadata, and the metadata log on backups | Yes, by the rule for stored formats below |
| Chunk log, target record, saved routes | If its format version did not change. The version is in the first 8 bytes of each file. Release notes must name a change |
| Managers' log and snapshots | Yes, by the same rule. A build that finds something unknown there stops instead of ignoring it. Take an export first all the same |

- **Security does not depend on the number.** A process that claims to be old gets
  no right that it would not have otherwise.

## How it works

One number covers all services. It is in
[`protocol.rs`](../crates/threefs-proto/src/protocol.rs), with a table of what each
number added and the oldest one that is still supported.

**Connecting.** Each side sends its number and the lowest one that it accepts
([`hello.rs`](../crates/threefs-net/src/hello.rs)). Both then use the lower of
the two numbers. This costs a round trip for each new connection, and nothing for
each call. With certificates the exchange is inside TLS, so nobody in between can
change it, also if plain frames follow. The server's greeting differs from the
client's, so that two clients which the system connected to each other notice.

**Messages.** The first byte of a body is the protocol number whose format it has. A
sender uses the lowest one that can express the message. A message that does not
use anything new is therefore the same, byte for byte, as in the old build. A
reader knows from the number which fields follow, also inside lists and nested
structs. Fields need no lengths or tags for this, and a reader still refuses
missing or surplus bytes.

**Nothing is dropped in silence.** The header of every message says which number a
receiver needs. The sender's transport compares it with the peer's number and does
not send what the peer cannot understand. Servers check it again.

**Replication.** Each server of a chain looks only at its own successor. It sends a
patch if both know patches, and otherwise the chunk as it is on its disk. Order and
acknowledgements are the same either way, so recovery does not depend on the mix.

### Why not lengths and optional fields

With a length for each struct, old readers could skip what they do not know.
They would also skip a new condition on a write. The sender has to know the peer's
number anyway to prevent that, and then the lengths serve no purpose.

## Rules for developers

1. **Never change, move, reorder or remove** a field, variant, method or status code.
2. **Add** under the next number. Raise `protocol::CURRENT` once per release that
   changes anything, and add a line to the table:

   ```rust
   message! { RegisterTarget { disk: String, complete: bool = Hint 2, only_if: u64 = Must 3 } }
   choice! { ChunkChange { Put(data: Bytes) = 0, Append(data: Bytes) = 6 since 3 } }
   service!(StorageService, STORAGE, Storage { append = 30 since 3: Append -> Appended });
   ```

   - The default value of a new field must mean what older senders meant. If it says
     something about safety, the default has to be the careful answer.
   - `Hint`: a peer may act without it. Peers that do not know it do not get it.
   - `Must`: acting without it would be wrong, such as a condition. The call fails
     for older peers unless the field has its default value.
   - When in doubt, `Must`.
3. **Call with the peer's number** if the message has a `Hint`:
   `request.encode_request_for(transport.protocol(), id)`. Plain `encode_request`
   assumes a current peer, and the call fails for an older one.
4. **Have an old way**, or say in the release notes what does not work until the
   upgrade is complete. `UNIMPLEMENTED` from a call means that nothing happened.
5. **Replies** use the number of the caller, in `request.header.peer`. Check a `Must` in a
   reply before the request takes effect, because afterwards it is too late to
   fail. A cached reply is good only for callers with at least its number.
6. **A new status code** reads as `INTERNAL` in older builds. Where they should do
   something else, send them an old code.
7. **Stored data and opaque bytes** outlive the connection. This goes for inodes in
   the metadata log, JSON commands of managers, or anything inside a `Bytes`
   field, which the transport cannot check. First release a build that reads the
   new format, and write it one release later. For metadata that is
   `protocol::STORED`. For managers, [`log.jsonl`](../crates/threefs-mgmtd/tests/log.jsonl)
   has an example of every command and a test compares what they lead to, as
   two builds must come to the same result. A new field needs a default that is
   left out when written. Changing what an old command does needs a new command,
   also if it only fills in a new field of the managers' state. Before the first
   release this was not kept once: `EnableTarget` also records `enabled` since
   0380e4e, so stop all managers from before it, then start the new build. One that
   replays an old `EnableTarget` can still differ from one that has it in a snapshot,
   until that target is disabled and enabled again.
8. **Private storage methods** (96 to 119) relay bodies unread, so these never change.
   Add a method with a new number and set `needs` for it in `Request::packet`.
9. **Permissions never depend on a number.** The table of roles and methods is the
   same for all. If a new field makes a check stricter, treat requests without it
   as suspicious, or raise `OLDEST` first.
10. **Raise `OLDEST`** to drop an old way, at least one release after the number that
    replaced it. Stored formats stay readable longer than that.

### If a test about recorded messages fails

`crates/threefs-proto/tests/messages.txt` and
`crates/threefs-storage/tests/messages.txt` hold the bytes of every message for
each number. The samples come from the definitions, so a new message cannot be
forgotten.

- *"was … now …"*: the change breaks other builds. Undo it and add instead.
- *"not recorded"*: if you really added something under a new number, run the test
  once with `THREEFS_RECORD_MESSAGES=1`. This only appends. Commit the file.

Before the release that contains a number, you may still replace its lines. Never
change the others.

### Rehearse the other build

`Security::speaking(1)` makes a server or client act like a build of that number:
it announces the number, and neither sends nor accepts anything newer. It still
runs today's code, so it does not show bugs of the old one. Extend
[`rolling.rs`](../crates/threefs-storage/tests/rolling.rs) for each number.

## What was tried

| Test | Result |
|---|---|
| Chains of three in all 27 mixes of numbers 1 to 3, with single and concurrent writes, where each server missed one and caught up | All copies equal. Patches went exactly where both neighbours know them |
| Three managers and three storage servers, upgraded one at a time and then taken back, one server of three killed each time, while a client of each number wrote and checked its data | No lost write, all copies equal |
| A low number with certificates, in both protections | Same permissions |
| Two real programs, 824d693 and c4ca0dc, upgraded and taken back one process at a time under load | No failed call, no wrong data. Both have number 2, see [Operations](OPERATIONS.md#what-was-tried) |
| Two real programs with numbers 2 and 3, 824d693 and 7723f17, in the same way | No failed call, no wrong data |
