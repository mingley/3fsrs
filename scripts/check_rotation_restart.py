#!/usr/bin/env python3
"""Interrupt local role changes and verify the root decision on restart.

Run after cargo build --locked --release -p threefs-cli on Linux or macOS.
Only child processes created here receive SIGKILL. The kernel stays alive,
so this checks process failure and replay, not power loss.
"""

from __future__ import annotations

import pathlib
import signal
import subprocess
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
CLI = ROOT / "target" / "release" / "threefs"
NODES = (1, 2, 3)
ROUNDS = 4


def route(epoch: int) -> bytes:
    offset = (epoch - 1) % len(NODES)
    head, middle, tail = NODES[offset:] + NODES[:offset]
    return f"epoch={epoch} head={head} middle={middle} tail={tail}\n".encode()


def check(store: pathlib.Path) -> None:
    authority = store / "chain.route"
    triggers = {"prepare": None, "decision": authority}
    for node in NODES:
        triggers[f"member-{node}"] = store / str(node) / "member.route"

    def command(op: str, *args: object) -> list[str]:
        return [str(CLI), "storage", op, str(store), *map(str, args)]

    def expect(args: list[str], output: bytes, data: bytes = b"") -> None:
        actual = subprocess.check_output(args, input=data, timeout=15)
        if actual != output:
            raise RuntimeError(f"unexpected result from {args[2:]}")

    def interrupt(epoch: int, trigger: str) -> tuple[bool, int]:
        before = {p: p.read_bytes() for p in triggers.values() if p is not None}
        watched = triggers[trigger]
        pending = set(store.glob("chain.route.pending-*"))
        with subprocess.Popen(
            command("rotate", epoch),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        ) as child:
            try:
                deadline = time.monotonic() + 15
                while child.poll() is None:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"waiting for {trigger} at epoch {epoch}")
                    if watched is None:
                        if set(store.glob("chain.route.pending-*")) - pending:
                            break
                    elif watched.read_bytes() != before[watched]:
                        break
                    time.sleep(0.00005)
            finally:
                if child.poll() is None:
                    child.kill()
                out, err = child.communicate(timeout=5)

        killed = child.returncode == -signal.SIGKILL
        if not killed and (child.returncode != 0 or out != route(epoch + 1)):
            raise RuntimeError(f"rotation failed at epoch {epoch}: {out!r} {err!r}")

        # Scheduling can move the child beyond the trigger before the kill.
        # Inspect the settled files before any CLI process can replay them.
        changed = {path for path, old in before.items() if path.read_bytes() != old}
        decided = authority in changed
        if watched is not None and watched not in changed:
            raise RuntimeError(f"rotation lost a published change to {watched.name}")
        if not decided and (not killed or changed):
            raise RuntimeError("member update or success without a root decision")
        if killed:
            position = f"{len(changed) - 1} members" if decided else "prior epoch"
            cuts[position] = cuts.get(position, 0) + 1
        recovered = epoch + int(decided)
        expect(command("route"), route(recovered))
        if any((path.read_bytes() != old) != decided for path, old in before.items()):
            raise RuntimeError(f"members failed to converge at epoch {recovered}")
        return killed, recovered

    observed = dict.fromkeys(triggers, 0)
    cuts: dict[str, int] = {}
    epoch = 1
    seq = 0
    for _ in range(ROUNDS):
        for trigger in triggers:
            seq += 1
            write = command("write", "key", 101, 2, seq, 0)
            data = bytes([seq]) * 16384
            version = f"version={seq}\n".encode()
            expect(write, version, data)
            expect(command("route"), route(epoch))
            killed, recovered = interrupt(epoch, trigger)
            observed[trigger] += int(killed)
            # Check every copy before a write retry could conceal lost data.
            expect(command("verify"), b"verified=1\n")
            for node in NODES:
                expect(command("read", "key", node), data)

            # Retry the rotation with its original epoch exactly once. Only
            # an attempt that never published its decision can still succeed.
            retry = command("rotate", epoch)
            if recovered == epoch:
                expect(retry, route(epoch + 1))
            else:
                result = subprocess.run(retry, input=b"", capture_output=True, timeout=15)
                if result.returncode != 2 or b"VERSION_MISMATCH" not in result.stderr:
                    raise RuntimeError(f"stale rotation accepted at epoch {recovered}")
            epoch += 1
            expect(command("route"), route(epoch))
            expect(write, version, data)
            expect(command("verify"), b"verified=1\n")

    print(f"Observed process kills by trigger {observed}")
    print(f"Observed states before recovery {cuts}")
    if not any(observed.values()):
        raise RuntimeError("inconclusive run, all rotations completed before interruption")
    print(f"Verified {seq} rotations, {seq * len(NODES)} reads and {seq} write retries")


def main() -> None:
    if not CLI.is_file():
        raise SystemExit("Build first with cargo build --locked --release -p threefs-cli")
    with tempfile.TemporaryDirectory(prefix="threefs-rotation-") as directory:
        check(pathlib.Path(directory))


if __name__ == "__main__":
    main()
