#!/usr/bin/env python3
"""Interrupt only this test's local threefs processes and verify restart.

Run after cargo build --locked --release -p threefs-cli. Requires a Unix host.
The observed WAL record is a trigger, not an exact durability boundary. Records
overwrite zeros reserved earlier, so the file size does not show them.
"""

from __future__ import annotations

import pathlib
import signal
import subprocess
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
CLI = ROOT / "target" / "release" / "threefs"
SIZE = 512 * 1024
NODES = (1, 2, 3)
ROUNDS = 8


def check(store: pathlib.Path) -> None:
    def command(op: str, *args: object) -> list[str]:
        return [str(CLI), "storage", op, str(store), *map(str, args)]

    def expect(args: list[str], output: bytes, data: bytes = b"") -> None:
        actual = subprocess.check_output(args, input=data, timeout=15)
        if actual != output:
            raise RuntimeError(f"unexpected result from {args[2:]}")

    def write(seq: int) -> list[str]:
        return command("write", "key", 101, 2, seq, 0)

    def interrupt(node: int, seq: int, data: bytes) -> bool:
        wal = store / str(node) / "metadata.wal"
        end = len(wal.read_bytes().rstrip(b"\0"))

        def appended() -> bool:
            with wal.open("rb") as log:
                log.seek(end)
                return any(log.read(4096))

        # Supply a regular file so the parent can watch the log immediately.
        with tempfile.TemporaryFile() as source:
            source.write(data)
            source.seek(0)
            with subprocess.Popen(
                write(seq), stdin=source, stdout=subprocess.PIPE, stderr=subprocess.PIPE
            ) as child:
                try:
                    deadline = time.monotonic() + 15
                    while not appended() and child.poll() is None:
                        if time.monotonic() >= deadline:
                            raise TimeoutError(f"no log record on node {node}")
                        time.sleep(0.00005)
                    if not appended():
                        raise RuntimeError(f"writer stopped before node {node} appended")
                finally:
                    if child.poll() is None:
                        child.kill()
                    _, err = child.communicate(timeout=5)
                if child.returncode == -signal.SIGKILL:
                    return True
                if child.returncode != 0:
                    raise RuntimeError(f"writer failed at sequence {seq}: {err!r}")
                # A fast writer may finish before the operating system
                # schedules the observer. Never count that as a crash.
                return False

    expect(write(1), b"version=1\n", b"x" * SIZE)
    observed = dict.fromkeys(NODES, 0)
    seq = 1
    for _ in range(ROUNDS):
        for trigger in NODES:
            seq += 1
            data = bytes([seq]) * SIZE
            observed[trigger] += int(interrupt(trigger, seq, data))
            # Startup itself must complete the interrupted operation.
            # Check all replicas before a retry could conceal a lost write.
            expect(command("verify"), b"verified=1\n")
            for node in NODES:
                expect(command("read", "key", node), data)
            expect(write(seq), f"version={seq}\n".encode(), data)
            expect(command("verify"), b"verified=1\n")
    print(f"Observed process kills by log trigger {observed}")
    if not all(observed.values()):
        raise RuntimeError("inconclusive run, missed all kills for a trigger")
    print(f"Verified {seq - 1} restarts, {(seq - 1) * len(NODES)} reads and {seq - 1} retries")


def main() -> None:
    if not CLI.is_file():
        raise SystemExit("Build first with cargo build --locked --release -p threefs-cli")
    with tempfile.TemporaryDirectory(prefix="threefs-restart-") as directory:
        check(pathlib.Path(directory))


if __name__ == "__main__":
    main()
