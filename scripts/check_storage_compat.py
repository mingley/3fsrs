#!/usr/bin/env python3
"""Alternate two threefs release binaries on a fresh local store.

The baseline needs storage write, read, verify, rotate, route and remove.
The candidate also needs single-range reads and readv. Each invocation
reopens the store. No running service or existing cluster is involved.
"""

from __future__ import annotations

import argparse
import random
import struct
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NODES = (1, 2, 3)
SIZES = (60, 4096, 24576, 524288, 1032192)


def frame(data: bytes | None) -> bytes:
    return b"\xff" * 4 if data is None else struct.pack(">I", len(data)) + data


def check(store: Path, baseline: Path, candidate: Path) -> None:
    def expect(
        cli: Path, expected: bytes, op: str, *args: object, data: bytes = b""
    ) -> None:
        cmd = [str(cli), "storage", op, str(store), *map(str, args)]
        actual = subprocess.check_output(cmd, input=data, timeout=30)
        if actual != expected:
            raise RuntimeError(
                f"{cli} {op} {args} returned unexpected bytes "
                f"(expected {len(expected)}, received {len(actual)})"
            )

    rng = random.Random(42)
    writer, reader = baseline, candidate
    for seq, size in enumerate(SIZES, 1):
        value = rng.randbytes(size)
        ack = f"version={seq}\n".encode()
        request = ("write", "key", 11, 23, seq, 0)
        expect(writer, ack, *request, data=value)

        # Require the other binary to read every replica before a retry
        # or rotation could conceal a problem with the original write.
        expect(reader, b"verified=1\n", "verify")
        for node in NODES:
            expect(reader, value, "read", "key", node)

        node = NODES[seq % 3]
        expect(candidate, value[-45:], "read", "key", node, size - 45, 512)
        parts = (value[-45:], value[7:17], None, b"", value[6:24])
        ranges = (
            "key", size - 45, 512,
            "key", 7, 10,
            "absent", 0, 60,
            "key", size, 8,
            "key", 6, 18,
        )
        expect(candidate, b"".join(map(frame, parts)), "readv", node, *ranges)

        # Reopen across a role change and retry with the other binary.
        i = seq % 3
        head, middle, tail = NODES[i:] + NODES[:i]
        route = f"epoch={seq+1} head={head} middle={middle} tail={tail}\n".encode()
        expect(reader, route, "rotate", seq)
        expect(writer, route, "route")
        expect(reader, ack, *request, data=value)
        expect(writer, b"verified=1\n", "verify")
        for node in NODES:
            expect(writer, value, "read", "key", node)
        writer, reader = reader, writer

    seq = len(SIZES) + 1
    ack = f"version={seq}\n".encode()
    request = ("remove", "key", 11, 23, seq)
    expect(candidate, ack, *request)
    expect(baseline, b"verified=1\n", "verify")
    expect(baseline, ack, *request)
    expect(candidate, frame(None), "readv", 1, "key", 0, 4)
    n = len(SIZES)
    print(
        f"Verified {n} writes, {n} rotations, {2*n*len(NODES)} full reads, "
        f"{n} short reads, {5*n+1} framed ranges, {n+1} retries and {2*n+1} scrubs"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument(
        "candidate", type=Path, nargs="?", default=ROOT / "target/release/threefs"
    )
    args = parser.parse_args()
    for cli in (args.baseline, args.candidate):
        if not cli.is_file():
            parser.error(f"missing threefs executable {cli}")
    if args.baseline.samefile(args.candidate):
        parser.error("supply distinct baseline and candidate executables")
    with tempfile.TemporaryDirectory(prefix="threefs-compat-") as directory:
        check(Path(directory), args.baseline.resolve(), args.candidate.resolve())


if __name__ == "__main__":
    main()
