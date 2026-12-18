#!/usr/bin/env python3
"""Fetch and verify the pinned deepseek-ai/3FS reference checkout into .cache/3fs/source.

The upstream checkout is strictly a read-only architectural and out-of-process benchmark
reference. It is ignored by Git and is never compiled into or linked by 3fsrs crates.
"""

from __future__ import annotations

import json
import pathlib
import subprocess
import sys


def run(cmd: list[str], cwd: pathlib.Path | None = None) -> str:
    proc = subprocess.run(
        cmd,
        cwd=cwd,
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    return proc.stdout.strip()


def main() -> int:
    repo_root = pathlib.Path(__file__).resolve().parent.parent
    lock_path = repo_root / "upstream" / "3fs.lock.json"
    lock = json.loads(lock_path.read_text(encoding="utf-8"))

    repo_url: str = lock["repository"]
    branch: str = lock["branch"]
    expected_commit: str = lock["commit"]

    dest = repo_root / ".cache" / "3fs" / "source"
    dest.parent.mkdir(parents=True, exist_ok=True)

    if not dest.exists():
        print(f"Cloning {repo_url} (branch {branch}) into {dest}...")
        run(["git", "init", str(dest)])
        run(["git", "remote", "add", "origin", repo_url], cwd=dest)
        run(["git", "fetch", "--depth", "1", "origin", expected_commit], cwd=dest)
        run(["git", "checkout", "--detach", expected_commit], cwd=dest)
    else:
        status = run(["git", "status", "--porcelain"], cwd=dest)
        if status:
            print(
                f"Refusing to reuse dirty reference checkout at {dest}:\n{status}",
                file=sys.stderr,
            )
            return 1
        head = run(["git", "rev-parse", "HEAD"], cwd=dest)
        if head != expected_commit:
            print(f"Updating {dest} from {head} to {expected_commit}...")
            run(["git", "fetch", "--depth", "1", "origin", expected_commit], cwd=dest)
            run(["git", "checkout", "--detach", expected_commit], cwd=dest)

    actual_commit = run(["git", "rev-parse", "HEAD"], cwd=dest)
    if actual_commit != expected_commit:
        print(
            f"Commit mismatch: expected {expected_commit}, got {actual_commit}",
            file=sys.stderr,
        )
        return 1

    print(f"Verified deepseek-ai/3FS ({branch}) at {actual_commit} in {dest}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
