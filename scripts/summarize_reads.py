#!/usr/bin/env python3
"""Render the three timing tables in docs/READ_EXPERIMENT.md from read_batch CSVs."""

from __future__ import annotations

import argparse
import csv
from pathlib import Path
from statistics import median

CASES = {
    "full_4k": ("Full 4 KiB", 4096, 4096),
    "full_128k": ("Full 128 KiB", 131072, 131072),
    "random_4k": ("Random 4 KiB", 524288, 4096),
    "hot_overlap_4k": ("Hot overlapping 4 KiB", 524288, 4096),
}
METHODS = ("serial", "parallel", "ranged", "batch")
ORDERS = ((0, 1, 3, 2), (1, 2, 0, 3), (2, 3, 1, 0), (3, 0, 2, 1))
LATENCIES = ("p50_ns", "p95_ns", "p99_ns", "max_ns")
Rows = list[dict[str, int]]


def collect(directory: Path, build: str) -> dict[tuple[str, str], Rows]:
    runs = {(case, method): [] for case in CASES for method in METHODS}
    for index in range(8):
        path = directory / f"{index}-{build}.csv"
        with path.open(newline="") as source:
            rows = list(csv.DictReader(source))
        if len(rows) != len(runs):
            raise ValueError(f"{path} needs one row per workload and method")
        order = index % 4
        for row in rows:
            case, method = row.pop("workload"), row.pop("variant")
            _, value, length = CASES[case]
            samples = runs[case, method]
            values = {k: int(v) for k, v in row.items()}
            expected = dict(
                order=order, position=ORDERS[order].index(METHODS.index(method)),
                value_B=value, range_B=length, width=4, warmup_waves=8,
                samples=100, ranges=400, logical_B=400 * length,
            )
            if len(samples) != index or any(values[k] != v for k, v in expected.items()):
                raise ValueError(f"{path} has a mismatched or repeated {case} {method}")
            p50, p95, p99, maximum = (values[key] for key in LATENCIES)
            if not 0 < p50 <= p95 <= p99 <= maximum <= values["wall_ns"]:
                raise ValueError(f"{path} has inconsistent times for {case} {method}")
            samples.append(values)
    return runs


def millis(rows: Rows) -> str:
    return f"{median(row['wall_ns'] for row in rows) / 1e6:.3f}"


def change(new: Rows, old: Rows) -> str:
    # Pair by process index before reducing. Pairing is local to each study.
    deltas = [100 * (a["wall_ns"] / b["wall_ns"] - 1) for a, b in zip(new, old)]
    wins = sum(value < 0 for value in deltas)
    return f"{median(deltas):+.1f}% ({wins}/{len(deltas)})".replace("-", "−")


def line(*cells: str) -> None:
    print("| " + " | ".join(cells) + " |")


def report(root: Path) -> None:
    initial = collect(root / "read-study", "original")
    direct = collect(root / "read-study", "stream")
    control = collect(root / "read-crc", "stream")
    final = collect(root / "read-crc", "hw")

    line("Request per range", "Serial", "Parallel", "Ranged", "Batch",
         "Batch vs parallel", "Batch vs ranged")
    line("---", *(["---:"] * 6))
    for case, (label, _, _) in CASES.items():
        runs = [final[case, method] for method in METHODS]
        _, parallel, ranged, batch = runs
        line(label, *map(millis, runs), change(batch, parallel), change(batch, ranged))

    print()
    line("Batch work", "Logical ranges/s", "p50 µs", "p95 µs", "p99 µs", "Max µs", "Ranged p99 µs")
    line("---", *(["---:"] * 6))
    for case, (label, _, _) in CASES.items():
        batch = final[case, "batch"]
        rate = median(r["ranges"] * 1e9 / r["wall_ns"] for r in batch)
        times = [median(r[k] for r in batch) for k in LATENCIES]
        times.append(median(r["p99_ns"] for r in final[case, "ranged"]))
        line(label, f"{rate:,.0f}", *(f"{ns / 1000:,.0f}" for ns in times))

    print()
    line("Per range", "Initial → direct, ms", "Paired change",
         "Direct → dispatch, ms", "Paired change")
    line("---", *(["---:"] * 4))
    for case, (label, _, _) in CASES.items():
        cells = []
        for left, right in ((initial, direct), (control, final)):
            a, b = left[case, "batch"], right[case, "batch"]
            cells.extend((f"{millis(a)} → {millis(b)}", change(b, a)))
        line(label, *cells)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="directory containing read-study and read-crc")
    report(parser.parse_args().root)
