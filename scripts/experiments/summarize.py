#!/usr/bin/env python3
"""Usage: summarize.py results/*.csv -- one markdown table per file."""
import csv
import math
import statistics
import sys


def nearest_rank(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    return s[max(1, math.ceil(p / 100 * len(s))) - 1]


def med(vals):
    return statistics.median(vals) if vals else None


def fmt(x):
    if x is None:
        return "-"
    return str(int(x)) if float(x).is_integer() else f"{x:.2f}"


def nums(rows, col):
    return [float(r[col]) for r in rows if r.get(col, "") != ""]


def main(paths):
    for path in paths:
        with open(path, newline="") as f:
            rows = list(csv.DictReader(f))
        fo = nums(rows, "failover_ms")
        gap = nums(rows, "max_unavailable_ms")
        table = [
            ("runs", len(rows)),
            ("failovers", len(fo)),
            ("failover_ms median", med(fo)),
            ("failover_ms p95", nearest_rank(fo, 95)),
            ("max_unavailable_ms median", med(gap)),
            ("max_unavailable_ms p95", nearest_rank(gap, 95)),
            ("total lost", sum(nums(rows, "lost"))),
            ("p50_ms median", med(nums(rows, "p50_ms"))),
            ("p99_ms median", med(nums(rows, "p99_ms"))),
            ("split brain", sum(nums(rows, "split_brain"))),
            ("agent restarts", sum(nums(rows, "agent_restarted"))),
        ]
        print(f"### {path}\n")
        print("| metric | value |\n|---|---|")
        for k, v in table:
            print(f"| {k} | {fmt(v)} |")
        print()


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("usage: summarize.py results/*.csv")
    main(sys.argv[1:])
