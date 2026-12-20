"""Hourly (or daily) live-heap floor and GC pause totals from Databricks driver stdout logs.

Usage:
    python tools/gc_floor.py <cluster_logs>/<cluster-id>/driver/            # every stdout* file, .gz included
    python tools/gc_floor.py stdout--2026-12-01--10-00.gz --by day --csv

The floor is the smallest heap size after a full GC in the period: what was still reachable.
A flat floor with growing full-GC pauses points at paging, not a leak.
"""

from __future__ import annotations

import argparse
import csv
import dataclasses
import datetime
import gzip
import pathlib
import re
import sys
from collections.abc import Iterable, Iterator

# [2026-12-01T10:15:02.123+0000][...] GC(123) Pause Full (Ergonomics) 7012M->2034M(7680M) 327069.123ms
GC_LINE = re.compile(
    r"^\[(?P<ts>\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)[^\]]*\].*?GC\(\d+\) Pause (?P<kind>Young|Full|Remark|Cleanup)"
    r"(?: \((?P<cause>[^()]*(?:\(\))?)\))*"
    r" (?P<before>\d+)M->(?P<after>\d+)M\((?P<capacity>\d+)M\) (?P<ms>[\d.]+)ms"
)


@dataclasses.dataclass(frozen=True)
class Pause:
    ts: datetime.datetime
    kind: str
    cause: str
    before_mb: int
    after_mb: int
    capacity_mb: int
    seconds: float


@dataclasses.dataclass
class Period:
    start: datetime.datetime
    full_gcs: int = 0
    floor_mb: int | None = None
    longest_full_s: float = 0.0
    full_s: float = 0.0
    young_s: float = 0.0
    capacity_mb: int = 0


def parse(lines: Iterable[str]) -> Iterator[Pause]:
    for line in lines:
        m = GC_LINE.search(line)
        if m:
            yield Pause(
                ts=datetime.datetime.fromisoformat(m["ts"]),
                kind=m["kind"],
                cause=m["cause"] or "",
                before_mb=int(m["before"]),
                after_mb=int(m["after"]),
                capacity_mb=int(m["capacity"]),
                seconds=float(m["ms"]) / 1000,
            )


def summarise(pauses: Iterable[Pause], by: str = "hour") -> list[Period]:
    periods: dict[datetime.datetime, Period] = {}
    for p in pauses:
        start = p.ts.replace(minute=0, second=0, microsecond=0)
        if by == "day":
            start = start.replace(hour=0)
        period = periods.setdefault(start, Period(start))
        period.capacity_mb = max(period.capacity_mb, p.capacity_mb)
        if p.kind == "Full":
            period.full_gcs += 1
            period.full_s += p.seconds
            period.longest_full_s = max(period.longest_full_s, p.seconds)
            period.floor_mb = p.after_mb if period.floor_mb is None else min(period.floor_mb, p.after_mb)
        else:
            period.young_s += p.seconds
    return [periods[k] for k in sorted(periods)]


def read_lines(paths: Iterable[pathlib.Path]) -> Iterator[str]:
    files: list[pathlib.Path] = []
    for path in paths:
        files.extend(sorted(path.glob("stdout*")) if path.is_dir() else [path])
    for f in files:
        opener = gzip.open if f.suffix == ".gz" else open
        with opener(f, "rt", errors="replace") as fh:
            yield from fh


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("paths", nargs="+", type=pathlib.Path, help="stdout files or driver/ folders")
    ap.add_argument("--by", choices=("hour", "day"), default="hour")
    ap.add_argument("--csv", action="store_true", help="CSV instead of a table")
    args = ap.parse_args(argv)

    rows = summarise(parse(read_lines(args.paths)), by=args.by)
    header = ["period", "full_gcs", "floor_mb", "longest_full_s", "full_s", "young_s", "heap_mb"]
    table = [
        [
            r.start.isoformat(timespec="minutes"),
            r.full_gcs,
            "" if r.floor_mb is None else r.floor_mb,
            f"{r.longest_full_s:.1f}",
            f"{r.full_s:.1f}",
            f"{r.young_s:.1f}",
            r.capacity_mb,
        ]
        for r in rows
    ]
    if args.csv:
        w = csv.writer(sys.stdout)
        w.writerow(header)
        w.writerows(table)
        return
    widths = [max(len(str(x)) for x in col) for col in zip(header, *table)]
    for row in [header, *table]:
        print("  ".join(str(x).rjust(w) for x, w in zip(row, widths)))


if __name__ == "__main__":
    main()
