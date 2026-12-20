"""Who is using the driver container: RSS and swap per process role, from memprobe lines in driver stderr.

Usage:
    python tools/memprobe_report.py <cluster_logs>/<cluster-id>/driver/     # every stderr* file, .gz included
    python tools/memprobe_report.py stderr --by day --csv

Each period shows the largest sample in it, in GB. Roles come from the command line of each
process (see ROLES); anything unmatched is "other".
"""

from __future__ import annotations

import argparse
import collections
import csv
import datetime
import gzip
import pathlib
import re
import sys
from collections.abc import Iterable, Iterator

ROLES = (
    ("driver_jvm", re.compile(r"DriverDaemon")),
    ("chauffeur_jvm", re.compile(r"[Cc]hauffeur")),
    ("python", re.compile(r"python|ipykernel|pyspark", re.I)),
)
LINE = re.compile(r"^memprobe (?P<ts>\S+Z) (?P<kind>\w+) (?P<rest>.*)$")

Sample = dict[str, float]


def role(cmdline: str) -> str:
    return next((name for name, rx in ROLES if rx.search(cmdline)), "other")


def parse(lines: Iterable[str]) -> dict[datetime.datetime, Sample]:
    """One dict per sample timestamp: <role>_rss / <role>_swap and node swap_used, all in GB."""
    samples: dict[datetime.datetime, Sample] = collections.defaultdict(lambda: collections.defaultdict(float))
    meminfo: dict[datetime.datetime, dict[str, int]] = collections.defaultdict(dict)
    for line in lines:
        m = LINE.match(line.rstrip("\n"))
        if not m:
            continue
        ts = datetime.datetime.fromisoformat(m["ts"].replace("Z", "+00:00")).replace(tzinfo=None, second=0)
        if m["kind"] == "proc":
            parts = m["rest"].split(" ", 3)
            if len(parts) < 3:
                continue
            r = role(parts[3] if len(parts) == 4 else "")
            samples[ts][f"{r}_rss"] += int(parts[1]) / 1024**2
            samples[ts][f"{r}_swap"] += int(parts[2]) / 1024**2
        elif m["kind"] == "meminfo":
            key, value = m["rest"].split()[:2]
            meminfo[ts][key.rstrip(":")] = int(value)
    for ts, mi in meminfo.items():
        if "SwapTotal" in mi and "SwapFree" in mi:
            samples[ts]["swap_used"] = (mi["SwapTotal"] - mi["SwapFree"]) / 1024**2
    return dict(samples)


def by_period(samples: dict[datetime.datetime, Sample], by: str = "hour") -> list[tuple[datetime.datetime, Sample]]:
    out: dict[datetime.datetime, Sample] = {}
    for ts, sample in samples.items():
        start = ts.replace(minute=0)
        if by == "day":
            start = start.replace(hour=0)
        agg = out.setdefault(start, collections.defaultdict(float))
        for k, v in sample.items():
            agg[k] = max(agg[k], v)
    return sorted(out.items())


def read_lines(paths: Iterable[pathlib.Path]) -> Iterator[str]:
    files: list[pathlib.Path] = []
    for path in paths:
        files.extend(sorted(path.glob("stderr*")) if path.is_dir() else [path])
    for f in files:
        opener = gzip.open if f.suffix == ".gz" else open
        with opener(f, "rt", errors="replace") as fh:
            yield from fh


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("paths", nargs="+", type=pathlib.Path, help="stderr files or driver/ folders")
    ap.add_argument("--by", choices=("hour", "day"), default="hour")
    ap.add_argument("--csv", action="store_true", help="CSV instead of a table")
    args = ap.parse_args(argv)

    rows = by_period(parse(read_lines(args.paths)), by=args.by)
    cols = [f"{r}_{m}" for r, _ in ROLES for m in ("rss", "swap")] + ["other_rss", "other_swap", "swap_used"]
    header = ["period", *cols]
    table = [[start.isoformat(timespec="minutes"), *(f"{s.get(c, 0.0):.2f}" for c in cols)] for start, s in rows]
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
