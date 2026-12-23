"""Time series for a leak run: class instance counts, direct and native memory from memprobe, and log4j line counts.

Usage:
    python tools/leak_series.py <cluster_logs>/<cluster-id>/driver/ \
        --classes NettyRpcEndpointRef --log "Retrieved reference to StateStoreCoordinator"

Prints one row per memprobe histogram: minutes since the first sample, instances and MB of each class,
Netty/NIO direct and NMT "Other" in MB, and how many matching log4j lines were written up to then.
A leak shows as instances growing in step with a log count; see tests/test_leak_series.py for the line formats.
"""

from __future__ import annotations

import argparse
import bisect
import collections
import datetime
import gzip
import pathlib
import re
from collections.abc import Iterable, Iterator

MEMPROBE = re.compile(r"^memprobe (?P<ts>\S+Z) (?P<kind>\w+) (?P<rest>.*)$")
HISTO_ROW = re.compile(r"^\s*\d+:\s+(?P<n>\d+)\s+(?P<bytes>\d+)\s+(?P<cls>\S+)")
NMT_ROW = re.compile(r"^-\s+(?P<cat>[\w ]+?) \(reserved=\d+KB, committed=(?P<kb>\d+)KB")
LOG4J_TS = re.compile(r"^(\d\d/\d\d/\d\d \d\d:\d\d:\d\d)")


def _ts(s: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(s.replace("Z", "+00:00")).replace(tzinfo=None)


def parse_memprobe(lines: Iterable[str], classes: list[str]) -> dict[datetime.datetime, dict[str, float]]:
    """Per histogram timestamp: instances per class pattern, plus the latest offheap/NMT values seen (MB)."""
    rx = [re.compile(c) for c in classes]
    rows: dict[datetime.datetime, dict[str, float]] = {}
    latest: dict[str, float] = {}
    for line in lines:
        m = MEMPROBE.match(line.rstrip("\n"))
        if not m:
            continue
        ts, kind, rest = _ts(m["ts"]), m["kind"], m["rest"]
        if kind == "offheap":
            name, _, value = rest.partition(" ")
            latest[f"{name}_mb"] = int(value) / 1024**2
        elif kind == "nmt" and (n := NMT_ROW.match(rest)):
            latest[f"nmt_{n['cat'].strip().lower().replace(' ', '_')}_mb"] = int(n["kb"]) / 1024
        elif kind == "histogram" and (h := HISTO_ROW.match(rest)):
            row = rows.setdefault(ts, {k: 0.0 for c in classes for k in (c, f"{c}_mb")})
            for c, r in zip(classes, rx):
                if r.search(h["cls"]):
                    row[c] += int(h["n"])
                    row[f"{c}_mb"] += int(h["bytes"]) / 1024**2
            row.update(latest)
    return rows


def log_times(lines: Iterable[str], pattern: str) -> list[datetime.datetime]:
    rx = re.compile(pattern)
    out = []
    for line in lines:
        if rx.search(line) and (m := LOG4J_TS.match(line)):
            out.append(datetime.datetime.strptime(m[1], "%y/%m/%d %H:%M:%S"))
    return sorted(out)


def series(memprobe: dict[datetime.datetime, dict[str, float]], logs: dict[str, list[datetime.datetime]]) -> list[dict]:
    if not memprobe:
        return []
    start = min(memprobe)
    out = []
    for ts in sorted(memprobe):
        row = {"minutes": round((ts - start).total_seconds() / 60), **memprobe[ts]}
        for name, times in logs.items():
            row[name] = bisect.bisect_right(times, ts)
        out.append(row)
    return out


def read_lines(paths: Iterable[pathlib.Path], prefix: str) -> Iterator[str]:
    files: list[pathlib.Path] = []
    for path in paths:
        files.extend(sorted(path.glob(f"{prefix}*")) if path.is_dir() else [path])
    for f in files:
        opener = gzip.open if f.suffix == ".gz" else open
        with opener(f, "rt", errors="replace") as fh:
            yield from fh


def table(rows: list[dict]) -> str:
    if not rows:
        return "no memprobe histograms found"
    cols = list(collections.OrderedDict.fromkeys(k for r in rows for k in r))
    fmt = lambda v: f"{v:,.0f}" if isinstance(v, (int, float)) and abs(v) >= 100 else f"{v:.1f}" if isinstance(v, float) else str(v)
    lines = ["\t".join(cols)]
    lines += ["\t".join(fmt(r.get(c, "")) for c in cols) for r in rows]
    return "\n".join(lines)


def csv(rows: list[dict]) -> str:
    cols = list(collections.OrderedDict.fromkeys(k for r in rows for k in r))
    return "\n".join([",".join(cols)] + [",".join(f"{r.get(c, '')}" for c in cols) for r in rows])


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("paths", nargs="+", type=pathlib.Path, help="driver log folder(s) or files")
    ap.add_argument("--classes", nargs="*", default=[], help="class name patterns to count")
    ap.add_argument("--log", nargs="*", default=[], help="log4j line patterns to count")
    ap.add_argument("--csv", action="store_true", help="unformatted CSV, as in the cases' sample_data")
    a = ap.parse_args()
    mp = parse_memprobe(read_lines(a.paths, "stderr"), a.classes)
    logs = {p: log_times(read_lines(a.paths, "log4j"), p) for p in a.log}
    rows = series(mp, logs)
    print(csv(rows) if a.csv else table(rows))


if __name__ == "__main__":
    main()
