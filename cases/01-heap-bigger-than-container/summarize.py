"""Runs on the case's cluster after the stream: GC floor and pauses, and who held the container, per hour.

Arguments: <bundle files root>.
"""

import glob
import gzip
import sys

sys.path.insert(0, sys.argv[1])
from tools import gc_floor, memprobe_report  # noqa: E402


def read(pattern):
    for f in sorted(glob.glob(f"/databricks/driver/logs/{pattern}")):
        with (gzip.open if f.endswith(".gz") else open)(f, "rt", errors="replace") as fh:
            yield from fh


print("GC per hour:")
for p in gc_floor.summarise(gc_floor.parse(read("stdout*"))):
    print(p)
print("\nContainer per hour (GB, max):")
for start, sample in memprobe_report.by_period(memprobe_report.parse(read("stderr*"))):
    print(start.isoformat(timespec="minutes"), {k: round(v, 2) for k, v in sorted(sample.items())})
