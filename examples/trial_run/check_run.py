"""Runs on the trial cluster after the stream: which parts of memprobe and log delivery worked.

Arguments: <bundle files root> <log volume>. Prints one PASS/FAIL line per check and fails the task if any failed.
"""

import glob
import gzip
import os
import sys

from pyspark.sql import SparkSession

files_root, log_volume = sys.argv[1], sys.argv[2]
sys.path.insert(0, files_root)
from tools import gc_floor, memprobe_report  # noqa: E402

LOGS = "/databricks/driver/logs"


def read(pattern):
    lines = []
    for f in sorted(glob.glob(f"{LOGS}/{pattern}")):
        opener = gzip.open if f.endswith(".gz") else open
        with opener(f, "rt", errors="replace") as fh:
            lines.extend(fh)
    return lines


stderr = [line for line in read("stderr*") if line.startswith("memprobe ")]
stdout = read("stdout*")


def has(kind, text=""):
    return any(f" {kind} " in line and text in line for line in stderr)


# DB_CLUSTER_ID is set for init scripts only, not for tasks.
cluster_id = SparkSession.builder.getOrCreate().conf.get("spark.databricks.clusterUsageTags.clusterId")
dumps = glob.glob("/local_disk0/tmp/heap-*.hprof.gz")
checks = [
    ("memprobe writes to driver stderr", bool(stderr)),
    ("proc line for the driver JVM (DriverDaemon)", has("proc", "DriverDaemon")),
    ("proc line for the chauffeur JVM", has("proc", "hauffeur")),
    ("native memory summary (nmt Total)", has("nmt", "Total:")),
    ("Netty/NIO direct memory (offheap)", has("offheap")),
    ("class histogram", has("histogram")),
    ("heap dump written, with .done marker", bool(dumps) and all(os.path.exists(d + ".done") for d in dumps)),
    ("GC log lines in driver stdout", any(gc_floor.parse(stdout))),
    ("logs delivered to the volume", os.path.isdir(f"{log_volume}/{cluster_id}/driver")),
]

for name, ok in checks:
    print(f"{'PASS' if ok else 'FAIL'}  {name}")

print("\nWho used the container (GB, hourly max):")
for start, sample in memprobe_report.by_period(memprobe_report.parse(stderr)):
    print(start.isoformat(timespec="minutes"), {k: round(v, 2) for k, v in sorted(sample.items())})

print("\nGC floor:")
for p in gc_floor.summarise(gc_floor.parse(stdout)):
    print(p.start.isoformat(timespec="minutes"), f"full_gcs={p.full_gcs} floor_mb={p.floor_mb} heap_mb={p.capacity_mb}")

if not all(ok for _, ok in checks):
    sys.exit(1)
