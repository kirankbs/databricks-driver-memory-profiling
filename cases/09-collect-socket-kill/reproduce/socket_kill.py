"""Case 09: a collect() after the write in foreachBatch, a stalled driver, and every query on it goes down.

Run: python socket_kill.py [broken|fixed]   (local PySpark 4.0, JDK 17, about 30 s)
"""

from __future__ import annotations

import contextlib
import glob
import json
import os
import sys
import tempfile
import time

import pyspark.util
from pyspark.errors import PySparkRuntimeError
from pyspark.sql import SparkSession

# 15 s on a real cluster; 2 s here so the stall can be short.
SOCKET_TIMEOUT_S = 2
STALL_S = 4

_connect = pyspark.util.local_connect_and_auth
_stall = {"seconds": 0.0}


def _late_connect(*args, **kwargs):
    time.sleep(_stall["seconds"])
    return _connect(*args, **kwargs)


@contextlib.contextmanager
def python_stall(seconds: float):
    """Python reaches every collect() socket `seconds` late, as it does when the driver is paused or swapped out."""
    pyspark.util.local_connect_and_auth = _late_connect
    _stall["seconds"] = seconds
    try:
        yield
    finally:
        _stall["seconds"] = 0
        pyspark.util.local_connect_and_auth = _connect


def session() -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    return (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.python.authenticate.socketTimeout", f"{SOCKET_TIMEOUT_S}s")
        .getOrCreate()
    )


def run(spark: SparkSession, fixed: bool, work: str | None = None) -> dict:
    """Two queries on one driver; the first logs its sink size after each write. Returns what happened."""
    work = work or tempfile.mkdtemp()
    skipped: list[int] = []

    def write_and_probe(batch_df, batch_id):
        batch_df.write.mode("append").parquet(f"{work}/sink")
        try:
            spark.read.parquet(f"{work}/sink").selectExpr("count(*)").collect()
        except PySparkRuntimeError as e:
            if not fixed or e.getCondition() != "CANNOT_OPEN_SOCKET":
                raise
            skipped.append(batch_id)

    def start(name, fn):
        return (
            spark.readStream.format("rate").option("rowsPerSecond", 5).load()
            .writeStream.queryName(name)
            .option("checkpointLocation", f"{work}/chk-{name}")
            .trigger(processingTime="1 second")
            .foreachBatch(fn)
            .start()
        )

    spark.streams.resetTerminated()
    events = start("events", write_and_probe)
    other = start("other", lambda df, _: df.write.mode("append").parquet(f"{work}/other"))
    time.sleep(5)

    error = None
    with python_stall(STALL_S):
        try:
            # What a streaming entry point does: wait until any query ends.
            spark.streams.awaitAnyTermination(3 * STALL_S + 5)
        except Exception as e:
            error = e
    other_healthy = other.isActive and other.exception() is None
    if error is None:
        time.sleep(3)
    # An entry point that gets the exception exits, and its task takes every query down.
    for q in spark.streams.active:
        q.stop()
    if error is not None:
        # The job's retry: same checkpoint, no stall.
        events = start("events", write_and_probe)
        time.sleep(4)
        events.stop()

    sink = spark.read.parquet(f"{work}/sink")
    return {
        "error": type(error).__name__ if error else None,
        "cannot_open_socket": error is not None and "CANNOT_OPEN_SOCKET" in str(error),
        "other_query_was_healthy": other_healthy,
        "probes_skipped": len(skipped),
        "duplicate_rows": sink.groupBy("timestamp", "value").count().where("count > 1").count(),
        "commits": len(glob.glob(f"{work}/chk-events/commits/*")),
    }


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "broken"
    spark = session()
    spark.sparkContext.setLogLevel("ERROR")
    print(f"case09 {mode}", json.dumps(run(spark, fixed=mode == "fixed")))
    spark.stop()
