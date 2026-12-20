"""Per-window features from one table read, written two ways.

`features_reused` reads the window once as a DataFrame and reuses it across parsers and joins.
Every reuse copies the plan down to the table scan, so the final plan scans the table many times;
on Delta each scan also does its own file-pruning pass and caches its own copy of the table state.

`features_read_once` persists the window first, so every branch reads the cached relation.
"""

from __future__ import annotations

import datetime
from collections.abc import Callable

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

KEYS = ["entityId", "win"]
FEATURE_EVENTS = ["cycle", "environment", "fault", "trip"]


def window_events(spark: SparkSession, table: str, start: datetime.datetime, end: datetime.datetime) -> DataFrame:
    return (
        spark.table(table)
        .where((F.col("eventTs") >= F.lit(start)) & (F.col("eventTs") < F.lit(end)))
        .withColumn("win", F.window("eventTs", "15 minutes"))
    )


def _of(events: DataFrame, name: str) -> DataFrame:
    return events.where(F.col("eventName") == name)


def _features(events: DataFrame) -> DataFrame:
    cycles = _of(events, "cycle").groupBy(*KEYS).agg(F.count("*").alias("cycles"), F.avg("value").alias("cycle_ms"))
    faults = _of(events, "fault").groupBy(*KEYS).agg(F.count("*").alias("faults"))
    trips = _of(events, "trip").groupBy(*KEYS).agg(F.sum("value").alias("trip_m"))
    environment = _of(events, "environment").groupBy(*KEYS).agg(F.avg("value").alias("temp_c"))

    env_keys = environment.select(*KEYS)
    cycles_joined = env_keys.join(cycles, KEYS, "left")
    faults_joined = env_keys.join(faults, KEYS, "left")
    trips_joined = env_keys.join(trips, KEYS, "left")

    faults_per_cycle = cycles_joined.join(faults_joined, KEYS).select(
        *KEYS, (F.col("faults") / F.col("cycles")).alias("faults_per_cycle")
    )
    return (
        environment.join(cycles_joined, KEYS, "left")
        .join(faults_joined, KEYS, "left")
        .join(trips_joined, KEYS, "left")
        .join(faults_per_cycle, KEYS, "left")
    )


def features_reused(events: DataFrame, write: Callable[[DataFrame], None]) -> None:
    write(_features(events))


def features_read_once(events: DataFrame, write: Callable[[DataFrame], None]) -> None:
    cached = (
        events.where(F.col("eventName").isin(FEATURE_EVENTS))
        .select("entityId", "eventName", "eventTs", "value", "win")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    try:
        write(_features(cached))
    finally:
        # A long-running stream that persists per batch and never unpersists has just built a new leak.
        cached.unpersist(blocking=True)
