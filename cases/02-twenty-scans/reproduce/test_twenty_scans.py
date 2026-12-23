import datetime
import os
import sys

import pytest
from pyspark.sql import DataFrame, SparkSession

from demos.twenty_scans import features

START = datetime.datetime(2026, 1, 1, 10, 0)
END = START + datetime.timedelta(minutes=15)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    # Python workers otherwise start whatever python3 is on PATH and fail the version check.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def table(spark):
    rows = [
        ("e1", name, START + datetime.timedelta(minutes=i), float(i), "{}")
        for i, name in enumerate(["cycle", "cycle", "fault", "trip", "environment", "door_open"])
    ]
    spark.createDataFrame(
        rows, "entityId string, eventName string, eventTs timestamp, value double, metadata string"
    ).write.mode("overwrite").format("parquet").saveAsTable("device_events")
    return "device_events"


def file_scans(df: DataFrame) -> int:
    leaves = df._jdf.queryExecution().sparkPlan().collectLeaves()
    return sum(leaves.apply(i).getClass().getSimpleName() == "FileSourceScanExec" for i in range(leaves.size()))


@pytest.mark.parametrize(
    ("run", "expected"),
    [(features.features_reused, 11), (features.features_read_once, 0)],
    ids=["reused", "read_once"],
)
def test_file_scans_in_written_plan(spark, table, run, expected):
    scans, rows = [], []

    def write(df):
        scans.append(file_scans(df))
        rows.extend(df.collect())

    run(features.window_events(spark, table, START, END), write)

    assert scans == [expected]
    assert len(rows) == 1


def test_both_versions_write_the_same_rows(spark, table):
    out = {}
    for run in (features.features_reused, features.features_read_once):
        run(features.window_events(spark, table, START, END), lambda df, k=run.__name__: out.update({k: df.collect()}))
    assert out["features_reused"] == out["features_read_once"]
