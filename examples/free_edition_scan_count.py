# Databricks notebook source
# MAGIC %md
# MAGIC # How many times does this plan scan the table?
# MAGIC
# MAGIC Runs on Databricks Free Edition (serverless). Builds per-window features the way
# MAGIC `demos/twenty_scans` does, then counts the scans of the events table in the physical plan:
# MAGIC once when the window DataFrame is reused across joins, once more when the window is written
# MAGIC to a small table first and the features are read from that.
# MAGIC
# MAGIC Serverless has no `persist()`, so the read-once fix here is a staged table instead of a cache.
# MAGIC Clone the repo as a Git folder and run this notebook from `examples/`.

# COMMAND ----------

import contextlib
import datetime
import io
import os
import re
import sys

sys.path.append(os.path.abspath(".."))
from demos.twenty_scans import features  # noqa: E402

catalog = spark.sql("SELECT current_catalog()").first()[0]
schema = f"{catalog}.scan_count_demo"
events_table = f"{schema}.device_events"
window_table = f"{schema}.window_events"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

START = datetime.datetime(2026, 1, 1, 10, 0)
END = START + datetime.timedelta(minutes=15)
names = ["cycle", "environment", "fault", "trip", "door_open"]
rows = [
    (f"e{i % 50}", names[i % len(names)], START + datetime.timedelta(seconds=i * 7), float(i), "{}")
    for i in range(5000)
]
(
    spark.createDataFrame(rows, "entityId string, eventName string, eventTs timestamp, value double, metadata string")
    .write.mode("overwrite")
    .saveAsTable(events_table)
)

# COMMAND ----------


def scans_of(df, table):
    """Scan nodes in the formatted physical plan whose relation is `table`."""
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode="formatted")
    plan = buf.getvalue()
    name = table.split(".")[-1]
    return len(re.findall(rf"^\(\d+\) \S*Scan\S*.*\b{name}\b", plan, flags=re.M))


captured = {}
features.features_reused(
    features.window_events(spark, events_table, START, END), lambda df: captured.update(reused=df)
)

(
    features.window_events(spark, events_table, START, END)
    .where(f"eventName IN ({', '.join(repr(n) for n in features.FEATURE_EVENTS)})")
    .select("entityId", "eventName", "eventTs", "value", "win")
    .write.mode("overwrite")
    .saveAsTable(window_table)
)
features.features_reused(spark.table(window_table), lambda df: captured.update(staged=df))

print(f"window DataFrame reused across joins: {scans_of(captured['reused'], events_table)} scans of {events_table}")
print(f"window staged once, features from it: {scans_of(captured['staged'], events_table)} scans of {events_table}")
print(f"                                     ({scans_of(captured['staged'], window_table)} scans of the small staged table)")

# COMMAND ----------

def rows_of(df):
    return sorted(map(str, df.collect()))


assert rows_of(captured["reused"]) == rows_of(captured["staged"]), "both versions must give the same features"
print("same rows from both versions")

# COMMAND ----------

spark.sql(f"DROP SCHEMA {schema} CASCADE")
