# 09: a 15-second socket on collect() kills every stream on the driver

`collect()`, `toPandas()` and `take()` hand their rows to Python over a socket on 127.0.0.1. The JVM opens it and waits 15 seconds for Python to connect. If the driver stalls inside that window, from a long GC pause or a Python process swapped out, the call fails with `CANNOT_OPEN_SOCKET`. Do that inside `foreachBatch` and the query dies. If the entry point blocks in `awaitAnyTermination()`, every other query on the driver goes down with it. Put the `collect()` after the write and the retry appends the same batch again.

## Symptom

```
pyspark.errors.exceptions.base.PySparkRuntimeError: [CANNOT_OPEN_SOCKET] Can not open socket:
["tried to connect to ('127.0.0.1', 41263), but an error occurred: [Errno 111] Connection refused"].
```

"Connection refused" means Python got there late. "Accept timed out" on the JVM side means the JVM stalled mid-handshake. Around it you'll see `FOREACH_BATCH_USER_FUNCTION_ERROR`, then one `Async log purge executor pool for query <name> has been shutdown` line per query within a minute.

Our ingestion job ran eleven queries in one task. One size probe, a one-row `collect()` logging the table size after each write, killed all eleven inside 23 seconds. There were 15 incidents. The job ran about 283 probes an hour and lost roughly one in 7,000, which came to a dead task every two and a half days. Six restarts replayed batches that had already been written, so 18,742 rows went in twice.

## How to tell

- Find the `collect()`. The stack trace names the line. In our case it was a logging call, not the pipeline.
- Look at the 15 seconds before the error: full GCs in the driver's GC log, swap and iowait in `system.compute.node_timeline`. Of the 9 kills we could classify, 6 were the Python side stalled and 3 were the JVM in a full GC.
- Check whether the entry point calls `awaitAnyTermination()`. If it does, one dead query takes the task and every other query with it.

## Root cause

Two things combine. The socket has a hard deadline (`spark.python.authenticate.socketTimeout`, 15 s), and a driver short of memory stalls for longer than that. Case 01 is the usual reason it stalls: a heap bigger than the container, paging during full GC. Then `awaitAnyTermination()` returns on the first failed query, so the failure spreads to everything in the task. A raise after the write in `foreachBatch` means the batch never commits, and the retry writes it again.

## Reproduce

Local PySpark 4.0 and JDK 17, no cluster. `reproduce/socket_kill.py` sets the socket timeout to 2 s and makes Python reach every `collect()` socket 4 s late. That's what a paused driver looks like from the socket's side. It runs two queries on one driver; the first writes each batch to Parquet and then `collect()`s the row count:

```
cd cases/09-collect-socket-kill/reproduce
python socket_kill.py broken
python socket_kill.py fixed
```

`test_socket_kill.py` runs both arms and asserts the outcome; about 40 seconds.

## What our run showed

| | broken | fixed |
|---|---|---|
| what `awaitAnyTermination` did | raised `StreamingQueryException` (`CANNOT_OPEN_SOCKET`) | kept waiting |
| the other query when that happened | healthy, then stopped with the task | still running |
| probes skipped | 0 | 4 |
| rows written twice after the retry | 5, the whole failed batch | 0 |

## Fix

Catch the one error condition around the one call, and let everything else raise:

```python
try:
    size = table_size()          # the collect()
except PySparkRuntimeError as e:
    if e.getCondition() != "CANNOT_OPEN_SOCKET":
        raise
    logger.warning("size probe skipped: %s", e)
```

In production that build ran 11.5 days without a restart. It skipped 3 probes, all on the JVM side inside full GCs of 16, 38 and 28 seconds, each of which would have killed eleven queries on the old build.

Two more changes we'd make, which this repo doesn't test:

- Make Delta appends idempotent with `.option("txnAppId", <query name>).option("txnVersion", batch_id)`, so a replayed batch is skipped.
- Take driver-side `collect()` out of paths that run every batch. A log line isn't worth a socket.

Raising `spark.python.authenticate.socketTimeout` only moves the cliff. Longer stalls still kill.

The catch hides the stall, it doesn't fix it. The stalls kept happening; the fix for those is case 01.

## What we got wrong

We'd moved this exact probe behind a DEBUG check months earlier, and said so in a post. The change sat in a local branch and never shipped.

We also first claimed the main task went silent for 15-40 seconds while the others answered in 1-2. That was wrong, so we withdrew it: the main task sits idle in 14 s gaps most of every hour, so silence proved nothing.

## Verdict

| Claim | Verdict | Evidence |
|---|---|---|
| A late Python connect fails `collect()` with `CANNOT_OPEN_SOCKET` | proven | broken arm, every run |
| `awaitAnyTermination()` takes a healthy query down with the failed one | proven | the other query was running when the exception arrived |
| A raise after the write replays the batch | proven | 5 rows twice after the retry |
| Catching only `CANNOT_OPEN_SOCKET` keeps the stream alive | proven | fixed arm; 11.5 days in production |
| What stalled the driver in production | mostly shown | 6 of 9 Python, 3 of 9 JVM; no Python RSS data for the Python-side stalls |
