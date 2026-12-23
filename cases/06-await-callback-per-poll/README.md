# 06: a blocked entry point leaks one Scala callback per poll

While a Python task's command is still running, the driver checks on it twice a second with a timed Scala `Await`. In Scala 2.13.16, every `Await` that times out leaves a callback registered on the promise ([scala/bug#13197](https://github.com/scala/bug/issues/13197)). That promise only completes when the command finishes. A streaming entry point that blocks in `awaitAnyTermination()` never finishes, so the callbacks pile up for the life of the driver.

## Symptom

A slow, perfectly straight climb in four classes that move together: `scala.concurrent.impl.CompletionLatch`, `scala.concurrent.impl.Promise$Transformation`, `Promise$ManyCallbacks` and `AbstractQueuedSynchronizer$ExclusiveNode`. Each blocked command adds about 7,200 an hour.

On our production IoT stream, three blocked commands took these classes from 21,000 at 1 hour to 1.57 million at 73 hours. It was the largest heap leak on that driver once we'd cut the shuffle partitions for case 05.

## How to tell

Take two thread dumps a few seconds apart. Every Python task that's still running shows up as a `TIMED_WAITING` thread in `Promise$DefaultPromise.tryAwait0`, called from `Await$.result`. Then check the histogram:

```
jcmd <driver pid> GC.class_histogram | grep -E 'CompletionLatch|Promise\$Transformation'
```

The rate is exact: 2 per second per blocked command. If you see 7,200 an hour, or a multiple of it, that's this leak. Set `MEMPROBE_HISTOGRAM_CLASSES='CompletionLatch|Promise[$]Transformation'` to keep both classes in memprobe's output.

## Root cause

Scala's `tryAwait0` registers a `CompletionLatch` with `onComplete` and doesn't unregister it when the wait times out. The fix ("Unregister Future Await latches on timeout or interrupt") landed in Scala 2.13.19-M1. DBR 17.3 ships 2.13.16. Databricks says newer DBR 19 builds have the fix. DBR 17.3.26 doesn't.

## Reproduce

`reproduce/stream.py` starts a rate source at 10 rows/s into a noop sink with a 10 s trigger. `job.yml` runs it on two identical single-node drivers:

| arm | entry point |
|---|---|
| `block` | blocks in `spark.streams.awaitAnyTermination(150 min)`, then stops the query |
| `return` | starts the query and returns; the job's 9,000 s timeout stops it |

```
./run.sh <profile> case06
```

The returning arm ends as TIMEDOUT. That's expected: the stream keeps running after the script returns, and only the timeout stops it.

## What our run showed

DBR 17.3.26, Standard_E2ds_v6. Data in `sample_data/`, charts in `analyze.ipynb`.

| | entry point blocks | entry point returns |
|---|---|---|
| `CompletionLatch` at the first → last histogram | 922 → 17,738 | 0 → 0 |
| `Promise$Transformation` | 932 → 17,748 | 10 → 10 |
| streaming progress lines by the last histogram | 889 | 828 |
| latches per hour | 7,207 | 0 |

Both streams did the same work, at 1,440 query log lines an hour each. The three tracked classes cost 96 bytes a poll, about 16 MB a day per blocked command. That's small, but it never stops, and it scales with the number of blocked commands.

## Fix

Return from the entry point. Start the queries and let the script end. The task stays RUNNING as long as a query runs, and a query that fails still fails the task. Our inference stream ran this way for 17 days, and when a storage outage failed its query, the task failed and the job retried it.

One thing we haven't verified: whether a `StreamingQueryListener` registered by the script keeps firing after the script returns. Test that before switching if you rely on one.

## What we got wrong

We first wrote this off as small. The 25-hour dump made it the biggest heap leak on the 8-partition driver. Leaks that grow linearly with blocked commands look harmless in a one-command test.

## Verdict

| Claim | Verdict | Evidence |
|---|---|---|
| A blocked entry point leaks 2 callbacks a second | proven | 7,207 latches an hour, straight line, 15 histograms |
| Returning from the entry point stops it | proven | 0 latches over 130 minutes with the stream still running |
| Happens on the current 17.3 runtime | proven | DBR 17.3.26 |
| Fixed in Scala 2.13.19-M1 | per scala/bug#13197 | not tested here |
| Listeners keep firing after return | not tested | |
