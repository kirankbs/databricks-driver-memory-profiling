# Databricks driver memory profiling

Scripts, queries and a test I used to find out why long-running Structured Streaming drivers on Databricks kept dying with "The driver has been killed unexpectedly ... likely because it ran out of memory". Three jobs, single-node job clusters, DBR 17.3 LTS.

None of them had a heap leak. The live heap after a full GC was flat at about 2 GB. The default driver heap was 7.67 GiB on a 16 GB node, and the heap plus the chauffeur JVM, the Python workers and the JVM's own non-heap memory didn't fit the container. The kernel swapped heap pages out, and every full GC read them back in: 70 s median, and one of 327 s that the watchdog didn't wait for. Setting `spark.driver.memory` to 5g took the median full GC to 4 s, with the same live heap.

The write-up with the charts: [Your Databricks driver heap is too big](https://kirankbs.com/blog/databricks-driver-heap-too-big/).

## What's here

```
init_scripts/memprobe.sh       driver-only init script: swap, RSS and swap per process, NMT, direct memory,
                               class histograms and optional heap dumps, as "memprobe" lines in driver stderr
bundle_snippets/job_cluster.yml  log delivery, the init script, heap size, process-tree metrics, NMT, G1 flags
tools/gc_floor.py              hourly live-heap floor and full-GC seconds from driver stdout (GC log)
tools/memprobe_report.py       RSS and swap per process role (driver JVM, chauffeur, Python) from memprobe lines
sql/                           system-table queries: paging, iowait minutes, how runs ended, node memory
tools/leak_series.py           class counts, direct memory and log-line counts per histogram, for leak runs
cases/NN-*/                    one problem per folder: README, a reproduction with a broken and a fixed arm,
                               sample_data/ from our own run, analyze.ipynb with the charts
sample_data/                   synthetic logs in the real formats, so the tools run without a workspace
```

Tested on DBR 17.3 LTS: `./run.sh <profile>` deploys a small stream with all of this switched on and checks each part on the cluster (9 of 9 passing on an Azure trial workspace, Standard_E2ds_v6). `tests/` and the local cases run with `pytest`.

## Cases

| # | Problem | Reproduces on |
|---|---|---|
| [02](cases/02-twenty-scans/) | One DataFrame, twenty scans | local PySpark, Free Edition |
| [05](cases/05-state-store-coordinator-refs/) | A state-store coordinator ref per partition per batch, never released | single-node job cluster |
| [06](cases/06-await-callback-per-poll/) | A blocked entry point leaks one Scala callback per poll | single-node job cluster |
| [07](cases/07-arrow-allocator-per-applyinpandas/) | One Arrow allocator per `applyInPandas` execution, off-heap | single-node job cluster |
| [09](cases/09-collect-socket-kill/) | A 15-second socket on `collect()` kills every stream on the driver | local PySpark |

Run a case with `./run.sh <profile> case05`. Case 01 (heap bigger than the container) has its job in place; the write-up follows when the run finishes.

## The checks, in order

**0. Make the logs outlive the cluster.** Everything below reads driver logs or the event log. On a job cluster they're gone when the cluster terminates, unless `cluster_log_conf` sends them somewhere (see `bundle_snippets/job_cluster.yml`). If the job's identity can't write there, delivery fails without failing the run. Check `cluster_log_status.last_exception` in `databricks clusters get <cluster-id>` after the first run.

**1. How did it die?** The last lines of driver stderr:

| Last thing in stderr | What it means |
|---|---|
| `Hard killed Driver ... after unresponsive for 300 seconds` | The watchdog gave up, almost always during a long full GC |
| `Killed`, with no "Hard killed" before it | The kernel OOM killer |
| `java.lang.OutOfMemoryError` | The heap or direct memory really ran out. A different problem from the one this repo is about |

**2. Is the live heap growing?**

```bash
python tools/gc_floor.py /Volumes/ops/logs/cluster_logs/<cluster-id>/driver/
```

`floor_mb` is the smallest heap after a full GC in each hour: what was still reachable. Flat floor, growing `longest_full_s`: suspect paging. Rising floor: something is holding on, go to step 5.

Try it on the sample data: `python tools/gc_floor.py sample_data/stdout_default_heap`, then `sample_data/stdout_5g_heap`.

**3. Is the node paging?** `sql/node_paging_hourly.sql` gives hourly maximums of memory, swap and iowait from `system.compute.node_timeline`. `sql/driver_iowait_minutes.sql` gives the minutes with iowait of 20% or more. In our case 57% of those minutes fell inside a full GC: median iowait was 25.8% inside full GCs and 1.1% outside.

**4. Who is using the container?** Add `memprobe.sh` and process-tree metrics, then:

```bash
python tools/memprobe_report.py /Volumes/ops/logs/cluster_logs/<cluster-id>/driver/
```

You get RSS and swap for the driver JVM, the chauffeur JVM (a second JVM with its own 1 GB heap, 1.25-1.85 GB RSS on our nodes), Python and everything else. If the driver JVM's RSS plus swap is close to its `-Xmx` while the floor from step 2 is a third of that, the heap is too big.

**5. Only then: NMT, class histograms, heap dumps.** memprobe logs a native memory summary hourly and a class histogram every 6 hours, and can take heap dumps. They're worth it once the driver isn't paging. Before that, every measurement includes the cost of reading pages back from swap.

## How big should the heap be?

About 3x the live heap floor from step 2. Then check that heap + ~1.5 GiB JVM non-heap + ~1.9 GB chauffeur + your Python peak fits the container. On our 16 GB nodes that was 5g for a live set of about 2 GB. I haven't tested how low it can go: a heap close to the live set trades paging for back-to-back full GCs.

What a smaller heap doesn't fix is anything that really grows. One of our 5g drivers still grew about 0.25 GiB a day in direct memory, outside the heap, and was 0.39 GiB over the container again by 99 hours. Underneath were leaks in the runtime and, on another stream, native growth in our own pandas code. That's the next part of the series.

## Errors that were really memory

| Error | What was underneath |
|---|---|
| "The driver has been killed unexpectedly ... ran out of memory" | A full GC paging the heap back from swap, then the 300 s watchdog or the OOM killer |
| "Unexpected error importing the Python wheel" | GC pauses stalled the driver's control channel until a 300 s task-start timeout expired. The wheel was fine |
| `[CANNOT_OPEN_SOCKET]` on `collect()` | A 15 s localhost handshake that landed inside a GC pause or a Python swap stall |
| `DriverStartupTimeout` | Not memory. A slow VM missed the 300 s bring-up deadline. It's here so you don't chase it |

## Running the demo and tests

Needs Python 3.10+ and JDK 17.

```bash
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
JAVA_HOME=/path/to/jdk17 .venv/bin/python -m pytest
```

`cases/02-twenty-scans` builds per-window features the way our stream did: read a 15-minute window from a table, split it by event type, and join the parts. The test counts `FileSourceScanExec` nodes in the physical plan that gets written. Reusing the window DataFrame gives 11 scans of the same table; in production the same shape gave 20, and on Delta each one cached its own copy of the table state on the driver. Persisting the window once and unpersisting it after the write gives 0.

### On Databricks Free Edition

`cases/02-twenty-scans/reproduce/free_edition_scan_count.py` runs the same scan count on serverless, at no cost. Add the repo as a Git folder (Workspace → Create → Git folder), open the notebook and Run all. On Free Edition it prints:

```
window DataFrame reused across joins: 11 scans of workspace.scan_count_demo.device_events
window staged once, features from it: 0 scans of workspace.scan_count_demo.device_events
                                     (11 scans of the small staged table)
same rows from both versions
```

Serverless has no `persist()`, so the fix there is to write the window to a small table once and build the features from that. Everything else in this repo needs classic compute: init scripts, heap size and log delivery can't be set on serverless. `examples/trial_run/` runs those on a real job cluster.

## Coming next

v0.2: a job task that copies heap dumps from the driver's local disk to a volume (the init script can't write there), a pure-Python HPROF parser for when Eclipse MAT isn't an option, and a notebook template that puts all of the above on one page.

## License

MIT
