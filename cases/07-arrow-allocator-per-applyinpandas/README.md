# 07: one Arrow allocator per applyInPandas execution, off-heap

Every `groupBy().applyInPandas()` task leaves one Arrow `ChildAllocator` open on the driver, along with the direct-memory buffers it reserved. That memory sits outside the Java heap, so `spark.driver.memory` can't cap it and a full GC can't free it. The heap looks healthy while the container fills.

## Symptom

The process grows while the live heap stays flat. NMT shows it under "Other" (Unsafe allocations), and the driver's `/metrics/json` shows it as `NettyDirectMemory` and `JvmDirectMemory`. In a class histogram the culprit is easy to miss: `org.apache.arrow.memory.ChildAllocator` instances are a few dozen bytes each on the heap.

On our production IoT stream the open allocators went 10 → 217 → 409 at 1, 25 and 49 hours, and Netty's pooled chunks went 32 → 156 → 272 MiB. That's 160-172 MiB a day. By 280 hours it held about 1.9 GiB of a 10.8 GiB container.

## How to tell

Count the open allocators and the finished Arrow tasks:

```
jcmd <driver pid> GC.class_histogram | grep 'arrow.memory.ChildAllocator'
grep -c "Times: total" log4j-*
```

An Arrow Python runner logs `Times: total` when a task finishes. If open allocators equal finished tasks, none were ever closed. memprobe records both direct-memory pools every minute; set `MEMPROBE_HISTOGRAM_CLASSES='arrow\.memory\.ChildAllocator|PoolChunk'` to keep the classes in the histogram.

## Root cause

With Arrow batch slicing on (the 17.3 default, `spark.databricks.execution.python.arrowBatchSize.slicing.enabled`), the grouped path creates a second writer and sends the data through it group by group. The first writer is never used and never closed, so its allocator and buffers stay reserved. No "Memory was leaked" line appears, because nothing ever tries to close it.

`mapInPandas` doesn't take that path.

## Reproduce

`reproduce/stream.py` is a rate source at 20 rows/s with a 2 s trigger. Each `foreachBatch` keys the rows by `value % 20` and runs one pandas function over them. `job.yml` runs three single-node drivers for 150 minutes:

| arm | what changes |
|---|---|
| `apply` | `groupBy("k").applyInPandas(...)`, runtime defaults |
| `apply_no_slicing` | the same, with `spark.databricks.execution.python.arrowBatchSize.slicing.enabled=false` |
| `map` | the same function through `mapInPandas` |

```
./run.sh <profile> case07
```

## What our run showed

DBR 17.3.26, Standard_E2ds_v6. Data in `sample_data/`, charts in `analyze.ipynb`.

| | applyInPandas | slicing off | mapInPandas |
|---|---|---|---|
| executions in 150 min | 4,493 | 4,493 | 4,495 |
| `ChildAllocator` at the last histogram | 4,423 | 1 | 2 |
| `Times: total` lines by then | 4,423 | 4,415 | 8,832 |
| Netty direct memory, first → last | 28 → 292 MB | 20 → 20 MB | 20 → 20 MB |

Open allocators minus `Times: total` lines was 0 at every one of the 15 histograms. The leaking arm added 1,806 allocators and 113 MB of direct memory an hour, about 64 KB per allocator, in whole 4 MiB Netty chunks (66 of them). Our frames are tiny. With production-sized groups each allocator held about 0.6 MiB.

## Fix

Either one stops it:

- `spark.databricks.execution.python.arrowBatchSize.slicing.enabled false` on the cluster. One line, no code change.
- Rewrite the step as `mapInPandas`. If the function needs whole groups, repartition by the key, concatenate the iterator's frames and group inside the pandas function.

A bigger or smaller heap does nothing here. That's the trap: after right-sizing the heap (case 01), this growth was what was left.

## What we got wrong

We first said this leak scaled with shuffle partitions, and expected 8 partitions to help. It doesn't. Each micro-batch is small, so Spark coalesces it to one task before `applyInPandas`, which means one leaked allocator per execution whatever the partition count. We also called a 5 GB heap "fits" after 22 hours; by 97 hours the off-heap growth had used up the headroom.

## Verdict

| Claim | Verdict | Evidence |
|---|---|---|
| One allocator stays open per applyInPandas execution | proven | open allocators = `Times: total` lines at all 15 histograms |
| Turning slicing off stops it | proven | 1 allocator after 4,493 executions, direct memory flat |
| `mapInPandas` doesn't leak | proven | 2 allocators after 4,495 executions |
| Happens on the current 17.3 runtime | proven | DBR 17.3.26 |
| Cost per allocator | depends on data | 64 KB here, about 0.6 MiB in production |
