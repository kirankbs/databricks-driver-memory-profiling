# 05: a state-store coordinator ref per partition per batch, never released

Single-node clusters only. Each time a stateful operator touches a state store, the driver builds a fresh RPC ref to the `StateStoreCoordinator`. Something in the runtime keeps every one of those refs. At the default 200 shuffle partitions that adds up to hundreds of refs a batch, and they last until the driver dies.

## Symptom

The live heap floor creeps up and never comes back down. Nothing in the job's own code changes. In a class histogram, `org.apache.spark.rpc.netty.NettyRpcEndpointRef` keeps climbing, and so do `RpcEndpointAddress`, `RpcAddress`, `RpcTimeout` and `FiniteDuration`, all at the same count.

On our production IoT stream (single node, two stateful queries) the 8-partition twin went 792 → 19,472 → 38,152 → 56,884 refs at 1, 25, 49 and 73 hours. That's 777 an hour. The same stream at 200 partitions made about 19,000 an hour.

## How to tell

Two counts that should never match, but do:

```
jcmd <driver pid> GC.class_histogram | grep NettyRpcEndpointRef
grep -c "Retrieved reference to StateStoreCoordinator" log4j-*
```

When the heap count follows the log count line for line, every ref the driver ever asked for is still alive. memprobe takes the histogram for you; set `MEMPROBE_HISTOGRAM_CLASSES=NettyRpcEndpointRef` so the class stays in the output after it drops out of the top 60. `tools/leak_series.py` puts both counts in one table.

## Root cause

A single-node cluster runs stateful tasks inside the driver JVM. Every state-store access asks the driver for a coordinator ref, about three times per partition per micro-batch with a windowed count. On Databricks those refs end up in a static collection in `RpcUtils` that nothing ever removes from. Open-source Spark doesn't have that collection, which is why you won't see this locally.

Each ref costs at least 136 bytes in the five objects that grow with it, before any strings. That isn't much per ref. The problem is the rate.

## Reproduce

`reproduce/stream.py` runs a rate source into a 1-minute windowed count with a 1-minute watermark, 10 s trigger, noop sink. `job.yml` runs it on two identical single-node drivers for 150 minutes, one with `spark.sql.shuffle.partitions=200` and one with 8.

```
./run.sh <profile> case05
```

Each arm has a summary task that prints the leak series from its own driver's logs when the stream ends.

## What our run showed

DBR 17.3.26, Standard_E2ds_v6 (2 vCPU, 16 GB). Data in `sample_data/`, charts in `analyze.ipynb`.

| | 200 partitions | 8 partitions |
|---|---|---|
| batches in 150 min | 551 | 900 |
| refs on the heap at the last histogram | 363,752 | 23,127 |
| coordinator-ref log lines by then | 363,727 | 23,104 |
| refs per hour | 149,081 | 9,379 |
| refs per partition per batch | 3.3 | 3.2 |
| MB per hour, three tracked classes | 12.5 | 0.8 |

The 200-partition driver never kept up with the 10 s trigger on 2 cores, which is why it ran fewer batches. Heap count minus log lines stayed between 23 and 59 the whole run at 200 partitions and at 23 at 8 partitions. The extra 23 is refs that exist without a log line. The jumps come from histograms taken mid-batch, when some refs already exist but their log lines carry a later timestamp.

## Fix

There's no fix you can apply from your side yet. Two ways to make it smaller:

- Use fewer shuffle partitions: 8 instead of 200 cuts the refs 25×. The state store keeps the partition count from the first run, so changing it means a new checkpoint for that query.
- Run with workers. By mechanism, stateful tasks on executors don't go through the driver's coordinator lookup. We didn't test a multi-node cluster.

Fewer partitions only slows the leak. A stream that runs for weeks still needs a planned restart.

## What we got wrong

The first heap dump put the cost at 600 bytes a ref and about 290 MB a day. Three dumps later it was closer to 200 bytes, because the host strings are shared between refs. Projecting a leak from one dump is how you end up quoting a number three times too high.

## Verdict

| Claim | Verdict | Evidence |
|---|---|---|
| Every coordinator ref the driver logs stays on the heap | proven | heap minus log stays 23-59 while both counts pass 363,000 |
| Growth scales with shuffle partitions | proven | 3.3 and 3.2 refs per partition per batch at 200 and 8 |
| Happens on the current 17.3 runtime | proven | DBR 17.3.26 |
| Doesn't happen in open-source Spark | by code reading | the static collection isn't in Apache Spark |
| A worker node avoids it | not tested | |
