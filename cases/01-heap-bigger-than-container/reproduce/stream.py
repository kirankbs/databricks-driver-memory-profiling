"""Case 01: a stream whose driver holds a steady live heap while Python peaks every batch.

Arguments: <minutes> <volume for the checkpoint>. The heap size is the only difference between
the two arms and is set on the cluster (spark.driver.memory), not here.

Stand-ins for what our production drivers held:
- live heap: 2 GB of byte arrays on the JVM heap, held for the whole run (state, caches, plans);
- old-gen churn: 64 MB per batch, kept for the last 24 batches, then dropped;
- Python: a 3 GB array allocated, written and freed in every batch (pandas steps, Python workers).
"""

import collections
import sys
import uuid

import numpy as np
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

minutes, volume = int(sys.argv[1]), sys.argv[2]
spark = SparkSession.builder.getOrCreate()
# A heap ByteBuffer is a byte[] that stays in the JVM; Py4J would copy a bare byte[] into Python.
heap_buffer = spark._jvm.java.nio.ByteBuffer.allocate
MB = 1 << 20

live = [heap_buffer(64 * MB) for _ in range(32)]
recent = collections.deque(maxlen=24)


def per_batch(df, batch_id):
    df.groupBy((F.col("value") % 1000).alias("k")).agg(F.sum("value"), F.max("timestamp")).collect()
    recent.append(heap_buffer(64 * MB))
    peak = np.ones(3 * 1024 * MB // 8)
    del peak


query = (
    spark.readStream.format("rate").option("rowsPerSecond", 5000).load()
    .writeStream.foreachBatch(per_batch)
    .option("checkpointLocation", f"{volume}/_checkpoints/{uuid.uuid4()}")
    .trigger(processingTime="30 seconds")
    .start()
)
query.awaitTermination(minutes * 60)
query.stop()
print(f"case01 heap={spark.conf.get('spark.driver.memory', 'default')} batches={query.lastProgress['batchId'] + 1}")
