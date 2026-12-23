"""Case 06: the same stream, with the task's Python command either blocked on it or already finished.

Arguments: <minutes> <block|return> <volume for the checkpoint>.
"block" waits in awaitAnyTermination, as most streaming entry points do. "return" starts the
stream and lets the script end; the task keeps running while the query does, until the job's
timeout stops it.
"""

import sys
import uuid

from pyspark.sql import SparkSession

minutes, mode, volume = int(sys.argv[1]), sys.argv[2], sys.argv[3]
spark = SparkSession.builder.getOrCreate()

(
    spark.readStream.format("rate").option("rowsPerSecond", 10).load()
    .writeStream.format("noop")
    .option("checkpointLocation", f"{volume}/_checkpoints/{uuid.uuid4()}")
    .trigger(processingTime="10 seconds")
    .start()
)
if mode == "block":
    spark.streams.awaitAnyTermination(minutes * 60)
    for q in spark.streams.active:
        q.stop()
print(f"case06 mode={mode} entry point returned")
