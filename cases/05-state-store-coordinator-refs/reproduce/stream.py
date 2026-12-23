"""Case 05: a windowed count on a single-node cluster, run with 200 or 8 shuffle partitions.

Arguments: <minutes> <shuffle partitions> <volume for the checkpoint>.
"""

import sys
import uuid

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

minutes, partitions, volume = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
spark = SparkSession.builder.getOrCreate()
# The state store keeps the partition count of the first run in the checkpoint.
spark.conf.set("spark.sql.shuffle.partitions", partitions)

counts = (
    spark.readStream.format("rate").option("rowsPerSecond", 100).load()
    .withWatermark("timestamp", "1 minute")
    .groupBy(F.window("timestamp", "1 minute"), (F.col("value") % 10).alias("key"))
    .count()
)
query = (
    counts.writeStream.format("noop").outputMode("append")
    .option("checkpointLocation", f"{volume}/_checkpoints/{uuid.uuid4()}")
    .trigger(processingTime="10 seconds")
    .start()
)
query.awaitTermination(minutes * 60)
query.stop()
print(f"case05 partitions={partitions} batches={query.lastProgress['batchId'] + 1}")
