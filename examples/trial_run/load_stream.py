"""A small stream for the trial run: rate source, a pandas step per batch, runs for N minutes."""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

minutes = int(sys.argv[1]) if len(sys.argv) > 1 else 70
spark = SparkSession.builder.getOrCreate()


def process(batch_df, batch_id):
    by_key = batch_df.groupBy((F.col("value") % 100).alias("key")).agg(F.count("*").alias("n"))
    pdf = by_key.toPandas()
    if batch_id % 30 == 0:
        print(f"batch {batch_id}: {len(pdf)} keys, {int(pdf.n.sum())} rows", flush=True)


query = (
    spark.readStream.format("rate")
    .option("rowsPerSecond", 2000)
    .load()
    .writeStream.foreachBatch(process)
    .trigger(processingTime="10 seconds")
    .option("checkpointLocation", "/local_disk0/tmp/trial_run_checkpoint")
    .start()
)
query.awaitTermination(minutes * 60)
query.stop()
