"""Case 07: every micro-batch runs one pandas step, as applyInPandas or as mapInPandas.

Arguments: <minutes> <applyInPandas|mapInPandas> <volume for the checkpoint>.
The arm with arrowBatchSize slicing switched off is set in the cluster's Spark conf, not here.
"""

import sys
import uuid

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

minutes, step, volume = int(sys.argv[1]), sys.argv[2], sys.argv[3]
spark = SparkSession.builder.getOrCreate()
schema = "k long, value long"
executions = 0


def double(pdf):
    return pdf.assign(value=pdf.value * 2)


def per_batch(df, batch_id):
    global executions
    keyed = df.select((F.col("value") % 20).alias("k"), "value")
    if step == "applyInPandas":
        out = keyed.groupBy("k").applyInPandas(double, schema)
    else:
        out = keyed.mapInPandas(lambda frames: map(double, frames), schema)
    out.write.format("noop").mode("overwrite").save()
    executions += 1


query = (
    spark.readStream.format("rate").option("rowsPerSecond", 20).load()
    .writeStream.foreachBatch(per_batch)
    .option("checkpointLocation", f"{volume}/_checkpoints/{uuid.uuid4()}")
    .trigger(processingTime="2 seconds")
    .start()
)
query.awaitTermination(minutes * 60)
query.stop()
print(f"case07 step={step} executions={executions}")
