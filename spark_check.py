"""Independent backfill check for generated JSONL batches."""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as f

spark = SparkSession.builder.appName("parcel-reconciliation").getOrCreate()
try:
    df = (
        spark.read.json(sys.argv[1])
        .where("event_id is not null and amount_idr > 0")
        .dropDuplicates(["event_id"])
    )
    summary = df.groupBy("kind").agg(
        f.count("*").alias("events"), f.sum("amount_idr").alias("idr")
    )
    summary.orderBy("kind").show()
    summary.write.mode("overwrite").parquet(sys.argv[2])
finally:
    spark.stop()
