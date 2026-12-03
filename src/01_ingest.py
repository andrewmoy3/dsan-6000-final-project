"""OLTP -> OLAP step 1: raw multi-line CSV log -> columnar Parquet (photo dropped)."""
import os
import time
from pyspark.sql import functions as F
from spark_session import get_spark, DATA

spark = get_spark("nyc-shelters-01-ingest")
t0 = time.time()

raw = (
    spark.read.option("header", True)
    .option("multiLine", True)
    .option("escape", '"')
    .option("inferSchema", False)  # keep everything as string; clean in step 2
    .csv(os.path.join(DATA, "raw", "intake_log.csv"))
)
print("raw columns:", len(raw.columns))

bronze = raw.drop("intake_photo_b64").withColumn(
    "_ingest_ts", F.current_timestamp()
)
out = os.path.join(DATA, "bronze", "intakes.parquet")
bronze.repartition(16).write.mode("overwrite").parquet(out)

n = spark.read.parquet(out).count()
print(f"rows written: {n:,}  elapsed: {time.time() - t0:.1f}s")
spark.stop()
