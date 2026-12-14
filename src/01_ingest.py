"""OLTP -> OLAP step 1: raw multi-line CSV log -> columnar Parquet (photo dropped).

--source is a file, folder or glob (default raw/intake_log.csv). The CSV is
multiLine (quoted newlines), so Spark cannot split ONE file: one task reads it.
With many files (e.g. --source "raw/parts/*.csv" or raw/daily/), Spark reads
each file in its own task, so the read runs on all cores.

Optional: --until YYYY-MM-DD keeps only intakes on or before that date, so the
rest of the log can be loaded day by day with 06_daily_load.py (demo of the
incremental load).
"""
import argparse
import os
import time
from pyspark.sql import functions as F
from spark_session import (get_spark, DATA, input_bytes, num_partitions,
                           MAX_RECORDS_PER_FILE)
from transform import to_bronze

ap = argparse.ArgumentParser()
ap.add_argument("--until", help="last intake_date to include (YYYY-MM-DD)")
ap.add_argument("--source", default=os.path.join("raw", "intake_log.csv"),
                help="raw CSV file, folder or glob, relative to DATA_ROOT")
args = ap.parse_args()

spark = get_spark("nyc-shelters-01-ingest")
t0 = time.time()
src = os.path.join(DATA, args.source)

raw = (
    spark.read.option("header", True)
    .option("multiLine", True)
    .option("escape", '"')
    .option("inferSchema", False)  # keep everything as string; clean in step 2
    .csv(src)
)
# partition folders (e.g. intake_date=...) come back typed; bronze is all text
raw = raw.select([F.col(c).cast("string").alias(c) for c in raw.columns])
print(f"raw columns: {len(raw.columns)}  input files read in parallel: "
      f"{raw.rdd.getNumPartitions()}")
if args.until:
    raw = raw.filter(F.col("intake_date") <= args.until)  # yyyy-MM-dd sorts as text

bronze = to_bronze(raw)
out = os.path.join(DATA, "bronze", "intakes.parquet")
# number of tasks/files from the input size and the cluster size, not a fixed 16
# (input bytes include the photo column, so bronze files end up smaller)
parts = num_partitions(spark, input_bytes(spark, src))
(bronze.repartition(parts)
 .write.mode("overwrite").option("maxRecordsPerFile", MAX_RECORDS_PER_FILE)
 .parquet(out))

n = spark.read.parquet(out).count()
print(f"rows written: {n:,}  partitions: {parts}  until: {args.until or 'all'}  elapsed: {time.time() - t0:.1f}s")
spark.stop()
