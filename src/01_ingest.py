"""OLTP -> OLAP step 1: raw multi-line CSV log -> columnar Parquet (photo dropped).

Optional: --until YYYY-MM-DD keeps only intakes on or before that date, so the
rest of the log can be loaded day by day with 06_daily_load.py (demo of the
incremental load).
"""
import argparse
import os
import time
from pyspark.sql import functions as F
from spark_session import get_spark, DATA
from transform import to_bronze

ap = argparse.ArgumentParser()
ap.add_argument("--until", help="last intake_date to include (YYYY-MM-DD)")
args = ap.parse_args()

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
if args.until:
    raw = raw.filter(F.col("intake_date") <= args.until)  # yyyy-MM-dd sorts as text

bronze = to_bronze(raw)
out = os.path.join(DATA, "bronze", "intakes.parquet")
bronze.repartition(16).write.mode("overwrite").parquet(out)

n = spark.read.parquet(out).count()
print(f"rows written: {n:,}  until: {args.until or 'all'}  elapsed: {time.time() - t0:.1f}s")
spark.stop()
