"""OLTP -> OLAP step 2: type, validate, and enrich the intake log (bronze -> silver).

Writes a data-quality summary to outputs/data_quality.csv for the report.
Silver is partitioned by intake_month (silver/intakes.parquet/intake_month=YYYY-MM/),
so the daily load and date-range queries read only the months they need.
"""
import os
import time
from pyspark.sql import functions as F
import math
from spark_session import (get_spark, DATA, ROOT, SILVER, input_bytes,
                           TARGET_FILE_BYTES, MAX_RECORDS_PER_FILE)
from transform import INT_COLS, DATE_COLS, CONSTANT_COLS, type_columns, to_silver

spark = get_spark("nyc-shelters-02-clean")
spark.sparkContext.setLogLevel("ERROR")
t0 = time.time()
BRONZE = os.path.join(DATA, "bronze", "intakes.parquet")
bronze = spark.read.parquet(BRONZE)
typed = type_columns(bronze)

# --- data-quality checks (each row of the report = one check) ---------------
n = typed.count()
checks = [
    ("rows", n),
    ("distinct intake_id", typed.select("intake_id").distinct().count()),
]
for c in bronze.columns:
    if c == "_ingest_ts":
        continue
    checks.append((f"null/blank raw: {c}",
                   bronze.filter(F.col(c).isNull() | (F.trim(c) == "")).count()))
for c in INT_COLS + DATE_COLS:
    checks.append((f"failed cast: {c}",
                   typed.filter(F.col(c).isNull()).count()))
checks += [
    ("follow_up_target_date != intake_date + follow_up_days",
     typed.filter(F.date_add("intake_date", F.col("follow_up_days"))
                  != F.col("follow_up_target_date")).count()),
    ("note_word_count != words in intake_note",
     typed.filter(F.size(F.split(F.trim("intake_note"), r"\s+"))
                  != F.col("note_word_count")).count()),
    ("family household with 0 children",
     typed.filter((F.col("household_type") == "Family with children")
                  & (F.col("children_count") == 0)).count()),
    ("non-family household with children",
     typed.filter((F.col("household_type") != "Family with children")
                  & (F.col("children_count") > 0)).count()),
]
constant_cols = [c for c in bronze.columns
                 if c != "_ingest_ts" and bronze.select(c).distinct().count() == 1]
checks.append(("constant columns (dropped): " + ", ".join(constant_cols),
               len(constant_cols)))
if sorted(constant_cols) != sorted(CONSTANT_COLS):
    print(f"WARNING: constant columns {constant_cols} differ from "
          f"transform.CONSTANT_COLS {CONSTANT_COLS}; silver drops the fixed list")

os.makedirs(os.path.join(ROOT, "outputs"), exist_ok=True)
spark.createDataFrame(checks, "check string, value long").toPandas().to_csv(
    os.path.join(ROOT, "outputs", "data_quality.csv"), index=False)

# --- enrich + write silver ----------------------------------------------------
silver = to_silver(typed)
# full rebuild: replace the whole table (static), so months from an older run
# do not stay behind; the daily load uses dynamic mode instead
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
# repartition by month first (one shuffle), so a month folder is written by
# its own task(s), not as one small file per task. A big month is split into
# k parts by a hash of intake_id (deterministic, so a retried task gets the same
# rows), so one month is not one huge task. k = 1 at our size: 1 file per month.
months = silver.select("intake_month").distinct().count()
k = max(1, math.ceil(input_bytes(spark, BRONZE) / months / TARGET_FILE_BYTES))
(silver.withColumn("_part", F.pmod(F.hash("intake_id"), F.lit(k)))
 .repartition(months * k, "intake_month", "_part")
 .drop("_part")
 .write.mode("overwrite").option("maxRecordsPerFile", MAX_RECORDS_PER_FILE)
 .partitionBy("intake_month").parquet(SILVER))
print(f"SILVER rows={n:,} cols={len(silver.columns)} months={months} "
      f"parts_per_month={k} dropped={CONSTANT_COLS} elapsed={time.time() - t0:.1f}s")
spark.stop()
