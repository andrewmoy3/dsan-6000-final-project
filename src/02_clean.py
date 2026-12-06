"""OLTP -> OLAP step 2: type, validate, and enrich the intake log (bronze -> silver).

Writes a data-quality summary to outputs/data_quality.csv for the report.
Silver is partitioned by intake_month (silver/intakes.parquet/intake_month=YYYY-MM/),
so the daily load and date-range queries read only the months they need.
"""
import os
import time
from pyspark.sql import functions as F
from spark_session import get_spark, DATA, ROOT, SILVER
from transform import INT_COLS, DATE_COLS, CONSTANT_COLS, type_columns, to_silver

spark = get_spark("nyc-shelters-02-clean")
spark.sparkContext.setLogLevel("ERROR")
t0 = time.time()
bronze = spark.read.parquet(os.path.join(DATA, "bronze", "intakes.parquet"))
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
# repartition by month first (one shuffle), so each month folder gets one file,
# not one small file per task
(silver.repartition("intake_month")
 .write.mode("overwrite").partitionBy("intake_month").parquet(SILVER))
months = spark.read.parquet(SILVER).select("intake_month").distinct().count()
print(f"SILVER rows={n:,} cols={len(silver.columns)} months={months} "
      f"dropped={CONSTANT_COLS} elapsed={time.time() - t0:.1f}s")
spark.stop()
