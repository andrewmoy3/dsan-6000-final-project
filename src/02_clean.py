"""OLTP -> OLAP step 2: type, validate, and enrich the intake log (bronze -> silver).

Writes a data-quality summary to outputs/data_quality.csv for the report.
"""
import os
import time
from pyspark.sql import functions as F
from spark_session import get_spark, DATA, ROOT

spark = get_spark("nyc-shelters-02-clean")
spark.sparkContext.setLogLevel("ERROR")
t0 = time.time()
bronze = spark.read.parquet(os.path.join(DATA, "bronze", "intakes.parquet"))

INT_COLS = ["age", "children_count", "reported_housing_instability_days",
            "follow_up_days", "note_word_count"]
DATE_COLS = ["intake_date", "follow_up_target_date"]
BOOL_COLS = ["synthetic_data", "housing_eligibility_verified"]

typed = bronze
for c in INT_COLS:
    typed = typed.withColumn(c, F.col(c).cast("int"))
for c in DATE_COLS:
    typed = typed.withColumn(c, F.to_date(c, "yyyy-MM-dd"))
for c in BOOL_COLS:
    typed = typed.withColumn(c, F.lower(F.col(c)) == "true")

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

os.makedirs(os.path.join(ROOT, "outputs"), exist_ok=True)
spark.createDataFrame(checks, "check string, value long").toPandas().to_csv(
    os.path.join(ROOT, "outputs", "data_quality.csv"), index=False)

# --- enrich + write silver ----------------------------------------------------
silver = (
    typed.drop(*constant_cols, "_ingest_ts")
    .withColumn("persons", 1 + F.coalesce("children_count", F.lit(0)))
    .withColumn("children_known", F.col("children_count").isNotNull())
    .withColumn("stay_end", F.col("follow_up_target_date"))  # modeled exit
    .withColumn("intake_dow", F.date_format("intake_date", "E"))
    .withColumn("intake_month", F.date_format("intake_date", "yyyy-MM"))
)
silver.write.mode("overwrite").parquet(os.path.join(DATA, "silver", "intakes.parquet"))
print(f"SILVER rows={n:,} cols={len(silver.columns)} dropped={constant_cols} "
      f"elapsed={time.time() - t0:.1f}s")
spark.stop()
