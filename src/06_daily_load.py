"""Incremental daily load: one day of new intakes -> silver (append) -> gold (update).

    python src/06_daily_load.py --date 2026-11-12

Reads only:
  - raw/daily/intake_date=<date>/            (today's new rows, ~400)
  - silver/intakes.parquet/intake_month=<month>/  intake_id only, to skip rows
    already loaded (partition pruning: other months are not opened)
  - outputs/daily_by_group.csv               (gold: days x groups, small)
It never re-reads the full history.

Gold update: each new intake adds 1 household to intake(date) and to
exit(stay_end). The census is then the running sum
    census(d) = census(d-1) + intake(d) - exit(d)
over the small gold table only. Run 05_dashboard.py afterwards to refresh the
dashboard. monthly/dow/mix tables are refreshed by the full build (03).
"""
import argparse
import os
import sys
import time
import pandas as pd
from pyspark.sql import functions as F
from spark_session import get_spark, DATA, ROOT, SILVER
from transform import to_bronze, type_columns, to_silver

ap = argparse.ArgumentParser()
ap.add_argument("--date", required=True, help="intake day to load (YYYY-MM-DD)")
args = ap.parse_args()

spark = get_spark("nyc-shelters-06-daily-load")
spark.sparkContext.setLogLevel("ERROR")
t0 = time.time()
GROUP = "household_type"
METRICS = ["households", "persons", "children"]

# 1) read only today's folder ---------------------------------------------------
day_dir = os.path.join(DATA, "raw", "daily", f"intake_date={args.date}")
raw = (
    spark.read.option("header", True).option("multiLine", True)
    .option("escape", '"').option("inferSchema", False)
    .csv(day_dir)
)
if "intake_date" not in raw.columns:  # partitionBy moved it into the folder name
    raw = raw.withColumn("intake_date", F.lit(args.date))
new = to_silver(type_columns(to_bronze(raw)))

# 2) new rows not yet in silver ---------------------------------------------
silver_cols = spark.read.parquet(SILVER).columns  # schema only, from the footer
months = [r[0] for r in new.select("intake_month").distinct().collect()]
loaded = (spark.read.parquet(SILVER)
          .filter(F.col("intake_month").isin(months))  # opens only these folders
          .select("intake_id"))
new = new.join(loaded, "intake_id", "left_anti").select(*silver_cols).cache()
n = new.count()
if n == 0:
    print(f"{args.date}: no new intakes (already loaded?) - nothing written")
    spark.stop()
    sys.exit(0)


# 3) gold delta -> append to silver -> update gold ----------------------------
def flow(date_col, prefix):
    return new.groupBy(F.col(date_col).alias("date"), GROUP).agg(
        F.count("*").alias(f"{prefix}_households"),
        F.sum("persons").alias(f"{prefix}_persons"),
        F.sum("children_count").alias(f"{prefix}_children"),
    )


delta = (flow("intake_date", "intake")
         .join(flow("stay_end", "exit"), ["date", GROUP], "outer")
         .fillna(0).toPandas())
delta["date"] = pd.to_datetime(delta["date"])

# append AFTER the delta is collected: this write changes silver, so Spark drops
# the cache of `new`; a later action would re-run the anti-join and find 0 rows
(new.repartition("intake_month")
 .write.mode("append").partitionBy("intake_month").parquet(SILVER))

gold_path = os.path.join(ROOT, "outputs", "daily_by_group.csv")
gold = pd.read_csv(gold_path, parse_dates=["date"])
flows = [f"{k}_{m}" for k in ("intake", "exit") for m in METRICS]
missing = [c for c in flows if c not in gold.columns]
if missing:
    sys.exit(f"gold has no {missing}: re-run 03_aggregate.py once to add exit columns")

dates = pd.date_range(min(gold.date.min(), delta.date.min()),
                      max(gold.date.max(), delta.date.max()))
groups = sorted(set(gold[GROUP]) | set(delta[GROUP]))
grid = pd.MultiIndex.from_product([dates, groups], names=["date", GROUP])
g = gold.set_index(["date", GROUP])[flows].reindex(grid, fill_value=0)
d = delta.groupby(["date", GROUP])[flows].sum().reindex(grid, fill_value=0)
g = (g + d).round().astype("int64")
for m in METRICS:  # census(d) = census(d-1) + intake(d) - exit(d)
    g[f"census_{m}"] = (g[f"intake_{m}"] - g[f"exit_{m}"]).groupby(level=GROUP).cumsum()
g = g.reset_index()
g["dow"] = g.date.dt.strftime("%a")
g["month"] = g.date.dt.strftime("%Y-%m")
g["date"] = g.date.dt.strftime("%Y-%m-%d")
g = g[gold.columns].sort_values(["date", GROUP])

tmp = gold_path + ".tmp"
g.to_csv(tmp, index=False)
os.replace(tmp, gold_path)  # swap in one step: the dashboard never sees half a file

print(f"{args.date}: +{n} intakes -> silver/intake_month={','.join(months)}/; "
      f"gold rows {len(gold)} -> {len(g)}; elapsed {time.time() - t0:.1f}s. "
      f"Next: python src/05_dashboard.py")
spark.stop()
