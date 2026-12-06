"""EDA for the partition design: how evenly do candidate keys split the rows?

For each candidate column: distinct values, rows per value (min / mean / max),
and skew = max / mean. A good folder-partition key has few values, even rows
(skew near 1), and is a column the dashboard filters on.

Writes outputs/partition_candidates.csv, outputs/rows_by_month.csv and
images/fig-rows-by-month.png. Run after 02_clean.py.
"""
import os
import time
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import functions as F
from spark_session import get_spark, ROOT, SILVER

CANDIDATES = ["intake_month", "intake_date", "household_type",
              "presenting_reason", "intake_dow", "client_display_name"]

spark = get_spark("nyc-shelters-03b-partition-eda")
spark.sparkContext.setLogLevel("ERROR")
t0 = time.time()
s = spark.read.parquet(SILVER).cache()
n = s.count()

rows = []
for c in CANDIDATES:
    st = s.groupBy(c).count().agg(
        F.count("*").alias("distinct_values"),
        F.min("count").alias("min_rows"),
        F.round(F.avg("count")).cast("long").alias("mean_rows"),
        F.max("count").alias("max_rows"),
    ).first()
    rows.append((c, st.distinct_values, st.min_rows, st.mean_rows, st.max_rows,
                 round(st.max_rows / st.mean_rows, 2)))
cand = spark.createDataFrame(
    rows, "column string, distinct_values long, min_rows long, mean_rows long, "
          "max_rows long, skew double").toPandas()
OUT = os.path.join(ROOT, "outputs")
cand.to_csv(os.path.join(OUT, "partition_candidates.csv"), index=False)
print(cand.to_string(index=False))

by_month = s.groupBy("intake_month").count().orderBy("intake_month").toPandas()
by_month.to_csv(os.path.join(OUT, "rows_by_month.csv"), index=False)

fig, ax = plt.subplots(figsize=(7.5, 3))
ax.bar(by_month.intake_month, by_month["count"], color="#1D4ED8")
ax.set_ylabel("Rows (intakes)")
ax.spines[["top", "right"]].set_visible(False)
ax.tick_params(axis="x", labelsize=8)
fig.tight_layout()
fig.savefig(os.path.join(ROOT, "images", "fig-rows-by-month.png"), dpi=150)
print(f"rows={n:,} months={len(by_month)} elapsed={time.time() - t0:.1f}s")
spark.stop()
