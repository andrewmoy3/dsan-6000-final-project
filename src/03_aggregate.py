"""OLAP step 3: daily/monthly/day-of-week summaries for the dashboard (silver -> gold).

Shelter census is MODELED: the log has no exit records, so each household is
counted as present on every night from intake_date up to (not including) its
scheduled follow_up_target_date.
"""
import os
import time
from pyspark.sql import Window, functions as F
from spark_session import get_spark, DATA, ROOT

spark = get_spark("nyc-shelters-03-aggregate")
spark.sparkContext.setLogLevel("ERROR")
t0 = time.time()
s = spark.read.parquet(os.path.join(DATA, "silver", "intakes.parquet"))
OUT = os.path.join(ROOT, "outputs")
GROUP = "household_type"


def save(df, name):
    df.toPandas().to_csv(os.path.join(OUT, f"{name}.csv"), index=False)


# 1) daily intakes (flow)
intakes = s.groupBy(F.col("intake_date").alias("date"), GROUP).agg(
    F.count("*").alias("households"),
    F.sum("persons").alias("persons"),
    F.sum("children_count").alias("children"),
)

# 2) modeled nightly census (stock): explode each stay into its nights
nights = s.withColumn(
    "date", F.explode(F.sequence("intake_date", F.date_sub("stay_end", 1)))
)
census = nights.groupBy("date", GROUP).agg(
    F.count("*").alias("households"),
    F.sum("persons").alias("persons"),
    F.sum("children_count").alias("children"),
)

# 2b) modeled exits: households leave on stay_end. Stored in gold so the daily
# load can update the census as census(d) = census(d-1) + intake(d) - exit(d)
# without reading the full history (see 06_daily_load.py / gold.py).
exits = s.groupBy(F.col("stay_end").alias("date"), GROUP).agg(
    F.count("*").alias("households"),
    F.sum("persons").alias("persons"),
    F.sum("children_count").alias("children"),
)

# fill calendar gaps with explicit zeros so missing days are visible, not hidden
lo, hi = s.agg(F.min("intake_date"), F.max("stay_end")).first()
cal = spark.sql(f"SELECT explode(sequence(DATE'{lo}', DATE'{hi}')) AS date") \
    .crossJoin(s.select(GROUP).distinct())
daily = (
    cal.join(intakes.withColumnsRenamed({c: f"intake_{c}" for c in ["households", "persons", "children"]}),
             ["date", GROUP], "left")
    .join(census.withColumnsRenamed({c: f"census_{c}" for c in ["households", "persons", "children"]}),
          ["date", GROUP], "left")
    .join(exits.withColumnsRenamed({c: f"exit_{c}" for c in ["households", "persons", "children"]}),
          ["date", GROUP], "left")
    .fillna(0)
    .withColumn("dow", F.date_format("date", "E"))
    .withColumn("month", F.date_format("date", "yyyy-MM"))
    .orderBy("date", GROUP)
)
daily.cache()

# check: the running total of (intakes - exits) must equal the exploded census
run = Window.partitionBy(GROUP).orderBy("date").rowsBetween(Window.unboundedPreceding, 0)
bad = daily.withColumn(
    "_run", F.sum(F.col("intake_persons") - F.col("exit_persons")).over(run)
).filter(F.col("_run") != F.col("census_persons"))
n_bad = bad.count()
print(f"census check: {n_bad} day-group rows where running (intake - exit) != census"
      + ("" if n_bad == 0 else "  <- incremental census will differ on these rows"))
save(daily, "daily_by_group")

# 3) monthly summary: average daily census, peak and its date (per proposal)
w = Window.partitionBy("month", GROUP).orderBy(F.desc("census_persons"), "date")
monthly = (
    daily.withColumn("rk", F.row_number().over(w))
    .groupBy("month", GROUP).agg(
        F.round(F.avg("census_persons"), 1).alias("avg_daily_census_persons"),
        F.max("census_persons").alias("peak_census_persons"),
        F.first(F.when(F.col("rk") == 1, F.col("date")), ignorenulls=True).alias("peak_date"),
        F.sum("intake_households").alias("intake_households"),
        F.sum("intake_persons").alias("intake_persons"),
    ).orderBy("month", GROUP)
)
save(monthly, "monthly_by_group")

# 4) day-of-week profile (proposal asked for time-of-day; log only has dates)
# exclude the warm-up week and post-last-intake tail, where the model is biased
last_intake = s.agg(F.max("intake_date")).first()[0]
steady = daily.filter((F.col("date") >= F.date_add(F.lit(lo), 7))
                      & (F.col("date") <= F.lit(last_intake)))
dow = steady.groupBy("dow", GROUP).agg(
    F.round(F.avg("intake_persons"), 1).alias("avg_intake_persons"),
    F.round(F.avg("census_persons"), 1).alias("avg_census_persons"),
)
save(dow, "dow_by_group")

# 5) intake composition for EDA charts
for col in ["presenting_reason", "prior_living_situation_reported",
            "employment_status_reported", "income_status_reported"]:
    save(s.groupBy(col, GROUP).count().orderBy(col, GROUP), f"mix_{col}")
save(s.groupBy("age", GROUP).count().orderBy("age"), "age_by_group")
save(s.select(F.explode(F.split("immediate_needs", r";\s*")).alias("need"))
      .groupBy("need").count().orderBy(F.desc("count")), "immediate_needs")

print(f"GOLD days={daily.select('date').distinct().count()} "
      f"elapsed={time.time() - t0:.1f}s")
spark.stop()
