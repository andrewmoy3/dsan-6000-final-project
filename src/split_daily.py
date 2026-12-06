"""Demo prep (run once): split the raw log into one folder per intake day,
raw/daily/intake_date=YYYY-MM-DD/, for the days after --after.

This simulates the OLTP system dropping one file per day. Load the days before
--after with `01_ingest.py --until <after>`, then load each later day with
06_daily_load.py. The photo column is dropped here to save space.
"""
import argparse
import os
from pyspark.sql import functions as F
from spark_session import get_spark, DATA

ap = argparse.ArgumentParser()
ap.add_argument("--after", required=True, help="split days after this date (YYYY-MM-DD)")
args = ap.parse_args()

spark = get_spark("nyc-shelters-split-daily")
raw = (
    spark.read.option("header", True).option("multiLine", True)
    .option("escape", '"').option("inferSchema", False)
    .csv(os.path.join(DATA, "raw", "intake_log.csv"))
)
later = raw.drop("intake_photo_b64").filter(F.col("intake_date") > args.after)
out = os.path.join(DATA, "raw", "daily")
(later.repartition("intake_date")
 .write.mode("overwrite").option("header", True).option("escape", '"')
 .partitionBy("intake_date").csv(out))
days = sorted(r[0] for r in later.select("intake_date").distinct().collect())
print(f"wrote {len(days)} day folders to {out}: {days[0] if days else '-'} .. {days[-1] if days else '-'}")
spark.stop()
