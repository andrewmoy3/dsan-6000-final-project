"""Shared bronze -> silver transformation, used by the full build (02_clean.py)
and the incremental daily load (06_daily_load.py), so both write the same schema.
"""
from pyspark.sql import DataFrame, functions as F

INT_COLS = ["age", "children_count", "reported_housing_instability_days",
            "follow_up_days", "note_word_count"]
DATE_COLS = ["intake_date", "follow_up_target_date"]
BOOL_COLS = ["synthetic_data", "housing_eligibility_verified"]

# Columns with one value in the full log (see outputs/data_quality.csv).
# Fixed list, so that a one-day batch (where many columns look constant)
# drops exactly the same columns as the full build.
CONSTANT_COLS = ["synthetic_data", "program_type", "contact_type",
                 "referral_status", "housing_eligibility_verified", "staff_role"]


def to_bronze(raw: DataFrame) -> DataFrame:
    """Raw CSV rows -> bronze: drop the photo blob, stamp the ingest time."""
    return raw.drop("intake_photo_b64").withColumn("_ingest_ts", F.current_timestamp())


def type_columns(bronze: DataFrame) -> DataFrame:
    """Cast the all-string bronze columns to their real types."""
    typed = bronze
    for c in INT_COLS:
        typed = typed.withColumn(c, F.col(c).cast("int"))
    for c in DATE_COLS:
        typed = typed.withColumn(c, F.to_date(c, "yyyy-MM-dd"))
    for c in BOOL_COLS:
        typed = typed.withColumn(c, F.lower(F.col(c)) == "true")
    return typed


def to_silver(typed: DataFrame) -> DataFrame:
    """Typed bronze -> silver rows (drop constant columns, add derived columns)."""
    return (
        typed.drop(*CONSTANT_COLS, "_ingest_ts")
        .withColumn("persons", 1 + F.coalesce("children_count", F.lit(0)))
        .withColumn("children_known", F.col("children_count").isNotNull())
        .withColumn("stay_end", F.col("follow_up_target_date"))  # modeled exit
        .withColumn("intake_dow", F.date_format("intake_date", "E"))
        .withColumn("intake_month", F.date_format("intake_date", "yyyy-MM"))
    )
