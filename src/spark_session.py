"""Shared SparkSession builder pointed at the standalone cluster."""
import os
from pyspark.sql import SparkSession

MASTER = os.environ.get("SPARK_MASTER", "spark://172.31.39.160:7077")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "data")


def get_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master(MASTER)
        .config("spark.executor.memory", "4g")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
