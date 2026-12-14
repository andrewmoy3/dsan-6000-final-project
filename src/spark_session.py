"""Shared SparkSession builder pointed at the standalone cluster.

DATA_ROOT sets where raw/bronze/silver data live. The default is the local
data/ folder (one machine only). For a multi-node cluster, point it at shared
storage, e.g. DATA_ROOT=s3a://<bucket>/nyc-shelters, so every worker can read
and write the same files (S3A also needs the hadoop-aws package and AWS
credentials; set SPARK_PACKAGES to the hadoop-aws version that matches your
Spark build).
"""
import math
import os
from pyspark.sql import SparkSession

MASTER = os.environ.get("SPARK_MASTER", "spark://172.31.39.160:7077")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.environ.get("DATA_ROOT", os.path.join(ROOT, "data"))
SILVER = os.path.join(DATA, "silver", "intakes.parquet")
TARGET_FILE_BYTES = 256 * 1024 * 1024   # aim for ~256 MB per task / file
MAX_RECORDS_PER_FILE = 1_000_000        # safety cap for any one Parquet file


def get_spark(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(MASTER)
        .config("spark.executor.memory", "4g")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "16")
        # overwrite only the partitions a job writes, never the whole table
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    )
    if os.environ.get("SPARK_PACKAGES"):
        builder = builder.config("spark.jars.packages", os.environ["SPARK_PACKAGES"])
    return builder.getOrCreate()


def input_bytes(spark: SparkSession, pattern: str) -> int:
    """Total size of the files that match a path or glob (local, HDFS or S3A)."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(pattern)
    fs = path.getFileSystem(conf)
    matches = fs.globStatus(path) or []
    return sum(fs.getContentSummary(m.getPath()).getLength() for m in matches)


def num_partitions(spark: SparkSession, nbytes: int) -> int:
    """Tasks for a job: one per TARGET_FILE_BYTES of data, and at least two
    per core, so small data still uses every core and big data gets more tasks."""
    by_size = math.ceil(nbytes / TARGET_FILE_BYTES)
    return max(by_size, 2 * spark.sparkContext.defaultParallelism, 1)
