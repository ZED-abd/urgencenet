import os
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
LOCAL = os.getenv("URGENCENET_LOCAL") == "1"
OUT = ROOT / "outputs" / "local-spark" if LOCAL else ROOT / "outputs"
OUT.mkdir(parents=True, exist_ok=True)
# Hadoop encode lui-même les espaces des chemins Windows.
HISTORY = (ROOT / "data/urgences_history.jsonl").as_posix() if LOCAL else "s3a://lake/bronze/history/urgences_history.jsonl"
FACILITIES = (ROOT / "data/facilities.json").as_posix() if LOCAL else "s3a://lake/bronze/reference/facilities.json"
SILVER = (ROOT / "outputs/silver-local").as_posix() if LOCAL else "s3a://lake/silver/urgences_history/"
PACKAGES = [
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6",
    "io.delta:delta-spark_2.12:3.3.2",
]


def session(name):
    builder = (SparkSession.builder.appName(name)
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.default.parallelism", "2"))
    if LOCAL:
        event_dir = ROOT / "outputs/spark-events-local"
        event_dir.mkdir(exist_ok=True)
        builder = builder.master("local[2]").config("spark.eventLog.dir", event_dir.as_uri())
    else:
        # Jupyter héberge le driver et le même binaire Python équipe les workers.
        builder = (builder.master("spark://spark-master:7077")
                   .config("spark.driver.host", "jupyter")
                   .config("spark.driver.bindAddress", "0.0.0.0")
                   .config("spark.cores.max", "2")
                   .config("spark.executor.cores", "1")
                   .config("spark.executor.memory", "512m")
                   .config("spark.jars.ivy", "/ivy")
                   .config("spark.jars.packages", ",".join(PACKAGES))
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                   .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
                   .config("spark.hadoop.fs.s3a.path.style.access", "true")
                   .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
                   .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
                   .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
                   .config("spark.eventLog.dir", "file:///spark-events"))
    spark = builder.config("spark.eventLog.enabled", "true").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    assert spark.version == pyspark.__version__, (spark.version, pyspark.__version__)
    if not LOCAL:
        assert spark.version == "3.5.6", spark.version
        assert spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion() == "3.3.4"
    return spark

