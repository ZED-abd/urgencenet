import os

from pyspark.sql import functions as F

from event_schema import EVENT_SCHEMA, FACILITY_SCHEMA
from spark_env import LOCAL, ROOT


OFFICIAL_FACILITIES = ROOT / "data/officiel/facilities.json" if LOCAL else "s3a://lake/bronze/reference/officiel/facilities.json"
BOOTSTRAP = os.getenv("URGENCENET_KAFKA_BOOTSTRAP", "kafka:9092")


def read_facilities(spark, path=OFFICIAL_FACILITIES):
    return spark.read.schema(FACILITY_SCHEMA).option("mode", "FAILFAST").json(str(path))


def kafka_raw(spark, topic="urgences", starting_offsets="earliest", group_prefix="urgencenet"):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("groupIdPrefix", group_prefix)
        .load()
        .selectExpr("CAST(value AS STRING) AS value", "partition", "offset")
    )


def parse_events(raw):
    return raw.select("partition", "offset", F.from_json("value", EVENT_SCHEMA).alias("event")).select(
        "partition", "offset", "event.*"
    )
