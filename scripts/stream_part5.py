import argparse
import json

from pyspark.sql import functions as F

from spark_env import session
from urgences_source import kafka_raw, parse_events, read_facilities


WATERMARK = "10 minutes"
VALID_STATUSES = ("ARRIVED", "TRIAGED", "CARE_STARTED", "DISCHARGED", "TRANSFERRED")
FACILITY_KEYS = ("facility_id", "city", "hospital_group")


def enrich_events(events, facilities):
    valid = events.where(
        F.col("visit_id").isNotNull() & F.col("event_time").isNotNull() & F.col("status").isin(*VALID_STATUSES)
    )
    # Spark 3.5 évince les clés du state store même si event_time n'en fait pas partie.
    deduplicated = valid.withWatermark("event_time", WATERMARK).dropDuplicatesWithinWatermark(["visit_id", "status"])
    reference = facilities.select("facility_id", "hospital_group", "type", F.col("name").alias("facility_name"))
    minutes = F.col("wait_minutes")
    return (
        deduplicated.join(F.broadcast(reference), "facility_id", "left")
        .withColumn("date", F.to_date("event_time"))
        .withColumn("wait_band", F.when(minutes < 15, "court").when(minutes <= 45, "moyen").when(minutes > 45, "long"))
    )


def tumbling(events):
    status = F.col("status")
    return (
        events.where(status.isin("ARRIVED", "CARE_STARTED"))
        .groupBy(F.window("event_time", "10 minutes"), *FACILITY_KEYS)
        .agg(
            F.count(F.when(status == "ARRIVED", 1)).alias("passages"),
            F.count(F.when(status == "CARE_STARTED", F.col("wait_minutes"))).alias("attentes_renseignees"),
            F.avg(F.when(status == "CARE_STARTED", F.col("wait_minutes"))).alias("attente_moyenne_minutes"),
        )
        .select("window.start", "window.end", *FACILITY_KEYS, "passages", "attentes_renseignees", "attente_moyenne_minutes")
        .withColumnRenamed("start", "window_start").withColumnRenamed("end", "window_end")
    )


def sliding(events):
    return (
        events.where((F.col("status") == "TRIAGED") & F.col("priority").between(1, 5))
        .groupBy(F.window("event_time", "10 minutes", "5 minutes"), *FACILITY_KEYS)
        .agg(F.count("*").alias("tries"), F.sum(F.when(F.col("priority") <= 2, 1).otherwise(0)).alias("prioritaires"))
        .withColumn("taux_prioritaire", F.col("prioritaires") / F.col("tries"))
    )


def sessions(events):
    return (
        events.where((F.col("status") == "TRIAGED") & F.col("desk_id").isNotNull())
        .groupBy(F.session_window("event_time", "5 minutes"), "desk_id", *FACILITY_KEYS)
        .agg(F.count("*").alias("tries"), F.max("event_time").alias("dernier_triage"))
        .withColumn("duree_secondes", F.col("session_window.end").cast("long") - F.col("session_window.start").cast("long"))
        .withColumn("activite_secondes", F.col("dernier_triage").cast("long") - F.col("session_window.start").cast("long"))
    )


def sink(frame, name, path, checkpoint, *, format="parquet", available_now=False, partitions=()):
    writer = frame.writeStream.format(format).queryName(name).outputMode("append").option("checkpointLocation", checkpoint)
    if partitions:
        writer = writer.partitionBy(*partitions)
    if available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="10 seconds")
    return writer.start(path)


def show_gold(spark, path):
    spark.read.format("delta").load(path).orderBy(F.desc("window_start"), "facility_id").show(12, truncate=False)
    escaped_path = path.replace("`", "``")
    spark.sql(f"DESCRIBE HISTORY delta.`{escaped_path}`").select("version", "timestamp", "operation", "operationMetrics").show(20, truncate=False)


def main():
    parser = argparse.ArgumentParser(description="Partie 5 · Silver et fenêtres Gold")
    parser.add_argument("--query", choices=("all", "bronze", "silver", "tumbling", "sliding", "sessions"), default="all")
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--show-gold", action="store_true")
    parser.add_argument("--lake", default="s3a://lake", help="racine des sorties et checkpoints")
    args = parser.parse_args()

    spark = session("UrgenceNet-05-Production", delta=args.show_gold or args.query in ("all", "tumbling"),
                    kafka=not args.show_gold)
    lake = args.lake.rstrip("/")
    gold = f"{lake}/gold/kpi_facility_10min/"
    queries = []
    try:
        if args.show_gold:
            show_gold(spark, gold)
            return

        raw = kafka_raw(spark, group_prefix="urgencenet-part5")
        if args.query in ("all", "bronze"):
            queries.append(sink(raw.select("value"), "bronze", f"{lake}/bronze/urgences_raw/",
                                f"{lake}/checkpoints/part4/bronze", format="text", available_now=args.available_now))
        if args.query != "bronze":
            events = enrich_events(parse_events(raw), read_facilities(spark))
            outputs = {
                "silver": (events, f"{lake}/silver/urgences_clean/", "parquet", ("city", "date")),
                "tumbling": (tumbling(events), gold, "delta", ()),
                "sliding": (sliding(events), f"{lake}/gold/kpi_priority_sliding/", "parquet", ()),
                "sessions": (sessions(events), f"{lake}/gold/kpi_desk_sessions/", "parquet", ()),
            }
            for name, (frame, path, output_format, partitions) in outputs.items():
                if args.query in (name, "all"):
                    queries.append(sink(frame, name, path, f"{lake}/checkpoints/part5/{name}", format=output_format,
                                        available_now=args.available_now, partitions=partitions))

        if args.available_now:
            for query in queries:
                query.awaitTermination()
                print(json.dumps({"query": query.name, "batches": query.recentProgress}, default=str), flush=True)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        pass
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
