import argparse
import json
from time import monotonic
from uuid import uuid4

from pyspark.sql import functions as F

from spark_env import session
from urgences_source import kafka_raw, parse_events


def triage_events(events):
    return events.where(
        (F.col("status") == "TRIAGED")
        & F.col("city").isNotNull()
        & F.col("priority").between(1, 5)
        & F.col("event_time").isNotNull()
    )


def watermark_counts(triaged):
    return (
        triaged.withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "1 minute"), "city", "priority")
        .count()
    )


def main():
    parser = argparse.ArgumentParser(description="Partie 4 : lecture de Kafka et archivage Bronze")
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--duration", type=int, default=0, help="durée de la démonstration en secondes")
    parser.add_argument("--lake", default="s3a://lake", help="racine des sorties et checkpoints")
    args = parser.parse_args()

    spark = session("UrgenceNet-04-Streaming", kafka=True)
    lake = args.lake.rstrip("/")
    checkpoint_root = f"{lake}/checkpoints/part4"
    console_run = f"{checkpoint_root}/console/{uuid4().hex}"
    queries = []
    try:
        raw = kafka_raw(spark, starting_offsets=args.starting_offsets, group_prefix="urgencenet-part4")
        triaged = triage_events(parse_events(raw))

        def writer(frame, name, mode, checkpoint):
            return (
                frame.writeStream.queryName(name).outputMode(mode)
                .option("checkpointLocation", checkpoint)
                .trigger(processingTime="10 seconds")
            )

        queries.append(
            writer(raw.select("value"), "bronze", "append", f"{checkpoint_root}/bronze")
            .format("text").start(f"{lake}/bronze/urgences_raw/")
        )
        queries.append(
            writer(raw, "events_console", "append", f"{console_run}/events")
            .format("console").option("numRows", 8).option("truncate", False).start()
        )
        queries.append(
            writer(triaged.groupBy("city", "priority").count(), "triage_complete", "complete", f"{console_run}/complete")
            .format("console").option("numRows", 20).start()
        )
        watermark_query = (
            writer(watermark_counts(triaged), "triage_watermark", "update", f"{console_run}/watermark")
            .format("console").option("numRows", 8).option("truncate", False).start()
        )
        queries.append(watermark_query)

        last_batch = -1
        started = monotonic()
        print("Requêtes Partie 4 actives", flush=True)
        while not spark.streams.awaitAnyTermination(2):
            for progress in watermark_query.recentProgress:
                if progress["batchId"] <= last_batch or not progress["numInputRows"]:
                    continue
                last_batch = progress["batchId"]
                print(json.dumps({
                    "query": watermark_query.name,
                    "batch": last_batch,
                    "input_rows": progress["numInputRows"],
                    "event_time": progress.get("eventTime", {}),
                    "rows_dropped_by_watermark": sum(
                        operator["numRowsDroppedByWatermark"] for operator in progress["stateOperators"]
                    ),
                }), flush=True)
            if args.duration and monotonic() - started >= args.duration:
                break
    except KeyboardInterrupt:
        pass
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
