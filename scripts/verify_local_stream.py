import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import functions as F

from spark_env import LOCAL, OUT, session
from stream_part4 import triage_events, watermark_counts
from stream_part5 import enrich_events, sessions, sink, sliding, tumbling
from urgences_source import parse_events, read_facilities


def event(visit, status, timestamp, **details):
    return {"visit_id": visit, "facility_id": "F-001", "city": "Casablanca", "status": status,
            "event_time": f"2026-11-30T{timestamp}:00Z", **details}


def write_input(path, records):
    lines = [json.dumps(record) for record in records]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return lines


def source(spark, path):
    path.mkdir()
    return (spark.readStream.option("maxFilesPerTrigger", 1).text(path.as_uri())
            .withColumn("partition", F.lit(0)).withColumn("offset", F.lit(0)))


def check_part4(spark, root):
    raw = source(spark, root / "in-4")
    triaged = triage_events(parse_events(raw))
    watermark = watermark_counts(triaged).writeStream.format("memory").queryName("probe_watermark").outputMode("update").start()
    counts = (triaged.groupBy("city", "priority").count().writeStream.format("memory")
              .queryName("probe_counts").outputMode("complete").start())
    bronze_path = (root / "bronze").as_uri()
    bronze = raw.select("value").writeStream.format("text").option("checkpointLocation", (root / "checkpoint-bronze").as_uri()).start(bronze_path)
    try:
        records = write_input(root / "in-4/first", [event("V-1", "TRIAGED", "12:20", priority=2)])
        for query in (watermark, counts, bronze):
            query.processAllAvailable()
        records += write_input(root / "in-4/second", [event("V-2", "TRIAGED", "12:05", priority=2)])
        for query in (watermark, counts, bronze):
            query.processAllAvailable()
        progress = [batch for batch in watermark.recentProgress if batch["numInputRows"]]
        dropped = sum(operator["numRowsDroppedByWatermark"] for batch in progress for operator in batch["stateOperators"])
        archived = [row.value for row in spark.read.text(bronze_path).collect()]
        complete = spark.table("probe_counts").first()["count"]
        assert len(progress) == 2 and dropped == 1 and complete == 2
        assert sorted(archived) == sorted(records)
        batches = [{"id": batch["batchId"], "event_time": dict(batch.get("eventTime", {})),
                    "lignes": batch["numInputRows"]} for batch in progress]
        return {"spark": spark.version, "source": "fichiers locaux", "bronze": len(archived),
                "complete": complete, "retard_minutes": 15, "ligne_rejetee": dropped, "micro_batchs": batches}
    finally:
        for query in (watermark, counts, bronze):
            query.stop()


def check_part5(spark, root):
    raw = source(spark, root / "in-5")
    clean = enrich_events(parse_events(raw), read_facilities(spark))

    def run(frame, name, partition_by=()):
        query = sink(frame, name, (root / name).as_uri(), (root / ("checkpoint-" + name)).as_uri(),
                     available_now=True, partitions=partition_by)
        query.awaitTermination()
        return spark.read.parquet((root / name).as_uri())

    first = [event("V-01", "ARRIVED", "12:00"), event("V-01", "TRIAGED", "12:02", priority=2, desk_id="T-01"),
             event("V-02", "TRIAGED", "12:04", priority=3, desk_id="T-01"),
             event("V-01", "CARE_STARTED", "12:04", wait_minutes=4)]
    second = [event("V-03", "ARRIVED", "12:30"), event("V-03", "CARE_STARTED", "12:31", wait_minutes=1),
              event("V-03", "TRIAGED", "12:30", priority=1, desk_id="T-01")]
    write_input(root / "in-5/first", first + [first[0]])
    before = run(clean, "silver", ("city", "date")).count()
    write_input(root / "in-5/second", second + [first[0]])
    silver = run(clean, "silver", ("city", "date"))
    after = silver.count()
    assert (before, after) == (4, 7)
    assert silver.where("status = 'CARE_STARTED' and wait_band = 'court'").count() == 2
    fixed = run(tumbling(clean), "tumbling").first()
    rates = [row.taux_prioritaire for row in run(sliding(clean), "sliding").collect()]
    window = run(sessions(clean), "sessions").first()
    assert (fixed.passages, fixed.attente_moyenne_minutes) == (1, 4.0)
    assert rates == [0.5, 0.5]
    assert (window.duree_secondes, window.activite_secondes, window.tries) == (420, 120, 2)
    return {"spark": spark.version, "source": "fichiers locaux", "silver_avant": before, "silver_apres": after,
            "tumbling_passages": fixed.passages, "tumbling_attente": fixed.attente_moyenne_minutes,
            "sliding_taux": rates, "session_secondes": window.duree_secondes, "session_activite_secondes": window.activite_secondes}


def main():
    if not LOCAL:
        raise SystemExit("Définir URGENCENET_LOCAL=1 pour ce test sur fichiers locaux.")
    spark = session("UrgenceNet-Tests-Streaming-Local")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with TemporaryDirectory(prefix="urgencenet-stream-") as directory:
            root = Path(directory)
            for part, check in ((4, check_part4), (5, check_part5)):
                result = check(spark, root)
                (OUT / f"streaming_part{part}.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
                print(f"Partie {part} vérifiée en local", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
