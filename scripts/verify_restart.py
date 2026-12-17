import argparse
from datetime import datetime, timezone
import json
from secrets import token_hex
from time import monotonic, sleep

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

from spark_env import OUT, session
from stream_part5 import enrich_events, sink
from urgences_source import BOOTSTRAP, kafka_raw, parse_events, read_facilities


def run_query(spark, topic, path, checkpoint, name):
    raw = kafka_raw(spark, topic, group_prefix="urgencenet-reprise")
    events = enrich_events(parse_events(raw), read_facilities(spark))
    query = sink(events, name, path, checkpoint, available_now=True, partitions=("city", "date"))
    query.awaitTermination()
    return [progress for progress in query.recentProgress if progress["numInputRows"]]


def offsets(progress, field):
    value = progress["sources"][0][field]
    return json.loads(value) if isinstance(value, str) else value


def check_batch_offsets(spark, checkpoint, progress):
    batch_id = progress["batchId"]
    path = f"{checkpoint}/offsets/{batch_id}"
    log = [row.value for row in spark.read.text(path).collect()]
    if json.loads(log[-1]) != offsets(progress, "endOffset"):
        raise AssertionError(f"Journal et progression différents pour {path}")
    return {"path": path, "lines": log}


def main():
    parser = argparse.ArgumentParser(description="Vérifier la reprise Spark et le dédoublonnage sur un topic isolé")
    parser.add_argument("--pause", type=int, default=120, help="durée d’émission pendant l’arrêt de Spark en secondes")
    parser.add_argument("--root", default="s3a://lake", help="racine des sorties et checkpoints de preuve")
    args = parser.parse_args()
    if args.pause < 2:
        parser.error("--pause doit valoir au moins 2 secondes")

    run_id = token_hex(4)
    topic = f"urgences-reprise-{run_id}"
    root = args.root.rstrip("/")
    path = f"{root}/proofs/restart/{run_id}/silver"
    checkpoint = f"{root}/checkpoints/restart/{run_id}"
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    try:
        admin.create_topics([NewTopic(topic, 3, 1)])
    finally:
        admin.close()
    print(f"Topic de preuve {topic}", flush=True)
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all")
    sent = set()

    def send(sequence):
        visit = f"V-REPRISE-{sequence:05d}"
        record = {"visit_id": visit, "patient_id": "P-TEST", "facility_id": "F-001", "city": "Casablanca",
                  "status": "ARRIVED", "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
        payload = json.dumps(record).encode()
        for _ in range(2):
            producer.send(topic, key=visit.encode(), value=payload).get(timeout=20)
        sent.add(visit)

    spark = session("UrgenceNet-05-Preuve-Reprise", kafka=True)
    try:
        for sequence in range(12):
            send(sequence)
        first = run_query(spark, topic, path, checkpoint, "reprise_avant")
        before = spark.read.parquet(path).count()
        assert before == 12, before
        print(f"Requête arrêtée avec {before} lignes Silver. Le producteur continue pendant {args.pause} s.", flush=True)
        start = monotonic()
        sequence = 12
        while monotonic() - start < args.pause:
            send(sequence)
            sequence += 1
            sleep(max(0, min(1, args.pause - (monotonic() - start))))
        downtime = monotonic() - start
        second = run_query(spark, topic, path, checkpoint, "reprise_apres")
        rows = [row.visit_id for row in spark.read.parquet(path).select("visit_id").collect()]
        first_end = offsets(first[-1], "endOffset")
        resumed_from = offsets(second[0], "startOffset")
        assert first_end == resumed_from, (first_end, resumed_from)
        assert len(rows) == len(sent) and set(rows) == sent, (len(rows), len(sent))
        report = {
            "topic": topic, "checkpoint": checkpoint, "spark": spark.version, "pause_seconds": round(downtime, 2),
            "silver_avant": before, "silver_apres": len(rows), "messages_kafka": len(sent) * 2,
            "cles_distinctes_produites": len(sent), "doublons_silver": len(rows) - len(set(rows)),
            "offset_fin_avant": first_end, "offset_debut_reprise": resumed_from,
            "offset_fin_apres": offsets(second[-1], "endOffset"),
            "journal_avant": check_batch_offsets(spark, checkpoint, first[-1]),
            "journal_apres": check_batch_offsets(spark, checkpoint, second[-1]),
        }
        (OUT / "reprise_part5.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=2), flush=True)
    finally:
        producer.close()
        spark.stop()


if __name__ == "__main__":
    main()
