import argparse
from datetime import datetime, timedelta
import json

from kafka import KafkaProducer

from urgences_source import BOOTSTRAP


def main():
    parser = argparse.ArgumentParser(description="Publier un cas de retard observable dans deux micro-batchs")
    parser.add_argument("phase", choices=("initial", "late"))
    parser.add_argument("reference", help="instant UTC commun aux deux envois, format ISO 8601")
    args = parser.parse_args()
    reference = datetime.fromisoformat(args.reference.replace("Z", "+00:00"))
    run = reference.strftime("%Y%m%d%H%M%S")
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all")

    def send(case, status, minutes, **extra):
        key = f"V-DEMO-{run}-{case}"
        time = (reference - timedelta(minutes=minutes)).isoformat(timespec="seconds").replace("+00:00", "Z")
        event = {"visit_id": key, "patient_id": "P-DEMO", "facility_id": "F-001", "city": "Casablanca",
                 "status": status, "event_time": time, "department": "Médecine générale", **extra}
        metadata = producer.send("urgences", key=key.encode(), value=json.dumps(event, ensure_ascii=False).encode()).get(timeout=20)
        print(json.dumps({"event": event, "partition": metadata.partition, "offset": metadata.offset}, ensure_ascii=False), flush=True)

    try:
        if args.phase == "initial":
            send("kpi", "ARRIVED", 35)
            send("kpi", "TRIAGED", 34, priority=2, desk_id="T-CAS-01")
            send("kpi", "CARE_STARTED", 30, priority=2, wait_minutes=5)
            send("advance", "TRIAGED", 5, priority=3, desk_id="T-CAS-01")
        else:
            send("late", "TRIAGED", 20, priority=1, desk_id="T-CAS-01")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
