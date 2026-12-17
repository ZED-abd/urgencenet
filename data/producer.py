"""Génère des passages entièrement synthétiques pour UrgenceNet."""
import argparse
import csv
import json
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

DATA = Path(__file__).resolve().parent
SEED = 20261122
DEPARTMENTS = ("Traumatologie", "Cardiologie", "Pédiatrie", "Médecine générale")
CITY_CODES = {"Casablanca": "CAS", "Rabat": "RAB", "Marrakech": "MAR", "Tanger": "TAN"}


def load_facilities():
    return [json.loads(line) for line in (DATA / "facilities.json").read_text(encoding="utf-8").splitlines()]


def generate(n, start, rng):
    facilities = load_facilities()
    unique_target = n - round(n * 0.02)
    events = []
    visit_number = 0
    while len(events) < unique_target:
        visit_number += 1
        facility = rng.choice(facilities)
        # Un plus grand poids en journée produit des pics sans modifier les horodatages après coup.
        hour = rng.choices(range(24), [1] * 7 + [4] * 5 + [7] * 8 + [3] * 4)[0]
        arrival = start + timedelta(days=rng.randrange(7), hours=hour, minutes=rng.randrange(60))
        priority = rng.choices(range(1, 6), weights=(3, 12, 35, 30, 20))[0]
        wait = max(3, 6 + 11 * (priority - 1) + rng.randint(-4, 17))
        triage = rng.randint(1, min(wait - 1, 10))
        destinations = [f for f in facilities if f != facility and
                        (f["hospital_group"] == facility["hospital_group"] or f["type"] == "CHU")]
        transferred = rng.random() < 0.12
        destination = rng.choice(destinations)["facility_id"] if transferred else None
        base = {
            "visit_id": f"V-{visit_number:07d}", "patient_id": f"P-{rng.randint(1, 14000):05d}",
            "facility_id": facility["facility_id"], "city": facility["city"],
            "department": rng.choice(DEPARTMENTS),
        }
        steps = [("ARRIVED", 0), ("TRIAGED", triage), ("CARE_STARTED", wait),
                 ("TRANSFERRED" if transferred else "DISCHARGED", wait + rng.randint(15, 180))]
        step_count = min(len(steps), unique_target - len(events))
        if step_count == 4 and rng.random() < 0.025:
            step_count = 2
        for status, elapsed in steps[:step_count]:
            clinical = arrival + timedelta(minutes=elapsed)
            event = dict(base, status=status, priority=None if status == "ARRIVED" else priority,
                         wait_minutes=wait if status == "CARE_STARTED" else None,
                         desk_id=f"T-{CITY_CODES[facility['city']]}-{rng.randint(1, 6):02d}" if status == "TRIAGED" else None,
                         transfer_to=destination if status == "TRANSFERRED" else None,
                         event_time=clinical.isoformat().replace("+00:00", "Z"))
            events.append((clinical, event))

    delayed = set(rng.sample(range(len(events)), round(len(events) * 0.05)))
    delivered = []
    for index, (clinical, event) in enumerate(events):
        minutes = rng.randint(1, 15) if index in delayed else 0
        delivered.append((clinical + timedelta(minutes=minutes), event, minutes, False))
    for scheduled, event, minutes, _ in rng.sample(delivered, n - unique_target):
        delivered.append((scheduled + timedelta(seconds=1), event, minutes, True))
    delivered.sort(key=lambda item: item[0])
    return delivered


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("file", "kafka"), required=True)
    parser.add_argument("--n", type=int, default=50_000)
    parser.add_argument("--seed", type=int, default=SEED)
    parser.add_argument("--output", type=Path, default=DATA / "urgences_history.jsonl")
    parser.add_argument("--rate", type=float, default=20)
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.n < 1 or args.rate <= 0:
        parser.error("n et rate doivent être strictement positifs")
    start = datetime(2026, 11, 15, tzinfo=timezone.utc)
    delivered = generate(args.n, start, random.Random(args.seed))
    if args.mode == "file":
        audit_path = args.output.with_suffix(".audit.csv")
        with args.output.open("w", encoding="utf-8", newline="\n") as history, audit_path.open("w", encoding="utf-8", newline="") as audit:
            writer = csv.writer(audit, lineterminator="\n")
            writer.writerow(["visit_id", "status", "livraison_utc", "retard_minutes", "doublon"])
            for scheduled, event, late_minutes, duplicate in delivered:
                history.write(json.dumps(event, ensure_ascii=False) + "\n")
                writer.writerow([event["visit_id"], event["status"], scheduled.isoformat(), late_minutes, int(duplicate)])
        print(f"{len(delivered)} lignes écrites dans {args.output}")
        return

    producer = None
    if not args.dry_run:
        from kafka import KafkaProducer
        producer = KafkaProducer(bootstrap_servers=args.bootstrap, acks="all")
    reference = time.monotonic()
    try:
        for index, (_, event, _, _) in enumerate(delivered):
            key = event["visit_id"]
            value = json.dumps(event, ensure_ascii=False)
            if producer is None:
                print(f"{key}\t{value}")
            else:
                time.sleep(max(0.0, reference + index / args.rate - time.monotonic()))
                producer.send("urgences", key=key.encode("utf-8"), value=value.encode("utf-8")).get(timeout=20)
    finally:
        if producer is not None:
            producer.close()


if __name__ == "__main__":
    main()

