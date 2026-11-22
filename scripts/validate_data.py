"""Contrôle indépendant des fichiers synthétiques, sans Spark."""
import csv
import hashlib
import json
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from statistics import mean

root = Path(__file__).resolve().parents[1]
data = root / "data"
history = data / "urgences_history.jsonl"
read = lambda p: [json.loads(line) for line in p.read_text(encoding="utf-8").splitlines()]
facilities = {f["facility_id"]: f for f in read(data / "facilities.json")}
assert len(facilities) == 40
types = {"CHU", "HOPITAL_REGIONAL", "CLINIQUE", "CENTRE_SANTE"}
for city in ("Casablanca", "Rabat", "Marrakech", "Tanger"):
    assert {f["type"] for f in facilities.values() if f["city"] == city} == types
assert all(f["beds"] > 0 for f in facilities.values())
assert {f["hospital_group"] for f in facilities.values()} == {"GHT-Nord", "GHT-Atlantique", "GHT-Sud"}
events = read(history)
with history.with_suffix(".audit.csv").open(encoding="utf-8", newline="") as stream:
    audit = list(csv.DictReader(stream))
assert len(events) == len(audit)
unique = {}
late_count = 0
reordering = 0
latest = None
last_delivery = None
for event, line in zip(events, audit):
    status = event["status"]
    key = (event["visit_id"], status)
    clinical = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
    scheduled = datetime.fromisoformat(line["livraison_utc"])
    lateness = int(line["retard_minutes"])
    copy = int(line["doublon"])
    assert key == (line["visit_id"], line["status"])
    assert (scheduled - clinical).total_seconds() == lateness * 60 + copy
    assert last_delivery is None or scheduled >= last_delivery
    last_delivery = scheduled
    assert 0 <= lateness <= 15
    late_count += bool(lateness) and not copy
    reordering += latest is not None and clinical < latest and bool(lateness) and not copy
    latest = max(latest, clinical) if latest is not None else clinical
    assert facilities[event["facility_id"]]["city"] == event["city"]
    assert event["priority"] is None if status == "ARRIVED" else event["priority"] in range(1, 6)
    assert (event["desk_id"] is not None) == (status == "TRIAGED")
    assert (event["wait_minutes"] is not None) == (status == "CARE_STARTED")
    assert (event["transfer_to"] is not None) == (status == "TRANSFERRED")
    assert event["transfer_to"] is None or (event["transfer_to"] in facilities and event["transfer_to"] != event["facility_id"])
    if key in unique:
        assert copy and event == unique[key][0]
    else:
        assert not copy
        unique[key] = event, clinical
visits = defaultdict(list)
for event, clinical in unique.values():
    visits[event["visit_id"]].append((clinical, event))
city_waits = defaultdict(list)
priority_waits = defaultdict(list)
priorities = Counter()
top = Counter()
for series in visits.values():
    series.sort(key=lambda pair: pair[0])
    states = [event["status"] for _, event in series]
    assert states[:3] == ["ARRIVED", "TRIAGED", "CARE_STARTED"][:min(3, len(states))]
    if len(states) == 4:
        assert states[-1] in {"DISCHARGED", "TRANSFERRED"}
    if len(series) >= 2:
        priorities[series[1][1]["priority"]] += 1
    if len(series) >= 3:
        starts, care = series[2]
        assert (starts - series[0][0]).total_seconds() == care["wait_minutes"] * 60
        city_waits[care["city"]].append(care["wait_minutes"])
        priority_waits[care["priority"]].append(care["wait_minutes"])
        top[care["facility_id"]] += 1
assert priorities[1] < min(priorities[p] for p in (3, 4, 5))
assert sorted(priority_waits, key=lambda p: mean(priority_waits[p])) == [1, 2, 3, 4, 5]
assert reordering > 0
duplicates = len(events) - len(unique)
assert round(duplicates / len(events), 2) == 0.02 and round(late_count / len(unique), 2) == 0.05
report = {
    "lignes": len(events), "uniques": len(unique), "doublons": duplicates, "passages": len(visits),
    "retards_sur_uniques": late_count, "retards_avec_desordre": reordering,
    "etablissements": len(facilities), "sha256": hashlib.sha256(history.read_bytes()).hexdigest(),
    "ville": {city: {"count": len(waits), "sum": sum(waits), "average": mean(waits)} for city, waits in sorted(city_waits.items())},
    "priorite": dict(sorted(priorities.items())),
    "top": sorted(top.items(), key=lambda item: (-item[1], item[0]))[:5],
    "attente_par_priorite": {p: mean(priority_waits[p]) for p in sorted(priority_waits)},
}
print(json.dumps(report, indent=2, ensure_ascii=False))

