import csv
import hashlib
import json
import statistics
import time

from spark_env import FACILITIES, HISTORY, LOCAL, OUT, ROOT


def save_json(name, value):
    payload = json.dumps(value, indent=2, ensure_ascii=False)
    (OUT / name).write_text(payload + "\n", encoding="utf-8")
    print(payload)


def check_source(sc):
    local_hash = hashlib.sha256((ROOT / "data/urgences_history.jsonl").read_bytes()).hexdigest()
    if not LOCAL:
        for uri, name in ((HISTORY, "urgences_history.jsonl"), (FACILITIES, "facilities.json")):
            found = sc.binaryFiles(uri).map(lambda entry: hashlib.sha256(entry[1]).hexdigest()).collect()
            expected = hashlib.sha256((ROOT / "data" / name).read_bytes()).hexdigest()
            assert found == [expected], f"Vérifier la copie Bronze de {name}"
    return local_hash


def measure(sc, actions, source_hash):
    for action in actions.values():
        action()  # Échauffement hors mesures.
    records = []
    tracker = sc.statusTracker()
    for attempt in range(1, 4):
        methods = list(actions) if attempt % 2 else list(reversed(actions))
        for name in methods:
            group = f"{name}-{attempt}"
            sc.setJobGroup(group, f"UrgenceNet {name} / essai {attempt}")
            try:
                start = time.time()
                actions[name]()
                seconds = time.time() - start
            finally:
                sc.setLocalProperty("spark.jobGroup.id", None)
                sc.setLocalProperty("spark.job.description", None)
            jobs = sorted(tracker.getJobIdsForGroup(group))
            stages = sorted({stage for job in jobs
                             for stage in tracker.getJobInfo(job).stageIds})
            records.append(dict(methode=name, action="collect", essai=attempt, secondes=seconds,
                                cache="entree dedoublonnee materialisee", application_id=sc.applicationId,
                                jobs=" ".join(map(str, jobs)), stages=" ".join(map(str, stages)),
                                nb_stages=len(stages), sha256=source_hash))
    for record in records:
        record["mediane_s"] = statistics.median(r["secondes"] for r in records if r["methode"] == record["methode"])
    return records


def timings(records, extend=False):
    path = OUT / "timings.csv"
    if extend:
        with path.open(encoding="utf-8", newline="") as stream:
            old = [r for r in csv.DictReader(stream) if r["methode"] == "RDD"]
        assert len(old) == 3 and all(r["sha256"] == records[0]["sha256"] for r in old)
        records = old + records
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)
    print("Médianes (s)", {r["methode"]: float(r["mediane_s"]) for r in records})

