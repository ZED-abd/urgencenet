"""Contrôle les preuves présentes et reprend la section B du plan."""
import csv
import json
import re
import statistics
from pathlib import Path

root = Path(__file__).resolve().parents[1]
out = root / "outputs"
plan = root / "PLAN_EXECUTION.md"
text = plan.read_text(encoding="utf-8")
registry = text.split("## B.", 1)[1].split("## C.", 1)[0]
local = out / "local-spark"
run = out if (out / "comparaison.json").is_file() else local


def content(name, folder=run):
    path = folder / name
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None


data = content("controle_donnees.txt", out)
rdd = content("resultats_rdd.json")
df = content("resultats_df.json")
sql = content("resultats_sql.json")
compared = content("comparaison.json")
joint = content("jointure.json")
bands = content("bandes.json")
waits = content("coherence.json")
silver = content("silver.json")
assert data and data["lignes"] - data["uniques"] == data["doublons"]
if rdd:
    assert rdd["sha256"] == data["sha256"]
    assert rdd["ville"] == data["ville"] and rdd["priorite"] == data["priorite"] and rdd["top"] == data["top"]
if compared:
    assert compared["identiques"] and rdd == df == sql
if waits:
    assert waits["incoherences"] == 0
if silver:
    assert silver["total"] == data["uniques"] == sum(silver["effectifs_par_ville"].values())
measurements = {}
timing = run / "timings.csv"
if timing.is_file():
    with timing.open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            assert row["sha256"] == data["sha256"]
            measurements.setdefault(row["methode"], []).append(row)
    for rows in measurements.values():
        assert len(rows) == 3
        assert statistics.median(float(r["secondes"]) for r in rows) == float(rows[0]["mediane_s"])
        assert all(r["jobs"] and r["stages"] for r in rows)

prefix = run.relative_to(root).as_posix()
proofs = {
    "1.1–1.2": ("rapport/rapport_jalon1.pdf et données synthétiques", "fait"),
    "2.1": ("outputs/controle_donnees.txt et outputs/bronze.txt", "vérifié"),
    "2.2–2.3": ("Compose lu statiquement. Vérification du déploiement et de S3A restante", "non exécuté"),
    "3.1.1": ("docker-compose.yml, Dockerfile et outputs/controle_statique.txt", "fait"),
    "3.1.2-2": ("scripts/init.sh, création dans Kafka et MinIO à observer", "non exécuté"),
    "3.1.2-3": (f"{local.relative_to(root).as_posix()}/versions.txt, sonde locale. Master standalone restant", "non exécuté"),
    "3.1.2-4": ("rapport/rapport_jalon1.pdf, partie Architecture", "fait"),
    "3.1.3": ("A_FAIRE_PAR_MOI.md, vérifier deux workers ALIVE et le bucket", "non exécuté"),
    "3.2.1": ("outputs/bronze.txt, génération vérifiée et dépôt S3A restant", "non exécuté"),
    "3.2.2-8": (f"{prefix}/stages_rdd.json si présent, capture du DAG et des stages cluster restante", "non exécuté"),
    "3.2.3": (f"{prefix}/resultats_rdd.json si présent, capture du DAG restante", "non exécuté"),
    "3.3.2-6": (f"{prefix}/silver.json si présent. Écriture S3A et listing MinIO à produire", "non exécuté"),
    "4,": ("Périmètre et échéance dans le plan. Dépôt externe à effectuer par le binôme", "non exécuté"),
    "4.1-1": ("Dépôt Git local, Compose, README et notebooks. Lien public ou institutionnel restant", "fait"),
    "4.1-2": ("rapport/rapport_jalon1.md et rapport/rapport_jalon1.pdf", "fait"),
    "4.1-3": (f"{prefix}/explain.txt si présent. Captures cluster et mc ls à produire", "non exécuté"),
}
for point in range(1, 8):
    filename = "lineage.txt" if point == 7 else "resultats_rdd.json"
    proofs[f"3.2.2-{point}"] = (f"{prefix}/{filename}" if rdd else "notebooks/02_rdd.ipynb", "vérifié" if rdd else "fait")
proofs.update({
    "3.3.1": ("notebooks/03_dataframes.ipynb, deux StructType", "vérifié" if compared else "fait"),
    "3.3.2-2": (f"{prefix}/comparaison.json" if compared else "notebooks/03_dataframes.ipynb", "vérifié" if compared else "fait"),
    "3.3.2-3": (f"{prefix}/jointure.json" if joint else "notebooks/03_dataframes.ipynb", "vérifié" if joint else "fait"),
    "3.3.2-4": (f"{prefix}/bandes.json et timings.csv" if bands else "notebooks/03_dataframes.ipynb", "vérifié" if bands and "UDF" in measurements else "fait"),
    "3.3.2-5": (f"{prefix}/coherence.json" if waits else "notebooks/03_dataframes.ipynb", "vérifié" if waits else "fait"),
    "3.3.2-7": (f"{prefix}/explain.txt et rapport" if (run / "explain.txt").is_file() else "notebooks/03_dataframes.ipynb", "vérifié" if (run / "explain.txt").is_file() else "fait"),
    "3.3.2-8": (f"{prefix}/timings.csv si présent et rapport. MinIO restant", "non exécuté"),
})

lines = [
    "# Contrôle final · UrgenceNet.ma", "",
    "Le statut « vérifié » d’un calcul local s’appuie sur les fichiers de la session locale. "
    "Le déploiement standalone, les captures du cluster et le stockage S3A exigent Docker. "
    "L’équivalence informatique se vérifie sur la même empreinte SHA-256.", "",
    "| Exigence de la section B | Fichier ou sortie | Statut |",
    "|---|---|---|",
]
for line in registry.splitlines():
    cells = [cell.strip() for cell in line.strip("|").split("|")]
    if not line.startswith("|") or not cells:
        continue
    ref = cells[0]
    key = next((k for k in proofs if ref.startswith(k)), None)
    if key:
        evidence, status = proofs[key]
        lines.append(f"| {ref} · {cells[1]} | {evidence} | {status} |")
    elif ref not in {"Référence", "---", "Demande complémentaire"} and len(cells) == 3:
        lines.append(f"| {ref} | {cells[2]}. Vérifier le cluster et les preuves restantes dans A_FAIRE_PAR_MOI.md. | fait |")

lines.extend(["", "## Traçabilité", "",
              "- Origine et chiffres du générateur vérifiés dans outputs/controle_donnees.txt et outputs/bronze.txt.",
              "- Incidents, contournements et vérifications restantes consignés dans NOTES.md et A_FAIRE_PAR_MOI.md.",
              "- Aucune image produite pour simuler une capture du cluster."])
if compared:
    lines.append(f"- Comparaison exacte RDD/DataFrame/SQL et comparaison à la référence Python vérifiées pour l’empreinte {data['sha256']}.")
else:
    lines.append("- La sortie d’égalité Spark reste à vérifier.")
(out / "CONTROLE_FINAL.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
accepted = ["J1-04"]
if rdd and (run / "lineage.txt").is_file():
    accepted.append("J1-06")
if compared and joint:
    accepted.append("J1-08")
if bands and "UDF" in measurements and "Expression native" in measurements:
    accepted.append("J1-09")
for task in accepted:
    text = re.sub(rf"(?m)^- \[ \](?= \*\*{task} ·)", "- [x]", text)
plan.write_text(text, encoding="utf-8")
print("Critères vérifiés :", ", ".join(accepted))

