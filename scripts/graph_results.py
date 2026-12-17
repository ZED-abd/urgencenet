import argparse
from collections import defaultdict
import csv
import importlib.util
import json
from pathlib import Path
from time import perf_counter

from pyspark.sql import functions as F

from graph_frames import GRAPH_ROOT
from spark_env import OUT, ROOT, session


def plot_group(nodes, transfers, target):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.patches import FancyArrowPatch
    from math import cos, pi, sin

    group = nodes[0]["hospital_group"]
    positions = {node["id"]: (cos(2 * pi * i / len(nodes)), sin(2 * pi * i / len(nodes)))
                 for i, node in enumerate(nodes)}
    fig, ax = plt.subplots(figsize=(8, 7))
    maximum = max((edge.weight for edge in transfers), default=1)
    for edge in transfers:
        ax.add_patch(FancyArrowPatch(
            positions[edge.src], positions[edge.dst], connectionstyle="arc3,rad=0.12", arrowstyle="-|>",
            mutation_scale=13, shrinkA=15, shrinkB=15, color="#315c9c", linewidth=0.5 + 3 * edge.weight / maximum,
            alpha=0.25 + 0.65 * edge.weight / maximum,
        ))
    for node in nodes:
        x, y = positions[node["id"]]
        ax.scatter(x, y, s=200 + 1700 * node["pagerank"], edgecolor="white", linewidth=1.2,
                   c="#ad3f16" if node["type"] == "CHU" else "#0f786f", zorder=3)
        ax.text(x * 1.18, y * 1.18, node["id"], ha="center", va="center", fontsize=9, color="#17304a")
    ax.set(xlim=(-1.35, 1.35), ylim=(-1.35, 1.35), aspect="equal")
    ax.axis("off")
    fig.suptitle(f"Transferts internes · {group}", fontsize=16, fontweight="bold")
    fig.text(0.5, 0.05, "Orange = CHU  ·  Taille = PageRank  ·  Trait épais = plus de transferts", ha="center", fontsize=9)
    fig.savefig(target, dpi=170, bbox_inches="tight")
    plt.close(fig)


def evaluate_alerts(spark, root, seed):
    official = ROOT / "data/officiel"
    specification = importlib.util.spec_from_file_location("official_producer", official / "producer.py")
    generator = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(generator)
    population = generator.Population(generator.load_facilities(official / "facilities.json"), seed)

    alerted = {row.patient_id for row in spark.read.parquet(f"{root}/alertes_patients").select("patient_id").collect()}
    receivers = {row.id for row in spark.read.parquet(f"{root}/alertes_reception").select("id").collect()}
    loops = spark.read.parquet(f"{root}/motif_boucles")
    first, second = population.grp_c
    pair = ((F.col("origine") == first) & (F.col("etape") == second)) | ((F.col("origine") == second) & (F.col("etape") == first))
    inter_group = spark.read.parquet(f"{root}/alertes_inter_groupes")
    sender, receiver = population.grp_d
    multi = spark.read.parquet(f"{root}/motif_multi_admissions")
    return {
        "graine": seed, "patients_4_transferts_attendus": sorted(population.grp_a),
        "patients_4_transferts_retrouves": sorted(alerted.intersection(population.grp_a)),
        "patients_4_transferts_hors_scenario": sorted(alerted.difference(population.grp_a)),
        "reception_scenario": population.grp_b, "reception_scenario_detectee": population.grp_b in receivers,
        "boucle_scenario": [first, second], "boucles_paire_scenario": loops.where(pair).count(),
        "inter_ght_scenario": [sender, receiver],
        "transferts_liaison_scenario": inter_group.where((F.col("src") == sender) & (F.col("dst") == receiver)).count(),
        "patient_multi_admissions_scenario": population.grp_e,
        "multi_admissions_patient_scenario": multi.where(F.col("patient_id") == population.grp_e).count(),
    }


def compare(spark, root, output, audit_seed):
    output.mkdir(parents=True, exist_ok=True)
    keys = ["hospital_group", "id"]
    frame = spark.read.parquet(f"{root}/graphframes_degrees").alias("gf")
    graphx = spark.read.parquet(f"{root}/graphx_metrics").alias("gx")
    started = perf_counter()
    combined = frame.join(graphx, keys, "full")
    difference = F.lit(False)
    for degree in ("degree", "inDegree", "outDegree"):
        difference = difference | F.col(f"gf.{degree}").isNull() | F.col(f"gx.{degree}").isNull()
        difference = difference | (F.col(f"gf.{degree}") != F.col(f"gx.{degree}"))
    if combined.where(difference).limit(1).count():
        raise AssertionError("Désaccord GraphFrames/GraphX sur les sommets ou les degrés")
    elapsed = perf_counter() - started
    metrics = combined.select(*keys, "gf.label", "gf.city", "gf.type", "gf.inDegree", "gf.outDegree", "gf.degree",
                              "gf.received", "gf.sent", "gx.component", "gx.pagerank", "gx.degree_seconds")
    metrics.write.mode("overwrite").partitionBy("hospital_group").parquet(f"{root}/comparaison_degres")
    records = [row.asDict() for row in metrics.orderBy("hospital_group", F.desc("pagerank"), "id").collect()]
    if not records:
        raise AssertionError("Aucune métrique d’établissement calculée")
    with (output / "metriques_etablissements.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)
    groups = defaultdict(list)
    for row in records:
        groups[row["hospital_group"]].append(row)
    summary = {"etablissements": len(records), "ecarts_degres": 0, "comparaison_secondes": round(elapsed, 3), "groupes": {}}
    for group, nodes in groups.items():
        probability = sum(node["pagerank"] for node in nodes)
        if abs(probability - 1) > 1e-8:
            raise AssertionError(f"PageRank non normalisé pour {group}: {probability}")
        summary["groupes"][group] = {
            "etablissements": len(nodes), "composantes": len({node["component"] for node in nodes}),
            "transferts_internes": sum(node["received"] for node in nodes), "en_tete": nodes[0]["id"],
            "pagerank_en_tete": round(nodes[0]["pagerank"], 5), "graphx_degres_secondes": round(nodes[0]["degree_seconds"], 3),
        }
    for dataset in ("synthese_sommets", "synthese_aretes", "synthese_transferts"):
        summary[dataset] = [row.asDict() for row in spark.read.parquet(f"{root}/{dataset}").orderBy("hospital_group").collect()]
    for dataset in ("motif_chaines", "motif_boucles", "motif_multi_admissions", "alertes_patients", "alertes_reception"):
        summary[dataset] = [row.asDict() for row in spark.read.parquet(f"{root}/{dataset}").groupBy("hospital_group").count().collect()]
    if audit_seed is not None:
        summary["validation_alertes"] = evaluate_alerts(spark, root, audit_seed)
    group = max(groups, key=lambda item: summary["groupes"][item]["transferts_internes"])
    transfers = spark.read.parquet(f"{root}/weighted_edges").where(F.col("hospital_group") == group).collect()
    plot_group(sorted(groups[group], key=lambda node: node["id"]), transfers, output / "sous_graphe.png")
    (output / "synthese_graphes.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False), flush=True)


def main():
    parser = argparse.ArgumentParser(description="Comparer GraphFrames et GraphX et restituer les métriques")
    parser.add_argument("--root", default=GRAPH_ROOT)
    parser.add_argument("--output", type=Path, default=OUT / "graphes")
    parser.add_argument("--audit-seed", type=int, help="comparer les alertes avec les scénarios du générateur officiel")
    args = parser.parse_args()
    spark = session("UrgenceNet-06-Comparaison")
    try:
        compare(spark, args.root.rstrip("/"), args.output, args.audit_seed)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
