import argparse
import json
from time import perf_counter

from graphframes import GraphFrame
from pyspark.sql import functions as F

from event_schema import EVENT_SCHEMA
from spark_env import LOCAL, OUT, ROOT, session
from urgences_source import read_facilities


GRAPH_ROOT = (ROOT / "outputs/graph-local").as_posix() if LOCAL else "s3a://lake/gold/graph_analysis"
OFFICIAL_SILVER = (ROOT / "outputs/silver-official-local").as_posix() if LOCAL else "s3a://lake/silver/urgences_history_officiel"
OFFICIAL_HISTORY = (ROOT / "data/officiel/urgences_history.jsonl").as_posix() if LOCAL else "s3a://lake/bronze/history/officiel/urgences_history.jsonl"


def write_grouped(frame, root, name):
    path = f"{root}/{name}"
    frame.write.mode("overwrite").partitionBy("hospital_group").parquet(path)
    spark = frame.sparkSession
    output = spark._jvm.org.apache.hadoop.fs.Path(path)
    filesystem = output.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not any(item.isDirectory() and item.getPath().getName().startswith("hospital_group=")
               for item in filesystem.listStatus(output)):
        spark.createDataFrame([], frame.schema).coalesce(1).write.mode("overwrite").parquet(path)


def prepare_history(spark, source):
    history = spark.read.schema(EVENT_SCHEMA).option("mode", "FAILFAST").json(source)
    clean = history.dropDuplicates(["visit_id", "status"])
    clean.write.mode("overwrite").partitionBy("city").parquet(OFFICIAL_SILVER)
    print(json.dumps({"historique": history.count(), "silver": spark.read.parquet(OFFICIAL_SILVER).count()}), flush=True)


def classify_transfers(events, facilities):
    destinations = facilities.select(F.col("facility_id").alias("dst"), F.col("type").alias("dst_type"),
                                     F.col("hospital_group").alias("dst_group"))
    return (
        events.where(F.col("status") == "TRANSFERRED")
        .select(F.col("facility_id").alias("src"), F.col("transfer_to").alias("dst"), "hospital_group",
                "visit_id", "patient_id", "event_time")
        .join(F.broadcast(destinations), "dst", "left")
        .withColumn("decision",
                    F.when(F.col("dst_group").isNull(), "destination_inconnue")
                    .when(F.col("src") == F.col("dst"), "auto_transfert")
                    .when(F.col("hospital_group") == F.col("dst_group"), "intra_groupe")
                    .when(F.col("dst_type") == "CHU", "inter_groupe_chu")
                    .otherwise("inter_groupe_non_chu"))
    )


def build_tables(events, facilities, transfers):
    events = events.withColumn("patient_vertex", F.concat_ws("@", "patient_id", "hospital_group"))
    events = events.withColumn("department_vertex", F.concat_ws("|", F.concat(F.lit("D-"), F.col("facility_id")), "department"))
    facility_nodes = facilities.select(F.col("facility_id").alias("id"), F.lit("FACILITY").alias("vertex_type"),
                                      "hospital_group", F.col("name").alias("label"), "city", "type")
    people_nodes = events.select(F.col("patient_vertex").alias("id"), F.lit("PATIENT").alias("vertex_type"),
                                 "hospital_group", F.col("patient_id").alias("label"))
    department_nodes = events.where(F.col("department").isNotNull()).select(
        F.col("department_vertex").alias("id"), F.lit("DEPARTMENT").alias("vertex_type"),
        "hospital_group", F.col("department").alias("label"))
    vertices = (
        facility_nodes.unionByName(people_nodes, allowMissingColumns=True)
        .unionByName(department_nodes, allowMissingColumns=True).distinct()
        .withColumn("vertex_id", F.xxhash64("id")).cache()
    )
    totals = vertices.agg(F.count("*").alias("n"), F.countDistinct("id").alias("ids"),
                          F.countDistinct("vertex_id").alias("vertex_ids")).first()
    if totals.n != totals.ids or totals.n != totals.vertex_ids:
        raise ValueError("Collision entre identifiants de sommets")

    def patient_edges(status, dst, relation):
        return events.where((F.col("status") == status) & F.col(dst).isNotNull()).select(
            F.col("patient_vertex").alias("src"), F.col(dst).alias("dst"), F.lit(relation).alias("edge_type"),
            "hospital_group", "visit_id", "patient_id", "event_time")

    admissions = patient_edges("ARRIVED", "facility_id", "ADMITTED_AT")
    treatments = patient_edges("CARE_STARTED", "department_vertex", "TREATED_IN")
    departments = events.where(F.col("department").isNotNull()).select(
        F.col("facility_id").alias("src"), F.col("department_vertex").alias("dst"),
        "hospital_group").distinct().withColumn("edge_type", F.lit("HAS_DEPARTMENT"))
    transfer_edges = transfers.where(F.col("decision").isin("intra_groupe", "inter_groupe_chu")).select(
        "src", "dst", F.lit("TRANSFERRED_TO").alias("edge_type"), "hospital_group", "visit_id", "patient_id", "event_time")
    edges = admissions.unionByName(treatments).unionByName(departments, allowMissingColumns=True).unionByName(transfer_edges).cache()
    return vertices, edges


def find_patterns(graph):
    transfers = graph.edges.where(F.col("edge_type") == "TRANSFERRED_TO")
    facilities = graph.vertices.where(F.col("vertex_type") == "FACILITY")
    same_group = transfers.join(facilities.select(F.col("id").alias("dst"), "hospital_group"), ["dst", "hospital_group"], "inner")
    transfer_graph = GraphFrame(facilities, same_group)

    def movements(motif, loop=False):
        matches = transfer_graph.find(motif).where(
            (F.col("e1.patient_id") == F.col("e2.patient_id"))
            & (F.col("e1.event_time") < F.col("e2.event_time"))
            & (F.col("a.id") != F.col("b.id"))
        )
        if not loop:
            matches = matches.where((F.col("c.id") != F.col("a.id")) & (F.col("c.id") != F.col("b.id")))
        return matches.select(F.col("a.hospital_group").alias("hospital_group"), F.col("e1.patient_id").alias("patient_id"),
                              F.col("a.id").alias("origine"), F.col("b.id").alias("etape"), F.col("e2.dst").alias("destination"),
                              F.col("e1.visit_id").alias("visit_1"), F.col("e2.visit_id").alias("visit_2"),
                              F.col("e1.event_time").alias("event_time_1"), F.col("e2.event_time").alias("event_time_2"))

    admitted_graph = GraphFrame(graph.vertices, graph.edges.where(F.col("edge_type") == "ADMITTED_AT"))
    multiple = (
        admitted_graph.find("(p)-[admission1]->(a); (p)-[admission2]->(b)")
        .where(F.col("a.id") < F.col("b.id"))
        .select(F.col("p.hospital_group").alias("hospital_group"), F.col("p.label").alias("patient_id"),
                F.col("a.id").alias("etablissement_1"), F.col("b.id").alias("etablissement_2")).distinct()
    )
    return movements("(a)-[e1]->(b); (b)-[e2]->(c)"), movements("(a)-[e1]->(b); (b)-[e2]->(a)", loop=True), multiple


def degree_table(facilities, weighted):
    graph = GraphFrame(facilities, weighted)
    incoming = weighted.groupBy("dst").agg(F.sum("weight").alias("received"))
    outgoing = weighted.groupBy("src").agg(F.sum("weight").alias("sent"))
    return (
        facilities.select("id", "hospital_group", "label", "city", "type")
        .join(graph.inDegrees, "id", "left").join(graph.outDegrees, "id", "left")
        .join(incoming.withColumnRenamed("dst", "id"), "id", "left")
        .join(outgoing.withColumnRenamed("src", "id"), "id", "left")
        .fillna(0, ["inDegree", "outDegree", "received", "sent"])
        .withColumn("degree", F.col("inDegree") + F.col("outDegree"))
    )


def analyse(spark, source, root):
    facilities = read_facilities(spark).cache()
    events = spark.read.parquet(source).join(F.broadcast(facilities.select("facility_id", "hospital_group")), "facility_id").cache()
    transfers = classify_transfers(events, facilities).cache()
    vertices, edges = build_tables(events, facilities, transfers)
    graph = GraphFrame(vertices, edges)
    facility_nodes = vertices.where(F.col("vertex_type") == "FACILITY")
    weighted = transfers.where(F.col("decision") == "intra_groupe").groupBy("hospital_group", "src", "dst").agg(F.count("*").alias("weight")).cache()

    started = perf_counter()
    degrees = degree_table(facility_nodes, weighted).cache()
    degrees.count()
    degree_seconds = perf_counter() - started
    timing = {"graphframes_degres_secondes": round(degree_seconds, 3), "spark": spark.version}
    (OUT / "graphframes_timings.json").write_text(json.dumps(timing, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(timing), flush=True)
    chains, loops, multi = find_patterns(graph)
    patients = (transfers.where(F.col("decision").isin("intra_groupe", "inter_groupe_chu"))
                .groupBy("hospital_group", "patient_id").count().where(F.col("count") >= 4))
    totals = weighted.groupBy("hospital_group").agg(F.sum("weight").alias("transferts_groupe"))
    reception = (degrees.join(totals, "hospital_group")
                 .withColumn("part_recue", F.col("received") / F.col("transferts_groupe"))
                 .where((F.col("received") >= 5) & (F.col("part_recue") >= 0.25)))
    quality = transfers.where(F.col("decision").isin("destination_inconnue", "auto_transfert"))
    counts = transfers.groupBy("hospital_group", "decision").count()
    results = {
        "vertices": vertices, "edges": edges, "weighted_edges": weighted, "graphframes_degrees": degrees,
        "motif_chaines": chains, "motif_boucles": loops, "motif_multi_admissions": multi,
        "alertes_patients": patients, "alertes_reception": reception,
        "alertes_inter_groupes": transfers.where(F.col("decision") == "inter_groupe_non_chu"),
        "qualite_transferts": quality, "audit_transferts": transfers, "synthese_transferts": counts,
        "synthese_sommets": vertices.groupBy("hospital_group", "vertex_type").count(),
        "synthese_aretes": edges.groupBy("hospital_group", "edge_type").count(),
    }
    for name, frame in results.items():
        write_grouped(frame, root, name)
        print(f"Export {name}", flush=True)
    for name in ("synthese_sommets", "synthese_aretes", "synthese_transferts", "motif_boucles", "alertes_inter_groupes"):
        print(name, flush=True)
        spark.read.parquet(f"{root}/{name}").orderBy("hospital_group").show(20, truncate=False)


def main():
    parser = argparse.ArgumentParser(description="Partie 6 · GraphFrames et exports communs")
    parser.add_argument("--prepare", action="store_true", help="construire Silver depuis l’historique officiel")
    parser.add_argument("--source", help="historique JSONL avec --prepare, sinon Silver Parquet")
    parser.add_argument("--output", default=GRAPH_ROOT)
    args = parser.parse_args()
    spark = session("UrgenceNet-06-GraphFrames", graphframes=not args.prepare)
    try:
        if args.prepare:
            prepare_history(spark, args.source or OFFICIAL_HISTORY)
        else:
            analyse(spark, args.source or OFFICIAL_SILVER, args.output.rstrip("/"))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
