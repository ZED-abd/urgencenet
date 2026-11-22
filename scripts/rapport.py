"""Rédige le rapport à partir des preuves réellement présentes."""
import csv
import html
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs"
REPORT = ROOT / "rapport"
RUN = OUT if (OUT / "comparaison.json").is_file() else OUT / "local-spark"


def read(name, directory=RUN):
    path = directory / name
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None


def fr(number, precision=None):
    if precision is not None:
        return f"{number:.{precision}f}".replace(".", ",")
    return f"{number:,}".replace(",", " ")


source = read("controle_donnees.txt", OUT)
comparison = read("comparaison.json")
rdd = read("resultats_rdd.json")
coherence = read("coherence.json")
silver = read("silver.json")
proof = rdd or source
versions = read("versions.txt")
timing = RUN / "timings.csv"
samples = []
if timing.is_file():
    with timing.open(encoding="utf-8", newline="") as stream:
        samples = list(csv.DictReader(stream))

parts = [
    "# UrgenceNet.ma",
    "**Rapport du Jalon 1 · Traitement batch**",
    "Zakaria Abdelbaki et Ismail Lahlou",
    "EMSI · Écosystème Big Data 2",

    "## Partie 1 · Architecture et contrôle du cluster",
    "Jupyter héberge le driver. Il crée la SparkSession et utilise le SparkContext pour piloter les jobs, distribuer les tâches et recueillir les résultats. Le conteneur spark-master gère les ressources du cluster standalone. Les conteneurs spark-worker-1 et spark-worker-2 hébergent les executors, qui lisent et traitent les partitions et conservent les données mises en cache.",
    "Des jobs MapReduce successifs matérialisent leurs résultats intermédiaires sur disque. Spark chaîne la lecture JSON, le parsing et les transformations étroites dans un même stage, puis écrit ou échange les données aux frontières nécessaires. Des jobs MapReduce séparés peuvent aussi relire l’historique pour chaque indicateur. Spark réutilise ici la base dédoublonnée mise en cache pour les agrégats par ville, priorité et établissement.",
]
if versions:
    parts.append(f"La sonde de `{RUN.relative_to(ROOT).as_posix()}/versions.txt` observe Spark et PySpark {versions['spark']}, Python {versions['python']} et le master `{versions['master']}`.")
else:
    parts.append("La sonde conservée dans `outputs/sonde_spark_hors_sandbox.txt` a vérifié l’accord entre Spark et PySpark et la version mineure de Python sur les tâches locales. La vérification du master Compose reste à faire.")

parts += [
    "## Partie 2 · SparkCore et données",
    f"La validation de l’historique dénombre {fr(source['lignes'])} événements bruts, {fr(source['uniques'])} clés distinctes et {fr(source['doublons'])} copies, répartis sur {fr(source['passages'])} passages. L’audit du générateur compte {fr(source['retards_sur_uniques'])} retards simulés parmi les événements uniques. Deux générations ont produit la même empreinte. Voir `outputs/controle_donnees.txt` et `outputs/bronze.txt`.",
    "Le filtre et le parsing sont paresseux. reduceByKey combine une partie des valeurs localement, puis les répartit par clé entre les partitions aval. Cette redistribution crée une frontière de stage. Si une partition est perdue, Spark utilise le lineage pour rejouer la portion nécessaire du calcul à partir de l’historique.",
    "Les indicateurs du tableau excluent les copies. Source des mesures par ville : " + (f"`{RUN.relative_to(ROOT).as_posix()}/resultats_rdd.json`." if rdd else "`outputs/controle_donnees.txt`, contrôle indépendant en Python."),
    "| Ville | Prises en charge | Attente moyenne (min) |\n|---|---:|---:|\n" +
    "\n".join(f"| {city} | {fr(values['count'])} | {fr(values['average'], 2)} |" for city, values in proof["ville"].items()),
    "Priorités au triage, dans l’ordre croissant : " + ", ".join(fr(count) for count in proof["priorite"].values()) + ". Établissements les plus actifs : " + ", ".join(f"{key} ({fr(count)})" for key, count in proof["top"]) + ".",
    "## Partie 3 · DataFrames, SQL et Parquet",
    "Le DataFrame apporte un schéma de colonnes. Catalyst résout les colonnes, optimise les filtres et choisit les opérateurs physiques. Le moteur JVM et les optimisations de Tungsten réduisent le coût des objets et des calculs sur les lignes. Un RDD Python expose les partitions et les transformations, dont Spark SQL ne connaît pas le contenu. Le Dataset typé utilise des encodeurs en Scala ou Java. PySpark expose le DataFrame.",
    "La jointure gauche diffuse le petit référentiel et conserve les prises en charge à clé inconnue. La sortie explain étendue présente le plan analysé, le plan logique optimisé et la stratégie physique. L’UDF de classement traverse la frontière JVM–Python. Les expressions when/otherwise restent visibles dans le plan de Catalyst et s’exécutent côté JVM.",
]
if comparison and comparison["identiques"]:
    parts.append(f"Les résultats RDD, DataFrame et SQL concordent pour les villes, les priorités, le classement et le dédoublonnage. Preuve dans `{RUN.relative_to(ROOT).as_posix()}/comparaison.json`.")
else:
    parts.append("La concordance des trois API reste à vérifier. Le contrôle indépendant en Python fournit des valeurs de référence pour le prochain lancement.")
if (RUN / "explain.txt").is_file():
    explain = (RUN / "explain.txt").read_text(encoding="utf-8")
    physical = next((key for key in ("BroadcastHashJoin", "SortMergeJoin") if key in explain), None)
    if physical:
        parts.append(f"Le plan physique observé contient `{physical}`. Voir `{RUN.relative_to(ROOT).as_posix()}/explain.txt`.")
if coherence:
    parts.append(f"L’auto-jointure apparie {fr(coherence['apparies'])} arrivées et débuts de soins. L’écart maximal est de {fr(coherence['ecart_max_minutes'], 0)} minute, avec {fr(coherence['incoherences'])} incohérence et {fr(coherence['arrivees_sans_soins'])} arrivées sans prise en charge. Voir `{RUN.relative_to(ROOT).as_posix()}/coherence.json`.")
if silver:
    parts.append(f"La relecture du Parquet partitionné par ville retrouve {fr(silver['total'])} événements. Voir `{RUN.relative_to(ROOT).as_posix()}/silver.json`.")
if samples:
    medians = {row["methode"]: float(row["mediane_s"]) for row in samples}
    parts += [
        f"Temps mesurés autour de collect sur une entrée déjà mise en cache. Chaque médiane repose sur les essais de `{RUN.relative_to(ROOT).as_posix()}/timings.csv`.",
        "| Calcul | Médiane (s) |\n|---|---:|\n" + "\n".join(f"| {k} | {fr(v, 3)} |" for k, v in medians.items()),
    ]
    rdd_stages = [int(row["nb_stages"]) for row in samples if row["methode"] == "RDD"]
    if rdd_stages and len(set(rdd_stages)) == 1:
        parts.append(f"Le suivi du job RDD relève {rdd_stages[0]} identifiants de stages par essai. Spark peut réutiliser un stage disponible. La capture du cluster permettra de distinguer ceux marqués comme exécutés ou ignorés.")
    if "UDF" in medians and "Expression native" in medians:
        faster = "L’expression native" if medians["Expression native"] < medians["UDF"] else "L’UDF"
        parts.append(f"{faster} a la médiane la plus basse sur ce poste et ce jeu de données. Les temps caractérisent la session et les ressources observées.")
else:
    parts.append("Les mesures de performance restent à produire avec les actions proposées. Aucune durée de substitution n’a été utilisée.")

parts += [
    "## Limites et difficultés rencontrées",
    "Le poste de préparation ne dispose pas de Docker. La résolution DNS du registre a nécessité un nouvel essai autorisé, suivi d’une vérification des manifests. Les anciens tags d’image MinIO ont conduit à préparer une construction depuis les tags sources officiels. Le disque, la mémoire Windows et un noyau Jupyter obsolète ont compliqué les essais locaux. Le journal NOTES.md conserve les diagnostics et les reprises.",
    "Les captures Master, DAG et stages sur le cluster, ainsi que l’inventaire MinIO, restent à produire sur un poste Docker. Les commandes et les écrans sont décrits dans A_FAIRE_PAR_MOI.md. Les résultats sur données synthétiques décrivent l’exercice pédagogique.",
]

REPORT.mkdir(exist_ok=True)
markdown = "\n\n".join(parts) + "\n"
(REPORT / "rapport_jalon1.md").write_text(markdown, encoding="utf-8")

# Le PDF reprend exactement les mêmes résultats que le Markdown.
from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.platypus import PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

styles = getSampleStyleSheet()
styles["BodyText"].fontSize = 10.5
styles["BodyText"].leading = 13
styles["Heading2"].textColor = colors.HexColor("#123848")
story = []


def inline(text):
    escaped = html.escape(text.replace(" ", " "))
    escaped = re.sub(r"`([^`]+)`", r"<font name='Courier'>\1</font>", escaped)
    return re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", escaped)


for block in parts:
    if block.startswith("# "):
        story.extend([Spacer(1, 145), Paragraph(inline(block[2:]), styles["Title"]), Spacer(1, 22)])
    elif block.startswith("## "):
        if block.startswith(("## Partie 1", "## Partie 3")):
            story.append(PageBreak())
        story.append(Paragraph(inline(block[3:]), styles["Heading2"]))
        continue
    elif block.startswith("|"):
        rows = [line.strip("|").split("|") for i, line in enumerate(block.splitlines()) if i != 1]
        table = Table([[Paragraph(inline(cell.strip()), styles["BodyText"]) for cell in row] for row in rows],
                      repeatRows=1, hAlign="LEFT")
        table.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#dcebf0")),
            ("LINEBELOW", (0, 0), (-1, 0), 0.6, colors.HexColor("#83a6b2")),
            ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f5f8fa")]),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
            ("TOPPADDING", (0, 0), (-1, -1), 5),
        ]))
        story.append(table)
    else:
        story.append(Paragraph(inline(block), styles["BodyText"]))
    story.append(Spacer(1, 6))

pdf = REPORT / "rapport_jalon1.pdf"
SimpleDocTemplate(str(pdf), topMargin=48, bottomMargin=42, rightMargin=52, leftMargin=52,
                  title="UrgenceNet.ma — Rapport du Jalon 1",
                  author="Zakaria Abdelbaki et Ismail Lahlou").build(story)
print(pdf)

