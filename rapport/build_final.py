"""Construit le rapport des six parties avec la maquette EMSI du Jalon 1."""
import csv
from io import BytesIO
import json
import os
from pathlib import Path
import re
from xml.sax.saxutils import escape

from PIL import Image as PillowImage
from pypdf import PdfReader
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_JUSTIFY
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.utils import ImageReader
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen.canvas import Canvas
from reportlab.platypus import Frame, Image, Paragraph, Spacer, Table, TableStyle

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs"
REPORT = ROOT / "rapport"
W, H = A4
MARGIN = 71
WIDTH = W - 2 * MARGIN
GITHUB = "https://github.com/ZED-abd/urgencenet"


def data(path):
    return json.loads((OUT / path).read_text(encoding="utf-8-sig"))


def proof(path):
    return (OUT / "preuves" / path).read_text(encoding="utf-8-sig")


def number(value, digits=0):
    return f"{value:,.{digits}f}".replace(",", " ").replace(".", ",")


def register_fonts():
    directory = Path(os.getenv("WINDIR", "C:/Windows")) / "Fonts"
    font_files = {"Roman": "times.ttf", "RomanBold": "timesbd.ttf", "RomanItalic": "timesi.ttf"}
    if all((directory / file).is_file() for file in font_files.values()):
        for name, file in font_files.items():
            pdfmetrics.registerFont(TTFont(name, str(directory / file)))
    else:
        # Les polices PDF standard permettent aussi de reconstruire le rapport hors Windows.
        from reportlab.pdfbase.pdfmetrics import Font
        for name, face in zip(font_files, ("Times-Roman", "Times-Bold", "Times-Italic")):
            pdfmetrics.registerFont(Font(name, face, "WinAnsiEncoding"))
    pdfmetrics.registerFontFamily("Roman", normal="Roman", bold="RomanBold", italic="RomanItalic")


class Report:
    def __init__(self, reference):
        self.buffer = BytesIO()
        self.canvas = Canvas(self.buffer, pagesize=A4, pageCompression=1)
        self.canvas.setTitle("UrgenceNet.ma - Rapport final")
        self.canvas.setAuthor("Zakaria Abdelbaki et Ismail Lahlou")
        self.reference = reference
        self.items = []
        self.styles = {
            "title": ParagraphStyle("title", fontName="RomanBold", fontSize=16, leading=19, spaceAfter=11),
            "section": ParagraphStyle("section", fontName="RomanBold", fontSize=13, leading=16, spaceBefore=6, spaceAfter=3),
            "body": ParagraphStyle("body", fontName="Roman", fontSize=11.4, leading=15.1, alignment=TA_JUSTIFY,
                                   firstLineIndent=17, spaceAfter=6),
            "note": ParagraphStyle("note", fontName="Roman", fontSize=10, leading=12.5, spaceAfter=5),
            "caption": ParagraphStyle("caption", fontName="RomanItalic", fontSize=10.3, leading=12.5,
                                      alignment=TA_CENTER, spaceBefore=3, spaceAfter=5),
            "cell": ParagraphStyle("cell", fontName="Roman", fontSize=10.2, leading=12),
            "head": ParagraphStyle("head", fontName="RomanBold", fontSize=10.2, leading=12),
        }

    def cover(self):
        c = self.canvas
        original_logo = self.reference.pages[0].images[0].image
        c.drawImage(ImageReader(original_logo), 202.1378, 724.974, 191, 42.91581, mask="auto")
        c.setLineWidth(0.65)
        for y in (568, 510):
            c.line(MARGIN, y, W - MARGIN, y)
        for y, face, size, label in (
            (665, "RomanBold", 18, "URGENCENET.MA"),
            (640, "Roman", 13, "Réseau hospitalier fictif"),
            (619, "Roman", 13, "Analyse des passages aux urgences"),
            (534, "RomanBold", 26, "RAPPORT FINAL"),
            (460, "RomanBold", 17, "Traitement batch, streaming et analyse de graphes"),
            (436, "Roman", 13, "Écosystème Big Data 2  ·  5e année"),
            (384, "RomanBold", 12.5, "Réalisé par"),
            (359, "Roman", 14, "Zakaria Abdelbaki et Ismail Lahlou"),
            (80, "RomanBold", 13, "Année universitaire 2026 – 2027"),
        ):
            c.setFont(face, size)
            c.drawCentredString(W / 2, y, label)
        c.showPage()

    def p(self, content, style="body"):
        self.items.append(Paragraph(content, self.styles[style]))

    def title(self, content):
        self.p(content, "title")

    def heading(self, content):
        self.p(content, "section")

    def table(self, header, rows, widths, caption=None, borders=True):
        if caption:
            self.p(caption, "caption")
        cells = [[Paragraph(escape(str(x)), self.styles["head"]) for x in header]] if header else []
        cells.extend([Paragraph(escape(str(x)), self.styles["cell"]) for x in row] for row in rows)
        table = Table(cells, colWidths=[WIDTH * x for x in widths], hAlign="CENTER")
        styles = [("VALIGN", (0, 0), (-1, -1), "TOP"),
                  ("LEFTPADDING", (0, 0), (-1, -1), 6),
                  ("TOPPADDING", (0, 0), (-1, -1), 3),
                  ("BOTTOMPADDING", (0, 0), (-1, -1), 3)]
        if borders:
            styles.extend([("GRID", (0, 0), (-1, -1), 0.42, colors.HexColor("#777777")),
                           ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#eeeeee"))])
        table.setStyle(TableStyle(styles))
        self.items.extend((table, Spacer(1, 5)))

    def image(self, path, crop=None, width=WIDTH, height=260):
        with PillowImage.open(OUT / path) as original:
            picture = original.convert("RGB")
        if crop:
            picture = picture.crop(crop)
        buffer = BytesIO()
        picture.save(buffer, format="PNG")
        size = min(width / picture.width, height / picture.height)
        return Image(buffer, width=picture.width * size, height=picture.height * size)

    def figure(self, label, path, crop=None, height=260):
        self.items.append(self.image(path, crop, height=height))
        self.p(label, "caption")

    def pair(self, label, images, height):
        row = [self.image(path, crop, width=(WIDTH - 12) / 2, height=height) for path, crop in images]
        table = Table([row], colWidths=[WIDTH / 2] * 2)
        table.setStyle(TableStyle([("ALIGN", (0, 0), (-1, -1), "CENTER"),
                                   ("VALIGN", (0, 0), (-1, -1), "MIDDLE")]))
        self.items.append(table)
        self.p(label, "caption")

    def page(self, number_, anchor):
        c = self.canvas
        c.bookmarkPage(anchor)
        frame = Frame(MARGIN, 59, WIDTH, H - 59 - 71, leftPadding=0, rightPadding=0,
                      topPadding=0, bottomPadding=0)
        frame.addFromList(self.items, c)
        if self.items:
            raise ValueError(f"La page {number_} déborde ({len(self.items)} éléments).")
        c.setFont("Roman", 9.4)
        c.drawCentredString(W / 2, 38, str(number_))
        c.showPage()

    def contents(self, entries):
        c = self.canvas
        c.setFont("RomanBold", 16)
        c.drawString(MARGIN, H - 86, "Table des matières")
        y = H - 120
        for label, destination, number_ in entries:
            indented = label.startswith("    ")
            label = label.strip()
            face = "Roman" if indented else "RomanBold"
            x = MARGIN + (17 if indented else 0)
            c.setFont(face, 11.4)
            c.drawString(x, y, label)
            c.drawRightString(W - MARGIN, y, number_)
            if indented:
                start = x + pdfmetrics.stringWidth(label, face, 11.4) + 7
                c.saveState()
                c.setDash(1, 3)
                c.setLineWidth(0.45)
                c.line(start, y + 2, W - MARGIN - 20, y + 2)
                c.restoreState()
            c.linkRect("", destination, (x, y - 4, W - MARGIN, y + 12), thickness=0)
            y -= 23 if not indented else 20
        self.page("ii", "sommaire")

    def finish(self):
        self.canvas.save()
        rendered = self.buffer.getvalue()
        assert len(PdfReader(BytesIO(rendered)).pages) == 10
        (REPORT / "rapport_final.pdf").write_bytes(rendered)


def main():
    reference = PdfReader(REPORT / "rapport_jalon1.pdf")
    register_fonts()
    report = Report(reference)
    p, h, title, page = report.p, report.heading, report.title, report.page
    rdd = data("resultats_rdd.json")
    audit = data("controle_donnees.txt")
    batch = data("silver.json")
    coherence = data("coherence.json")
    restart = data("reprise_part5.json")
    graphs = data("graphes/synthese_graphes.json")
    graph_time = data("graphframes_timings.json")["graphframes_degres_secondes"]
    with (OUT / "timings.csv").open(encoding="utf-8-sig", newline="") as stream:
        timings = {row["methode"]: float(row["mediane_s"]) for row in csv.DictReader(stream)}
    progress = [json.loads(s) for s in proof("partie4.txt").splitlines() if s.startswith('{"query":')]
    whole = [json.loads(s) for s in proof("production_integrale.txt").splitlines() if s.startswith('{"query":')]
    bronze_count = sum(batch_["numInputRows"] for row in whole if row["query"] == "bronze" for batch_ in row["batches"])
    delta_rows = [int(n) for n in re.findall(r"numOutputRows\s*->\s*(\d+)", proof("delta_history.txt"))]
    decisions = {k: sum(row["count"] for row in graphs["synthese_transferts"] if row["decision"] == k)
                 for k in ("intra_groupe", "inter_groupe_chu", "inter_groupe_non_chu", "auto_transfert", "destination_inconnue")}
    count_motifs = lambda key: sum(row["count"] for row in graphs[key])

    report.cover()

    title("Liste des abréviations")
    report.table(None, [
        ("API", "Interface de programmation d’applications"), ("CSV", "Fichier de valeurs séparées par des virgules"),
        ("DAG", "Graphe orienté acyclique"), ("EMSI", "École Marocaine des Sciences de l’Ingénieur"),
        ("GHT", "Groupe hospitalier"), ("JSONL", "JSON avec un objet par ligne"), ("JVM", "Machine virtuelle Java"),
        ("KPI", "Indicateur de performance"), ("RDD", "Collection distribuée résiliente"),
        ("S3A", "Connecteur Hadoop pour un stockage compatible Amazon S3"),
        ("SQL", "Langage de requête structuré"), ("UDF", "Fonction définie par l’utilisateur"),
        ("UTC", "Temps universel coordonné")], (0.14, 0.86), borders=False)
    page("i", "abreviations")

    report.contents([
        ("Liste des abréviations", "abreviations", "i"), ("Introduction générale", "architecture", "1"),
        ("1. Architecture et contrôle du cluster", "architecture", "1"), ("2. Traitement batch avec SparkCore", "batch", "2"),
        ("3. DataFrames, SQL et Parquet", "batch", "2"), ("4. Kafka et Structured Streaming", "streaming", "3"),
        ("5. Silver, Gold et reprise", "production", "4"), ("6. Analyse des transferts", "graphes", "5"),
        ("    6.1 Modèle, motifs et contrôles", "graphes", "5"), ("    6.2 GraphX et comparaison", "graphx", "6"),
        ("Conclusion générale", "conclusion", "7"), ("Bibliographie et webographie", "conclusion", "7"),
        ("Annexe A : dépôt et preuves d’exécution", "conclusion", "7"),
    ])

    title("Introduction générale")
    p("UrgenceNet.ma étudie des passages synthétiques aux urgences dans 40 établissements de Casablanca, Rabat, Tanger et Marrakech. "
      "Le projet associe un historique batch, des indicateurs produits à partir de Kafka et une analyse des transferts par groupe hospitalier.")
    title("1. Architecture et contrôle du cluster")
    h("1.1 Rôles des composants")
    p("Jupyter héberge le driver. La SparkSession et le SparkContext planifient les jobs. Le Master standalone attribue les ressources "
      "aux deux Workers. Les Executors traitent les partitions et conservent les données en cache. Kafka reçoit les messages du "
      "producteur Python dans le topic <b>urgences</b> à trois partitions. MinIO héberge le bucket <b>lake</b>.")
    h("1.2 Apport de Spark face à MapReduce")
    p("Le cache évite de relire l’historique pour chaque agrégat et accélère les itérations du classement de graphe. "
      "Les opérations étroites s’enchaînent dans un stage et seules les redistributions déclenchent des échanges. "
      "Structured Streaming actualise les résultats par micro-batchs.")
    h("1.3 Vérification de l’environnement")
    p("Le test distribué observe Spark et PySpark 3.5.6, Python 3.10.12, deux Workers distincts et un parallélisme par défaut de 2.")
    report.figure("Figure 1.1 – Master Spark et ses deux Workers ALIVE", "captures/01_master.png", (0, 0, 1309, 398), 150)
    report.figure("Figure 1.2 – Bucket lake dans la console MinIO", "captures/01_bucket.png", (0, 0, 1340, 290), 112)
    page(1, "architecture")

    title("2. Traitement batch avec SparkCore")
    p(f"L’historique contient {number(audit['lignes'])} événements pour {number(audit['passages'])} passages, "
      f"dont {number(audit['doublons'])} copies et {number(audit['retards_sur_uniques'])} retards simulés parmi les événements uniques. "
      "Le parsing, le filtre et les transformations RDD sont paresseux. reduceByKey combine localement les valeurs puis "
      "redistribue les clés. Les actions déclenchent le calcul et le lineage permet la reconstruction d’une partition perdue.")
    report.table(("Ville", "Prises en charge", "Attente moyenne (min)"),
                 [(city, number(row["count"]), number(row["average"], 2)) for city, row in rdd["ville"].items()],
                 (.32, .29, .39), "Tableau 2.1 – Résultats RDD après dédoublonnage")
    p("Priorités 1 à 5 · " + " / ".join(number(value) for value in rdd["priorite"].values())
      + ". Établissements les plus actifs · " + ", ".join(f"{site} ({count})" for site, count in rdd["top"]) + ".", "note")
    title("3. DataFrames, SQL et Parquet")
    p("RDD, DataFrame et SQL donnent les mêmes résultats. Catalyst résout le schéma et optimise le plan, tandis que Tungsten "
      "améliore l’exécution JVM. Le Dataset Scala apporte un typage statique avec encodeurs. explain(True) confirme "
      "<b>BroadcastHashJoin</b> avec le référentiel. Le DAG RDD montre trois stages, dont deux sautés lors du calcul sur l’entrée matérialisée.")
    p(f"L’auto-jointure arrivée–prise en charge appaire {number(coherence['apparies'])} passages, sans écart d’attente. "
      f"Elle trouve {number(coherence['arrivees_sans_soins'])} arrivées sans prise en charge observée. "
      f"Le Parquet Silver relu dans MinIO contient {number(batch['total'])} événements dans quatre partitions par ville.")
    report.table(tuple(timings), [tuple(number(t, 3) + " s" for t in timings.values())], (.14, .19, .14, .15, .38),
                 "Tableau 3.1 – Médianes de collect() après échauffement sur le cluster")
    p("La comparaison UDF et expression native mesure aussi le coût de matérialisation. L’UDF impose un transfert JVM/Python. "
      "Les temps sur cet échantillon varient et ne démontrent pas un avantage chronométrique pour l’expression native.", "note")
    report.pair("Figure 3.1 – DAGs RDD et DataFrames observés dans le History Server",
                [("captures/02_rdd_dag.png", (12, 300, 552, 744)), ("captures/03_df_dag.png", (20, 250, 815, 1240))], 124)
    p("Détails des stages et plan complet dans outputs/captures. Voir aussi la figure A.1. La jointure par ville et type donne 944 prises en charge "
      "en CHU à Casablanca, pour 40,04 min d’attente moyenne. Voir outputs/jointure.json.", "note")
    page(2, "batch")

    title("4. Kafka et Structured Streaming")
    p("readStream lit le topic Kafka. Spark conserve les octets JSON décodés en texte dans Bronze et extrait les champs typés "
      "avec from_json, sur le même schéma que le batch. processingTime déclenche ici les micro-batchs toutes les 10 secondes. "
      "Le mode continu vise une latence plus faible et limite les opérations prises en charge.")
    report.table(("Mode", "Sortie observée"), [
        ("append", "Nouveaux messages JSON en console et dans Bronze. Le checkpoint Bronze mémorise la progression."),
        ("complete", "Toutes les lignes du comptage TRIAGED par ville et priorité à chaque micro-batch."),
        ("update", "Lignes modifiées d’une seconde agrégation de triage, avec fenêtres d’une minute et watermark de dix minutes."),
    ], (.20, .80), "Tableau 4.1 – Modes de sortie des requêtes")
    h("4.1 Preuve du retard et des micro-batchs")
    p("Le triage du premier lot à 15 h 09 min 38 s UTC fait avancer le watermark à 14 h 59 min 38 s. Le cas publié au lot suivant "
      "porte 14 h 54 min 38 s, soit quinze minutes derrière le maximum. Sa fenêtre est expirée et le compteur "
      "<b>rows_dropped_by_watermark</b> vaut 1. Le message brut reste disponible dans Bronze.")
    report.table(("Micro-batch", "Lignes en entrée", "Watermark UTC", "Rejets"), [
        (row["batch"], number(row["input_rows"]), row["event_time"].get("watermark", "—").replace("T", " ").replace(".000Z", ""),
         row["rows_dropped_by_watermark"]) for row in progress if row["batch"] in (1, 3, 4)
    ], (.19, .22, .43, .16), "Tableau 4.2 – Extrait du journal Spark 3.5.6")
    report.figure("Figure 4.1 – Sorties console des micro-batchs", "captures/04_micro_batchs.png", (25, 7, 1325, 380), 150)
    p("Détail des messages et de leur position Kafka dans outputs/preuves/cas_retard.txt. "
      "Journal complet dans outputs/preuves/partie4.txt.", "note")
    page(3, "streaming")

    title("5. Silver, Gold et reprise")
    p("Silver élimine les copies sur (visit_id, status) avec dropDuplicatesWithinWatermark. Le flux rejoint le référentiel officiel. "
      "Les délais sont classés court, moyen ou long, puis les données Silver Parquet sont partitionnées par ville et date UTC.")
    report.table(("Fenêtre", "Calcul et niveau de sortie"), [
        ("Fixe · 10 min", "Par établissement, arrivées et attente moyenne pour CARE_STARTED. Table Delta Gold."),
        ("Glissante · 10 min, pas de 5 min", "Part des priorités 1 ou 2 parmi les triages valides. Parquet Gold."),
        ("Session · inactivité 5 min", "Durée de session et temps entre premier et dernier triage par poste. Parquet Gold."),
    ], (.32, .68), "Tableau 5.1 – Indicateurs de production")
    p(f"L’application intégrale a rejoué {number(bronze_count)} messages Kafka dans Bronze, Silver et les trois traitements Gold. "
      "Les fenêtres en mode append sont émises à leur fermeture par le watermark. Les KPI utilisent l’attente déclarée et "
      "restent sensibles aux erreurs de saisie simulées.")
    h("5.1 Arrêt de deux minutes et contrôle des offsets")
    offsets = restart["offset_fin_avant"][restart["topic"]]
    offset_text = ", ".join(f"P{key} = {value}" for key, value in sorted(offsets.items()))
    p(f"Après {number(restart['pause_seconds'])} s d’arrêt, Silver passe de {restart['silver_avant']} à "
      f"{restart['silver_apres']} clés uniques pour {restart['messages_kafka']} messages Kafka. Les offsets de frontière "
      f"sont identiques avant et après la reprise ({offset_text}). Silver contient {restart['doublons_silver']} doublon.")
    p("Kafka rend l’entrée rejouable, Spark conserve les offsets et commits du checkpoint, et le sink fichier ou Delta valide "
      "les écritures par lot. Le traitement exactement une fois suppose la rétention Kafka, la conservation du checkpoint et la "
      "reprise sur la même sortie. Les offsets du consumer group renseignent le broker. La console sert au diagnostic.")
    report.figure(f"Figure 5.1 – Historique Delta lu dans MinIO · {sum(delta_rows)} lignes écrites",
                  "captures/05_delta_history.png", (25, 400, 1310, 575), 82)
    report.figure("Figure 5.2 – Offsets et lag d’un groupe Kafka de contrôle",
                  "captures/05_consumer_groups.png", (25, 14, 1335, 199), 82)
    p("Journaux complets dans outputs/preuves/reprise.txt, delta_history.txt et minio.txt.", "note")
    page(4, "production")

    title("6. Analyse des transferts")
    h("6.1 Modèle, motifs et contrôles")
    p("Le générateur officiel fournit 50 000 événements. Après dédoublonnage, 49 011 alimentent le graphe. "
      "L’identifiant patient est rattaché à un GHT et le service à un établissement. Les identifiants sont convertis en Long "
      "pour GraphX, avec contrôle d’unicité.")
    report.table(("Arête", "Source → destination", "Événement ou relation"), [
        ("ADMITTED_AT", "Patient → établissement", "ARRIVED"),
        ("TREATED_IN", "Patient → service", "CARE_STARTED"),
        ("HAS_DEPARTMENT", "Établissement → service", "Service observé"),
        ("TRANSFERRED_TO", "Établissement → établissement", "Patient, passage et temps"),
    ], (.27, .39, .34), "Tableau 6.1 – Modèle des sommets et arêtes")
    p(f"GraphFrames retrouve {count_motifs('motif_chaines')} chaînes A–B–C, {count_motifs('motif_boucles')} retours A–B–A et "
      f"{number(count_motifs('motif_multi_admissions'))} paires d’établissements pour des patients admis sur plusieurs sites. "
      "Les motifs de transfert imposent le même patient et l’ordre chronologique.")
    report.table(("Contrôle des destinations", "Effectif"), [
        ("Transferts internes au GHT", decisions["intra_groupe"]),
        ("Inter-GHT vers un CHU", decisions["inter_groupe_chu"]),
        ("Inter-GHT vers un établissement hors CHU", decisions["inter_groupe_non_chu"]),
        ("Auto-transferts / destinations absentes", f"{decisions['auto_transfert']} / {decisions['destination_inconnue']}"),
    ], (.78, .22), "Tableau 6.2 – Audit des transferts")
    by_group = {(row["hospital_group"], row.get("vertex_type") or row.get("edge_type")): row["count"]
                for key in ("synthese_sommets", "synthese_aretes") for row in graphs[key]}
    types = ("PATIENT", "FACILITY", "DEPARTMENT", "ADMITTED_AT", "TREATED_IN", "HAS_DEPARTMENT", "TRANSFERRED_TO")
    report.table(("GHT", "Patients", "Sites", "Services", "Admissions", "Soins", "Site–service", "Transferts"), [
        (group, *(number(by_group.get((group, kind), 0)) for kind in types)) for group in graphs["groupes"]
    ], (.18, .115, .075, .105, .135, .09, .16, .14), "Tableau 6.3 – Sommets et arêtes valides par groupe")
    p("Seuils d’alerte · quatre transferts valides pour un patient ou 25 % des réceptions internes avec au moins cinq réceptions "
      "pour un site. Le test sur les scénarios retrouve les deux patients injectés, le site F-027 et huit transferts sur la "
      "liaison injectée F-026 → F-013. Une boucle peut correspondre à un retour légitime.")
    report.figure("Figure 6.1 – Exemple de motifs GraphFrames", "captures/06_motif_graphframes.png", (22, 12, 1070, 435), 142)
    page(5, "graphes")

    title("6.2 GraphX et comparaison")
    p("GraphX lit les mêmes tables Parquet et construit un graphe Scala/RDD pour chaque GHT. Le degré compte les liaisons "
      "directes. Le poids compte les transferts. Le PageRank pondéré redistribue aussi le score des sommets sans sortie. "
      "Les composantes décrivent la connexité faible.")
    report.table(("GHT", "Sites", "Transferts", "Composantes", "Premier PageRank"), [
        (group, row["etablissements"], row["transferts_internes"], row["composantes"],
         f"{row['en_tete']} ({number(row['pagerank_en_tete'], 3)})") for group, row in graphs["groupes"].items()
    ], (.26, .12, .18, .18, .26), "Tableau 6.4 – Transferts internes et résultats GraphX")
    p(f"Les degrés entrants, sortants et totaux coïncident sur les {graphs['etablissements']} sites. "
      f"GraphFrames matérialise le tableau en {number(graph_time, 2)} s. Les calculs GraphX des degrés par GHT prennent "
      + " / ".join(number(row["graphx_degres_secondes"], 2) + " s" for row in graphs["groupes"].values())
      + ". Ces chronométrages couvrent des actions différentes. Les exports séparent les groupes par hospital_group.")
    report.figure("Figure 6.2 – Sous-graphe du GHT-Atlantique et PageRank pondéré", "graphes/sous_graphe.png", height=305)
    report.figure("Figure 6.3 – Métriques produites par GraphX", "captures/06_algorithme_graphx.png", (24, 10, 1079, 203), 76)
    p("Tableau complet dans outputs/graphes/metriques_etablissements.csv. Capture de l’algorithme dans "
      "outputs/captures/06_algorithme_graphx.png. Versions · Spark 3.5.6, Scala 2.12.18 et GraphFrames 0.12.3.", "note")
    page(6, "graphx")

    title("Conclusion générale")
    p("Le cluster traite l’historique, archive le flux Kafka dans Bronze, enrichit les événements dans Silver et calcule les "
      "indicateurs Gold. Les tests de reprise, de fenêtre et de graphe donnent des "
      "résultats reproductibles. Les limites observées concernent la donnée synthétique, la fermeture des fenêtres, "
      "la sensibilité des alertes aux seuils et la dépendance des temps à l’environnement.")
    title("Bibliographie et webographie")
    for text, url in [
        ("Énoncé EMSI · UrgenceNet.ma, Écosystème Big Data 2, 2026–2027", None),
        ("Apache Spark 3.5.6 · Architecture de cluster", "https://spark.apache.org/docs/3.5.6/cluster-overview.html"),
        ("Apache Spark 3.5.6 · Structured Streaming", "https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html"),
        ("Apache Spark 3.5.6 · GraphX", "https://spark.apache.org/docs/3.5.6/graphx-programming-guide.html"),
        ("GraphFrames · Installation et compatibilité", "https://graphframes.io/02-quick-start/01-installation.html"),
    ]:
        p(f'<link href="{url}" color="#255258">{text}</link>' if url else text, "note")
    title("Annexe A – Dépôt et preuves d’exécution")
    p(f'<link href="{GITHUB}" color="#255258">{GITHUB}</link>', "note")
    report.table(("Vérification", "Fichiers du dépôt"), [
        ("Cluster, DAGs et plan", "outputs/versions.txt, outputs/explain.txt, captures 01 à 03"),
        ("Micro-batchs et watermark", "outputs/preuves/partie4.txt, cas_retard.txt, capture 04"),
        ("MinIO, Delta et reprise", "outputs/preuves/minio.txt, delta_history.txt, consumer_groups.txt, outputs/reprise_part5.json, captures 05"),
        ("GraphFrames, GraphX et exports", "outputs/graphes, outputs/preuves/graphes_spark35.txt, captures 06"),
    ], (.33, .67), "Tableau A.1 – Index des preuves complètes")
    p("Soutenance de 10 minutes · architecture (2 min), streaming et KPI (3 min), graphes et résultats (3 min), "
      "reprise et limites (2 min).", "note")
    report.figure("Figure A.1 – Plan physique Spark et BroadcastHashJoin", "captures/03_explain.png", (24, 390, 1320, 652), 75)
    report.figure("Figure A.2 – Extrait de la commande mc ls --recursive local/lake/",
                  "captures/05_mc_ls.png", (25, 8, 1315, 680), 152)
    page(7, "conclusion")
    report.finish()


if __name__ == "__main__":
    main()
