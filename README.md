# UrgenceNet.ma

**Zakaria Abdelbaki et Ismail Lahlou**  
EMSI · 5e année · Écosystème Big Data 2

Le projet calcule les prises en charge, délais d’attente, priorités et établissements les plus actifs sur un historique synthétique. Le **générateur reconstruit à partir de l’énoncé** se trouve dans `data/producer.py`. Le référentiel JSONL contient les établissements fictifs. Le générateur préserve l’heure clinique et dépose l’ordre de livraison simulé dans un CSV d’audit.

## Exécuter sur le cluster

Prérequis. Docker avec Compose v2 en mode conteneurs Linux, accès à Docker Hub et Maven Central, mémoire et disque suffisants. Le dépôt inclut un exemple d’identifiants pour une démonstration locale. Copier `.env.example` en `.env` et modifier les valeurs locales si nécessaire.

| Composant | Version cible |
|---|---|
| Spark et PySpark | 3.5.6, distribution Scala 2.12.18, Java 17 |
| Python | Python 3.10 de l’image commune. Le notebook 01 consigne le numéro exact du driver et teste la même version mineure sur chaque worker. |
| Kafka et connecteur Spark | 3.9.1 en KRaft, connecteur 3.5.6 pour Scala 2.12 |
| Hadoop AWS, modules AWS SDK et Delta | 3.3.4, 1.12.262 et 3.3.2. Le connecteur S3A utilise les modules S3, STS et DynamoDB de la version attendue. |
| GraphFrames | `graphframes-py==0.12.3` et `io.graphframes:graphframes-spark3_2.12:0.12.3` |
| MinIO et client mc | Paquets officiels Linux amd64 des releases 2025-04-22 et 2025-04-16, téléchargés depuis GitHub et vérifiés par SHA-256 durant le build |

Depuis la racine du dépôt, lancer les commandes suivantes. Utiliser Git Bash sous Windows pour les fichiers `.sh`.

```bash
docker --version
docker compose version
docker info
docker compose config --quiet
sh scripts/run_batch.sh
```

Le lanceur vérifie le bucket `lake` et décrit le topic `urgences` après deux initialisations. Il exécute d’abord le contrôle de versions et des deux workers, publie les fichiers Bronze, puis lance RDD et DataFrames. Les notebooks vérifient l’empreinte SHA-256 de l’historique lu par Spark. Le Parquet est relu depuis `s3a://lake/silver/urgences_history/` et ses effectifs par ville sont comparés avant/après écriture. Chaque relance remplace ce seul préfixe.

| Fichier | Rôle |
|---|---|
| `notebooks/01_cluster.ipynb` | Versions, master, application, parallélisme et sonde distribuée |
| `notebooks/02_rdd.ipynb` | Dédoublonnage, indicateurs et lineage SparkCore |
| `notebooks/03_dataframes.ipynb` | Contrôle d’égalité, enrichissement, plan, classes d’attente et Silver |

Ouvrir Jupyter sur `http://localhost:8888/`, le Master sur `http://localhost:8080/` et MinIO sur `http://localhost:9001/`. Après exécution, le History Server expose les applications sur `http://localhost:18080/`. Il lit les journaux d’événements produits pendant les notebooks.

## Contrôles reproductibles sur ce poste

Les preuves de Spark local sont dans `outputs/local-spark/`. Le Parquet relu en local, partitionné par ville, est livré dans `outputs/silver-local/`. Le cluster écrit ses propres preuves dans `outputs/`. Les notebooks exécutés en dernier affichent les sorties du mode utilisé. Pour exécuter la variante locale sur ce poste, utiliser le Spark déjà installé dans `C:\Spark` et le Python natif Windows avec Jupyter, puis lancer dans PowerShell.

```powershell
python data/producer.py --mode file --n 50000
python scripts/validate_data.py
./scripts/run_local.ps1 -Notebook 01_cluster
./scripts/run_local.ps1 -Notebook 02_rdd
./scripts/run_local.ps1 -Notebook 03_dataframes
```

Les temps excluent l’échauffement, la lecture initiale et la constitution du cache. Ils mesurent `collect()` sur le calcul ciblé. Une série contient les mesures brutes, les identifiants de jobs et de stages, puis la médiane. Les trois API doivent donner exactement les mêmes effectifs, sommes et moyennes par ville, la même répartition par priorité et le même top cinq. Le rapport indique le contexte de mesure.

## Jalon 2 · Partie 4

Depuis Git Bash, démarrer les services et initialiser le topic `urgences` et le bucket `lake`.

```bash
docker compose up -d --build
sh scripts/init.sh
```

Dans un premier terminal, démarrer les requêtes et enregistrer les sorties des micro-batchs.

```bash
docker compose exec -T jupyter python3 scripts/stream_part4.py 2>&1 | tee outputs/stream_part4.log
```

Dans un second terminal, lancer le générateur fourni avec le sujet à environ 20 événements par seconde.

```bash
docker compose exec -T jupyter python3 data/officiel/producer.py --mode kafka --bootstrap kafka:9092 --rate 20
```

Depuis la machine hôte, le listener Kafka est accessible à `127.0.0.1:9092`.

`data/producer.py` et `data/facilities.json` correspondent à l’historique utilisé pour les mesures existantes du Jalon 1. Le dossier `data/officiel/` contient le générateur et le référentiel fournis avec le sujet. Utiliser ce référentiel pour enrichir le flux du Jalon 2, car un même `facility_id` peut désigner un établissement différent dans le référentiel du Jalon 1.

- `events_console` affiche la valeur JSON brute, la partition et l’offset Kafka en mode `append`. Le schéma partagé avec le notebook 03 fournit les colonnes typées des deux agrégations. Les trois requêtes console utilisent des checkpoints MinIO propres à chaque lancement.
- `bronze` conserve chaque valeur Kafka telle quelle, une valeur JSON par ligne, sous `lake/bronze/urgences_raw/`. Les fichiers part ont l’extension `.txt` du sink `text` et contiennent du JSON Lines. Le checkpoint Bronze permet la reprise et prend le pas sur `--starting-offsets`.
- `triage_complete` affiche tous les compteurs cumulés d’événements `TRIAGED` par ville et priorité après chaque micro-batch.
- `triage_watermark` observe les événements en retard via des fenêtres d’une minute en mode `update`. Le journal donne le watermark du micro-batch et `rows_dropped_by_watermark`. Pour relier un rejet à un événement visible dans la console brute, comparer la fin de sa fenêtre avec le watermark actif. Spark conserve l’ensemble des agrégats dans le mode `complete`. [Guide Structured Streaming de Spark 3.5.6](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html#handling-late-data-and-watermarking)

```bash
docker compose exec -T mc mc ls --recursive local/lake/bronze/urgences_raw/
```

## Jalon 2 · Partie 5

Lancer le producteur dans un terminal et, dans un autre, démarrer les requêtes Bronze, Silver et Gold dans la même application. Arrêter la démonstration console de la Partie 4 avant le démarrage, car les deux applications partagent le checkpoint Bronze. Avec `--query bronze`, `--query silver`, `--query tumbling`, `--query sliding` ou `--query sessions`, on peut démarrer une seule requête.

```bash
docker compose exec -T jupyter python3 scripts/stream_part5.py
```

| Sortie | Répertoire du bucket `lake` | Calcul |
|---|---|---|
| Bronze JSONL | `bronze/urgences_raw/` | Valeurs brutes Kafka avec le checkpoint partagé par les applications de streaming |
| Silver Parquet | `silver/urgences_clean/` | Clé `(visit_id, status)` dédoublonnée dans la limite du watermark, référentiel et classes d’attente. Partitions `city` et `date` (UTC). |
| Tumbling Delta | `gold/kpi_facility_10min/` | Arrivées et délais moyens par établissement, fenêtre fixe de 10 min |
| Sliding Parquet | `gold/kpi_priority_sliding/` | Taux de priorités 1 et 2 parmi les triages, fenêtre de 10 min déplacée de 5 min |
| Sessions Parquet | `gold/kpi_desk_sessions/` | Activité par poste. La durée de la session inclut le délai de fermeture de 5 min. `activite_secondes` mesure le temps entre premier et dernier triage. |

Les fenêtres sont publiées en mode `append` quand le watermark dépasse leur fin. Pour une exécution bornée, `--available-now` traite le backlog du topic au démarrage et se termine. Une démo avec le producteur à `--speed 120 --rate 20 --max-events 1000` fait avancer rapidement l’heure simulée et permet de finaliser plusieurs fenêtres. Ne pas mélanger des démos accélérées répétées et du temps réel sur un topic et des checkpoints partagés, car l’heure simulée peut avoir pris de l’avance sur une exécution ultérieure.

```bash
docker compose exec -T jupyter python3 scripts/stream_part5.py --show-gold
docker compose exec -T jupyter python3 scripts/verify_restart.py
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
```

La preuve de reprise publie deux copies de chaque événement sur un topic isolé. Elle compare la fin des offsets avant l’arrêt avec le début à la reprise, vérifie toutes les clés Silver et écrit `outputs/reprise_part5.json`. Le journal d’offsets Spark fait foi pour le redémarrage. La commande Kafka montre les offsets éventuellement commis côté broker, qui sont distincts de ce journal.

Pour exécuter la démonstration et enregistrer ses sorties dans `outputs/preuves/`, lancer `sh scripts/run_stream_demo.sh` sur un cluster initialisé. Le scénario Kafka publie un triage 15 minutes derrière le maximum du micro-batch précédent, puis le producteur officiel émet à vitesse réelle. La pause de la preuve dure deux minutes réelles.

## Jalon 2 · Partie 6

```bash
sh scripts/run_graphs.sh
```

Le script génère 50 000 événements avec le jeu officiel, les charge dans `bronze/history/officiel/`, puis construit `silver/urgences_history_officiel/`. GraphFrames exporte les sommets, arêtes, motifs, degrés, anomalies et contrôles qualité sous `gold/graph_analysis/`. GraphX compile `GraphXAnalysis.scala`, lit les mêmes tables Parquet et enregistre les degrés, composantes faibles et le PageRank pondéré. La comparaison vérifie les degrés sur les 40 établissements et produit `outputs/graphes/metriques_etablissements.csv`, `synthese_graphes.json` et `sous_graphe.png`.

Les patients ont un sommet par groupe GHT fréquenté et les services un sommet par établissement. Les passages inter-GHT vers un CHU sont autorisés et apparaissent dans l’audit. Le graphe pondéré de comparaison utilise les transferts valides internes à chaque GHT. Le poids est le nombre de transferts sur la liaison et le degré compte les voisins dirigés, tandis que `sent` et `received` comptent les transferts. Un motif de chaîne ou de boucle impose le même patient et un ordre chronologique.

Les alertes retiennent au moins quatre transferts valides pour un patient dans son groupe d’origine, au moins 25 % des réceptions internes et cinq réceptions pour un établissement, les boucles, et les destinations inter-GHT hors CHU. Le diagnostic qualité isole les auto-transferts et destinations inconnues. Une concentration des transferts peut refléter l’offre de soins ou la taille de l’établissement.

## Rapport et vérifications

Le rapport des six parties est dans `rapport/rapport_final.pdf`. Pour le reconstruire avec les preuves disponibles, installer ReportLab et exécuter `python rapport/build_final.py` depuis la racine. Les journaux réellement observés sont dans `outputs/preuves/`, et `A_FAIRE_PAR_MOI.md` indique les emplacements des captures du cluster.

Le script `scripts/verify_local_stream.py` rejoue le retard contrôlé de 15 minutes, la reprise Silver et les trois fenêtres sur fichiers locaux. Exécuter avec `URGENCENET_LOCAL=1`, une installation Spark locale et PySpark de même version. Les preuves JSON enregistrent la version utilisée et la nature de la source. Les sorties locales ne démontrent pas à elles seules l’exécution distribuée ou les checkpoints S3A.

