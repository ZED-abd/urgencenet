# UrgenceNet.ma

**Rapport du Jalon 1 · Traitement batch**

Zakaria Abdelbaki et Ismail Lahlou

EMSI · Écosystème Big Data 2 · Année universitaire 2026–2027

## Liste des abréviations

- **API** — Interface de programmation d’applications
- **CSV** — Fichier de valeurs séparées par des virgules
- **DAG** — Graphe orienté acyclique
- **EMSI** — École Marocaine des Sciences de l’Ingénieur
- **JSON** — JavaScript Object Notation
- **JSONL** — JSON avec un objet par ligne
- **JVM** — Machine virtuelle Java
- **RDD** — Resilient Distributed Dataset, collection distribuée résiliente
- **S3A** — Connecteur Hadoop pour le stockage compatible Amazon S3
- **SQL** — Structured Query Language, langage de requête structuré
- **UDF** — Fonction définie par l’utilisateur

## Table des matières

- Introduction générale
- 1. Architecture et contrôle du cluster
- 2. Traitement batch avec SparkCore
- 3. DataFrames, SQL et Parquet
- Conclusion générale
- Bibliographie et webographie
- Annexes

## Introduction générale

Le projet UrgenceNet.ma s’inscrit dans le module Écosystème Big Data 2 de l’EMSI. Il étudie les passages dans un réseau hospitalier fictif afin de mesurer le volume des prises en charge, le délai d’attente avant les soins et la répartition des priorités au triage.

Ce rapport présente le premier jalon du projet, consacré au traitement batch. Il décrit le déploiement prévu, l’analyse de l’historique avec SparkCore et la reproduction des résultats avec les API DataFrame et SQL. Les comparaisons s’appuient sur le même historique et la même règle de dédoublonnage.

Les expériences consignées ont été réalisées sur Spark en mode local. Le dépôt contient la configuration prévue pour le cluster standalone, Kafka et MinIO. Les vérifications qui nécessitent ce déploiement sont indiquées dans les limites du rapport.

## 1. Architecture et contrôle du cluster

### 1.1 Rôles des composants

Jupyter héberge le driver. Il crée la SparkSession et utilise le SparkContext pour piloter les jobs, distribuer les tâches et recueillir les résultats. Le conteneur spark-master gère les ressources du cluster standalone. Les conteneurs spark-worker-1 et spark-worker-2 hébergent les executors, qui lisent et traitent les partitions et conservent les données mises en cache.

### 1.2 Apport de Spark face à MapReduce

Des jobs MapReduce successifs matérialisent leurs résultats intermédiaires sur disque. Spark chaîne la lecture JSON, le parsing et les transformations étroites dans un même stage, puis écrit ou échange les données aux frontières nécessaires. Des jobs MapReduce séparés peuvent aussi relire l’historique pour chaque indicateur. Spark réutilise ici la base dédoublonnée mise en cache pour les agrégats par ville, priorité et établissement.

### 1.3 Sonde de l’environnement

La sonde de `outputs/local-spark/versions.txt` observe Spark et PySpark 4.2.0, Python 3.13.3 et le master `local[2]`.

## 2. Traitement batch avec SparkCore

### 2.1 Historique et dédoublonnage

La validation de l’historique dénombre 50 000 événements bruts, 49 000 clés distinctes et 1 000 copies, répartis sur 12 408 passages. L’audit du générateur compte 2 450 retards simulés parmi les événements uniques. Deux générations ont produit la même empreinte. Voir `outputs/controle_donnees.txt` et `outputs/bronze.txt`.

### 2.2 Transformations, shuffle et lineage

Le filtre et le parsing sont paresseux. reduceByKey combine une partie des valeurs localement, puis les répartit par clé entre les partitions aval. Cette redistribution crée une frontière de stage. Si une partition est perdue, Spark utilise le lineage pour rejouer la portion nécessaire du calcul à partir de l’historique.

### 2.3 Indicateurs par ville et par priorité

Les indicateurs du tableau excluent les copies. Source des mesures par ville : `outputs/local-spark/resultats_rdd.json`.

| Ville | Prises en charge | Attente moyenne (min) |
|---|---:|---:|
| Casablanca | 3 075 | 40,20 |
| Marrakech | 3 000 | 40,34 |
| Rabat | 2 970 | 40,00 |
| Tanger | 3 047 | 40,03 |

Priorités au triage, dans l’ordre croissant : 391, 1 478, 4 397, 3 632, 2 510. Établissements les plus actifs : F-009 (350), F-033 (339), F-004 (320), F-019 (320), F-036 (319).

## 3. DataFrames, SQL et Parquet

### 3.1 Schéma, optimisation et jointure

Le DataFrame apporte un schéma de colonnes. Catalyst résout les colonnes, optimise les filtres et choisit les opérateurs physiques. Le moteur JVM et les optimisations de Tungsten réduisent le coût des objets et des calculs sur les lignes. Un RDD Python expose les partitions et les transformations, dont Spark SQL ne connaît pas le contenu. Le Dataset typé utilise des encodeurs en Scala ou Java. PySpark expose le DataFrame.

La jointure gauche diffuse le petit référentiel et conserve les prises en charge à clé inconnue. La sortie explain étendue présente le plan analysé, le plan logique optimisé et la stratégie physique. L’UDF de classement traverse la frontière JVM–Python. Les expressions when/otherwise restent visibles dans le plan de Catalyst et s’exécutent côté JVM.

Les résultats RDD, DataFrame et SQL concordent pour les villes, les priorités, le classement et le dédoublonnage. Preuve dans `outputs/local-spark/comparaison.json`.

Le plan physique observé contient `BroadcastHashJoin`. Voir `outputs/local-spark/explain.txt`.

### 3.2 Contrôle des délais et sortie Parquet

L’auto-jointure apparie 12 092 arrivées et débuts de soins. L’écart maximal est de 0 minute, avec 0 incohérence et 316 arrivées sans prise en charge. Voir `outputs/local-spark/coherence.json`.

La relecture du Parquet partitionné par ville retrouve 49 000 événements. Voir `outputs/local-spark/silver.json`.

### 3.3 Mesures d’exécution et classes d’attente

Temps mesurés autour de collect sur une entrée déjà mise en cache. Chaque médiane repose sur les essais de `outputs/local-spark/timings.csv`.

| Calcul | Médiane (s) |
|---|---:|
| RDD | 3,074 |
| DataFrame | 0,074 |
| SQL | 0,039 |
| UDF | 0,055 |
| Expression native | 0,037 |

Le suivi du job RDD relève 3 identifiants de stages par essai. Spark peut réutiliser un stage disponible. La capture du cluster permettra de distinguer ceux marqués comme exécutés ou ignorés.

L’expression native a la médiane la plus basse sur ce poste et ce jeu de données. Les temps caractérisent la session et les ressources observées.

## Conclusion générale

Les RDD, les DataFrames et les requêtes SQL produisent les mêmes effectifs, délais moyens, répartitions des priorités et classements. La comparaison aux horodatages confirme le délai enregistré pour les passages appariés. La relecture du Parquet retrouve les effectifs par ville de la base dédoublonnée.

L’expression native de classement des attentes a obtenu une médiane plus basse que l’UDF Python lors de l’essai local. Il reste à reproduire les traitements sur le cluster Spark standalone et à joindre les captures et le listing MinIO.

### Limites et difficultés rencontrées

Le poste de préparation ne dispose pas de Docker. La résolution DNS du registre a nécessité un nouvel essai autorisé, suivi d’une vérification des manifests. Les anciens tags d’image MinIO ont conduit à préparer une construction depuis les tags sources officiels. Le disque, la mémoire Windows et un noyau Jupyter obsolète ont compliqué les essais locaux. Le journal NOTES.md conserve les diagnostics et les reprises.

Les captures Master, DAG et stages sur le cluster, ainsi que l’inventaire MinIO, restent à produire sur un poste Docker. Les commandes et les écrans sont décrits dans A_FAIRE_PAR_MOI.md. Les résultats sur données synthétiques décrivent l’exercice pédagogique.

## Bibliographie et webographie

- **Énoncé du projet** — EMSI. Projet UrgenceNet.ma, Écosystème Big Data 2, année universitaire 2026–2027. BigDataminiProjectUrgenceMa.pdf.
- **Apache Spark · Architecture de cluster** — https://spark.apache.org/docs/3.5.6/cluster-overview.html
- **Apache Spark · Guide RDD** — https://spark.apache.org/docs/3.5.6/rdd-programming-guide.html
- **Apache Spark · Spark SQL, DataFrames et Datasets** — https://spark.apache.org/docs/3.5.6/sql-programming-guide.html
- **Preuves expérimentales** — Sorties du générateur et des notebooks dans outputs/ et outputs/local-spark/ du dépôt UrgenceNet.ma.

## Annexes

### Annexe A — Dépôt GitHub du projet

Le dépôt UrgenceNet.ma accompagne le rapport du Jalon 1.

[Accéder au dépôt UrgenceNet.ma](https://github.com/ZED-abd/urgencenet)
