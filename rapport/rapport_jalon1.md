# UrgenceNet.ma

**Rapport du Jalon 1 · Traitement batch**

Zakaria Abdelbaki et Ismail Lahlou

EMSI · Écosystème Big Data 2

## Partie 1 · Architecture et contrôle du cluster

Jupyter héberge le driver. Il crée la SparkSession et utilise le SparkContext pour piloter les jobs, distribuer les tâches et recueillir les résultats. Le conteneur spark-master gère les ressources du cluster standalone. Les conteneurs spark-worker-1 et spark-worker-2 hébergent les executors, qui lisent et traitent les partitions et conservent les données mises en cache.

Des jobs MapReduce successifs matérialisent leurs résultats intermédiaires sur disque. Spark chaîne la lecture JSON, le parsing et les transformations étroites dans un même stage, puis écrit ou échange les données aux frontières nécessaires. Des jobs MapReduce séparés peuvent aussi relire l’historique pour chaque indicateur. Spark réutilise ici la base dédoublonnée mise en cache pour les agrégats par ville, priorité et établissement.

La sonde de `outputs/local-spark/versions.txt` observe Spark et PySpark 4.2.0, Python 3.13.3 et le master `local[2]`.

## Partie 2 · SparkCore et données

La validation de l’historique dénombre 50 000 événements bruts, 49 000 clés distinctes et 1 000 copies, répartis sur 12 408 passages. L’audit du générateur compte 2 450 retards simulés parmi les événements uniques. Deux générations ont produit la même empreinte. Voir `outputs/controle_donnees.txt` et `outputs/bronze.txt`.

Le filtre et le parsing sont paresseux. reduceByKey combine une partie des valeurs localement, puis les répartit par clé entre les partitions aval. Cette redistribution crée une frontière de stage. Si une partition est perdue, Spark utilise le lineage pour rejouer la portion nécessaire du calcul à partir de l’historique.

Les indicateurs du tableau excluent les copies. Source des mesures par ville : `outputs/local-spark/resultats_rdd.json`.

| Ville | Prises en charge | Attente moyenne (min) |
|---|---:|---:|
| Casablanca | 3 075 | 40,20 |
| Marrakech | 3 000 | 40,34 |
| Rabat | 2 970 | 40,00 |
| Tanger | 3 047 | 40,03 |

Priorités au triage, dans l’ordre croissant : 391, 1 478, 4 397, 3 632, 2 510. Établissements les plus actifs : F-009 (350), F-033 (339), F-004 (320), F-019 (320), F-036 (319).

## Partie 3 · DataFrames, SQL et Parquet

Le DataFrame apporte un schéma de colonnes. Catalyst résout les colonnes, optimise les filtres et choisit les opérateurs physiques. Le moteur JVM et les optimisations de Tungsten réduisent le coût des objets et des calculs sur les lignes. Un RDD Python expose les partitions et les transformations, dont Spark SQL ne connaît pas le contenu. Le Dataset typé utilise des encodeurs en Scala ou Java. PySpark expose le DataFrame.

La jointure gauche diffuse le petit référentiel et conserve les prises en charge à clé inconnue. La sortie explain étendue présente le plan analysé, le plan logique optimisé et la stratégie physique. L’UDF de classement traverse la frontière JVM–Python. Les expressions when/otherwise restent visibles dans le plan de Catalyst et s’exécutent côté JVM.

Les résultats RDD, DataFrame et SQL concordent pour les villes, les priorités, le classement et le dédoublonnage. Preuve dans `outputs/local-spark/comparaison.json`.

Le plan physique observé contient `BroadcastHashJoin`. Voir `outputs/local-spark/explain.txt`.

L’auto-jointure apparie 12 092 arrivées et débuts de soins. L’écart maximal est de 0 minute, avec 0 incohérence et 316 arrivées sans prise en charge. Voir `outputs/local-spark/coherence.json`.

La relecture du Parquet partitionné par ville retrouve 49 000 événements. Voir `outputs/local-spark/silver.json`.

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

## Limites et difficultés rencontrées

Le poste de préparation ne dispose pas de Docker. La résolution DNS du registre a nécessité un nouvel essai autorisé, suivi d’une vérification des manifests. Les anciens tags d’image MinIO ont conduit à préparer une construction depuis les tags sources officiels. Le disque, la mémoire Windows et un noyau Jupyter obsolète ont compliqué les essais locaux. Le journal NOTES.md conserve les diagnostics et les reprises.

Les captures Master, DAG et stages sur le cluster, ainsi que l’inventaire MinIO, restent à produire sur un poste Docker. Les commandes et les écrans sont décrits dans A_FAIRE_PAR_MOI.md. Les résultats sur données synthétiques décrivent l’exercice pédagogique.
