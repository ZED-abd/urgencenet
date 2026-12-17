# Contrôle final · UrgenceNet.ma

Ce tableau conserve l’état du Jalon 1 avant la validation du cluster. Les résultats distribués des Parties 1 à 3 figurent dans `outputs/versions.txt`, `outputs/comparaison.json` et `outputs/silver.json`. Le rapport des six parties et les preuves actuelles sont dans `rapport/rapport_final.pdf`, `outputs/preuves/` et `outputs/captures/`.

Le statut « vérifié » d’un calcul local s’appuie sur les fichiers de la session locale. Le déploiement standalone, les captures du cluster et le stockage S3A exigent Docker. L’équivalence informatique se vérifie sur la même empreinte SHA-256.

| Exigence de la section B | Fichier ou sortie | Statut |
|---|---|---|
| 1.1–1.2, p. 3 · Travailler en binôme sur des données synthétiques et des patients pseudonymisés. Étudier volumes, attentes et priorités avec SparkCore et Spark SQL. | rapport/rapport_jalon1.pdf et données synthétiques | fait |
| 2.1, p. 4–5 · Vérifier le cycle d’un passage et les onze champs, dont priorité à partir de TRIAGED, attente sur CARE_STARTED, poste sur TRIAGED, destination sur TRANSFERRED et heure UTC. Vérifier les quarante établissements, leurs villes, groupes, types, lits et coordonnées. Viser environ 50 000 événements pour 12 000 passages, environ 5 % de retards jusqu’à 15 min et 2 % de doublons. | outputs/controle_donnees.txt et outputs/bronze.txt | vérifié |
| 2.2–2.3, p. 5 · Docker Compose, Kafka KRaft, Spark 3.5 standalone, un Master et deux Workers, MinIO et Jupyter/PySpark. Topic `urgences`, bucket `lake`, historique Bronze et Parquet Silver. | Compose lu statiquement. Vérification du déploiement et de S3A restante | non exécuté |
| 3.1.1 et 3.1.2-1, p. 5–6 · Déployer le cluster demandé et justifier l’usage de Spark. | docker-compose.yml, Dockerfile et outputs/controle_statique.txt | fait |
| 3.1.2-2 · Créer le bucket `lake` et le topic `urgences` à trois partitions. | scripts/init.sh, création dans Kafka et MinIO à observer | non exécuté |
| 3.1.2-3 · Connecter la SparkSession à `spark://spark-master:7077`. Afficher version, master, appName et `sc.defaultParallelism`. | outputs/local-spark/versions.txt, sonde locale. Master standalone restant | non exécuté |
| 3.1.2-4 · Expliquer en une page maximum Driver, Executors, Cluster Manager et SparkContext dans le déploiement. Relier deux limites de MapReduce/Hadoop à des traitements du projet. | rapport/rapport_jalon1.pdf, partie Architecture | fait |
| 3.1.3 · Vérifier deux Workers actifs dans l’UI Master sur le port 8080 et le bucket dans la console MinIO. | A_FAIRE_PAR_MOI.md, vérifier deux workers ALIVE et le bucket | non exécuté |
| 3.2.1, p. 6 · Générer l’historique avec `producer.py --mode file --n 50000` et déposer `urgences_history.jsonl` dans `lake/bronze/history/` pour l’analyse RDD. | outputs/bronze.txt, génération vérifiée et dépôt S3A restant | non exécuté |
| 3.2.2-1 · Lire en RDD avec `sc.textFile()`, décoder chaque ligne avec `json.loads`. | outputs/local-spark/resultats_rdd.json | vérifié |
| 3.2.2-2 · Filtrer les événements `CARE_STARTED`. | outputs/local-spark/resultats_rdd.json | vérifié |
| 3.2.2-3 · Compter les prises en charge par ville avec `map` et `reduceByKey`. | outputs/local-spark/resultats_rdd.json | vérifié |
| 3.2.2-4 · Calculer l’attente moyenne par ville avec somme et compte en un passage, via `reduceByKey` ou `aggregateByKey`. | outputs/local-spark/resultats_rdd.json | vérifié |
| 3.2.2-5 · Compter par priorité les passages `TRIAGED` avec `reduceByKey`. | outputs/local-spark/resultats_rdd.json | vérifié |
| 3.2.2-6 · Classer les cinq établissements ayant le plus de prises en charge avec `takeOrdered` ou `sortBy` puis `take`. | outputs/local-spark/resultats_rdd.json | vérifié |
| 3.2.2-7 · Afficher le lineage avec `toDebugString()` et distinguer transformations paresseuses et actions. | outputs/local-spark/lineage.txt | vérifié |
| 3.2.2-8 · Capturer le DAG, relever le nombre de stages et expliquer le shuffle de `reduceByKey` et la reconstruction d’une partition à partir du lineage. | outputs/local-spark/stages_rdd.json si présent, capture du DAG et des stages cluster restante | non exécuté |
| 3.2.3 · Réunir tableau des effectifs et attentes par ville, priorités, top cinq établissements et DAG. | outputs/local-spark/resultats_rdd.json si présent, capture du DAG restante | non exécuté |
| 3.3.1 et 3.3.2-1, p. 6–7 · Reprendre et enrichir le batch. Lire l’historique et `facilities.json` avec deux schémas `StructType` explicites. | notebooks/03_dataframes.ipynb, deux StructType | vérifié |
| 3.3.2-2 · Refaire la moyenne par ville en DataFrame, puis avec `createOrReplaceTempView` et `spark.sql`. | outputs/local-spark/comparaison.json | vérifié |
| 3.3.2-3 · Joindre événements et établissements, puis calculer effectif des prises en charge et attente moyenne par type et par ville. | outputs/local-spark/jointure.json | vérifié |
| 3.3.2-4 · Appliquer `wait_band` en UDF, puis via `when/otherwise`. Classer en court si < 15, moyen de 15 à 45 inclus, long si > 45. Comparer les deux approches et expliquer le coût de l’UDF. | outputs/local-spark/bandes.json et timings.csv | vérifié |
| 3.3.2-5 · Apparier `ARRIVED` et `CARE_STARTED` par `visit_id`, par auto-jointure ou fenêtre. Vérifier le délai recalculé face à `wait_minutes`. | outputs/local-spark/coherence.json | vérifié |
| 3.3.2-6 · Appliquer `dropDuplicates(['visit_id','status'])`, comparer les effectifs et écrire en Parquet sous `lake/silver/urgences_history/` avec partitionnement par `city`. | outputs/local-spark/silver.json si présent. Écriture S3A et listing MinIO à produire | non exécuté |
| 3.3.2-7 · Exécuter `explain(True)` sur la jointure, identifier le plan logique, le plan optimisé par Catalyst et la stratégie physique observée. | outputs/local-spark/explain.txt et rapport | vérifié |
| 3.3.2-8 et 3.3.3 · Comparer RDD, DataFrame et Dataset sur le typage et Catalyst/Tungsten à partir des temps mesurés en parties 2 et 3. Présenter les partitions dans MinIO et le plan commenté. | outputs/local-spark/timings.csv si présent et rapport. MinIO restant | non exécuté |
| 4, p. 10 · Remettre les parties 1 à 3 le 22/11/2026. La pénalité annoncée est de deux points par jour de retard. | Périmètre et échéance dans le plan. Dépôt externe à effectuer par le binôme | non exécuté |
| 4.1-1 · Fournir le lien du dépôt GitHub ou GitLab, Compose, traitements PySpark des trois parties et README de lancement avec versions et dépendances. | Dépôt Git local, Compose, README et notebooks. Lien public ou institutionnel restant | fait |
| 4.1-2 · Répondre aux questions théoriques et commenter les expérimentations dans le rapport PDF. Respecter le plafond global de dix pages et la page maximale de la partie 1. | rapport/rapport_jalon1.md et rapport/rapport_jalon1.pdf | fait |
| 4.1-3 · Capturer le Master avec ses deux Workers actifs, les DAG et stages des parties 2 et 3, la sortie de `explain(True)` et celle de `mc ls --recursive local/lake/` montrant Bronze et Silver au stade batch. | outputs/local-spark/explain.txt si présent. Captures cluster et mc ls à produire | non exécuté |
| Préserver les originaux, travailler dans `urgencenet/`, lire l’énoncé complet et tester versions, moteur Docker et téléchargement des images. Conserver les identités Git réelles et effectuer les commits de partie après contrôle. | `outputs/environnement.txt`, historique Git. Vérifier le cluster et les preuves restantes dans A_FAIRE_PAR_MOI.md. | fait |
| Aligner PySpark/Spark et les versions mineures de Python, rendre l’init rejouable, vérifier les connecteurs et la configuration S3A. | `docker-compose.yml`, `outputs/versions.txt`, `outputs/cluster.txt`. Vérifier le cluster et les preuves restantes dans A_FAIRE_PAR_MOI.md. | fait |
| Employer le générateur d’origine si disponible, sinon documenter sa reconstruction. Vérifier reproductibilité, cohérence des références, retards, doublons et réalisme des données synthétiques. | `README.md`, `outputs/controle_donnees.txt`, `outputs/bronze.txt`. Vérifier le cluster et les preuves restantes dans A_FAIRE_PAR_MOI.md. | fait |
| Dédoublonner aussi les RDD, contrôler les clés absentes de la jointure broadcast, prouver l’accord RDD/DF/SQL. Utiliser `time.time()` sur trois répétitions et conserver les médianes. | `outputs/resultats_rdd.json`, `outputs/comparaison.json`, `outputs/timings.csv`. Vérifier le cluster et les preuves restantes dans A_FAIRE_PAR_MOI.md. | fait |
| Indiquer les extrêmes et incohérences du délai recalculé, les passages non appariés et le nombre de doublons. Tester les seuils de l’UDF et expliquer Catalyst, le coût JVM/Python et l’absence de Dataset typé en PySpark. | `outputs/bandes.json`, `outputs/coherence.json`, `rapport/rapport_jalon1.md`. Vérifier le cluster et les preuves restantes dans A_FAIRE_PAR_MOI.md. | fait |
| Commenter en français et conserver les notebooks exécutés. Relier chaque valeur à une sortie vérifiée, signaler les incidents, fournir le tableau final de conformité, les commandes à reprendre et les captures restantes. | Rapport avec page de titre et limites, `README.md`, contrôle final et `A_FAIRE_PAR_MOI.md`. Vérifier le cluster et les preuves restantes dans A_FAIRE_PAR_MOI.md. | fait |

## Traçabilité

- Origine et chiffres du générateur vérifiés dans outputs/controle_donnees.txt et outputs/bronze.txt.
- Incidents, contournements et vérifications restantes consignés dans NOTES.md et A_FAIRE_PAR_MOI.md.
- Aucune image produite pour simuler une capture du cluster.
- Comparaison exacte RDD/DataFrame/SQL et comparaison à la référence Python vérifiées pour l’empreinte 9c4e4fcd2318de654a74ac73b184bddac2d5cc6684d23e05867d5047f127c28b.
