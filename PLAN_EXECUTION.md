# UrgenceNet.ma — Plan d’exécution du Jalon 1

**Zakaria Abdelbaki et Ismail Lahlou** · EMSI, 5e année · Écosystème Big Data 2 · Dimanche 22 novembre 2026

## A. Synthèse

1. Livrer aujourd’hui le batch des parties 1 à 3. Le PDF annonce deux points de pénalité par jour de retard.
2. L’énoncé de référence est `BigDataminiProjectUrgenceMa.pdf`, dont les dix pages ont été lues avec `pdftotext`. Les identifiants de B reprennent ses questions.
3. Le réseau fictif compte quarante établissements à Casablanca, Rabat, Marrakech et Tanger.
4. L’inventaire du dossier source n’a identifié aucun kit de données UrgenceNet. Les producteurs repérés précédemment appartenaient aux autres projets.
5. Reconstruire un historique reproductible et calculer les prises en charge, les attentes par ville et la répartition des priorités.
6. Utiliser le même Bronze et la même clé de dédoublonnage pour vérifier l’accord entre RDD, DataFrame et SQL.
7. La priorité immédiate est l’accès à un poste Docker fonctionnel. Le chemin critique en D prévoit une remise partielle si le temps disponible est insuffisant.

| Livrable Jalon 1 | Contenu à rendre | Contrôle de remise |
|---|---|---|
| Dépôt GitHub ou GitLab | Lien, Compose, générateur, référentiel, trois notebooks exécutés, README avec versions et lancement | Vérifier l’accès au lien, les sorties conservées et les commits par partie. |
| Rapport PDF | Version batch avec titre et noms du binôme, résultats, expériences et difficultés. Le plafond final est de dix pages, la partie 1 tient sur une page. | Relier chaque valeur mesurée à un fichier de `outputs/` et vérifier la pagination du PDF. |
| Captures et preuves | Master avec deux workers, bucket, DAG et stages des deux parties, plan de jointure et listing des partitions MinIO | Contrôler la lisibilité et rattacher chaque capture au bon job ou chemin, selon F. |

Le dépôt de travail `urgencenet/` peut contenir des brouillons de la demande antérieure. Vérifier chaque fichier avant de le reprendre. Le PDF et les fichiers du dossier source restent en lecture seule.

## B. Registre de traçabilité du Jalon 1

Les identifiants tels que `3.3.2-5` désignent le point 5 du §3.3.2 du PDF. Les preuves ci-dessous sont attendues lors de la réalisation.

### Données et environnement

| Référence | Exigence | Tâche | Preuve prévue |
|---|---|---|---|
| 1.1–1.2, p. 3 | Travailler en binôme sur des données synthétiques et des patients pseudonymisés. Étudier volumes, attentes et priorités avec SparkCore et Spark SQL. | J1-01, J1-06, J1-08, J1-11 | `PLAN.md`, `rapport/rapport_jalon1.md` |
| 2.1, p. 4–5 | Vérifier le cycle d’un passage et les onze champs, dont priorité à partir de TRIAGED, attente sur CARE_STARTED, poste sur TRIAGED, destination sur TRANSFERRED et heure UTC. Vérifier les quarante établissements, leurs villes, groupes, types, lits et coordonnées. Viser environ 50 000 événements pour 12 000 passages, environ 5 % de retards jusqu’à 15 min et 2 % de doublons. | J1-04, J1-05 | `data/producer.py`, `data/facilities.json`, `outputs/controle_donnees.txt`, `outputs/bronze.txt` |
| 2.2–2.3, p. 5 | Docker Compose, Kafka KRaft, Spark 3.5 standalone, un Master et deux Workers, MinIO et Jupyter/PySpark. Topic `urgences`, bucket `lake`, historique Bronze et Parquet Silver. | J1-02, J1-03, J1-05, J1-10 | `docker-compose.yml`, `outputs/compose_ps.txt`, `outputs/cluster.txt`, `outputs/mc_ls.txt` |

### Parties 1 à 3

| Référence | Exigence à couvrir | Tâche | Preuve attendue |
|---|---|---|---|
| 3.1.1 et 3.1.2-1, p. 5–6 | Déployer le cluster demandé et justifier l’usage de Spark. | J1-02, J1-11 | `docker-compose.yml`, `outputs/compose_ps.txt`, rapport |
| 3.1.2-2 | Créer le bucket `lake` et le topic `urgences` à trois partitions. | J1-03 | `outputs/cluster.txt` |
| 3.1.2-3 | Connecter la SparkSession à `spark://spark-master:7077`. Afficher version, master, appName et `sc.defaultParallelism`. | J1-03 | `notebooks/01_cluster.ipynb`, `outputs/cluster.txt` |
| 3.1.2-4 | Expliquer en une page maximum Driver, Executors, Cluster Manager et SparkContext dans le déploiement. Relier deux limites de MapReduce/Hadoop à des traitements du projet. | J1-11 | `rapport/rapport_jalon1.md` |
| 3.1.3 | Vérifier deux Workers actifs dans l’UI Master sur le port 8080 et le bucket dans la console MinIO. | J1-03, J1-11 | `outputs/cluster.txt`, captures Master et MinIO |
| 3.2.1, p. 6 | Générer l’historique avec `producer.py --mode file --n 50000` et déposer `urgences_history.jsonl` dans `lake/bronze/history/` pour l’analyse RDD. | J1-05 | `data/urgences_history.jsonl`, `outputs/bronze.txt` |
| 3.2.2-1 | Lire en RDD avec `sc.textFile()`, décoder chaque ligne avec `json.loads`. | J1-06 | `notebooks/02_rdd.ipynb` |
| 3.2.2-2 | Filtrer les événements `CARE_STARTED`. | J1-06 | `notebooks/02_rdd.ipynb` |
| 3.2.2-3 | Compter les prises en charge par ville avec `map` et `reduceByKey`. | J1-06 | `outputs/resultats_rdd.json` |
| 3.2.2-4 | Calculer l’attente moyenne par ville avec somme et compte en un passage, via `reduceByKey` ou `aggregateByKey`. | J1-06 | `outputs/resultats_rdd.json` |
| 3.2.2-5 | Compter par priorité les passages `TRIAGED` avec `reduceByKey`. | J1-06 | `outputs/resultats_rdd.json` |
| 3.2.2-6 | Classer les cinq établissements ayant le plus de prises en charge avec `takeOrdered` ou `sortBy` puis `take`. | J1-06 | `outputs/resultats_rdd.json` |
| 3.2.2-7 | Afficher le lineage avec `toDebugString()` et distinguer transformations paresseuses et actions. | J1-06, J1-07 | `outputs/lineage.txt`, `notebooks/02_rdd.ipynb` |
| 3.2.2-8 | Capturer le DAG, relever le nombre de stages et expliquer le shuffle de `reduceByKey` et la reconstruction d’une partition à partir du lineage. | J1-07, J1-11 | Capture DAG/stages Partie 2, `rapport/rapport_jalon1.md` |
| 3.2.3 | Réunir tableau des effectifs et attentes par ville, priorités, top cinq établissements et DAG. | J1-06, J1-07, J1-11 | `outputs/resultats_rdd.json`, capture DAG Partie 2 |
| 3.3.1 et 3.3.2-1, p. 6–7 | Reprendre et enrichir le batch. Lire l’historique et `facilities.json` avec deux schémas `StructType` explicites. | J1-08 | `notebooks/03_dataframes.ipynb` |
| 3.3.2-2 | Refaire la moyenne par ville en DataFrame, puis avec `createOrReplaceTempView` et `spark.sql`. | J1-08 | `outputs/resultats_df.json`, `outputs/resultats_sql.json`, `outputs/comparaison.json` |
| 3.3.2-3 | Joindre événements et établissements, puis calculer effectif des prises en charge et attente moyenne par type et par ville. | J1-08 | `outputs/resultats_df.json` |
| 3.3.2-4 | Appliquer `wait_band` en UDF, puis via `when/otherwise`. Classer en court si < 15, moyen de 15 à 45 inclus, long si > 45. Comparer les deux approches et expliquer le coût de l’UDF. | J1-09 | `outputs/bandes.json`, `outputs/timings.csv` |
| 3.3.2-5 | Apparier `ARRIVED` et `CARE_STARTED` par `visit_id`, par auto-jointure ou fenêtre. Vérifier le délai recalculé face à `wait_minutes`. | J1-10 | `outputs/coherence.json` |
| 3.3.2-6 | Appliquer `dropDuplicates(['visit_id','status'])`, comparer les effectifs et écrire en Parquet sous `lake/silver/urgences_history/` avec partitionnement par `city`. | J1-10 | `outputs/coherence.json`, `outputs/mc_ls.txt` |
| 3.3.2-7 | Exécuter `explain(True)` sur la jointure, identifier le plan logique, le plan optimisé par Catalyst et la stratégie physique observée. | J1-10, J1-11 | `outputs/explain.txt`, `rapport/rapport_jalon1.md` |
| 3.3.2-8 et 3.3.3 | Comparer RDD, DataFrame et Dataset sur le typage et Catalyst/Tungsten à partir des temps mesurés en parties 2 et 3. Présenter les partitions dans MinIO et le plan commenté. | J1-07, J1-09 à J1-11 | `outputs/timings.csv`, `outputs/mc_ls.txt`, `outputs/explain.txt`, rapport |

### Obligations de remise applicables au Jalon 1

| Référence | Exigence | Tâche | Preuve prévue |
|---|---|---|---|
| 4, p. 10 | Remettre les parties 1 à 3 le 22/11/2026. La pénalité annoncée est de deux points par jour de retard. | J1-12 | Vérification du périmètre et dépôt avant l’échéance |
| 4.1-1 | Fournir le lien du dépôt GitHub ou GitLab, Compose, traitements PySpark des trois parties et README de lancement avec versions et dépendances. | J1-12 | `README.md`, `docker-compose.yml`, `notebooks/01_cluster.ipynb`, `notebooks/02_rdd.ipynb`, `notebooks/03_dataframes.ipynb`, lien Git |
| 4.1-2 | Répondre aux questions théoriques et commenter les expérimentations dans le rapport PDF. Respecter le plafond global de dix pages et la page maximale de la partie 1. | J1-11, J1-12 | `rapport/rapport_jalon1.md`, `rapport/rapport_jalon1.pdf` |
| 4.1-3 | Capturer le Master avec ses deux Workers actifs, les DAG et stages des parties 2 et 3, la sortie de `explain(True)` et celle de `mc ls --recursive local/lake/` montrant Bronze et Silver au stade batch. | J1-03, J1-07, J1-10 à J1-12 | Captures, `outputs/explain.txt`, `outputs/mc_ls.txt` |

### Précisions demandées par le binôme

| Demande complémentaire | Tâche | Preuve prévue |
|---|---|---|
| Préserver les originaux, travailler dans `urgencenet/`, lire l’énoncé complet et tester versions, moteur Docker et téléchargement des images. Conserver les identités Git réelles et effectuer les commits de partie après contrôle. | J1-01, J1-03, J1-07, J1-10, J1-12 | `outputs/environnement.txt`, historique Git |
| Aligner PySpark/Spark et les versions mineures de Python, rendre l’init rejouable, vérifier les connecteurs et la configuration S3A. | J1-02, J1-03 | `docker-compose.yml`, `outputs/versions.txt`, `outputs/cluster.txt` |
| Employer le générateur d’origine si disponible, sinon documenter sa reconstruction. Vérifier reproductibilité, cohérence des références, retards, doublons et réalisme des données synthétiques. | J1-04, J1-05 | `README.md`, `outputs/controle_donnees.txt`, `outputs/bronze.txt` |
| Dédoublonner aussi les RDD, contrôler les clés absentes de la jointure broadcast, prouver l’accord RDD/DF/SQL. Utiliser `time.time()` sur trois répétitions et conserver les médianes. | J1-06 à J1-09 | `outputs/resultats_rdd.json`, `outputs/comparaison.json`, `outputs/timings.csv` |
| Indiquer les extrêmes et incohérences du délai recalculé, les passages non appariés et le nombre de doublons. Tester les seuils de l’UDF et expliquer Catalyst, le coût JVM/Python et l’absence de Dataset typé en PySpark. | J1-08 à J1-11 | `outputs/bandes.json`, `outputs/coherence.json`, `rapport/rapport_jalon1.md` |
| Commenter en français et conserver les notebooks exécutés. Relier chaque valeur à une sortie vérifiée, signaler les incidents, fournir le tableau final de conformité, les commandes à reprendre et les captures restantes. | J1-11, J1-12 | Rapport avec page de titre et limites, `README.md`, contrôle final et `A_FAIRE_PAR_MOI.md` |

## C. Décisions techniques

**Point de départ observé sur ce poste.** Lors du diagnostic antérieur, les commandes Docker et Compose étaient introuvables, WSL ne contenait aucune distribution et une tentative d’installation locale de PySpark s’est arrêtée faute d’espace. Le registre Docker Hub a répondu HTTP 401 au test réseau autorisé, avant authentification. Pour J1-01, vérifier immédiatement un autre poste déjà équipé ou réévaluer ces conditions si l’environnement a changé.

### Matrice à verrouiller avant le premier notebook

| Composant | Cible exacte proposée | Vérification à consigner dans `outputs/versions.txt` |
|---|---|---|
| Distribution Spark et PySpark | **3.5.6**, Scala **2.12.18**, JDK **17**. Base commune `spark:3.5.6-scala2.12-java17-python3-ubuntu` | `spark-submit --version`, `java -version`, nom du JAR `scala-library`. Réutiliser le PySpark livré dans cette distribution pour Jupyter, les deux workers. |
| Python et Jupyter | Cible **CPython 3.10.12** de Jammy, JupyterLab **4.2.5** installé dans l’image commune en conservant le Python de Spark | **À VÉRIFIER par l’agent avant usage** pour le correctif de Python et le tag selon la plateforme. Relever `python3 -VV` dans Jupyter et sur les deux workers. Si Jammy embarque un autre correctif 3.10, enregistrer la version exacte réelle, figer le digest et employer ce même interpréteur sur les trois. Vérifier l’exécutable du noyau et les versions sur les deux exécuteurs. |
| Kafka en mode KRaft et connecteur Spark | `apache/kafka:3.9.1` et `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6` | Créer et décrire le topic puis faire une lecture de test. La version du connecteur suit Spark. Laisser sa résolution transitive choisir le client Kafka. |
| Hadoop/S3A | `org.apache.hadoop:hadoop-aws:3.3.4` et `com.amazonaws:aws-java-sdk-bundle:1.12.262` | Lire `org.apache.hadoop.util.VersionInfo.getVersion()` dans la JVM. Chercher les JAR en double et tester une écriture/lecture S3A depuis un exécuteur. Régler un désaccord Hadoop avant le batch. |
| Delta Lake | `io.delta:delta-spark_2.12:3.3.2`. Si le module Python `delta.tables` est utilisé, épingler aussi `delta-spark==3.3.2` | Charger `io.delta.sql.DeltaSparkSessionExtension` et `org.apache.spark.sql.delta.catalog.DeltaCatalog` avant création de la session. Consigner la résolution du package et vérifier que l’extension se charge dans la session batch. |
| MinIO et client `mc` | Candidats `minio/minio:RELEASE.2025-04-22T22-12-26Z` et `minio/mc:RELEASE.2025-04-16T18-13-26Z` | **À VÉRIFIER par l’agent avant usage** pour les manifests et l’architecture CPU. Si le tag distant manque, construire une image locale depuis le tag source officiel correspondant ou utiliser un miroir institutionnel identifié par digest. Relever `minio --version`, `mc --version` et tester un objet. |

Pour la première résolution, télécharger les dépendances avant le cours et réutiliser un cache Ivy persistant. Figer les digests réellement tirés et la liste des JAR dans le README. Tester depuis le réseau de la machine cible avec `docker manifest inspect IMAGE:TAG`, puis `docker compose pull` pour les images publiées et `docker compose build` pour les images dérivées. Une réponse HTTP du registre prouve seulement que le registre répond.

Références de version et de configuration. [Distribution Docker Apache Spark](https://github.com/apache/spark-docker/tree/master/3.5.6), [POM Spark 3.5.6](https://github.com/apache/spark/blob/v3.5.6/pom.xml), [Hadoop 3.3.4](https://github.com/apache/hadoop/blob/rel/release-3.3.4/hadoop-project/pom.xml), [Docker Apache Kafka](https://kafka.apache.org/39/getting-started/docker/), [connecteur Kafka](https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html), [compatibilité Delta](https://docs.delta.io/releases/), [source MinIO](https://github.com/minio/minio/releases/tag/RELEASE.2025-04-22T22-12-26Z), [source mc](https://github.com/minio/mc/releases/tag/RELEASE.2025-04-16T18-13-26Z).

### Déploiement sur un poste de 8 à 16 Go

Utiliser le réseau Compose `urgencenet`. Les noms de services servent de noms DNS. Publier les interfaces de travail sur `127.0.0.1`. Les quotas ci-dessous sont des budgets initiaux, distincts des ressources que Spark annonce.

| Service Compose | Accès | Ressources de départ et persistance |
|---|---|---|
| `spark-master` | RPC interne 7077, UI hôte 8080 | 0,5 CPU, 512 Mio de conteneur. Fixer `SPARK_DAEMON_MEMORY=256m` au démarrage et relever la consommation. |
| `spark-worker-1`, `spark-worker-2` | Connexion sortante à `spark://spark-master:7077` | Chacun annonce 1 cœur et 1 Gio Spark. Budget du conteneur 1,5 Gio, 1 CPU. Heap du daemon worker 256 Mio. Executor 512 Mio, 1 cœur, `spark.cores.max=2`. Laisser de la marge pour la JVM et le processus Python. |
| `jupyter` | Hôte 8888, UI driver 4040 | 1 CPU, 1,5 Gio. Driver 768 Mio au lancement, un noyau actif, cache Ivy et dépôt monté sur `/projet`. `spark.driver.host=jupyter`, bind sur `0.0.0.0`. |
| `kafka` | Broker interne `kafka:9092`, contrôleur 9093 interne | 1 CPU, 768 Mio, heap 256–384 Mio et volume des logs. Un nœud broker+controller, voters stables, facteurs de réplication et min ISR adaptés à un broker. Producteur dans le réseau Compose. |
| `minio`, `mc` | API 9000 et console 9001. Alias `local` dans `mc` | MinIO 0,5 CPU / 512 Mio, mc 0,25 CPU / 128 Mio pour commencer. Volume des objets, alias persistant, montage en lecture seule du dossier data sur `/projet/data` dans le client. Pour les commandes `exec mc`, prévoir un service client long-vivant avec shell et binaire `mc`. |
| `spark-history` (facultatif au lancement) | Hôte 18080 | 0,5 CPU et 512 Mio. Activer `spark.eventLog.enabled=true`. Le driver et le serveur d’historique partagent le volume des journaux via le même chemin, par exemple `file:///spark-events`. |

Sur un hôte de 8 Go, fermer les applications lourdes et démarrer History après les actions. Si Docker manque de mémoire ou si l’hôte permute, passer sur un poste de 16 Go. Viser environ 6 Gio disponibles pour Docker sur le petit profil et 8 Gio sur le grand. Commencer avec quatre partitions SQL, mesurer les tâches et conserver la même configuration pour les comparaisons. Une seule instance Kafka et un seul serveur MinIO suffisent pour l’exercice de reprise du **traitement Spark**.

Configurer `spark.hadoop.fs.s3a.endpoint=http://minio:9000`, `spark.hadoop.fs.s3a.path.style.access=true` et `spark.hadoop.fs.s3a.connection.ssl.enabled=false`. Fournir les mêmes identifiants au driver, aux workers et à `mc` via des variables locales exclues du dépôt. Fixer `spark.sql.session.timeZone=UTC` et définir `PYSPARK_PYTHON` sur l’interpréteur commun.

### Dépôt et chemins de stockage

```text
urgencenet/
  docker-compose.yml   Dockerfile   .env.example   .gitignore
  README.md   PLAN.md   A_FAIRE_PAR_MOI.md
  data/        producer.py, facilities.json, urgences_history.jsonl
  notebooks/   01_cluster.ipynb, 02_rdd.ipynb, 03_dataframes.ipynb
  scripts/     init, dépôt Bronze, préflight, exécution et contrôles
  outputs/     versions, résultats, temps, journaux, contrôles, captures/
  rapport/     rapport_jalon1.md, rapport_jalon1.pdf
```

À partir du bucket `s3a://lake/`, reprendre littéralement les préfixes du §2.2. Le batch utilise les deux préfixes ci-dessous.

| Préfixe relatif | Contenu et consommateur |
|---|---|
| `bronze/history/` | Historique batch original, source unique des parties 2–3. |
| `silver/urgences_history/` | Parquet batch dédoublonné, partition `city`. Données nettoyées à relire en partie 3. |

Pour `facilities.json`, le PDF impose le fichier et laisse son emplacement libre. Garder l’original de travail dans `data/` et le copier sous `s3a://lake/bronze/reference/facilities.json`. Lire chaque jeu via son chemin précis pour éviter de mélanger les deux schémas.

### Contrat des données synthétiques

| Fichier | Schéma explicite et invariants |
|---|---|
| `facilities.json` | JSONL de 40 objets. `facility_id, name, city, hospital_group, type` en chaînes, `beds` entier positif, `latitude, longitude` doubles. F-001 à F-040 uniques, groupes GHT-Nord, GHT-Atlantique ou GHT-Sud, quatre types CHU, HOPITAL_REGIONAL, CLINIQUE et CENTRE_SANTE. Chaque ville a les quatre types. Générer des capacités cohérentes. |
| `urgences_history.jsonl` et valeur Kafka | Chaînes `visit_id, patient_id, facility_id, city, status, department, desk_id, transfer_to`, entiers nullables `priority, wait_minutes`, `event_time` en TimestampType UTC à la lecture (chaîne ISO terminée par Z sur le fil). Clé Kafka = `visit_id` UTF-8, valeur = objet JSON UTF-8. |
| Valeurs conditionnelles | Visite V-0000123 et patient P-08812 comme formats. Un passage suit ARRIVED → TRIAGED → CARE_STARTED → DISCHARGED ou TRANSFERRED. Prévoir quelques sorties précoces. `priority` entre 1 et 5 à partir du triage. `desk_id` seulement au triage, `wait_minutes` seulement au début des soins, `transfer_to` seulement au transfert. L’origine et la ville concordent avec le référentiel. |

Graine proposée **20261122**, horloge UTC de départ fixe en mode fichier, événements alignés sur des minutes entières pour que l’écart soit comparable exactement. Conserver l’heure clinique et calculer séparément l’ordre de livraison. Régler les arrivées pour produire des pics horaires, rendre la priorité 1 plus rare et augmenter en moyenne l’attente avec le numéro de priorité. Générer environ 12 000 passages pour environ 50 000 événements avec `--mode file --n 50000`. Définir `n` comme le nombre de messages souhaités, copies incluses, et préserver les cycles hors cas d’abandon documentés. Utiliser le même moteur pour Kafka à 20 événements/s, avec une option `--dry-run`.

Retarder la livraison d’environ 5 % des messages de 1 à 15 minutes de temps simulé, puis les intercaler après des événements plus récents. Copier à l’identique environ 2 % des messages livrés. Écrire à part un manifeste d’audit avec heure de livraison simulée, clé, statut, retard injecté et causes d’abandon. Mesurer les taux réels et le désordre observé plutôt que d’inférer le retard depuis une ligne JSON isolée.


**Contrat de comparaison.** Conserver le Bronze brut. Utiliser `(visit_id,status)` comme clé métier dans RDD, DataFrame, SQL. Vérifier d’abord que les copies d’une clé ont des valeurs identiques. Isoler les conflits éventuels et documenter leur traitement avant les agrégations. Appliquer le dédoublonnage batch à tout l’historique, puis construire toutes les statistiques sur cette même base.

## D. Feuille de route du Jalon 1

Les durées indiquent du temps de travail estimé. Toutes les cases restent à cocher après exécution sur le poste du binôme. Les commandes Compose partent de la racine `urgencenet/`, montée en `/projet` dans Jupyter. Les notebooks, le service `mc` et les scripts cités ci-dessous sont à réaliser.

- [ ] **J1-01 · Environnement et énoncé** — 15 min, sans dépendance.

  Le PDF intégral a déjà été lu pour ce plan. Pour reproduire l’extraction sur ce poste, lancer `& 'C:\Program Files\Git\mingw64\bin\pdftotext.exe' -layout 'C:\Users\zakar\Downloads\Bigdata prj\BigDataminiProjectUrgenceMa.pdf' 'outputs/enonce.txt'` depuis le dépôt avec `outputs/` créé. Inventorier uniquement les sources UrgenceNet, y compris les archives pertinentes. Relever `docker --version`, `docker compose version`, `docker info`, `python3 --version` et `git --version`. Essayer le téléchargement des images retenues et l’accès au dépôt Maven. 

  **Accepter** si le moteur répond, les dépendances sont accessibles et la provenance des données est connue. 

  **Preuve prévue** — `outputs/environnement.txt`. 

  **Risque** — un alias Windows peut masquer l’absence de Python. Vérifier aussi `python --version` et le chemin de l’exécutable.

- [ ] **J1-02 · Déployer le cluster** — 35 min, après J1-01, §3.1.2-1.

  Écrire `docker-compose.yml` et le Dockerfile de l’environnement commun. Configurer Kafka en KRaft, le master, les deux workers, Jupyter, MinIO et le client `mc`. Préparer les JAR S3A, Kafka et Delta compatibles, les variables de connexion, les volumes persistants et les journaux d’événements Spark. Lancer `docker compose config --quiet`, `docker compose up -d --build`, puis `docker compose ps -a`. 

  **Accepter** si les services attendus démarrent et si le master enregistre les deux workers. 

  **Preuves prévues** — configuration versionnée et `outputs/compose_ps.txt`. 

  **Risque** — images indisponibles ou manque de mémoire. Tester les tags dès J1-01, utiliser la construction documentée le cas échéant, fermer les autres noyaux Jupyter et vérifier les journaux du service défaillant.

- [ ] **J1-03 · Initialiser et vérifier la Partie 1** — 25 min, après J1-02, §3.1.2-2 à 3.1.2-4.

  Configurer l’alias `local` sur `http://minio:9000` par `mc alias set` avec les identifiants passés par le script d’init. Exécuter ce script deux fois. Créer le bucket avec `mc mb --ignore-existing local/lake` et le topic avec `/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic urgences --partitions 3 --replication-factor 1`, dans leurs services respectifs. Décrire le topic avec `docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic urgences` et vérifier le bucket. Exécuter `01_cluster.ipynb` avec `SparkSession.builder.master("spark://spark-master:7077")`. Avant tout calcul métier, relever sur le driver et dans chaque conteneur worker `sys.version_info[:2]` et `pyspark.__version__`. Utiliser ensuite `mapPartitions` sur deux tâches simultanées avec un cœur par executor et afficher leurs noms d’hôte et versions. Valider les deux hôtes distincts et `pyspark.__version__ == spark.version`. Afficher `spark.version`, `sc.master`, `sc.appName` et `sc.defaultParallelism`. 

  **Accepter** après observation des deux workers ALIVE, de `lake`, des trois partitions et des versions compatibles. 

  **Preuves prévues** — notebook exécuté, `outputs/cluster.txt`, capture du master et premier commit de partie. 

  **Risque** — interfaces prêtes avant les services. Attendre leur disponibilité avec une limite de temps et décrire aussi un topic déjà présent pour détecter une mauvaise configuration.

- [x] **J1-04 · Préparer les données synthétiques** — 45 min, après J1-01, en parallèle de J1-02 et J1-03, §2.1.

  Copier le générateur et le référentiel fournis s’ils existent. À défaut, reconstruire `data/producer.py` et `data/facilities.json` à graine fixe et documenter la provenance. Vérifier les 40 établissements, les identifiants, villes, types, groupes et lits. Tester le cycle d’un passage, les champs conditionnels, les priorités, les pics horaires, le délai injecté et les duplications. 

  **Accepter** si deux générations de même graine concordent, les références sont valides et les retards conservent l’heure clinique d’origine. 

  **Preuves prévues** — les deux sources et `outputs/controle_donnees.txt`. 

  **Risque** — confondre le retard de livraison avec la durée clinique. Contrôler séparément l’ordre de sortie des lignes et la différence entre les heures d’arrivée et de prise en charge.

- [ ] **J1-05 · Générer et déposer le Bronze** — 20 min, après J1-03 et J1-04, §3.2.1.

  Depuis l’hôte, lancer `docker compose exec -T -w /projet/data jupyter python3 producer.py --mode file --n 50000`. Compter les lignes et les passages distincts. Avec le montage de données accessible au client, exécuter `docker compose exec -T mc mc cp /projet/data/urgences_history.jsonl local/lake/bronze/history/urgences_history.jsonl`. Rendre également le référentiel accessible à tous les exécuteurs, par exemple via `mc cp /projet/data/facilities.json local/lake/bronze/reference/facilities.json`. 

  **Accepter** si les deux objets sont lisibles aux chemins utilisés par Spark et si leur contenu correspond aux fichiers locaux après relecture. 

  **Preuves prévues** — historique, effectifs et empreintes dans `outputs/bronze.txt`. 

  **Risque** — référentiel visible sur Jupyter seul. Toujours lire depuis un URI accessible au cluster.

- [x] **J1-06 · Produire les résultats RDD** — 35 min, après J1-05, §3.2.2-1 à 3.2.2-7.

  Dans `02_rdd.ipynb`, lire l’objet avec `sc.textFile`, appliquer `map(json.loads)`, compter les lignes, dédupliquer par `(visit_id,status)` et compter les clés. Pour le RDD, construire les paires clé–événement puis utiliser `reduceByKey` pour retenir une copie après le contrôle des conflits. Sur cette même base, filtrer `CARE_STARTED`, compter par ville avec `map/reduceByKey`, puis réduire les couples (somme des minutes, nombre) et calculer les moyennes. Sur `TRIAGED`, compter les passages par priorité. Pour les établissements, réduire les effectifs puis sélectionner les cinq premiers avec `takeOrdered`, par nombre décroissant et identifiant croissant. Afficher `toDebugString()` et distinguer les transformations différées des actions. 

  **Accepter** si les effectifs avant/après sont tracés, les totaux par ville concordent avec le nombre de prises en charge et si les ex æquo se classent de façon reproductible. 

  **Preuves prévues** — notebook, `outputs/resultats_rdd.json` et `outputs/lineage.txt`. 

  **Risque** — copies divergentes pour la même clé. Contrôler leur contenu et expliquer toute divergence avant de comparer les API.

- [ ] **J1-07 · Mesurer et expliquer le job RDD** — 20 min, après J1-06, §3.2.2-8.

  Nommer le groupe de jobs, définir la même politique de cache pour la future comparaison DataFrame et placer `time.time()` autour de `collect()` sur l’agrégat par ville. Effectuer un échauffement distinct puis trois mesures, calculer leur médiane et relever les identifiants des jobs et des stages de l’action retenue. Dans la Spark UI, ouvrir ce job et son DAG, distinguer les stages exécutés et ceux marqués « skipped ». Expliquer comment `reduceByKey` combine localement les valeurs avant de redistribuer les clés entre partitions. Repérer la frontière de stage sur le DAG. Le lineage permet de relire la partition Bronze et de rejouer les transformations nécessaires si une partition en mémoire est perdue. 

  **Accepter** si chaque durée, la médiane et le nombre de stages renvoient à une exécution identifiable. 

  **Preuves prévues** — `outputs/timings.csv`, notebook exécuté, capture DAG/stages et commit de Partie 2. 

  **Risque** — l’UI disparaît à l’arrêt du noyau. Capturer avant l’arrêt ou utiliser les journaux persistants avec le History Server.

- [x] **J1-08 · Vérifier DataFrame, SQL et enrichissement** — 35 min, après J1-06 et avec les mêmes conditions de mesure que J1-07, §3.3.2-1 à 3.3.2-3.

  Dans `03_dataframes.ipynb`, définir deux `StructType`, lire les deux JSON ligne par ligne et typer `event_time` en UTC. Construire dès cette étape la base `dropDuplicates(["visit_id","status"])`. Sur `CARE_STARTED`, calculer effectif, somme et moyenne par ville avec `groupBy().agg()`, puis via `createOrReplaceTempView` et `spark.sql`. Comparer les clés, effectifs et sommes entières avec le RDD avant tout arrondi. Vérifier le même SHA-256 de l’historique pour RDD, DF et SQL. Mesurer la même action sur le même jeu dédoublonné dans les mêmes conditions de cache, conserver les trois temps et leur médiane par API. Vérifier l’unicité de `facility_id` dans le référentiel et lister les identifiants inconnus par `left_anti`. Faire une jointure gauche avec `broadcast(facilities)` sur `facility_id` pour conserver chaque événement. Compter les prises en charge avant/après jointure, puis agréger par type et ville. Isoler le type inconnu si la référence manque. Refaire aussi les comptages par priorité et le top cinq dans les deux API structurées. Trier par les mêmes clés et contrôler chaque valeur. 

  **Accepter** si les trois API donnent les mêmes moyennes, si l’effectif est conservé après jointure gauche et si le groupe de type inconnu concorde avec les prises en charge sans référence. 

  **Preuves prévues** — `outputs/resultats_df.json`, `outputs/resultats_sql.json`, `outputs/comparaison.json` et mesures ajoutées à `outputs/timings.csv`. 

  **Risque** — deux colonnes `city` ambiguës. Sélectionner explicitement la ville et contrôler sa cohérence entre les sources.

- [x] **J1-09 · Comparer les classes d’attente** — 25 min, après J1-08, §3.3.2-4.

  Créer `wait_band(wait_minutes)` comme UDF Python, puis la même expression en `when/otherwise`. Vérifier respectivement court, moyen, moyen et long pour 14, 15, 45 et 46 minutes. Préserver NULL pour une attente inconnue. Sur la même entrée de prises en charge, forcer l’évaluation de la bande par `groupBy("wait_band").count().collect()`. Alterner les variantes après échauffement, effectuer trois mesures par variante et prendre la médiane. 

  **Accepter** si les répartitions sont identiques et les mesures disponibles. Expliquer la sérialisation Python/JVM et la visibilité des expressions natives pour Catalyst. 

  **Preuves prévues** — notebook, `outputs/bandes.json` et `outputs/timings.csv`. 

  **Risque** — un simple `count()` peut faire éliminer la colonne calculée. Grouper sur la bande et rapporter l’ordre de performance effectivement observé.

- [ ] **J1-10 · Contrôler les délais, écrire Silver, lire le plan** — 35 min, après J1-08, §3.3.2-5 à 3.3.2-7.

  Réutiliser la base dédoublonnée de J1-08. Calculer `(unix_timestamp(soins) - unix_timestamp(arrivée)) / 60.0` en UTC pour les passages appariés. Appairer `ARRIVED` et `CARE_STARTED` sur `visit_id` ; compter séparément les arrivées sans prise en charge et les prises en charge sans arrivée. Calculer le délai par différence de timestamps en minutes, puis l’écart absolu maximal et le nombre d’incohérences. Confirmer les effectifs avant/après dédoublonnage. Écrire tous les statuts nettoyés avec `partitionBy("city").parquet("s3a://lake/silver/urgences_history/")`, relire le Parquet et comparer les effectifs par ville. Lancer `docker compose exec -T mc mc ls --recursive local/lake/`. Enregistrer la vraie sortie de `jointure.explain(True)` et identifier les plans logiques, le plan optimisé et l’opérateur physique effectivement choisi. 

  **Accepter** si les incohérences mesurées sont expliquées, la relecture concorde et les partitions sont visibles. 

  **Preuves prévues** — `outputs/coherence.json`, `outputs/explain.txt`, `outputs/mc_ls.txt`, notebook exécuté et commit de Partie 3 après J1-09 et J1-10. 

  **Risque** — une relance en mode ajout dupliquerait le Silver. Prévoir un remplacement limité au chemin de sortie consacré au batch.

- [ ] **J1-11 · Rapport et captures** — 30 min, après J1-07, J1-09 et J1-10, §3.1.2-4, §3.2.2-8 et §3.3.2-8.

  Rédiger le rapport pour Zakaria Abdelbaki et Ismail Lahlou. Tenir la Partie 1 sur une page. Dans Jupyter, le driver utilise le SparkContext pour soumettre le DAG. Le master standalone alloue les ressources et les executors des workers calculent les agrégats sur les partitions. Expliquer les écritures intermédiaires entre jobs MapReduce successifs et la relecture du même historique pour des agrégats répétés. Relier ces coûts au DAG Spark et à la réutilisation éventuelle d’un jeu dédoublonné mis en cache. Expliquer le DAG RDD, le dédoublonnage, la jointure, les délais recalculés et les mesures RDD/DataFrame/UDF. Expliquer que Catalyst analyse et optimise les expressions DataFrame/SQL, que Tungsten améliore la représentation et l’exécution JVM, et qu’une transformation Python sur RDD ne bénéficie pas de ces optimisations SQL. Le Dataset typé de Scala/Java s’appuie sur des encodeurs. L’API Dataset typée est absente en PySpark. Annoter les captures avec l’application, le job ou le chemin concerné. 

  **Accepter** si chaque valeur citée se retrouve dans une sortie conservée, si les captures sont lisibles et si le rapport respecte la limite de dix pages. 

  **Preuves prévues** — `rapport/rapport_jalon1.md`, `rapport/rapport_jalon1.pdf` obligatoire et captures. 

  **Risque** — chiffres orphelins ou illustrations d’un autre essai. Référencer les preuves de la même exécution.

- [ ] **J1-12 · Revue et remise** — 15 min, après J1-11, §4.1.

  Relire les §3.1–3.3 avec la matrice exigence/preuve/statut. Contrôler les sorties persistées des trois notebooks, l’accord RDD/DF/SQL et les commandes du README ; vérifier les dates et les auteurs réellement configurés via `git log --format=fuller`. Lister chaque échec, contournement et vérification restante, y compris les échecs corrigés. 

  **Accepter** si chaque exigence a une preuve réelle ou une mention « non exécuté » avec sa commande et l’action manuelle requise. 

  **Preuves prévues** — README, matrice de contrôle, `A_FAIRE_PAR_MOI.md`, dépôt et lien de remise vérifié. 

  **Risque** — déclarer un livrable achevé sur la seule présence du code. Ouvrir les fichiers de preuve et rapprocher chaque résultat du critère correspondant.

**Chemin critique indicatif.** À deux, en prévoyant deux sessions Spark successives pour garder des mesures comparables, la branche cluster J1-01 → 02 → 03 gouverne le départ de J1-05 ; J1-04 peut avancer en parallèle dès la fin de J1-01. La suite est J1-05 → 06 → 07 → 08 → 09 → 10 → 11 → 12 si les actions Spark restent séquentielles. Certaines tâches de rédaction et préparation des captures peuvent avancer dès que leur preuve existe. La somme des estimations est de 335 minutes de travail ; avec J1-04 en parallèle intégral, l’estimation d’enchaînement est de 290 minutes hors téléchargement, incidents et attente machine.

**S’il reste moins de deux heures, prévoir une remise partielle.** Sur un créneau de deux heures, réserver environ 15 minutes aux vérifications de J1-01. Pendant les 60 minutes suivantes, un membre traite le déploiement et l’initialisation, l’autre prépare et teste les données. Engager ensuite environ 20 minutes sur la génération et le dépôt Bronze si les deux branches fonctionnent. Garder les 25 dernières minutes pour collecter les preuves disponibles, rédiger la partie vérifiée du rapport, exporter et ouvrir le PDF et mettre à jour le tableau de statut. Avec moins de temps, protéger d’abord cette revue finale. Si Docker reste indisponible, poursuivre la génération locale et ses contrôles, archiver l’erreur du moteur et la commande de reprise. Si le cluster et le Bronze étaient déjà validés à l’ouverture du créneau, commencer plutôt par J1-06, traiter le calcul par ville en RDD puis en DF/SQL et conserver les preuves dans cet ordre. Indiquer « non exécuté » pour chaque mesure, DAG, contrôle ou écriture qui manque. La remise reste partielle tant que toutes les exigences J1 ne sont pas vérifiées.

## E. Répartition à deux

Les durées sont des estimations de travail principal. Un étudiant prépare ou relit le travail de l’autre pendant les déploiements. Le cluster sert à une seule mesure à la fois.

| Tâche | Étudiant A · Zakaria Abdelbaki | Étudiant B · Ismail Lahlou | Temps |
|---|---|---|---|
| J1-01 · Inventaire et prérequis | Pilote et partage les chemins validés | Confirme les sources du générateur | 15 min |
| J1-02 · Compose et S3A | Pilote le déploiement | Avance sur J1-04 | 35 min |
| J1-03 · Init et session | Pilote, capture le Master et le bucket | Relit les versions et l’init rejouable | 25 min |
| J1-04 · Données | Relit les invariants à la synchronisation | Pilote le générateur et le référentiel | 45 min |
| J1-05 · Bronze | Vérifie la lecture distribuée | Pilote la génération et les empreintes | 20 min |
| J1-06 · RDD | Prépare les schémas de J1-08 hors cluster | Pilote les réductions et les classements | 35 min |
| J1-07 · DAG et mesures RDD | Retrouve un stage à partir du Job ID | Pilote la mesure et la capture | 20 min |
| J1-08 · DF, SQL et jointure | Pilote les calculs, la jointure et la comparaison | Vérifie les totaux depuis le RDD | 35 min |
| J1-09 · Bandes | Prépare J1-10 hors cluster | Pilote les bornes et la comparaison chronométrée | 25 min |
| J1-10 · Délais, Silver et plans | Pilote l’appariement et la relecture Parquet | Vérifie le plan et le listing | 35 min |
| J1-11 · Rapport | Relit les explications et l’origine des chiffres | Pilote la rédaction et l’export PDF | 30 min |
| J1-12 · Contrôle et remise | Pilote la revue et vérifie le lien | Rejoue verbalement le parcours des preuves | 15 min |

Charge principale estimée **160 min pour Zakaria et 175 min pour Ismail**, hors temps partagé des revues. La préparation des données et le déploiement avancent en parallèle. Le dépôt Bronze exige la jonction de ces deux branches. Les comparaisons attendent des résultats issus du même fichier. La saisie du rapport et la capture des interfaces peuvent commencer dès la première preuve.

**Synchronisations courtes incluses dans les tâches.** À la fin de J1-05, Ismail explique l’origine d’un doublon et Zakaria le chemin du JSON jusqu’à un worker. À la fin de J1-10, ils échangent leurs rôles devant les sorties. Zakaria explique le shuffle RDD et Ismail lit le plan physique et recalcule une attente par ville. Chacun doit pouvoir retrouver seul la preuve correspondante.

## F. Captures, preuves et risques du Jalon 1

Prendre les captures pendant la future exécution. Depuis la racine du dépôt, préparer `outputs/captures/`. Conserver l’ID d’application Spark, le nom du job et le chemin de la source avec les résultats. Les chemins ci-dessous désignent les fichiers à produire.

| Moment | Écran ou commande | Preuve à conserver |
|---|---|---|
| J1-02, dès le démarrage | `docker compose ps -a > outputs/compose_ps.txt`. | `outputs/compose_ps.txt`, avec l’état des services. |
| J1-03, après l’initialisation | Ouvrir [Spark Master](http://localhost:8080/). Cadrer le statut du master et les deux lignes workers indiquant ALIVE, cœurs et mémoire. | `outputs/captures/01_master.png`. |
| J1-03, après les deux passages de l’init | Ouvrir [MinIO](http://localhost:9001/), rubrique des buckets, et afficher `lake`. Depuis le terminal, lancer `docker compose exec -T mc mc ls local/`. Dans le notebook 01, conserver version, master, application et parallélisme ainsi que le contrôle des versions driver/workers. | `outputs/captures/01_bucket.png`, `outputs/cluster.txt`, `notebooks/01_cluster.ipynb` exécuté. |
| J1-07, après l’action RDD chronométrée, avant `spark.stop()` | Ouvrir [Jobs](http://localhost:4040/jobs/), cliquer le job identifié par le groupe de mesure et déplier **DAG Visualization**. Cadrer le nom, le Job ID et les dépendances. Ouvrir son tableau des stages, puis le stage de réduction pour voir les tâches et les octets de shuffle. | `outputs/captures/02_rdd_dag.png`, `outputs/captures/02_rdd_stages.png`, `outputs/lineage.txt`, `outputs/timings.csv`. |
| J1-08 à J1-10, après une action sur la jointure | Ouvrir [SQL](http://localhost:4040/SQL/), identifier l’exécution par son plan, suivre ses Job IDs et ouvrir le DAG et les stages correspondants dans [Jobs](http://localhost:4040/jobs/). Garder le lien entre l’action, l’application, la jointure et les stages. | `outputs/captures/03_df_dag.png`, `outputs/captures/03_df_stages.png`. |
| J1-10, lors de l’exécution d’`explain(True)` | Dans [Jupyter](http://localhost:8888/), ouvrir `notebooks/03_dataframes.ipynb` et déplier la sortie de la cellule de jointure. Conserver tout le texte puis cadrer les en-têtes des plans et l’opérateur physique. Ajouter un second écran si le texte est trop long. | `outputs/explain.txt`, `outputs/captures/03_explain.png` et notebook avec sa sortie. |
| J1-10, après l’écriture et la relecture du Silver | Sous PowerShell, lancer `docker compose exec -T mc mc ls --recursive local/lake/ > outputs/mc_ls.txt`, puis `Get-Content outputs/mc_ls.txt`. Cadrer la commande, l’objet Bronze et les fichiers Parquet sous `silver/urgences_history/city=…/`. | `outputs/mc_ls.txt`, `outputs/captures/03_mc_ls.png`, `outputs/coherence.json`. |
| J1-11 et J1-12, avant la remise | Relire les valeurs dans `resultats_rdd.json`, `resultats_df.json`, `resultats_sql.json`, `comparaison.json`, `bandes.json`, `coherence.json` et `timings.csv` sous `outputs/`. Ouvrir chaque notebook enregistré et contrôler la présence des sorties. | Matrice de contrôle, rapport et `A_FAIRE_PAR_MOI.md` avec le détail des preuves manquantes. |

L’UI 4040 appartient au driver Jupyter. Prévoir un seul noyau Spark à la fois et publier 4040 dans Compose. Après arrêt du driver, ouvrir le [Spark History Server](http://localhost:18080/), si configuré, puis choisir l’application par son ID. Les journaux d’événements doivent être activés **avant** le premier job et leur volume partagé.

| Risque | Probabilité estimée | Impact | Symptôme | Parade |
|---|---|---|---|---|
| Docker, Compose ou réseau indisponible | Élevée ici | Bloque le cluster | `docker info`, `docker compose version`, téléchargement Docker/Maven ou construction en échec. | Relever la commande et l’erreur dans `outputs/environnement.txt`. Vérifier que Docker Desktop utilise les conteneurs Linux, puis tester le réseau sur le poste de démonstration et précharger les dépendances. |
| Espace disque insuffisant | Élevée ici | Bloque l’installation ou l’écriture | Écriture interrompue ou journal « No space left on device ». | Contrôler l’espace hôte via `Get-PSDrive -PSProvider FileSystem` et l’occupation Docker via `docker system df`. Augmenter l’espace ou déplacer les données de Docker en conservant les volumes du projet. |
| Pression mémoire | Élevée sur 8 Go | Jobs interrompus | Noyau interrompu, executor perdu, conteneur en état OOMKilled. | Examiner `docker stats --no-stream` et `docker compose logs --tail 100 spark-worker-1 spark-worker-2 jupyter`. Fermer les noyaux concurrents, libérer les caches entre essais et ajuster les budgets mémoire avant de reprendre les trois mesures. |
| Workers absents ou incompatibles | Moyenne | Calcul incomplet ou bloqué | Un worker manque dans l’UI, ou l’action Python échoue malgré une session ouverte. | Contrôler `docker compose logs --tail 100 spark-master spark-worker-1 spark-worker-2`, l’URL interne du master et la résolution DNS Compose. Comparer les versions sur driver et workers et valider avec une vraie action distribuée. |
| Accès S3A impossible | Moyenne | Bronze ou Silver inaccessible | `ClassNotFoundException`, erreur de signature, refus de connexion ou de lecture. | Vérifier ensemble Hadoop AWS 3.3.4 et AWS SDK bundle 1.12.262, l’endpoint interne `http://minio:9000`, le mode path-style et les identifiants de test. Vérifier l’objet avec `mc`, puis relire depuis Spark sur `s3a://lake/bronze/history/urgences_history.jsonl`. |
| ZIP ou données UrgenceNet absents | Constatée | Reconstruction à prévoir | L’inventaire ciblé ne trouve ni `producer.py` ni `facilities.json` fournis. | Appliquer J1-04. Reconstituer les sources manquantes à partir du PDF, tracer leur provenance et conserver deux générations de contrôle à graine fixe. |
| Délais d’attente incohérents ou double comptage | Moyenne | Indicateurs faux | Écart non nul après auto-jointure, moyenne différente entre API ou prise en charge sans arrivée. | Contrôler fuseau UTC, statuts et clés `(visit_id,status)`. Comparer les sommes et effectifs avant arrondi. Vérifier les doublons divergents et isoler les visites incomplètes en conservant les observations. |
| Échéance proche ou preuves perdues | Élevée | Rendu incomplet ou tardif | Une action reste sans sortie associée, une UI ferme avant capture. | Capturer au fil de J1-03, J1-07 et J1-10. Prioriser exécutions reproductibles et contrôles. Consigner l’incident, sa résolution ou la commande restant à lancer dans `A_FAIRE_PAR_MOI.md`. |
| Python ou PySpark différents entre driver et workers | Moyenne | Échec au premier traitement Python | Erreur de version du worker, import ou désérialisation. | Aligner les images et `PYSPARK_PYTHON`, corroborer les versions dans les conteneurs et sur les deux hôtes observés par l’action distribuée de J1-03. |
| KRaft ou package incompatible | Moyenne | Topic ou session indisponible | Contrôleur sans quorum, topic absent, JAR introuvable ou `NoSuchMethodError`. | Vérifier le listener interne et les voters KRaft, décrire le topic, contrôler la résolution des JAR et l’ABI Scala. Reprendre dans une nouvelle session après correction. |

## G. Préparation du Jalon 2

- Conserver les coordonnées Kafka et Delta dans la configuration commune, avec leurs versions verrouillées.
- Nommer dès aujourd’hui les préfixes futurs du §2.2 dans le README : `bronze/urgences_raw/`, `silver/urgences_clean/`, `gold/kpi_facility_10min/`, `gold/graph_analysis/` et `checkpoints/`. MinIO matérialise les préfixes à la première écriture.
- Réutiliser le schéma et le moteur de génération pour `--mode kafka --rate 20` et son essai `--dry-run`.
- Prévoir dans la simulation un même patient suivi sur plusieurs passages, au moins quatre transferts, une boucle A→B→A et quelques exceptions intergroupes vers un établissement autre qu’un CHU. Conserver les cas injectés dans le manifeste de contrôle.

## H. Ambiguïtés de l’énoncé et décisions par défaut

| Point | Lecture du PDF et décision pour l’exécution |
|---|---|
| Générateur dit « fourni », §2.1–2.2 | Aucun kit UrgenceNet identifié dans le dossier source indiqué. Reconstruire les deux fichiers et inscrire dans le README « générateur reconstruit à partir de l’énoncé ». Les brouillons existants sont à valider comme données reconstruites. Si l’enseignant remet ensuite un jeu officiel, garder les deux provenances distinctes et rejouer les mesures sur le jeu retenu. |
| Alignement de l’arborescence, p. 5 | L’extraction en mode texte peut décaler les légendes d’une ligne. La page rendue associe clairement `bronze/history/` au JSONL et `silver/urgences_history/` au Parquet batch. Les §3.2.1 et 3.3.2-6 confirment ces emplacements. L’autre préfixe Silver a un usage distinct. |
| « Environ » pour les volumes et les taux | Donner séparément le nombre de lignes livrées, de clés uniques et de visites. Préciser le dénominateur des taux. Le temps de livraison simulé explique les retards. Les proportions de priorités, de départs précoces et les profils horaires relèvent du modèle choisi. |
| Schéma de `facilities.json` | Le texte nomme certaines colonnes en français. Garder les huit noms documentés en C et le format JSONL. Le chemin du référentiel étant libre, utiliser le préfixe proposé en C, séparé de l’historique. |
| Un passage hospitalier peut être incomplet | Définir la population de chaque indicateur par son statut. Une arrivée sans soins contribue au contrôle des visites incomplètes. Son attente reste inconnue. Pour le recalcul, vérifier les présences de part et d’autre avant la jointure interne et documenter les cas écartés. |
| Portée du dédoublonnage et jointure | Dédoublonner avant toutes les agrégations comparées. Garder un comptage brut d’audit. Une jointure gauche conserve une prise en charge même si le référentiel est incomplet : compter les clés inconnues, les signaler et les classer sous `INCONNU` pour les agrégats enrichis. |
| « Nombre de cœurs disponibles » | Afficher `sc.defaultParallelism` tel que demandé. Relever séparément les cœurs déclarés par les workers dans l’UI. Le parallélisme par défaut peut être configuré indépendamment. |
| Rapport et heure de remise | Le plafond de dix pages porte sur le rapport consolidé, celui d’une page sur la partie 1. Pour la version batch, viser un PDF court, avec la section P1 sur une page et des figures lisibles. Le PDF donne la date, l’heure de fermeture et la plateforme restent à vérifier dans l’espace du cours. |

## I. Consignes à GPT-6.2 Sol

> Travailler dans `urgencenet/` sur des copies. Lire la source référencée, consigner la provenance et vérifier les dossiers déjà présents avant d’écrire. Les valeurs de configuration, les objectifs du générateur, les budgets et les exemples du PDF sont des **cibles**. Seules des observations accompagnées de leur sortie deviennent des **résultats**.
>
> Pour chaque partie, exécuter le notebook avec son noyau de projet, vérifier les sorties et corriger avant un commit en français. Depuis le dépôt monté en `/projet`, utiliser par exemple `docker compose exec -T jupyter jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=900 /projet/notebooks/02_rdd.ipynb`. Reprendre la commande pour 01 et 03 dans l’ordre. Omettre l’option qui tolère les erreurs. Sauvegarder la sortie intégrale sans copier de secrets.
>
> Enregistrer les erreurs, les corrections et les essais réussis. Dans `outputs/timings.csv`, conserver pour chaque série l’API, l’action, l’essai, les secondes, la médiane, l’état du cache, l’ID d’application, l’ID du job et le SHA-256 du Bronze. Indiquer que l’échauffement est exclu. Utiliser un jeu source de même empreinte et des ressources identiques.
>
> Utiliser les identités et dates Git effectives. Si les membres choisissent d’alterner, chaque membre valide les modifications qu’il signe et fournit sa propre identité Git. Conserver un commit vérifiable pour chaque partie. Se limiter aux publications autorisées et vérifier le lien de remise.
>
> Avant remise, dupliquer le registre B dans `outputs/controle_final.md` et ajouter « preuve réelle », « statut » et « écart ». Réserver **vérifié** aux critères dont la sortie a été ouverte. Marquer **fait** pour un fichier écrit et relu sans exécution distribuée, **non exécuté** pour le test restant. Contrôler les bornes de `wait_band`, les moyennes avant arrondi et la relecture Silver. Rattacher chaque chiffre expérimental du rapport à sa sortie, puis ouvrir le PDF.
>
> Pour tout contrôle incomplet, inscrire dans `A_FAIRE_PAR_MOI.md` la cause observée, la commande exacte, le résultat attendu et la capture à prendre. Indiquer explicitement tout recours au mode local. Conclure la remise par les éléments vérifiés, les limites et les actions encore dues par le binôme.
