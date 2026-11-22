# UrgenceNet.ma · Jalon 1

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
| Hadoop AWS, AWS SDK bundle et Delta | 3.3.4, 1.12.262 et 3.3.2 |
| MinIO et client mc | Les tags sources officiels sont épinglés dans Compose. `Dockerfile.minio` compile chacun avec Go 1.24.8 car l’accès aux deux anciens manifests Docker Hub a échoué. Le premier build nécessite l’accès à GitHub et au proxy des modules Go. |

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

