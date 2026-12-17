# Captures du cluster pour la remise

Depuis PowerShell, entrer dans le dossier `urgencenet` puis ouvrir Git Bash ou lancer la commande suivante. Utiliser un poste Docker avec accès au registre et aux dépendances Maven.

```powershell
& 'C:\Program Files\Git\bin\bash.exe' scripts/run_batch.sh
```

1. Consulter `outputs/cluster.txt` et `outputs/versions.txt`. Vérifier les trois partitions Kafka, les deux workers distincts et les versions sur chaque processus. Ouvrir `http://localhost:8080/` et cadrer les deux lignes ALIVE dans `outputs/captures/01_master.png`. Ouvrir `http://localhost:9001/`, rubrique Buckets, et enregistrer `01_bucket.png`.
2. Ouvrir `http://localhost:18080/`, application **UrgenceNet-02-RDD**, onglet Jobs. Retrouver le job par les identifiants dans `outputs/stages_rdd.json`. Déplier **DAG Visualization** puis le tableau des stages et le stage de réduction. Capturer `02_rdd_dag.png` et `02_rdd_stages.png`.
3. Dans la même interface, ouvrir **UrgenceNet-03-DataFrames**, onglet SQL, choisir l’agrégation avec la jointure broadcast et ouvrir son Job ID. Capturer `03_df_dag.png` et `03_df_stages.png`. Dans le notebook sur `http://localhost:8888/`, cadrer les en-têtes du plan et l’opérateur physique dans `03_explain.png` et conserver `outputs/explain.txt`.
4. Dans un terminal de la racine, exécuter `docker compose exec -T mc mc ls --recursive local/lake/`. Cadrer la commande, l’objet Bronze et les fichiers Parquet dans les préfixes `city=…` pour `03_mc_ls.png`. Vérifier la relecture `outputs/silver.json`.
5. Ouvrir `outputs/comparaison.json`, les résultats et `outputs/timings.csv` du cluster. Reporter leurs résultats et leur contexte dans le PDF, ajouter les captures et actualiser les statuts du plan et du contrôle final.
6. Exécuter `sh scripts/run_stream_demo.sh` puis `sh scripts/run_graphs.sh`. Archiver plusieurs micro-batchs, le journal de reprise et l’historique Delta. Les exports des graphes et les métriques sont contrôlés avec le script de comparaison.
7. Mettre à jour le rapport avec `python rapport/build_final.py` dans un environnement où ReportLab est installé. Le dépôt du binôme est [ZED-abd/urgencenet](https://github.com/ZED-abd/urgencenet).

