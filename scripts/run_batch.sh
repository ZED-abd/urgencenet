#!/bin/sh
set -eu
export MSYS_NO_PATHCONV=1

mkdir -p outputs
docker compose config --quiet
docker compose up -d --build
docker compose ps -a > outputs/compose_ps.txt
{
  sh scripts/init.sh
  sh scripts/init.sh
} > outputs/cluster.txt 2>&1
run_notebook() {
  docker compose exec -T jupyter jupyter nbconvert --to notebook --execute --inplace \
    --ExecutePreprocessor.timeout=900 "/projet/notebooks/$1.ipynb"
}
run_notebook 01_cluster
docker compose exec -T -w /projet/data jupyter python3 producer.py --mode file --n 50000 > outputs/bronze.txt
docker compose exec -T jupyter python3 scripts/validate_data.py > outputs/controle_donnees.txt
sh scripts/upload.sh >> outputs/bronze.txt
run_notebook 02_rdd
run_notebook 03_dataframes
docker compose exec -T mc mc ls --recursive local/lake/ > outputs/mc_ls.txt
docker compose --profile history up -d spark-history

