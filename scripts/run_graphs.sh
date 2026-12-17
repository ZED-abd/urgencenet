#!/bin/sh
set -eu
export MSYS_NO_PATHCONV=1

docker compose exec -T jupyter python3 data/officiel/producer.py --mode file --n 50000 \
  --output /projet/data/officiel/urgences_history.jsonl
docker compose exec -T mc mc cp /projet/data/officiel/urgences_history.jsonl \
  local/lake/bronze/history/officiel/urgences_history.jsonl
docker compose exec -T jupyter python3 scripts/graph_frames.py --prepare
docker compose exec -T jupyter python3 scripts/graph_frames.py
docker compose exec -T jupyter sh scripts/run_graphx.sh
docker compose exec -T jupyter python3 scripts/graph_results.py --audit-seed 42
