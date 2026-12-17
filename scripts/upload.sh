#!/bin/sh
set -eu
export MSYS_NO_PATHCONV=1
docker compose exec -T mc mc cp /projet/data/urgences_history.jsonl local/lake/bronze/history/urgences_history.jsonl
docker compose exec -T mc mc cp /projet/data/facilities.json local/lake/bronze/reference/facilities.json
docker compose exec -T mc mc stat local/lake/bronze/history/urgences_history.jsonl
docker compose exec -T mc mc stat local/lake/bronze/reference/facilities.json

