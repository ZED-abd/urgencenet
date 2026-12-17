#!/bin/sh
set -eu
export MSYS_NO_PATHCONV=1

mkdir -p outputs/preuves
sh scripts/init.sh > outputs/preuves/cluster_jalon2.txt 2>&1
docker compose exec -T jupyter python3 scripts/stream_part4.py --starting-offsets latest --duration 150 > outputs/preuves/partie4.txt 2>&1 &
stream_pid=$!
trap 'kill "$stream_pid" 2>/dev/null || true' EXIT
attempt=0
until grep -q 'Requêtes Partie 4 actives' outputs/preuves/partie4.txt; do
    if ! kill -0 "$stream_pid" 2>/dev/null; then
        cat outputs/preuves/partie4.txt >&2
        exit 1
    fi
    attempt=$((attempt+1))
    if [ "$attempt" -ge 450 ]; then
        echo 'Démarrage Spark trop long. Voir outputs/preuves/partie4.txt.' >&2
        exit 1
    fi
    sleep 2
done
reference=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
# Le délai laisse les requêtes Kafka acquérir leurs offsets initiaux avant le cas contrôlé.
sleep 12
docker compose exec -T jupyter python3 scripts/publish_late_probe.py initial "$reference" > outputs/preuves/cas_retard.txt 2>&1
attempt=0
until grep -q '"query": "triage_watermark"' outputs/preuves/partie4.txt; do
    if ! kill -0 "$stream_pid" 2>/dev/null || [ "$attempt" -ge 35 ]; then
        echo 'Aucun micro-batch de watermark observé. Voir outputs/preuves/partie4.txt.' >&2
        exit 1
    fi
    attempt=$((attempt+1))
    sleep 2
done
docker compose exec -T jupyter python3 scripts/publish_late_probe.py late "$reference" >> outputs/preuves/cas_retard.txt 2>&1
docker compose exec -T jupyter python3 data/officiel/producer.py --mode kafka --bootstrap kafka:9092 \
  --rate 20 --max-events 800 > outputs/preuves/producteur.txt 2>&1
wait "$stream_pid"
trap - EXIT

docker compose exec -T jupyter python3 scripts/stream_part5.py --available-now > outputs/preuves/partie5.txt 2>&1
docker compose exec -T jupyter python3 scripts/stream_part5.py --show-gold > outputs/preuves/delta_history.txt 2>&1
docker compose exec -T jupyter python3 scripts/verify_restart.py > outputs/preuves/reprise.txt 2>&1
docker compose exec -T kafka sh -eu -c '
  exec /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
' > outputs/preuves/consumer_groups.txt 2>&1
docker compose exec -T mc mc ls --recursive local/lake/ > outputs/preuves/minio.txt 2>&1
