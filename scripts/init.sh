#!/bin/sh
set -eu
export MSYS_NO_PATHCONV=1
docker compose exec -T mc sh -eu -c '
  attempt=0
  until mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls local/ >/dev/null; do
    attempt=$((attempt+1))
    [ "$attempt" -lt 30 ] || exit 1
    sleep 2
  done
  mc mb --ignore-existing local/lake
  mc cp /projet/data/officiel/facilities.json local/lake/bronze/reference/officiel/facilities.json
  mc ls local/
'
docker compose exec -T kafka sh -eu -c '
  attempt=0
  until /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list >/dev/null; do
    attempt=$((attempt+1))
    [ "$attempt" -lt 30 ] || exit 1
    sleep 2
  done
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic urgences --partitions 3 --replication-factor 1
  description=$(/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic urgences)
  printf "%s\n" "$description"
  printf "%s\n" "$description" | grep -Eq "PartitionCount:[[:space:]]+3([[:space:]]|$)"
'

