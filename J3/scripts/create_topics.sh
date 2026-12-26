#!/usr/bin/env bash

set -euo pipefail

echo "Création du topic weather-events..."

docker compose exec -T broker \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --if-not-exists \
  --topic weather-events \
  --partitions 3 \
  --replication-factor 1

echo "Création du topic air-quality-events..."

docker compose exec -T broker \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --if-not-exists \
  --topic air-quality-events \
  --partitions 3 \
  --replication-factor 1

echo "Topics disponibles :"

docker compose exec -T broker \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
