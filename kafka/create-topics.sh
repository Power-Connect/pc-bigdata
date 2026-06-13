#!/bin/bash
# Wait for Kafka to be ready, then create topics
set -e
echo "Waiting for Kafka..."
until kafka-topics --bootstrap-server kafka:29092 --list &>/dev/null; do sleep 3; done
echo "Kafka ready. Creating topics..."

kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists \
  --topic meter.readings.raw --partitions 3 --replication-factor 1 \
  --config retention.ms=604800000  # 7 days

kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists \
  --topic meter.status.raw --partitions 1 --replication-factor 1 \
  --config retention.ms=604800000

echo "Topics created:"
kafka-topics --bootstrap-server kafka:29092 --list
