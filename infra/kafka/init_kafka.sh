#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="kafka:9092"
RAW_TOPIC="${KAFKA_TOPIC_RAW:-weather.current.raw}"
DLQ_TOPIC="${KAFKA_TOPIC_DLQ:-weather.current.dlq}"

echo "[kafka-init] Waiting for Kafka at ${BOOTSTRAP}..."
until /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list >/dev/null 2>&1; do
    sleep 2
done

echo "[kafka-init] Creating topic ${RAW_TOPIC} (3 partitions, 7d retention)..."
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists \
    --topic "${RAW_TOPIC}" \
    --partitions 3 \
    --replication-factor 1 \
    --config retention.ms=604800000

echo "[kafka-init] Creating topic ${DLQ_TOPIC} (1 partition, 14d retention)..."
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists \
    --topic "${DLQ_TOPIC}" \
    --partitions 1 \
    --replication-factor 1 \
    --config retention.ms=1209600000

echo "[kafka-init] Active topics:"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list
