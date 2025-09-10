#!/usr/bin/env bash
set -euo pipefail
KAFKA_BROKER="kafka:9092"
topics=("input-xml" "user-tags")
for t in "${topics[@]}"; do
  /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server $KAFKA_BROKER --create --if-not-exists --topic "$t" --partitions 1 --replication-factor 1
done
echo "Topics ensured: ${topics[*]}"
