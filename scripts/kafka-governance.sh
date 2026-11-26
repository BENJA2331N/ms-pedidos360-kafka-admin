#!/usr/bin/env bash
set -euo pipefail

ACTION="${1:-bootstrap}"
CONTAINER="${KAFKA_CONTAINER:-pedidos360-kafka}"
BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
TOPIC="${2:-pedidos360.ordenes.eventos}"
RETENTION_MS="${3:-604800000}"

case "$ACTION" in
  bootstrap)
    docker exec "$CONTAINER" kafka-topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
      --topic pedidos360.ordenes.eventos --partitions 3 --replication-factor 1 \
      --config retention.ms=604800000 --config cleanup.policy=delete --config min.insync.replicas=1
    docker exec "$CONTAINER" kafka-topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
      --topic pedidos360.ordenes.eventos.DLT --partitions 3 --replication-factor 1 \
      --config retention.ms=1209600000 --config cleanup.policy=delete
    docker exec "$CONTAINER" kafka-topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
      --topic pedidos360.inventario.eventos --partitions 3 --replication-factor 1 \
      --config retention.ms=259200000 --config cleanup.policy=compact,delete
    docker exec "$CONTAINER" kafka-topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
      --topic pedidos360.inventario.eventos.DLT --partitions 3 --replication-factor 1 \
      --config retention.ms=1209600000 --config cleanup.policy=delete
    ;;
  list-topics)
    docker exec "$CONTAINER" kafka-topics --bootstrap-server "$BOOTSTRAP" --list
    ;;
  describe-topics)
    for t in pedidos360.ordenes.eventos pedidos360.inventario.eventos; do
      docker exec "$CONTAINER" kafka-topics --bootstrap-server "$BOOTSTRAP" --describe --topic "$t"
      docker exec "$CONTAINER" kafka-configs --bootstrap-server "$BOOTSTRAP" --entity-type topics --entity-name "$t" --describe
    done
    ;;
  update-retention)
    docker exec "$CONTAINER" kafka-configs --bootstrap-server "$BOOTSTRAP" --entity-type topics \
      --entity-name "$TOPIC" --alter --add-config "retention.ms=$RETENTION_MS"
    ;;
  inspect-groups)
    docker exec "$CONTAINER" kafka-consumer-groups --bootstrap-server "$BOOTSTRAP" --list
    docker exec "$CONTAINER" kafka-consumer-groups --bootstrap-server "$BOOTSTRAP" --all-groups --describe
    ;;
  *)
    echo "Uso: $0 {bootstrap|list-topics|describe-topics|update-retention|inspect-groups}"
    exit 1
    ;;
esac
