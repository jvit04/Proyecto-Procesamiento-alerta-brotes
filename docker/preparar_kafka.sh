
#!/usr/bin/env bash

set -euo pipefail

CONTAINER="kafka"
BOOTSTRAP="kafka:9092"
KAFKA_BIN="/opt/kafka/bin"

PARTITIONS=3
REPLICATION=1

TOPICS=(
    "casos-reportados"
    "clima"
    "alertas-riesgo"
)

echo "========================================"
echo " PROYECTO DE PROCESAMIENTO"
echo " Preparacion de Apache Kafka"
echo "========================================"

echo "[1/4] Verificando disponibilidad de Kafka..."

if ! docker exec "$CONTAINER" \
    "$KAFKA_BIN/kafka-topics.sh" \
    --bootstrap-server "$BOOTSTRAP" \
    --list > /dev/null; then

    echo "ERROR: Kafka no esta disponible."
    exit 1
fi

echo "Kafka disponible."

echo ""
echo "[2/4] Creando topicos..."

for TOPIC in "${TOPICS[@]}"; do

    echo "Procesando topico: $TOPIC"

    docker exec "$CONTAINER" \
        "$KAFKA_BIN/kafka-topics.sh" \
        --bootstrap-server "$BOOTSTRAP" \
        --create \
        --if-not-exists \
        --topic "$TOPIC" \
        --partitions "$PARTITIONS" \
        --replication-factor "$REPLICATION"

done

echo ""
echo "[3/4] Listando topicos disponibles..."

docker exec "$CONTAINER" \
    "$KAFKA_BIN/kafka-topics.sh" \
    --bootstrap-server "$BOOTSTRAP" \
    --list

echo ""
echo "[4/4] Verificando configuracion..."

for TOPIC in "${TOPICS[@]}"; do

    echo ""
    echo "Topico: $TOPIC"

    docker exec "$CONTAINER" \
        "$KAFKA_BIN/kafka-topics.sh" \
        --bootstrap-server "$BOOTSTRAP" \
        --describe \
        --topic "$TOPIC"

done

echo ""
echo "========================================"
echo " Kafka preparado correctamente."
echo "========================================"
