
#!/usr/bin/env bash

set -euo pipefail

echo "========================================"
echo " VEDETTA - Preparacion de HDFS"
echo "========================================"

echo "[1/4] Verificando NameNode..."

if ! docker exec namenode hdfs dfs -ls / > /dev/null; then
    echo "ERROR: HDFS no esta disponible."
    exit 1
fi

echo "[2/4] Creando zonas de almacenamiento..."

docker exec namenode hdfs dfs -mkdir -p \
    /raw \
    /processed \
    /models

echo "[3/4] Cargando archivos CSV..."

docker exec namenode sh -c \
    'hdfs dfs -put -f /data_host/processed/*.csv /processed/'

echo "[4/4] Verificando archivos almacenados..."

docker exec namenode hdfs dfs -ls -h /processed

echo "========================================"
echo " HDFS preparado correctamente."
echo " Panel: http://localhost:9870"
echo "========================================"
