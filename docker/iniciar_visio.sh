#!/usr/bin/env bash
set -Eeuo pipefail
cd "$(dirname "$0")/.."
mkdir -p docs/logs docs/metricas dashboard/assets
command -v docker >/dev/null
command -v python3 >/dev/null
if [[ ! -x .venv/bin/python ]]; then python3 -m venv .venv; fi
.venv/bin/python -c 'import confluent_kafka' 2>/dev/null || .venv/bin/pip install -r requirements.txt
# Arranque de la infraestructura existente; no elimina volúmenes.
docker compose -f docker/docker-compose.yml up -d --build
for i in $(seq 1 90); do
  if docker exec namenode hdfs dfsadmin -safemode get 2>/dev/null | grep -q 'OFF' && docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list >/dev/null 2>&1 && curl -fsS http://localhost:8080/json/ | python3 -c 'import sys,json; assert any(w.get("state")=="ALIVE" for w in json.load(sys.stdin)["workers"])' 2>/dev/null; then break; fi
  if [[ $i == 90 ]]; then echo 'Infraestructura no lista'; exit 1; fi
  sleep 3
done
bash docker/preparar_kafka.sh
spark(){ docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 512m --executor-memory 512m --executor-cores 1 --total-executor-cores 1 "$@"; }
if [[ ! -d data/candidato_v3 ]]; then python3 src/procesamiento/auditar_candidato_v3.py --crear; fi
if ! docker exec namenode hdfs dfs -test -e /processed/v2/parquet/densidad_provincias/_SUCCESS || ! docker exec namenode hdfs dfs -test -e /processed/v2/parquet/agua_estancada_ecuador/_SUCCESS; then
 docker exec namenode hdfs dfs -mkdir -p /processed/v2/csv /processed/v2/parquet
 docker exec namenode sh -c 'hdfs dfs -put -f /data_host/processed_v2/*.csv /processed/v2/csv/'
 spark /app/src/spark/procesamiento_batch_v2.py
fi
if ! docker exec namenode hdfs dfs -test -e /processed/v3/features/entrenamiento/_SUCCESS; then
 docker exec namenode hdfs dfs -mkdir -p /processed/v3/csv /processed/v3/parquet /processed/v3/features /models/v3
 docker exec namenode sh -c 'hdfs dfs -put -f /data_host/candidato_v3/*.csv /processed/v3/csv/'
 spark --py-files /app/src/spark/features_comunes.py /app/src/spark/preparar_entrenamiento_v3.py
fi
for e in dengue leptospirosis; do
 if ! docker exec namenode hdfs dfs -test -e "/models/v3/$e/metricas/_SUCCESS"; then
  spark --py-files /app/src/spark/features_comunes.py /app/src/spark/entrenar_modelos_v3.py --enfermedad "$e"
 fi
 docker exec namenode hdfs dfs -cat "/models/v3/$e/metricas/part-*" > "docs/metricas/${e}_v3.json"
done
python3 - <<'EOF'
import json
from pathlib import Path
out={e:json.loads(Path(f'docs/metricas/{e}_v3.json').read_text()) for e in ('dengue','leptospirosis')}
assert all(m['version_modelo']==3 and m['features_version']==3 for m in out.values())
Path('dashboard/assets/metricas_v3.json').write_text(json.dumps(out,ensure_ascii=False,indent=2))
EOF
python3 dashboard/exportar_series_v3.py
if [[ -d data/raw ]]; then
 docker exec namenode hdfs dfs -mkdir -p /raw
 for d in dengue leptospirosis; do
  if [[ -d data/raw/$d ]] && ! docker exec namenode hdfs dfs -test -e /raw/$d; then docker exec namenode hdfs dfs -put "/data_host/raw/$d" /raw/; fi
 done
 if [[ -f data/raw/manifiesto.csv ]]; then docker exec namenode hdfs dfs -put -f /data_host/raw/manifiesto.csv /raw/; fi
else
 echo 'AVISO: gacetas raw no incluidas; consultar README y manifiesto.'
fi
if [[ ${1:-} == --preparar ]]; then echo 'VISIO V3 preparado'; exit 0; fi
# No iniciar si el puerto web ya está ocupado, evitando servir una versión anterior.
python3 - <<'EOF'
import socket
with socket.socket() as s: s.bind(('127.0.0.1',8000))
EOF
pids=()
cleanup(){ for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done; docker exec spark-master sh -c 'if [ -f /tmp/visio-v3.pid ]; then kill $(cat /tmp/visio-v3.pid) 2>/dev/null || true; rm -f /tmp/visio-v3.pid; fi' >/dev/null 2>&1 || true; }
trap cleanup EXIT
trap 'exit 130' INT TERM
# Un solo proceso de streaming V3 por checkpoint.
docker exec spark-master sh -c 'if [ -f /tmp/visio-v3.pid ] && kill -0 $(cat /tmp/visio-v3.pid) 2>/dev/null; then exit 1; fi; echo $$ >/tmp/visio-v3.pid; exec /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 512m --executor-memory 512m --executor-cores 1 --total-executor-cores 1 --py-files /app/src/spark/features_comunes.py /app/src/spark/streaming_riesgo_v3.py --modo continuo' >docs/logs/streaming-riesgo-v3.log 2>&1 & pids+=($!)
.venv/bin/python src/kafka/consumidor_alertas_v3.py --modo continuo >docs/logs/consumidor-v3.log 2>&1 & pids+=($!)
python3 -m http.server 8000 --bind 127.0.0.1 --directory dashboard >docs/logs/dashboard-v3.log 2>&1 & pids+=($!)
echo 'VISIO V3: http://localhost:8000 | Ctrl+C detiene los procesos de aplicación, no Docker.'
echo 'Publicar datos desde otra terminal con los productores V3.'
wait -n "${pids[@]}"
