# ============================================================================
#  DEMO de la tuberia en TIEMPO REAL (Kafka + Spark Structured Streaming)
#
#  Flujo:
#    productor_casos  -> casos-reportados  --\
#                                              >--> Spark Streaming --> alertas-riesgo
#    productor_clima  -> clima             --/                           |
#                                                                        v
#                                                      consumidor_alertas --> dashboard
#
#  Uso (con el stack ya encendido):
#     cd C:\Users\LEONOR\Documents\proyecto-alerta-brotes\docker
#     powershell -ExecutionPolicy Bypass -File .\demo_tiempo_real.ps1
# ============================================================================

$ErrorActionPreference = "Stop"

Write-Host "`n[1/5] Arrancando Spark Structured Streaming..." -ForegroundColor Cyan
docker exec -d -e HOME=/tmp spark-master bash -c "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /app/src/streaming/streaming_riesgo.py > /tmp/stream.log 2>&1"

Write-Host "   Esperando a que el motor quede listo (1a vez: descarga el conector Kafka)..." -ForegroundColor DarkGray
docker exec spark-master bash -c 'for i in $(seq 1 30); do grep -q ACTIVO /tmp/stream.log 2>/dev/null && { echo "   -> streaming LISTO"; break; }; sleep 5; done'

Write-Host "`n[2/5] Arrancando consumidor de alertas (escribe JSON para el dashboard)..." -ForegroundColor Cyan
docker exec -d spark-master bash -c "python3 /app/src/streaming/consumidor_alertas.py > /tmp/consumer.log 2>&1"
Start-Sleep -Seconds 3

Write-Host "`n[3/5] Lanzando productor de CLIMA (en segundo plano)..." -ForegroundColor Cyan
docker exec -d spark-master bash -c "python3 /app/src/streaming/productor_clima.py --desde 2025 --pausa 0.12 > /tmp/prod_clima.log 2>&1"
Start-Sleep -Seconds 2

Write-Host "`n[4/5] Lanzando productor de CASOS (publica semana a semana)..." -ForegroundColor Cyan
docker exec spark-master python3 /app/src/streaming/productor_casos.py --desde 2025 --pausa 0.12

Write-Host "`n[5/5] Muestra de alertas publicadas en 'alertas-riesgo':" -ForegroundColor Cyan
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic alertas-riesgo --from-beginning --max-messages 10 --timeout-ms 12000

Write-Host "`nDemo terminada. (El stack sigue encendido. Dashboard: dashboard/index.html)" -ForegroundColor Green
Write-Host "Para detener el streaming:" -ForegroundColor DarkGray
Write-Host '  docker exec spark-master bash -c "pgrep -f streaming_riesgo.py | xargs -r kill -9"' -ForegroundColor DarkGray
Write-Host '  docker exec spark-master bash -c "pgrep -f consumidor_alertas.py | xargs -r kill -9"' -ForegroundColor DarkGray
