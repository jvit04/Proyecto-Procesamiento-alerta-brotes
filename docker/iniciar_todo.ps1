# ============================================================================
#  UN SOLO COMANDO: levanta TODO el stack y lo deja listo para usar.
#  (Requisito 4.1: "el repositorio debe permitir levantar todo con un solo comando")
#
#  Uso:
#     powershell -ExecutionPolicy Bypass -File .\docker\iniciar_todo.ps1
#
#  Hace, en orden:
#   1) docker compose up -d --build               (HDFS + Kafka + Spark)
#   2) espera a que HDFS este listo
#   3) crea las zonas /raw /processed /models
#   4) carga CSV procesados y muestra de PDF a /raw
#   5) crea los topicos de Kafka
#   6) guarda los datos en Parquet (particionado anio/semana)
#   7) corre el pipeline batch de Spark (limpieza + integracion)
#   8) exporta features y entrena los modelos (dengue + leptospirosis)
#   9) regenera el dashboard con las ultimas metricas
# ============================================================================
$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $here

Write-Host "`n[1/9] Levantando contenedores (HDFS + Kafka + Spark)..." -ForegroundColor Cyan
docker compose up -d --build

Write-Host "`n[2/9] Esperando a que HDFS este listo..." -ForegroundColor Cyan
$listo = $false
for ($i = 0; $i -lt 30; $i++) {
    $rep = docker exec namenode hdfs dfsadmin -report 2>$null | Select-String "Live datanodes"
    if ($rep -and ($rep -notmatch "\(0\)")) { $listo = $true; break }
    Start-Sleep -Seconds 5
}
if (-not $listo) { Write-Host "  HDFS tardo mas de lo normal; continuo igual..." -ForegroundColor Yellow }
else { Write-Host "  HDFS listo." -ForegroundColor Green }

Write-Host "`n[3/9] Preparando bodega HDFS (zonas, CSV, muestra de PDF)..." -ForegroundColor Cyan
powershell -ExecutionPolicy Bypass -File (Join-Path $here 'preparar_hdfs.ps1')

Write-Host "`n[5/9] Creando topicos de Kafka..." -ForegroundColor Cyan
foreach ($t in @("casos-reportados", "clima", "alertas-riesgo")) {
    docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 `
        --create --if-not-exists --topic $t --partitions 1 --replication-factor 1
}

Write-Host "`n[6/9] Guardando datos en Parquet (particionado anio/semana)..." -ForegroundColor Cyan
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 `
    /app/src/spark/guardar_parquet.py

Write-Host "`n[7/9] Pipeline batch Spark (limpieza + integracion)..." -ForegroundColor Cyan
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 `
    /app/src/spark/pipeline_batch.py

Write-Host "`n[8/9] Exportando features y entrenando modelos (dengue + leptospirosis)..." -ForegroundColor Cyan
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 `
    /app/src/streaming/exportar_features.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 `
    /app/src/spark/modelo_dengue.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 `
    /app/src/spark/modelo_leptospirosis.py

Write-Host "`n[9/9] Regenerando dashboard con metricas frescas..." -ForegroundColor Cyan
# estos tres corren en el host (Python de Windows); si fallan, no bloquea.
try {
    python (Join-Path $here '..\dashboard\export_datos.py')
    python (Join-Path $here '..\dashboard\build_modelo.py')
    python (Join-Path $here '..\dashboard\build_dashboard.py')
} catch {
    Write-Host "  (aviso) no se pudo regenerar dashboard desde Windows: $_" -ForegroundColor Yellow
}

Write-Host "`n==================== TODO LISTO ====================" -ForegroundColor Green
Write-Host "  HDFS  : http://localhost:9870   (Utilities -> Browse the file system)"
Write-Host "  Spark : http://localhost:8080"
Write-Host "  Demo tiempo real:   .\docker\demo_tiempo_real.ps1"
Write-Host "  Dashboard:          dashboard\index.html"
Write-Host "====================================================" -ForegroundColor Green
