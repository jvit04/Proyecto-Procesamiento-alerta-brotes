# Prepara la bodega HDFS: crea las zonas y carga los datos procesados + una
# muestra representativa de PDF crudos a /raw (requisito 3.6 / 4.2).
# Ejecutar UNA VEZ tras el primer "docker compose up -d".
#   powershell -ExecutionPolicy Bypass -File .\preparar_hdfs.ps1

$ErrorActionPreference = "Stop"

Write-Host "Creando zonas /raw /processed /models en HDFS..." -ForegroundColor Cyan
docker exec namenode hdfs dfs -mkdir -p /raw /raw/dengue /raw/leptospirosis /processed /models

Write-Host "`nCargando CSV de data/processed a /processed ..." -ForegroundColor Cyan
docker exec namenode sh -c "hdfs dfs -put -f /data_host/processed/*.csv /processed/"

Write-Host "`nSubiendo muestra de PDF crudos a /raw (evidencia de ingesta)..." -ForegroundColor Cyan
# ~10 por enfermedad por anio, para que /raw deje de estar vacio sin inundarse.
docker exec namenode sh -c 'for d in dengue leptospirosis; do \
    for y in 2020 2021 2022 2023 2024 2025 2026; do \
        hdfs dfs -mkdir -p /raw/$d/$y; \
        ls /data_host/raw/$d/$y 2>/dev/null | sort | head -10 | while read f; do \
            hdfs dfs -put -f /data_host/raw/$d/$y/"$f" /raw/$d/$y/ 2>/dev/null || true; \
        done; \
    done; \
done; hdfs dfs -put -f /data_host/raw/manifiesto.csv /raw/ 2>/dev/null || true'

Write-Host "`nContenido de /processed:" -ForegroundColor Green
docker exec namenode hdfs dfs -ls /processed | Select-Object -First 25

Write-Host "`nResumen de /raw:" -ForegroundColor Green
docker exec namenode sh -c "hdfs dfs -du -s -h /raw /raw/dengue /raw/leptospirosis"

Write-Host "`nListo. Revisa el panel: http://localhost:9870" -ForegroundColor Green
