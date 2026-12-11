# Prepara la bodega HDFS: crea las zonas y carga los datos procesados.
# Ejecutar UNA VEZ tras el primer "docker compose up -d".
#   powershell -ExecutionPolicy Bypass -File .\preparar_hdfs.ps1

Write-Host "Creando zonas /raw /processed /models en HDFS..." -ForegroundColor Cyan
docker exec namenode hdfs dfs -mkdir -p /raw /processed /models

Write-Host "Cargando los CSV de data/processed a HDFS:/processed ..." -ForegroundColor Cyan
docker exec namenode sh -c "hdfs dfs -put -f /data_host/processed/*.csv /processed/"

Write-Host "`nContenido de /processed en HDFS:" -ForegroundColor Green
docker exec namenode hdfs dfs -ls /processed

Write-Host "`nListo. Revisa tambien el panel: http://localhost:9870" -ForegroundColor Green
