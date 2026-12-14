# VISIO — Infraestructura Big Data

Esta guía describe la infraestructura definida en `docker/docker-compose.yml`. Los comandos se ejecutan desde la raíz del repositorio, salvo indicación contraria.

## Servicios

| Contenedor | Tecnología y función | Puerto publicado | Límite RAM |
|---|---|---|---:|
| `namenode` | Hadoop HDFS 3.2.1: metadatos | 9870, 9000 | 1 GB |
| `datanode` | Hadoop HDFS 3.2.1: bloques | — | 1 GB |
| `kafka` | Kafka 3.7.0, modo KRaft | 29092 | 1 GB |
| `spark-master` | Spark 3.5.1: coordinación | 8080, 7077 | 1 GB |
| `spark-worker` | Spark 3.5.1: ejecución | — | 3 GB |

Spark utiliza una imagen construida localmente, `alerta-brotes-spark:3.5.1`. El worker anuncia 2 GB de memoria y 2 núcleos. Los límites de contenedor suman 7 GB y no equivalen al consumo efectivo. El script V3 solicita 512 MB para el driver, 512 MB para el executor y un núcleo de ejecución.

Kafka funciona sin ZooKeeper. Los clientes del host utilizan `localhost:29092`; los servicios internos, `kafka:9092`.

## Inicio recomendado

Con Docker activo, Python 3, Bash y curl disponibles:

```bash
bash docker/iniciar_visio.sh
```

El script automatiza el arranque, preparación de tópicos Kafka, carga y procesamiento de datos, entrenamiento V3 cuando faltan los resultados esperados, exportación de métricas y series, streaming, consumidor y servidor web. Mantener la terminal abierta durante la ejecución.

Para preparar únicamente infraestructura, datos y modelos:

```bash
bash docker/iniciar_visio.sh --preparar
```

La primera ejecución necesita descargar imágenes y dependencias y puede tardar considerablemente más que un reinicio. El flujo automatizado se ha utilizado en Fedora; no se certifica una instalación limpia multiplataforma.

## Operación manual y diagnóstico

Arrancar únicamente los contenedores (no equivale a iniciar VISIO completo):

```bash
docker compose -f docker/docker-compose.yml up -d --build
```

Consultar estado y consumo:

```bash
docker compose -f docker/docker-compose.yml ps
docker stats --no-stream
```

Comprobar HDFS y Spark:

```bash
docker exec namenode hdfs dfsadmin -report
docker exec namenode hdfs dfs -ls /
curl -fsS http://localhost:8080/json/
```

Listar tópicos Kafka:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Los scripts `preparar_hdfs.sh` y `preparar_hdfs.ps1` corresponden a procedimientos de preparación manual anteriores. Para el flujo V3 completo se recomienda el script automatizado. El script `preparar_kafka.sh` se invoca desde este último.

## Almacenamiento

- `/raw`: gacetas originales, cuando están disponibles localmente.
- `/processed/v2/csv` y `/processed/v2/parquet`: datos V2.
- `/processed/v3/csv`, `/processed/v3/parquet` y `/processed/v3/features`: datos y características V3.
- `/models/v3`: modelos y métricas por enfermedad.

Los volúmenes nombrados `hdfs_namenode` y `hdfs_datanode` conservan los datos HDFS. Kafka no tiene un volumen persistente explícito en el Compose actual: no debe asumirse que sus eventos sobreviven a la eliminación o recreación del contenedor.

## Interfaces y logs

- HDFS: http://localhost:9870
- Spark Master: http://localhost:8080
- VISIO: http://127.0.0.1:8000

Durante la ejecución completa:

```bash
tail -f docs/logs/streaming-riesgo-v3.log
```

En otra terminal:

```bash
tail -f docs/logs/consumidor-v3.log
```

El registro HTTP se encuentra en `docs/logs/dashboard-v3.log`. Los logs de aplicación se excluyen de Git.

## Detener y reanudar

Pulsar Ctrl+C en la terminal del script de inicio para detener los procesos de aplicación. Esto no apaga Docker. Después, para detener los contenedores conservándolos:

```bash
docker compose -f docker/docker-compose.yml stop
```

Para reanudar el sistema completo:

```bash
bash docker/iniciar_visio.sh
```

Evitar `docker compose down -v`, que elimina los volúmenes HDFS. No eliminar checkpoints ni tópicos como parte de un reinicio normal. La eliminación o recreación de contenedores puede afectar al estado de Kafka.

## Seguridad y alcance

Configuración destinada a demostraciones académicas locales. Los puertos publicados por Compose pueden quedar accesibles desde otras interfaces del host; Kafka utiliza PLAINTEXT. No exponer estos servicios directamente a Internet ni utilizar esta configuración como despliegue de producción.

Volver al [README principal](../README.md).
