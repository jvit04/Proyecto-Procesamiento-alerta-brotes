# Stack Big Data — cómo encenderlo

La "fábrica de datos" del proyecto, en Docker. Son 5 contenedores:

| Contenedor | Rol | Panel web |
|---|---|---|
| `namenode` | HDFS — jefe de la bodega | http://localhost:9870 |
| `datanode` | HDFS — guarda los datos | — |
| `kafka` | Banda de mensajes en vivo | — (puerto 29092) |
| `spark-master` | Spark — reparte el trabajo | http://localhost:8080 |
| `spark-worker` | Spark — procesa y entrena | — |

## 1. Encender

1. Abre **Docker Desktop** (el icono de la ballena) y espera a que diga *Running*.
2. En la terminal, parada en la carpeta `docker/`:

```powershell
cd C:\Users\LEONOR\Documents\proyecto-alerta-brotes\docker
docker compose up -d
```

La **primera vez** descarga las imágenes (varios minutos, según tu internet). Las
siguientes veces arranca en segundos.

## 2. Ver que todo está arriba

```powershell
docker compose ps
```

Deberías ver los 5 contenedores en estado `running`/`healthy`.

## 3. Preparar la bodega HDFS (crear zonas y cargar los datos)

Una sola vez, después del primer arranque:

```powershell
powershell -ExecutionPolicy Bypass -File .\preparar_hdfs.ps1
```

Esto crea las zonas `/raw`, `/processed`, `/models` y sube los CSV de
`data/processed` a `/processed` dentro de HDFS.

## 4. Paneles para mirar (opcional, bonito para el informe)

- **HDFS:** http://localhost:9870 → pestaña *Utilities → Browse the file system*.
- **Spark:** http://localhost:8080 → ves el master y el worker conectados.

## 5. Apagar

```powershell
docker compose down
```

Los datos de la bodega **no se borran** (quedan en volúmenes). Para borrar también
los datos: `docker compose down -v`.

## Memoria (laptop de 12 GB)

Cada contenedor tiene un límite de RAM (suman ~7 GB). Si Docker Desktop se queda
corto, dale más memoria en *Settings → Resources* (recomendado: 8 GB). Si algún
contenedor se apaga solo, avísame y bajamos los límites.
