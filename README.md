# Vigía — Sistema de alerta temprana de brotes (dengue y leptospirosis)

Predice el **riesgo de brote por provincia** en Ecuador con 2 a 4 semanas de
anticipación, usando datos reales del MSP, INEC, Open-Meteo, CHIRPS y
Sentinel-1 procesados con un stack Big Data (HDFS + Kafka + Spark + Spark
MLlib) sobre Docker, con un pipeline Kafka→Spark Streaming→Dashboard en
vivo.

---

## 🚀 Opción 1 — Solo VER el dashboard (lo más fácil, sin instalar nada)

El dashboard ya está generado y funciona **sin internet ni instalación**.

1. Entra a la carpeta `dashboard/`.
2. Doble clic en **`index.html`** → se abre en el navegador (Chrome recomendado).
3. Para la **app ciudadana** (versión celular): abre **`ciudadano.html`**.

Cuando el streaming está corriendo (ver opción 2), la pastilla "en vivo" de la
cabecera se enciende en verde y el mapa actualiza probabilidades cada 5 s.

---

## ⚙️ Opción 2 — Correr el SISTEMA COMPLETO (Big Data)

Necesitas:
- **Docker Desktop** (encendido, con ~8 GB de RAM asignados).
- **Python 3** con `pdfplumber` (`pip install pdfplumber`).

### ⭐ Un solo comando (recomendado)
Abre **Docker Desktop** y espera a que diga *Running*. Luego, desde la raíz:
```powershell
powershell -ExecutionPolicy Bypass -File docker/iniciar_todo.ps1
```
Eso levanta contenedores, prepara HDFS (zonas `/raw /processed /models`),
carga CSV procesados y una muestra representativa de PDF crudos, crea los
tópicos Kafka, guarda todo en Parquet particionado por año/semana, corre el
**pipeline batch Spark** de limpieza/integración, exporta las features,
entrena los dos modelos (RandomForest y GBT) para dengue y leptospirosis,
escribe `metricas_modelo_*.json` con las cifras de validación, y regenera
el dashboard.

### Ver la tubería en TIEMPO REAL (Kafka → Spark Streaming → dashboard)
```powershell
powershell -ExecutionPolicy Bypass -File docker/demo_tiempo_real.ps1
```
Arranca el Spark Structured Streaming, un consumidor que escribe el JSON
"en vivo" para el dashboard, y los dos productores (casos del MSP y clima
de Open-Meteo/CHIRPS). Abre `dashboard/index.html` en paralelo para verlo.

### Entrenar modelos sueltos
```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/src/spark/modelo_dengue.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/src/spark/modelo_leptospirosis.py
```

### Paneles para ver el stack funcionando
- Bodega HDFS: http://localhost:9870
- Spark: http://localhost:8080

### Reconstruir el dashboard con datos nuevos
```powershell
python dashboard/export_datos.py
python dashboard/build_modelo.py
python dashboard/build_dashboard.py
```

---

## 📁 Estructura
```
dashboard/   El dashboard web + la app ciudadana (index.html, ciudadano.html)
src/         Código Python/Spark:
             - ingesta/      PDF MSP, Open-Meteo, CHIRPS, Sentinel-1
             - procesamiento/ limpieza, canal endémico, integración
             - spark/        pipeline batch, modelos MLlib, Parquet
             - streaming/    productores Kafka, Spark Structured Streaming,
                             consumidor que alimenta el dashboard en vivo
docker/      El stack Big Data (HDFS, Kafka, Spark) en docker-compose
data/        Datos: raw/ (una muestra de PDF) y processed/ (CSV listos)
ESTADO.md    Bitácora detallada del proyecto, paso a paso
```

## 📅 Fecha de corte de los datos
Los datos del MSP usados en este trabajo tienen **fecha de corte diciembre
2026** (última gaceta disponible al momento de la extracción). El MSP
publica cifras preliminares que pueden actualizarse en revisiones
posteriores. El periodo cubierto es **2020 – 2026**: entrenamiento con
2020–2024 (incluye El Niño 2023–24) y prueba temporal con 2025–2026.

## 📄 Sobre los PDF crudos
El repo trae **todas** las PDF del MSP en `data/raw/` para que la ingesta sea
reproducible en local. En HDFS `/raw` se carga solo una **muestra** (~10 por
año y enfermedad) como evidencia del data lake. Para rebajar la extracción
desde cero:
```powershell
python src/ingesta/descargar_gacetas.py
```

## 🛰️ Fuentes satelitales (sección 3.2 del examen)
- **Sentinel-1 SAR** (agua estancada): vía Earth Engine, `src/ingesta/descargar_agua_ee.py`.
- **CHIRPS** (lluvia diaria desde 1981): vía Earth Engine,
  `src/ingesta/descargar_lluvia_chirps.py`. El resultado se integra al clima
  con `src/procesamiento/integrar_chirps.py` (CHIRPS prioritario; Open-Meteo
  queda como respaldo cuando una semana no tiene CHIRPS).

## 🗺️ Cartografía y población (sección 3.4)
- Límites administrativos: **HDX** (ab3c7592-3b0c-41cd-999a-2919a6b243f2) y
  **INEC Geoportal**. El SVG del dashboard se derivó de esas capas.
- Población provincial: derivada de las gacetas 2026 del MSP, que cita a
  INEC, en `data/processed/poblacion_provincias.csv`.

## ℹ️ Nota
En la app ciudadana, el **estado de intervención** (fumigación recomendada /
en proceso / ya fumigada) es **simulado para la demostración** — el MSP no
publica ese dato. El resto (riesgo por provincia) proviene del modelo.
