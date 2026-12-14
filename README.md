# Vigía — Sistema de alerta temprana de brotes (dengue y leptospirosis)

Predice el **riesgo de brote por provincia** en Ecuador con 2 a 4 semanas de
anticipación, usando datos reales del MSP, INEC y Open-Meteo, procesados con un
stack Big Data (HDFS + Kafka + Spark + Spark MLlib) sobre Docker.

---

## 🚀 Opción 1 — Solo VER el dashboard (lo más fácil, sin instalar nada)

El dashboard ya está generado y funciona **sin internet ni instalación**.

1. Entra a la carpeta `dashboard/`.
2. Doble clic en **`index.html`** → se abre en el navegador (Chrome recomendado).
3. Para la **app ciudadana** (versión celular): dentro del dashboard usa el enlace
   **“Mantenerse informado”** del menú lateral, o abre directamente
   **`dashboard/app-ciudadana/index.html`**.

Eso es todo para revisar el resultado visual. ✅

---

## ⚙️ Opción 2 — Correr el SISTEMA COMPLETO (Big Data)

Necesitas:
- **Docker Desktop** (encendido, con ~8 GB de RAM asignados).
- **Python 3** con la librería `pdfplumber` (`pip install pdfplumber`).

### Pasos
1. Abre **Docker Desktop** y espera a que diga *Running*.
2. En una terminal, dentro de la carpeta `docker/`:
   ```powershell
   docker compose up -d
   ```
   (La primera vez descarga las imágenes; tarda varios minutos.)
3. Verifica que los 5 contenedores estén arriba:
   ```powershell
   docker compose ps
   ```
   Deben verse: `namenode`, `datanode`, `kafka`, `spark-master`, `spark-worker`.
4. Prepara HDFS y carga los datos (solo la primera vez):
   ```powershell
   powershell -ExecutionPolicy Bypass -File docker/preparar_hdfs.ps1
   ```
5. (Opcional) Entrena los modelos con Spark:
   ```powershell
   docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/src/spark/modelo_dengue.py
   docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/src/spark/modelo_leptospirosis.py
   ```

### Paneles para ver el stack funcionando
- Bodega HDFS: http://localhost:9870
- Spark: http://localhost:8080

### Reconstruir el dashboard con datos nuevos
```powershell
python dashboard/build_dashboard.py
```
Genera `dashboard/index.html` (la app ciudadana vive en `dashboard/app-ciudadana/`
y no se regenera desde este script).

---

## 📁 Estructura
```
dashboard/   El dashboard web (index.html) + la app ciudadana (app-ciudadana/)
src/         Código Python: ingesta (PDF→datos), procesamiento y modelos Spark
docker/      El stack Big Data (HDFS, Kafka, Spark) en docker-compose
data/        Datos procesados (data/processed). Los PDF crudos NO vienen (ver abajo)
ESTADO.md    Bitácora detallada del proyecto, paso a paso
```

## 📄 Sobre los PDF crudos (no incluidos)
Para que el envío sea liviano, **no se incluyen los ~690 PDF del MSP** (pesan ~770 MB).
El proyecto funciona igual porque `data/processed/` ya trae los datos listos.
Si quieres volver a descargarlos y re-ejecutar la extracción:
```powershell
python src/ingesta/descargar_gacetas.py
```

## ℹ️ Nota
En la app ciudadana, el **estado de intervención** (fumigación recomendada / en proceso /
ya fumigada) es **simulado para la demostración** — el MSP no publica ese dato. El resto
(riesgo por provincia) proviene del modelo con datos reales.
# Vedetta-alerta-brotes
