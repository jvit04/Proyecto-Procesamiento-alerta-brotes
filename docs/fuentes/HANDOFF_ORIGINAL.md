# HANDOFF · proyecto-alerta-brotes (2026-12-12)

## Estado al momento del handoff

Leonor está en la mitad de una sesión de corrección metodológica del proyecto
de alerta temprana de brotes (dengue + leptospirosis) para entregar el lunes
14-dic a la decana. La sesión actual hizo cambios grandes en el código, se
corrió el stack completo (Docker + HDFS + Kafka + Spark), se entrenaron los
dos modelos con la nueva lógica sin fuga, y el dashboard quedó con la vista
correcta para dengue. Queda:

1. **Terminar de cambiar la vista de leptospirosis a "modo predicción"** (ya
   se cambió el código en `export_datos.py` y `plantilla.html`, falta
   regenerar y validar).
2. **Bajar CHIRPS y reentrenar** (código ya existe).

El proyecto vive en:
`C:\Users\LEONOR\Documents\proyecto-alerta-brotes`

Python real (no store stub):
`C:\Users\LEONOR\AppData\Local\Python\bin\python.exe`

## Reglas de Leonor (globales)
- Responder siempre en español.
- NUNCA ejecutar `git add/commit/push/merge/rebase/reset/checkout/switch` ni `gh`.
- Datos simulados jamás van a archivos que se suban; solo en componentes.
- Antes de cambios visuales, explicar qué y por qué.

## Resultados de los modelos (versión sin fuga, ya entrenados)

**Dengue** (RandomForest, umbral 0.25):
- AUC prueba 2025-2026: **0.796**
- Recall: **93.7%** (509/543 brotes atrapados)
- Precisión: 46%, F1: 0.617
- Antes (con fuga): AUC 0.746, Recall 88%

**Leptospirosis** (RandomForest, umbral 0.10):
- AUC prueba: **0.604** (antes era 0.456 ≈ azar)
- Recall: **82%**, F1: 0.626, TP=118 FN=26
- Ahora SÍ tiene poder predictivo modesto pero real.

## Qué se cambió en esta sesión (resumen)

### Datos (data/processed/)
- Canal endémico sin fuga: fijo con 2020-2024; leave-one-out solo dentro
  de train; 2025-2026 se etiqueta contra canal fijo.
  - Archivos: `src/procesamiento/canal_endemico.py`,
    `src/procesamiento/procesar_leptospirosis.py`.
  - Columna nueva `particion` (train/test) en `serie_etiquetada*.csv`.

### Modelos (src/spark/)
- `modelo_dengue.py` y `modelo_leptospirosis.py` reescritos:
  - Ganador RF/GBT y umbral operativo se eligen en VALIDACIÓN (2024).
  - Prueba 2025-2026 se mira una sola vez al final.
  - Exportan `metricas_modelo_dengue.json` y `metricas_modelo_leptospirosis.json`
    a `/processed/` (HDFS) y a `data/processed/` (local).

### Pipeline batch Spark (requisito 4.4)
- `src/spark/pipeline_batch.py` NUEVO: job Spark que lee CSV, integra todo
  (dengue + lepto + clima + agua + densidad), calcula features derivadas y
  escribe `/processed/parquet/feature_store` particionado por anio/se.

### Kafka productores (requisito 4.3)
- Reemplazado el `productor_kafka.py` viejo por DOS productores separados:
  - `src/streaming/productor_casos.py` → tópico `casos-reportados`.
  - `src/streaming/productor_clima.py` → tópico `clima` (lluvia + temp + hum + agua).

### Streaming (requisito 4.4)
- `src/streaming/streaming_riesgo.py` reescrito: consume AMBOS tópicos, hace
  join por (anio, se, provincia), aplica el modelo con el MISMO umbral del
  modelo (leído del JSON), niveles BAJO/MEDIO/ALTO coherentes.

### Dashboard (requisito 4.6)
- `src/streaming/consumidor_alertas.py` NUEVO: suscribe a `alertas-riesgo` y
  escribe atómicamente `dashboard/assets/alertas_live.json`.
- `dashboard/plantilla.html` tiene nueva pastilla "en vivo · SE XX · YYYY"
  en la topbar (gris cuando no hay flujo, verde con dot pulsante cuando hay),
  y un fetch cada 5s a `alertas_live.json` que actualiza RISK.dengue en vivo.
- `dashboard/export_datos.py` emite riesgo por las 24 provincias oficiales
  (las sin dato se omiten → el mapa las pinta gris con tooltip "sin dato").
  **Cambio reciente (pero aún no regenerado)**: lepto también lee ahora de
  `predicciones_leptospirosis` en HDFS (como dengue), ya no de la serie
  etiquetada.
- `dashboard/build_modelo.py` NUEVO: lee `metricas_modelo_*.json` y los
  convierte en `assets/modelo.json`. Sin escribir métricas a mano.

### CHIRPS (preparado pero no ejecutado)
- `src/ingesta/descargar_lluvia_chirps.py` NUEVO: baja CHIRPS por provincia
  vía Earth Engine, agrega a semana ISO, escribe `lluvia_chirps_semanal.csv`.
- `src/procesamiento/integrar_chirps.py` NUEVO: fusiona CHIRPS con el clima;
  CHIRPS queda como lluvia principal, Open-Meteo como respaldo.

### Cobertura y /raw
- `dashboard/export_datos.py` usa las 24 provincias oficiales.
- `docker/preparar_hdfs.ps1` sube una muestra representativa de PDF del MSP
  a `/raw/dengue/<anio>/` y `/raw/leptospirosis/<anio>/` (~10 por año, ~290MB
  total). Esto es nuevo.

### Orquestación
- `docker/iniciar_todo.ps1` reforzado: ahora también corre el pipeline batch,
  exporta features, entrena ambos modelos y regenera el dashboard.
- `docker/demo_tiempo_real.ps1` reforzado: arranca consumer + productores
  separados.

## Estado REAL del sistema (en el momento del handoff)

### Docker: encendido y funcional
```
NAMES          STATUS
spark-worker   Up ~2h
spark-master   Up ~2h
datanode       Up ~10h (healthy)
kafka          Up ~10h
namenode       Up ~10h (healthy)
```
(También hay dos contenedores `recon` y `legacycorp` que no son del proyecto;
ignorar.)

### HDFS
- Zonas `/raw`, `/processed`, `/models` existen.
- `/processed` tiene 22 CSV frescos (timestamps 02:53 del 2026-12-13) incluido
  `serie_etiquetada.csv` con la columna `particion`.
- `/raw` tiene ~290 MB de PDF del MSP (muestra por año y enfermedad).
- `/models/dengue_randomforest` y `/models/leptospirosis_randomforest` están
  actualizados con el entrenamiento sin fuga.
- `/processed/predicciones_dengue` y `.../predicciones_leptospirosis` están
  con las predicciones del nuevo modelo.
- `/processed/parquet/feature_store` creado (4711 filas, 23 columnas).
- `/processed/metricas_modelo_dengue` y `.../metricas_modelo_leptospirosis`
  tienen las métricas en JSON.

### data/processed/ (local)
- `metricas_modelo_dengue.json`: dengue AUC 0.796 / Recall 0.937 / F1 0.617.
- `metricas_modelo_leptospirosis.json`: lepto AUC 0.604 / Recall 0.819 / F1 0.626.

### Dashboard
- `dashboard/assets/modelo.json` regenerado con métricas nuevas (ok=true para
  ambas enfermedades).
- `dashboard/assets/riesgo.json` tiene dengue con 22/24 provincias (sin
  CARCHI y TUNGURAHUA que no están en predicciones 2026) y leptospirosis
  todavía basada en la VIGILANCIA vieja (porque export_datos.py se modificó
  pero NO se ha corrido todavía desde el cambio).
- `dashboard/index.html` ya está construido PERO con la vista leptospirosis
  como "vigilancia". Hay que regenerarlo.

## QUE FALTA HACER (en orden)

### Tarea 1 · Terminar cambio de vista lepto a "modo predicción"

El código ya está modificado:
- `dashboard/export_datos.py` (líneas de "RIESGO LEPTOSPIROSIS"): lee
  predicciones del modelo desde HDFS como hace con dengue.
- `dashboard/plantilla.html` (bloque CFG.leptospirosis): cambió de
  "Vigilancia" a "Señal predictiva · Leptospirosis" con alert=.10 y textos
  nuevos.

Solo falta correr la regeneración:

```powershell
cd C:\Users\LEONOR\Documents\proyecto-alerta-brotes
& "C:\Users\LEONOR\AppData\Local\Python\bin\python.exe" dashboard/export_datos.py
```
Debe imprimir algo como "riesgo lepto : N/24 con dato; sin dato: [...]".

```powershell
& "C:\Users\LEONOR\AppData\Local\Python\bin\python.exe" dashboard/build_dashboard.py
```

Luego abrir `dashboard/index.html` en navegador, cambiar al tab
"Leptospirosis" y confirmar que ahora dice "Señal predictiva · Leptospirosis"
y las tarjetas muestran probabilidades del modelo (no vigilancia).

### Tarea 2 · CHIRPS + reentrenar

Primero bajar CHIRPS. Necesita Earth Engine autenticado (Leonor ya lo tiene):

```powershell
cd C:\Users\LEONOR\Documents\proyecto-alerta-brotes
& "C:\Users\LEONOR\AppData\Local\Python\bin\python.exe" src/ingesta/descargar_lluvia_chirps.py
```
Tarda 20-30 min. Si falla por cuota de Earth Engine, es reanudable.

Después integrar al clima:
```powershell
& "C:\Users\LEONOR\AppData\Local\Python\bin\python.exe" src/procesamiento/integrar_chirps.py
```

Resubir el clima actualizado a HDFS:
```bash
MSYS_NO_PATHCONV=1 docker exec namenode hdfs dfs -put -f /data_host/processed/clima_provincias_semanal.csv /processed/
```

Reentrenar ambos modelos (desde Bash de Git):
```bash
MSYS_NO_PATHCONV=1 docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/src/streaming/exportar_features.py
MSYS_NO_PATHCONV=1 docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/src/spark/modelo_dengue.py
MSYS_NO_PATHCONV=1 docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/src/spark/modelo_leptospirosis.py
```

Cada modelo tarda ~15-45 min. Lanzarlos con `run_in_background` y monitorear
con `Monitor` tool sobre el output file del task es más eficiente.

Regenerar dashboard:
```powershell
& "C:\Users\LEONOR\AppData\Local\Python\bin\python.exe" dashboard/export_datos.py
& "C:\Users\LEONOR\AppData\Local\Python\bin\python.exe" dashboard/build_modelo.py
& "C:\Users\LEONOR\AppData\Local\Python\bin\python.exe" dashboard/build_dashboard.py
```

## Notas técnicas importantes

- **Rutas HDFS en Git Bash**: siempre usar `MSYS_NO_PATHCONV=1` antes de
  `docker exec` que pasa rutas Unix (`/processed`, `/raw`), si no Git Bash
  las convierte a `C:/processed/...` y HDFS tira "No FileSystem for scheme C".
- **Python stub vs real**: Microsoft Store deja un `python.exe` en
  `C:\Users\LEONOR\AppData\Local\Microsoft\WindowsApps` que no sirve. Usar
  siempre el de `C:\Users\LEONOR\AppData\Local\Python\bin\python.exe`.
- **No borrar `dashboard/assets/modelo.json`** sin tener los JSON de métricas
  en `data/processed/`. Si se corre `build_modelo.py` sin métricas, escribe
  "no encontrado" y el dashboard muestra en blanco. Tengo un fallback escrito
  a mano como respaldo (no hace falta volver a escribirlo si ya se corrió el
  modelo).
- **Tareas colgadas**: cuando se usa `Bash run_in_background` con un loop de
  `until grep -q ...`, si el grep ya salió antes de que arme, el loop queda
  colgado. Usar `Monitor` con `tail -F | grep` en lugar de `until + sleep`.
- **Modelo tarda mucho**: el Spark worker tiene 2 núcleos / 2 GB. Random
  Forest con 150 árboles y maxDepth 8 sobre 4700 filas tarda ~45 min.

## Archivos importantes (referencia rápida)

- Informe de estado detallado: `ESTADO.md` (ya actualizado con la sección 17).
- README: `README.md` (ya actualizado).
- Instrucciones del examen: `C:\Users\LEONOR\Downloads\InstruccionesExamenProcesamiento.docx`
  (texto extraído en `scratchpad/instrucciones.txt`).
- Pendientes del examen (no se hacen en código, los hace Leonor):
  - Informe APA 15-20 pp.
  - Video ≤10 min.
  - Repositorio GitHub público.

## Resumen para ejecutar YA en la nueva cuenta

1. Primero las regeneraciones del dashboard (tarea 1, 30 segundos).
2. Después CHIRPS (tarea 2, ~45 min bajando + ~90 min entrenando).
3. Validar visualmente abriendo `dashboard/index.html` y revisando ambas
   enfermedades + sección modelo + pastilla "en vivo".
