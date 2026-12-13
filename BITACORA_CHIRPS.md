# Bitácora — Integración de CHIRPS y reentrenamiento

## Resumen

Se integró la lluvia satelital **CHIRPS** (vía Google Earth Engine) al clima
semanal por provincia, se regeneró el parquet de features y se reentrenaron los
dos modelos (dengue y leptospirosis). Ambos modelos quedan **dentro del margen
de ±0.05 AUC** respecto a la referencia previa, así que se aceptan los nuevos.

## Cronología (fuso horario del equipo: ECT)

| Paso | Inicio | Fin |
|---|---|---|
| Regeneración de features (`exportar_features.py`) | 2026-12-13 03:10 | 03:11 |
| Reentrenamiento **dengue** (`modelo_dengue.py`) | 2026-12-13 03:12 | 03:49 |
| Reentrenamiento **leptospirosis** (`modelo_leptospirosis.py`) | 2026-12-13 03:49 | 04:16 |
| Regeneración del dashboard | 2026-12-13 04:16 | 04:17 |

## Datos CHIRPS

- Archivo: `data/processed/lluvia_chirps_semanal.csv` — **8 925 filas**
  (provincia × semana epidemiológica, 2020-2026, agregación semanal desde la
  descarga diaria a 0.05° de Google Earth Engine).
- Integración: `data/processed/clima_provincias_semanal.csv` — **8 568 / 8 688**
  filas con lluvia de CHIRPS; el resto (120 filas, 1.4 %) se queda con la
  lluvia de Open-Meteo/ERA5 como respaldo porque CHIRPS no cubrió esas semanas.
- El CSV integrado se volvió a subir a HDFS en `/processed/` antes de regenerar
  el parquet de features.

## Métricas

### Dengue

|        | AUC   | Recall | Precision | F1    | Umbral | Δ AUC |
|--------|-------|--------|-----------|-------|--------|-------|
| Antes  | 0.796 | 0.937  | 0.459     | 0.617 | 0.25   | —     |
| Después| **0.811** | 0.897 | **0.489** | **0.633** | 0.30 | **+0.015** |

- AUC y F1 **mejoraron**; recall bajó 0.04 (sigue en 0.90, muy alto).
- Ganador sigue siendo **RandomForest**; GBT queda en AUC 0.778, recall 0.906.
- El umbral se recalibró automáticamente en validación (2024): subió a 0.30,
  lo que hace el modelo un poco más conservador (menos falsas alarmas).

### Leptospirosis

|        | AUC   | Recall | Precision | F1    | Umbral | Δ AUC |
|--------|-------|--------|-----------|-------|--------|-------|
| Antes  | 0.604 | 0.819  | 0.506     | 0.626 | 0.10   | —     |
| Después| **0.606** | 0.618 | **0.556** | 0.586 | 0.15   | **+0.002** |

- AUC queda **igual** (variación 0.002, dentro del ruido estadístico).
- Precision subió 0.05; recall bajó de 0.82 a 0.62 por el nuevo umbral
  automático (0.15 en lugar de 0.10).
- Sigue presentándose como **vigilancia / predicción tentativa**: la calidad
  de los datos de leptospirosis (enfermedad rara, series con huecos) limita
  el techo del modelo, no la elección del algoritmo.
- Ganador sigue siendo **RandomForest**; GBT en AUC 0.465 (peor que el azar).

## Decisión

Criterio del handoff: **si CUALQUIER modelo cae > 0.05 de AUC, revertir**.
Ambos modelos quedan **dentro** del margen (dengue +0.015, lepto +0.002), así
que **se aceptan los nuevos** y se dejan como la versión de entrega.

## Archivos tocados

- `data/processed/lluvia_chirps_semanal.csv` (CHIRPS semanal, ya existía)
- `data/processed/clima_provincias_semanal.csv` (integrado con CHIRPS)
- HDFS `/processed/clima_provincias_semanal.csv` (resubido)
- HDFS `/processed/features_dengue` (parquet regenerado, 4 711 filas)
- `data/processed/features_dengue.csv`
- `data/processed/metricas_modelo_dengue.json`
- `data/processed/metricas_modelo_leptospirosis.json`
- HDFS `/models/dengue_randomforest` y `/models/leptospirosis_randomforest`
- HDFS `/processed/predicciones_dengue` y `/processed/predicciones_leptospirosis`
- `dashboard/index.html`, `dashboard/ciudadano.html` y los JSON de
  `dashboard/assets/` regenerados.

## Notas

- La variable `lluvia_acum8` aparece entre las 10 más importantes en dengue
  (0.051) y en lepto (0.063), consistente con la hipótesis biológica
  (brotes 2-6 semanas después de lluvias intensas).
- En dengue, la variable satelital `agua_actual` (Sentinel-1) sigue entre las
  12 primeras (0.041), lo que valida incluir esta fuente.
- Script de integración: `src/procesamiento/integrar_chirps.py` (CHIRPS
  prioritario, Open-Meteo como respaldo cuando falta cobertura).
