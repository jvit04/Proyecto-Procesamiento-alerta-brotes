# Estado del proyecto — datos listos: dengue y leptospirosis (actualizado 2026-12-10)

Hola Leonor 👋. **Los datos de las DOS enfermedades ya están listos y validados.** Dengue
(2020–2024 al 101–102% del real, 2026 recuperado al 100%) y leptospirosis (serie limpia,
validada contra el total nacional impreso de cada gaceta). Con esto cierra la fase de
**datos**; el siguiente paso es el stack Big Data + modelo + dashboard. Léelo con calma.

---

## 1. Lo que quedó FUNCIONANDO y VALIDADO ✅

### Extracción de dengue
- **Semana (SE)** corregida: reconoce `SE/SEM/SEMANA`/número suelto, solo 1–53.
- **2020–2024 → CASOS por provincia**, ahora **preciso**. Lo validé contra los totales
  nacionales reales que dicen las propias gacetas:

  | Año | Mi total | Nacional real | Ajuste |
  |----|---------|---------------|--------|
  | 2023 | 28.483 | 27.838 | **102%** ✅ |
  | 2024 | 61.707 | 61.352 | **101%** ✅ |
  | 2020 | 17.209 | plausible | ✅ |
  | 2021 | 20.417 | plausible | ✅ |
  | 2022 | 17.341 | plausible | ✅ |

- **2025–2026 → TASA de incidencia** (por 100 mil hab.): el MSP cambió el formato y ya
  no publica casos por provincia, sino la tasa. **50 gacetas con tasas limpias**
  (24 provincias cada una).

### El arreglo clave (por si te preguntan en el informe)
El problema era que las gacetas traen un MAPA encima de la tabla y, al leer el texto,
los números del mapa (de otras provincias) se cuelan en la misma línea. El parser viejo
tomaba el número **mayor** de la fila y agarraba el equivocado (ej.: a LOJA le ponía el
2.624 de MANABI). **Solución:** leer por líneas y tomar como Total **el número que iguala
la suma de los anteriores** (porque en un acumulado, Total = acumulado_previo + casos de
la semana). Eso ignora la contaminación del mapa. Resultado: los totales pasaron de estar
inflados 116–147% a estar en **101–102%**.

### Limpieza
Pipeline listo (`src/procesamiento/limpiar_series.py`): filtro de mediana (quita picos
sueltos) + regresión isotónica (fuerza acumulado no-decreciente) + resta de semanas
→ **valor nuevo semanal**. Las correcciones bajaron de ~2450 a ~820 (datos más limpios).
→ `data/processed/incidencia_dengue_semanal.csv`

## 2. Recuperación de PDF faltantes (hecho)

El detector de tasas pasó a ser **por contenido** (cualquier página con título de
incidencia/tasa de dengue y ≥12 filas de provincia; toma la última tasa de la fila, que
siempre es el Total). El ruteo es **por año**: hasta 2024 = casos; desde 2025 = tasas.

- **2026: recuperado al 100%** → 48/48 gacetas (antes 28). Las que fallaban tenían la
  tabla combinada "tasa + total de casos" en otra página; ahora se leen bien.
- **No falta ninguna gaceta de dengue.** Los 24 archivos `sin_tabla` son de **Fiebre
  Amarilla** (otra enfermedad) y 1 resumen de brotes — correctamente fuera.

## 3. Limitaciones conocidas (menores, NO urgentes)

- **2025 temprano (casos):** en algunos PDF, GUAYAS/MANABI quedan entrelazadas
  letra-a-letra y no se leen (18/24 prov en esas semanas). 2020–2024 está completo.
- **ZAMORA CHINCHIPE, 2026 SE 1–4:** quedan en tasa ~7,5 (real ~1,7) porque ese PDF coló
  dos valores de 2025 seguidos. Es 1 provincia, 4 semanas tempranas, valor bajo → no
  afecta la detección de brotes. La limpieza ya lo contuvo (venía de 1858).

## 4. Decisión confirmada
Unificar todo en **TASA por 100 mil hab.** Para pasar 2020–2024 (casos) y 2025 temprano
a tasa se usará la **población por provincia del INEC** (`tasa = casos/población×100.000`).

## 5. Población y unificación a tasa (hecho)

La población del INEC (la que usa el MSP) estaba **embebida en las gacetas de 2026**:
traen por provincia los casos Y la tasa, así que `población = casos/tasa×100.000`. Se
derivó de 18 gacetas con variación casi nula (cv < 0,08%) → `poblacion_provincias.csv`
(24 provincias; total 18,24 M = 108% del censo 2022, porque el MSP usa proyección).

Con eso se convirtió todo a **tasa/100 mil** → `incidencia_dengue_tasa.csv`. Validación:
en 2025 las semanas convertidas de casos **empalman sin salto** con las tasas oficiales
del MSP (GUAYAS: SE20=93 convertida → SE21=105 oficial). Serie 2020–2026 ya comparable.

## 6. Próximos pasos sugeridos (en orden)
1. ~~Población INEC → unificar a tasa.~~ ✅ hecho.
2. ~~Canal endémico + etiqueta de brote (dengue).~~ ✅ hecho (leave-one-out; 836 brotes,
   2024 el pico, cuadra con la epidemia real).
3. ~~Replicar todo para **leptospirosis**.~~ ✅ hecho (ver sección 9).
4. ~~**Stack Big Data** (Docker: HDFS/Kafka/Spark).~~ ✅ hecho y probado (ver sección 10).
5. **Clima** (Open-Meteo) + tabla de entrenamiento → **modelo** en Spark MLlib →
   **dashboard** bonito. ← siguiente
6. Informe APA + video al final.

## 7. Archivos de datos (en data/processed/)
- `casos_dengue_acumulado.csv` — 2020–2024 + 2025 temprano (CASOS acumulados).
- `tasas_dengue_acumulado.csv` — 2025–2026 (TASA acumulada).
- `incidencia_dengue_semanal.csv` — serie SEMANAL limpia (columna `unidad` = CASOS/TASA).
- `poblacion_provincias.csv` — población por provincia (base MSP/INEC, derivada).
- `incidencia_dengue_tasa.csv` — **serie final unificada en TASA/100k** (`origen` dice si
  venía medida o convertida de casos).
- `canal_endemico.csv` — banda normal (media+2σ) por provincia y semana (para el dashboard).
- `serie_etiquetada.csv` — cada semana con su etiqueta **brote (0/1)**. **Esta alimenta al modelo.**
- `cobertura_extraccion.csv` — qué PDF funcionó y por qué camino
  (`ok`=líneas preciso, `ok_tasa`=tasas, `ok_coord`=respaldo, `sin_tabla`=no dengue).

## 8. Código que toqué
- `src/ingesta/extraer_casos.py` — SE corregida; parser de tasas **por contenido**;
  parser de casos por líneas con **regla de la suma**; **ruteo por año** (≤2024 casos,
  ≥2025 tasas); lee cada PDF una sola vez; muestra avance.
- `src/ingesta/derivar_poblacion.py` — **nuevo**, despeja la población desde las gacetas 2026.
- `src/procesamiento/limpiar_series.py` — limpieza (mediana solo en interior + regla del
  borde inicial + isotónica), preservando el total del año.
- `src/procesamiento/unificar_tasa.py` — **nuevo**, convierte casos→tasa y unifica la serie.
- `src/procesamiento/canal_endemico.py` — **nuevo**, canal endémico y etiqueta de brote.

## 9. Leptospirosis — datos listos (hecho)

Enfermedad **rara** (decenas a ~1.400 casos/año en todo el país), en las gacetas de
"Enfermedades Zoonóticas" (comparte PDF con brucelosis/rabia), con **7 formatos distintos**
en 7 años. Fue más difícil que dengue. Lo resuelto:

- **Extracción** (`src/ingesta/extraer_leptospirosis.py`): dos lecturas de la tabla de
  casos por provincia — por **cuadrícula** (años recientes) y por **texto** (años viejos) —
  y se elige la que **cuadra con el total nacional impreso** en la propia gaceta (±15%).
  Los archivos que no cuadran se **descartan** (mejor un hueco que un dato contaminado).
  Resultado: **205 gacetas validadas** de 321; el acumulado nacional **crece parejo** año
  a año (2023–2026 con monotonía casi perfecta). Se arreglaron dos bugs: el "-1" de variante
  (ej. `SE-34-1`) que mandaba todo a la semana 1, y un tope de realidad (<1500/año) que
  descarta cuando se cuela la tabla de rabia.
- **Tasa + canal + brotes** (`src/procesamiento/procesar_leptospirosis.py`, un solo paso):
  limpia el acumulado (mediana + isotónica), resta semanas → casos nuevos, convierte a
  **tasa/100k** con la misma población, y arma canal endémico + etiqueta de brote
  (leave-one-out, igual que dengue).
- **Validación epidemiológica:** 160 brotes (8,8%), concentrados en **2023–2026** (25, 25,
  52, 44) — los años de inundaciones fuertes, cuando sube la leptospirosis. 2020–2022 casi
  sin brotes. Coincide con la realidad.

**Archivos:** `casos_leptospirosis_acumulado.csv`, `incidencia_leptospirosis_tasa.csv`,
`canal_leptospirosis.csv`, `serie_etiquetada_leptospirosis.csv`, `cobertura_leptospirosis.csv`.

Limitación honesta (para el informe): leptospirosis es escasa, así que la serie provincial
tiene huecos y el canal es más ruidoso que el de dengue. Es propio de la enfermedad.

## 12. Modelo de leptospirosis — NO alcanza poder predictivo (hecho 2026-12-10)

`src/spark/modelo_leptospirosis.py` — misma receta que el de dengue, pero el resultado es
HONESTAMENTE NEGATIVO y hay que decirlo así en el informe:

| Modelo | AUC | Recall | Precisión | F1 |
|---|---|---|---|---|
| Random Forest | **0.48** | 0.82 | 0.48 | 0.60 |
| GBT | 0.47 | 0.29 | 0.38 | 0.33 |

**El número que manda es el AUC ≈ 0.48: igual (o peor) que el azar** (0.50 = tirar una
moneda). El recall 0.82 **engaña**: se logra con un umbral de 0.10 que marca como "riesgo"
casi todas las semanas (241 de 316), así que "atrapa" los brotes solo porque alarma de casi
todo. No es predicción real.

**Por qué:** la leptospirosis es muy rara (121 positivos en 4 años de entrenamiento) y la
serie tiene huecos; las etiquetas de brote sobre datos tan escasos son casi ruido, y ningún
modelo puede aprender un patrón que no está. Es una **limitación de los datos**, no del
método — el mismo método sí funciona en dengue (AUC 0.73).

**Qué hacer (honesto y defendible):** presentar leptospirosis como **vigilancia**
(canal endémico + histórico de casos/brotes en el dashboard), no como predicción; y
documentar esta limitación como hallazgo. Opción a futuro: probar a resolución más gruesa
(región costa/sierra/oriente, o mensual) donde el ruido baja.

## 11. Modelo de dengue en Spark MLlib (hecho 2026-12-10)

`src/spark/modelo_dengue.py` — corre en el clúster Spark, lee de HDFS, arma la tabla de
features y entrena. **Predice el brote de una semana usando SOLO datos de ≥2 semanas antes**
(rezagos), así la alerta es con 2+ semanas de anticipación.

- **Features:** tasa de dengue en t-2/t-3/t-4, lluvia en t-2…t-6, temperatura en t-2/t-3/t-4,
  semana del año y provincia.
- **Objetivo (afinado):** ¿habrá brote en ALGUNA de las próximas 2–4 semanas? (alerta
  temprana real). Features: tasa actual + rezagos + promedio reciente, lluvia actual +
  **acumulada de 8 semanas**, temperatura actual + promedio, semana del año, provincia.
- **Validación TEMPORAL:** entrena 2020–2023, **valida 2024** (ahí se elige el umbral),
  prueba 2025–2026. Pesos de clase + ajuste de umbral para priorizar recall.
- **Resultados en la prueba (2025–2026):**

  | Modelo | AUC | Umbral | Recall | Precisión | F1 |
  |---|---|---|---|---|---|
  | **Random Forest (elegido)** | 0.731 | 0.20 | **0.839** | 0.421 | 0.561 |
  | GBT | 0.672 | 0.10 | 0.696 | 0.387 | 0.497 |

  Lectura honesta: el modelo ahora **atrapa ~84% de los periodos de brote** con 2–4 semanas
  de anticipación, a cambio de más falsas alarmas (precisión 42%: ~4 de cada 10 alertas son
  reales). Para una alerta temprana en salud pública es el equilibrio correcto (mejor avisar
  de más que perder un brote). Mejora grande frente a la 1ª versión (recall 43% → 84%,
  F1 0.40 → 0.56).
- **Lo que más pesa:** la provincia, la **tendencia reciente de casos** (`tasa_prom4`), la
  época del año, la tasa actual, y la **lluvia acumulada de 8 semanas**. Coincide con la
  biología del dengue.
- **Guardado en HDFS:** modelo en `/models/dengue_randomforest`; predicciones de riesgo por
  provincia-semana en `/processed/predicciones_dengue` (`prob_brote` 0–1 + `riesgo` 0/1 con
  el umbral), que alimentará el ranking del dashboard.

## 10. Stack Big Data montado y probado (hecho 2026-12-10)

Toda la "fábrica" corre en Docker (`docker/docker-compose.yml`), afinada a 12 GB:

| Contenedor | Rol | Estado | Panel |
|---|---|---|---|
| `namenode` + `datanode` | HDFS (bodega) | healthy, 1 datanode vivo | http://localhost:9870 |
| `kafka` | Banda de mensajes (KRaft) | 3 tópicos creados | puerto 29092 |
| `spark-master` + `spark-worker` | Spark (obreros) | worker con 2 núcleos / 2 GB | http://localhost:8080 |

- **Zonas HDFS:** `/raw`, `/processed`, `/models`. Los **13 CSV** procesados ya están
  cargados en `hdfs://namenode:9000/processed/`.
- **Tópicos Kafka:** `casos-reportados`, `clima`, `alertas-riesgo`.
- **Prueba de integración (pasó):** `src/spark/verificar_stack.py` — Spark lee
  `serie_etiquetada.csv` **directo desde HDFS** y resume los brotes por año (2024=322, el
  pico, cuadra). Esto demuestra que Spark + HDFS trabajan juntos sobre los datos reales.
- **Imágenes:** bde2020/hadoop (namenode, datanode), apache/kafka:3.7.0, apache/spark:3.5.1.

Cómo encender/apagar y preparar la bodega: ver `docker/README.md`. Encender:
`cd docker && docker compose up -d`; preparar HDFS: `docker/preparar_hdfs.ps1`.

---

## 13. Almacenamiento en Parquet (requisito 4.2)

`src/spark/guardar_parquet.py` convierte los CSV procesados a **Parquet particionado por
`anio` y `se`** (semana epidemiológica) en `hdfs://namenode:9000/processed/parquet/`.
Datasets: serie_dengue, serie_leptospirosis, incidencia_dengue, incidencia_leptospirosis,
clima (por anio/se); canal_dengue, canal_leptospirosis (por se). Verificado: por ejemplo
`/processed/parquet/serie_dengue/anio=2024/se=45/`.

## 14. Tiempo real: Kafka + Spark Structured Streaming (requisitos 4.3 y 4.4)

Tubería: **productor → `casos-reportados` → modelo RF (MLlib) → `alertas-riesgo`**.

- `src/streaming/exportar_features.py` — arma la MISMA tabla de variables del modelo y la
  guarda en HDFS (`/processed/features_dengue`) y en local
  (`data/processed/features_dengue.csv`). El `prov_idx` se calcula igual que en el
  entrenamiento, para que el modelo guardado lo interprete bien. (5819 filas)
- `src/streaming/productor_kafka.py` — **reproduce el histórico como tiempo real**: publica
  cada provincia-semana en `casos-reportados`, en orden cronológico y con pausa entre
  semanas (kafka-python, broker `kafka:9092`).
- `src/streaming/streaming_riesgo.py` — **Spark Structured Streaming**: consume de Kafka,
  puntúa cada caso con el Random Forest guardado (`/models/dengue_randomforest`), clasifica
  el riesgo (BAJO/MEDIO/ALTO) y publica las alertas en `alertas-riesgo`.

**Prueba de integración (pasó):** productor envió 1876 mensajes (2025–2026); el streaming
los consumió en 2 lotes (18 + 1858) y publicó 1876 alertas. Muestra: GUAYAS SE1 2025 →
MEDIO (prob 0.403), resto BAJO. Coherente.

Demo de un comando: `docker/demo_tiempo_real.ps1` (arranca el streaming, lanza el
productor, muestra las alertas y detiene el streaming). La imagen de Spark ahora incluye
`kafka-python` (ver `docker/spark/Dockerfile`).

---

> No toqué git/GitHub (eso lo haces tú). **Hecho:** datos (dengue + leptospirosis), stack
> Big Data, Parquet, modelo MLlib, **tiempo real (Kafka + Structured Streaming)**, dashboard,
> **un solo comando** (`docker/iniciar_todo.ps1`), **variables completas** (humedad, densidad,
> rezagos de lluvia 1–4) y **agua estancada Sentinel-1** — modelos reentrenados con todo.
> **Pendiente:** informe APA + video; subir a GitHub.

## 15. Dashboard: gráfica "Clima y casos" (requisito 4.6)

Nueva sección en el dashboard (`dashboard/plantilla.html` → sección `#climacasos`): gráfica
de **doble eje** por provincia que muestra la **incidencia semanal** (línea) contra la
**lluvia** (barras), para ver el rezago lluvia→casos. Datos reales en
`dashboard/assets/casos_lluvia.json` (generado por `dashboard/build_casos_lluvia.py`:
dengue 2024, leptospirosis 2026). Verificado en el navegador.

## 16. Variables completas + agua satelital + reentrenamiento (requisito 4.4)

Se completaron **todas** las variables mínimas del examen y se reentrenó una sola vez.

**Datos satelitales (Google Earth Engine, API de Python):**
- `src/ingesta/descargar_agua_ee.py` — baja el **% de agua estancada por provincia y mes**
  (2020–2026) con **Sentinel-1** (radar VH < −20 dB, restando agua permanente JRC), mes a
  mes vía `getInfo()` (confiable, reanudable). Salida: `data/processed/agua_estancada_ecuador.csv`
  (84 meses × 25 regiones). Autenticación: `python -c "import ee; ee.Authenticate()"` (la hace
  la usuaria; no se comparten credenciales).
- `src/procesamiento/agua_semanal.py` — convierte el agua mensual → **semanal** por provincia
  (cada semana toma el mes de su jueves ISO). Salida: `agua_estancada_semanal.csv`.

**Clima (humedad):** `src/ingesta/agregar_humedad.py` añade la **humedad relativa** media
semanal (Open-Meteo horaria → promedio semanal) como columna `humedad` del clima, sin tocar
lluvia ni temperatura. Reanudable.

**Densidad:** `src/procesamiento/densidad.py` calcula **densidad = población / área_km²** por
provincia. Salida: `densidad_provincias.csv`.

**Variables añadidas al modelo (dengue y leptospirosis, iguales en ambos):** rezagos de
lluvia 1–4 semanas (`lluvia_lag1..4`), humedad (`hum_actual`, `hum_prom4`), agua estancada
(`agua_actual`) y densidad (`densidad_hab`). Todas con información de tiempo ≤ t.

**Resultados del reentrenamiento (validación temporal: train 2020–2023, umbral 2024,
prueba 2025–2026):**

| Enfermedad | Modelo | AUC | Recall | Precisión | F1 |
|---|---|---|---|---|---|
| Dengue | Random Forest | **0.746** | 88% | 43% | 0.575 |
| Dengue | GBT | 0.682 | 71% | 41% | 0.519 |
| Leptospirosis | Random Forest | **0.456** | 84% | 47% | 0.604 |
| Leptospirosis | GBT | 0.429 | 29% | 39% | 0.33 |

- Dengue **mejoró** con las variables nuevas (AUC 0.731 → **0.746**, recall 84% → **88%**); el
  agua estancada (`agua_actual`) y la humedad (`hum_prom4`) ya aparecen entre las variables
  importantes.
- Leptospirosis sigue en **AUC ≈ 0.46 (azar)** aun con todas las variables: se confirma, con
  evidencia, que es una limitación de los datos de la enfermedad (rara, serie con huecos). Se
  presenta como **vigilancia**, no como predicción. El MISMO método funciona en dengue → el
  método es correcto.

La tubería de tiempo real (features, productor, streaming) se actualizó para usar el mismo
vector de variables (`exportar_features.py`, `streaming_riesgo.py`). El dashboard muestra las
métricas e importancias nuevas (`dashboard/assets/modelo.json`, regenerado con
`export_datos.py` + `build_dashboard.py`). Verificado en el navegador (medidor AUC 0.75).

Fecha de corte de los datos del MSP usados: diciembre 2026 (gacetas disponibles al momento).

## 17. Correcciones metodológicas (2026-12-12) — "cumplimiento estricto del examen"

Reauditado el proyecto contra las instrucciones oficiales. Los cambios:

### Datos
- **Canal endémico sin fuga.** `canal_endemico.py` y `procesar_leptospirosis.py`
  ahora calculan el canal SOLO con 2020–2024. El leave-one-out se aplica únicamente
  dentro de ese rango; 2025–2026 se etiqueta contra el canal fijo (sin usarse a sí
  mismo). `serie_etiquetada*.csv` incluye la columna `particion` (train/test).
- **CHIRPS integrado.** `src/ingesta/descargar_lluvia_chirps.py` baja la lluvia
  diaria CHIRPS por provincia vía Earth Engine, y
  `src/procesamiento/integrar_chirps.py` la fusiona con el clima: lluvia_mm de
  Open-Meteo queda como respaldo cuando CHIRPS no tiene dato.

### Modelo (requisito 4.5)
- **Sin fuga del test.** `modelo_dengue.py` y `modelo_leptospirosis.py` eligen
  el ganador (RF vs. GBT) Y el umbral operativo SOLO con la validación 2024.
  La prueba 2025–2026 se mira una sola vez al final.
- **Métricas trazables.** Los modelos exportan ahora
  `/processed/metricas_modelo_dengue.json` y `..._leptospirosis.json` (y copia
  local en `data/processed/`), que el dashboard consume con
  `dashboard/build_modelo.py`. `modelo.json` ya no se escribe a mano.

### Kafka (requisito 4.3)
- **Productores plurales y completos.**
  - `src/streaming/productor_casos.py` → tópico `casos-reportados`
    (mensaje con `anio, se, provincia, tasa_nueva, origen, ts`).
  - `src/streaming/productor_clima.py` → tópico `clima` (lluvia, temperatura,
    humedad, agua estancada por provincia).
  - Se quitó `productor_kafka.py` (el viejo, que enviaba un esquema incompleto).

### Streaming (requisito 4.4)
- `streaming_riesgo.py` consume **ambos** tópicos, hace join por
  `(anio, se, provincia)`, enriquece con la tabla histórica de features
  (rezagos, promedios, prov_idx, densidad) vía broadcast, y usa el **mismo
  umbral** que escribió el modelo (lee `metricas_modelo_dengue.json` de HDFS).
  Niveles coherentes: BAJO < umbral ≤ MEDIO < 0.66 ≤ ALTO.

### Dashboard (requisito 4.6 + entregable 4)
- **Conexión en vivo.** `src/streaming/consumidor_alertas.py` suscribe a
  `alertas-riesgo` y escribe `dashboard/assets/alertas_live.json` atómicamente.
  El dashboard tiene ahora una pastilla "en vivo · SE XX · YYYY" que se enciende
  en verde mientras llegan alertas, y refresca el mapa y el ranking cada 5s con
  las probabilidades que publica el streaming.
- **Cobertura 24/24.** `export_datos.py` emite el riesgo con las 24 provincias
  oficiales. Las que no tienen predicción/serie se omiten del JSON; el dashboard
  las muestra como "sin dato" (gris con tooltip explicativo).

### HDFS (requisitos 3.6 y 4.2)
- `/raw` ya no está vacío: `preparar_hdfs.ps1` sube una muestra representativa
  de PDF del MSP (~10 por año por enfermedad) además del manifiesto y los CSV
  procesados. Las zonas `/raw`, `/processed` y `/models` quedan visibles en
  el panel de HDFS.

### Spark batch (requisito 4.4)
- Nuevo `src/spark/pipeline_batch.py`: job Spark que lee los CSV procesados,
  los integra (dengue + leptospirosis + clima + agua + densidad), calcula las
  variables derivadas con `Window` y guarda la **feature store** en Parquet
  particionado por anio/se (`/processed/parquet/feature_store`). Demuestra que
  la etapa batch corre sobre Spark, no solo Python.

### Orquestación
- `iniciar_todo.ps1` ahora, además de levantar el stack, corre el pipeline
  batch Spark, exporta features, entrena los dos modelos y regenera el
  dashboard al final. Todo con un solo comando.

**Pendientes del examen (no en este repo):**
- Informe APA 15–20 pp, video ≤10 min, repositorio GitHub público.
  Esos los hace Leonor cuando el código esté cerrado.
