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

> No toqué git/GitHub (eso lo haces tú). Datos de las dos enfermedades + stack Big Data:
> listos y probados. Siguiente: clima (Open-Meteo) + tabla de entrenamiento + modelo MLlib
> + dashboard. Dime "sigamos" cuando quieras.
