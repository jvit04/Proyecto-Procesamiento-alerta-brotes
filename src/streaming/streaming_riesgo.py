"""
streaming_riesgo.py
===================
Spark STRUCTURED STREAMING (requisito 4.4): consume los tópicos Kafka
'casos-reportados' y 'clima', hace JOIN por (anio, se, provincia), construye
el vector de features EXACTAMENTE igual que el entrenamiento, puntúa con el
Random Forest (MLlib) guardado en HDFS y publica alertas en 'alertas-riesgo'.

El umbral operativo sale del JSON de métricas generado por modelo_dengue.py
(/processed/metricas_modelo_dengue), así se mantienen coherentes modelo,
streaming y dashboard (sin inventar un umbral). Se clasifica:
    BAJO   = prob < umbral
    MEDIO  = umbral <= prob < 0.66
    ALTO   = prob >= 0.66

Para que el streaming pueda calcular rezagos (tasa_lag1/2, prom4, lluvia_lag
y acum8, etc.), se enriquece cada micro-batch con la tabla HISTORICA de
features previas (lee /processed/features_dengue). Asi cada mensaje de la
semana t encuentra sus datos de t-1..t-7 en la historia.

Flujo:  Kafka(casos + clima) -> features -> modelo RF -> Kafka(alertas-riesgo)

Envío:
  docker exec spark-master /opt/spark/bin/spark-submit \\
      --master spark://spark-master:7077 \\
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \\
      /app/src/streaming/streaming_riesgo.py
"""
import glob
import json
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                               DoubleType, IntegerType, LongType)
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import RandomForestClassificationModel
from pyspark.ml.functions import vector_to_array

HDFS = "hdfs://namenode:9000"
BROKER = "kafka:9092"
T_CASOS = "casos-reportados"
T_CLIMA = "clima"
T_ALERTAS = "alertas-riesgo"

FEAT = ["tasa_actual", "tasa_lag1", "tasa_lag2", "tasa_prom4",
        "lluvia_actual", "lluvia_acum8",
        "lluvia_lag1", "lluvia_lag2", "lluvia_lag3", "lluvia_lag4",
        "temp_actual", "temp_prom4", "hum_actual", "hum_prom4",
        "agua_actual", "densidad_hab", "se", "prov_idx"]

spark = SparkSession.builder.appName("streaming-riesgo-dengue").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# --- 1) cargar modelo, umbral y tabla historica (broadcast) ---
modelo = RandomForestClassificationModel.load(f"{HDFS}/models/dengue_randomforest")
assembler = VectorAssembler(inputCols=FEAT, outputCol="features")

# umbral desde metricas_modelo_dengue (HDFS). Fallback 0.33.
UMBRAL = 0.33
try:
    met_df = spark.read.text(f"{HDFS}/processed/metricas_modelo_dengue")
    linea = met_df.limit(1).collect()[0][0]
    UMBRAL = float(json.loads(linea).get("umbral") or UMBRAL)
except Exception as e:
    print(f"(aviso) no pude leer metricas_modelo_dengue, uso umbral {UMBRAL}: {e}")
print(f"[streaming] umbral operativo del modelo = {UMBRAL}")

# tabla historica completa de features (para rezagos + prov_idx + densidad).
# Lee features_dengue (ya vive en HDFS) -> pandas pequeño -> broadcast dict.
try:
    feat_hist = spark.read.option("header", True) \
        .csv(f"{HDFS}/processed/features_dengue") \
        .toPandas()
except Exception:
    feat_hist = None

hist = {}
if feat_hist is not None:
    for _, r in feat_hist.iterrows():
        k = (int(float(r["anio"])), int(float(r["se"])), r["provincia"])
        hist[k] = {c: float(r[c]) for c in FEAT if c in r}
HIST_B = spark.sparkContext.broadcast(hist)

# --- 2) esquemas JSON de los dos topicos ---
schema_casos = StructType([
    StructField("anio", IntegerType()),
    StructField("se", IntegerType()),
    StructField("provincia", StringType()),
    StructField("tasa_nueva", DoubleType()),
    StructField("ts", LongType()),
])
schema_clima = StructType([
    StructField("anio", IntegerType()),
    StructField("se", IntegerType()),
    StructField("provincia", StringType()),
    StructField("lluvia_mm", DoubleType()),
    StructField("temp_media", DoubleType()),
    StructField("humedad", DoubleType()),
    StructField("agua_pct", DoubleType()),
    StructField("ts", LongType()),
])


def leer_topico(topico, schema):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BROKER)
            .option("subscribe", topico)
            .option("startingOffsets", "latest")
            .load()
            .select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
            .select("d.*")
            .filter(F.col("provincia").isNotNull()))


casos = leer_topico(T_CASOS, schema_casos)
clima = leer_topico(T_CLIMA, schema_clima).withColumnRenamed("ts", "ts_clima")

# --- 3) join por clave (anio, se, provincia) ---
joined = casos.join(clima.drop("ts_clima"),
                    ["anio", "se", "provincia"], "left")


def construir_features(fila):
    """Con la tabla historica broadcast, rellena rezagos para cada fila."""
    a, s, p = int(fila["anio"]), int(fila["se"]), fila["provincia"]
    historia = HIST_B.value.get((a, s, p))
    base = dict(historia) if historia else {c: 0.0 for c in FEAT}
    # Prefiero el valor "en vivo" del productor cuando llega.
    base["tasa_actual"] = float(fila.get("tasa_nueva") or base.get("tasa_actual") or 0.0)
    if fila.get("lluvia_mm") is not None:
        base["lluvia_actual"] = float(fila["lluvia_mm"])
    if fila.get("temp_media") is not None:
        base["temp_actual"] = float(fila["temp_media"])
    if fila.get("humedad") is not None:
        base["hum_actual"] = float(fila["humedad"])
    if fila.get("agua_pct") is not None:
        base["agua_actual"] = float(fila["agua_pct"])
    base["se"] = float(s)
    return base


def procesar(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    rows = batch_df.collect()
    enriquecidas = []
    for r in rows:
        f = construir_features(r.asDict())
        enriquecidas.append({
            "anio": int(r["anio"]), "se": int(r["se"]),
            "provincia": r["provincia"], **f,
        })
    if not enriquecidas:
        return

    df_batch = spark.createDataFrame(enriquecidas)
    x = assembler.transform(df_batch)
    pred = modelo.transform(x).withColumn("prob", vector_to_array("probability")[1])
    pred = pred.withColumn("nivel",
                           F.when(F.col("prob") >= 0.66, "ALTO")
                            .when(F.col("prob") >= UMBRAL, "MEDIO")
                            .otherwise("BAJO")) \
               .withColumn("alerta", (F.col("prob") >= UMBRAL).cast("int"))

    out = pred.select("anio", "se", "provincia",
                      F.round("prob", 3).alias("prob_brote"),
                      "nivel", "alerta") \
              .withColumn("umbral", F.lit(UMBRAL)) \
              .withColumn("ts", F.lit(int(__import__("time").time() * 1000)))

    print(f"\n----- lote {batch_id}: {out.count()} alertas (umbral {UMBRAL}) -----")
    out.orderBy(F.desc("prob_brote")).show(12, truncate=False)

    (out.selectExpr(
        "concat(provincia,'-',cast(anio as string),'-',cast(se as string)) as key",
        "to_json(struct(*)) as value")
        .write.format("kafka")
        .option("kafka.bootstrap.servers", BROKER)
        .option("topic", T_ALERTAS)
        .save())


consulta = (joined.writeStream
            .foreachBatch(procesar)
            .outputMode("append")
            .option("checkpointLocation", "/tmp/chk_riesgo_dengue")
            .start())

print("[streaming] ACTIVO. Consumiendo 'casos-reportados' + 'clima' ...")
consulta.awaitTermination()
