"""
pipeline_batch.py
=================
Pipeline de LIMPIEZA e INTEGRACION en BATCH con Spark (requisito 4.4).

Este job demuestra que la etapa batch corre sobre Spark (no solo Python),
leyendo los CSV de /processed, uniendo las tres familias de datos
(enfermedad + clima + satelital + densidad) por (anio, se, provincia),
calculando las variables derivadas del examen (lluvia acumulada, rezagos,
promedios recientes) y guardando el resultado en Parquet particionado por
anio y semana en /processed/parquet/feature_store.

Es la version Spark-nativa de exportar_features.py: la misma logica, pero
corre distribuida y deja la tabla lista para el modelo y para el streaming.

Envio:
    docker exec spark-master /opt/spark/bin/spark-submit \\
        --master spark://spark-master:7077 /app/src/spark/pipeline_batch.py
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.ml.feature import StringIndexer

HDFS = "hdfs://namenode:9000"
PROC = f"{HDFS}/processed"
OUT = f"{PROC}/parquet/feature_store"

spark = SparkSession.builder.appName("pipeline-batch").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# --- 1) cargar fuentes ---
den = spark.read.csv(f"{PROC}/serie_etiquetada.csv", header=True, inferSchema=True) \
          .withColumnRenamed("brote", "brote_dengue")
lep = spark.read.csv(f"{PROC}/serie_etiquetada_leptospirosis.csv",
                     header=True, inferSchema=True) \
          .withColumnRenamed("brote", "brote_lepto") \
          .withColumnRenamed("tasa_nueva", "tasa_lepto") \
          .withColumnRenamed("limite_sup", "limite_lepto") \
          .select("anio", "se", "provincia", "tasa_lepto", "brote_lepto")

clima = spark.read.csv(f"{PROC}/clima_provincias_semanal.csv",
                       header=True, inferSchema=True) \
             .select("anio", "se", "provincia", "lluvia_mm", "temp_media",
                     "humedad")
agua = spark.read.csv(f"{PROC}/agua_estancada_semanal.csv",
                      header=True, inferSchema=True) \
            .select("anio", "se", "provincia", "agua_pct")
densidad = spark.read.csv(f"{PROC}/densidad_provincias.csv",
                          header=True, inferSchema=True) \
                .select("provincia", "densidad")

# --- 2) LIMPIEZA en Spark: nulos a 0 donde tiene sentido ---
df = (den.join(lep, ["anio", "se", "provincia"], "left")
         .join(clima, ["anio", "se", "provincia"], "left")
         .join(agua, ["anio", "se", "provincia"], "left")
         .join(densidad, ["provincia"], "left")
         .na.fill(0, subset=["lluvia_mm", "temp_media", "humedad",
                             "agua_pct", "densidad", "tasa_lepto",
                             "brote_lepto"]))

# Quitar filas con tasa_nueva nula o negativa (artefacto de limpieza).
df = df.filter(F.col("tasa_nueva").isNotNull())

# --- 3) INTEGRACION / variables derivadas (batch) ---
df = df.withColumn("t", F.col("anio") * 53 + F.col("se"))
w = Window.partitionBy("provincia").orderBy("t")
w4 = w.rowsBetween(-3, 0)
w8 = w.rowsBetween(-7, 0)

df = (df
      .withColumn("tasa_actual", F.col("tasa_nueva"))
      .withColumn("tasa_lag1", F.lag("tasa_nueva", 1).over(w))
      .withColumn("tasa_lag2", F.lag("tasa_nueva", 2).over(w))
      .withColumn("tasa_prom4", F.avg("tasa_nueva").over(w4))
      .withColumn("lluvia_actual", F.col("lluvia_mm"))
      .withColumn("lluvia_acum8", F.sum("lluvia_mm").over(w8))
      .withColumn("lluvia_lag1", F.lag("lluvia_mm", 1).over(w))
      .withColumn("lluvia_lag2", F.lag("lluvia_mm", 2).over(w))
      .withColumn("lluvia_lag3", F.lag("lluvia_mm", 3).over(w))
      .withColumn("lluvia_lag4", F.lag("lluvia_mm", 4).over(w))
      .withColumn("temp_actual", F.col("temp_media"))
      .withColumn("temp_prom4", F.avg("temp_media").over(w4))
      .withColumn("hum_actual", F.col("humedad"))
      .withColumn("hum_prom4", F.avg("humedad").over(w4))
      .withColumn("agua_actual", F.col("agua_pct"))
      .withColumn("densidad_hab", F.col("densidad")))

# indice de provincia (para el modelo)
df = StringIndexer(inputCol="provincia", outputCol="prov_idx",
                   handleInvalid="keep").fit(df).transform(df)

df = df.na.fill(0, subset=["tasa_lag1", "tasa_lag2", "lluvia_lag1",
                           "lluvia_lag2", "lluvia_lag3", "lluvia_lag4"])

# --- 4) guardar la feature store en Parquet (anio/se) ---
out = df.select(
    "anio", "se", "provincia", "prov_idx",
    "tasa_actual", "tasa_lag1", "tasa_lag2", "tasa_prom4",
    "lluvia_actual", "lluvia_acum8",
    "lluvia_lag1", "lluvia_lag2", "lluvia_lag3", "lluvia_lag4",
    "temp_actual", "temp_prom4", "hum_actual", "hum_prom4",
    "agua_actual", "densidad_hab",
    F.col("brote_dengue").cast("int").alias("brote_dengue"),
    F.col("brote_lepto").cast("int").alias("brote_lepto"),
    F.col("tasa_lepto").cast("double").alias("tasa_lepto"),
)

n = out.count()
(out.repartition("anio", "se")
    .write.mode("overwrite")
    .partitionBy("anio", "se")
    .parquet(OUT))

print(f"\n==================== PIPELINE BATCH SPARK ====================")
print(f"Filas integradas (prov x semana): {n}")
print(f"Salida: {OUT}  (particionado por anio/se)")
print(f"Columnas: {len(out.columns)}")
print("===============================================================\n")
spark.stop()
