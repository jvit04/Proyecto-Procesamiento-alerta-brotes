"""
exportar_features.py
====================
Arma la MISMA tabla de variables (features) que usa el modelo de dengue y la guarda,
para que el PRODUCTOR Kafka pueda "reproducirla" como si los datos llegaran en vivo.

Importante: el índice de provincia (prov_idx) se calcula EXACTAMENTE igual que en el
entrenamiento (mismo filtro previo), para que el modelo guardado lo interprete bien.

Guarda:
  - HDFS  : /processed/features_dengue           (requisito: datos en HDFS)
  - Local : /app/data/processed/features_dengue.csv  (lo lee el productor Kafka)

Envío:
  docker exec spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 /app/src/streaming/exportar_features.py
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.ml.feature import StringIndexer

HDFS = "hdfs://namenode:9000"
PROC = f"{HDFS}/processed"

spark = SparkSession.builder.appName("exportar-features-dengue").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# ---- 1) cargar e igualar al pipeline del modelo ----
etiq = spark.read.csv(f"{PROC}/serie_etiquetada.csv", header=True, inferSchema=True)
clima = spark.read.csv(f"{PROC}/clima_provincias_semanal.csv", header=True, inferSchema=True) \
             .select("anio", "se", "provincia", "lluvia_mm", "temp_media", "humedad")
agua = spark.read.csv(f"{PROC}/agua_estancada_semanal.csv", header=True, inferSchema=True) \
            .select("anio", "se", "provincia", "agua_pct")
densidad = spark.read.csv(f"{PROC}/densidad_provincias.csv", header=True, inferSchema=True) \
                .select("provincia", "densidad")

etiq = etiq.withColumn("t", F.col("anio") * 53 + F.col("se"))
df = (etiq.join(clima, ["anio", "se", "provincia"], "left")
          .join(agua, ["anio", "se", "provincia"], "left")
          .join(densidad, ["provincia"], "left")
          .na.fill(0, subset=["lluvia_mm", "temp_media", "humedad", "agua_pct", "densidad"]))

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

feat_cols = ["tasa_actual", "tasa_lag1", "tasa_lag2", "tasa_prom4",
             "lluvia_actual", "lluvia_acum8",
             "lluvia_lag1", "lluvia_lag2", "lluvia_lag3", "lluvia_lag4",
             "temp_actual", "temp_prom4", "hum_actual", "hum_prom4",
             "agua_actual", "densidad_hab", "se"]
df = df.na.fill(0, subset=feat_cols)

# ---- 2) prov_idx IDÉNTICO al del entrenamiento ----
# El modelo se entrenó indexando la provincia DESPUÉS de filtrar las filas sin "futuro".
# Reproducimos ese mismo subconjunto para ajustar el indexador y así el mapeo coincide.
df_fit = df.withColumn("futuro",
                       F.greatest(F.lead("brote", 2).over(w),
                                  F.lead("brote", 3).over(w),
                                  F.lead("brote", 4).over(w)))
df_fit = df_fit.filter(F.col("futuro").isNotNull())
idx_model = StringIndexer(inputCol="provincia", outputCol="prov_idx",
                          handleInvalid="keep").fit(df_fit)
df = idx_model.transform(df)

# nota: "se" ya viene dentro de feat_cols (es una variable del modelo)
out = df.select("anio", "provincia", *feat_cols, "prov_idx",
                F.col("brote").cast("int").alias("brote_real")) \
        .orderBy("anio", "se", "provincia")

# ---- 3) guardar en HDFS (requisito) ----
out.coalesce(1).write.mode("overwrite").option("header", True) \
   .csv(f"{PROC}/features_dengue")

# ---- 4) guardar una copia LOCAL para el productor Kafka ----
import os
destino = "/app/data/processed/features_dengue.csv"
os.makedirs(os.path.dirname(destino), exist_ok=True)
out.toPandas().to_csv(destino, index=False)

print("\n==================== FEATURES EXPORTADAS ====================")
print(f"Filas: {out.count()}")
print(f"HDFS : {PROC}/features_dengue")
print(f"Local: {destino}")
print("============================================================\n")
spark.stop()
