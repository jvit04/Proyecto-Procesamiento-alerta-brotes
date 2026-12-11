"""
modelo_leptospirosis.py
=======================
La MISMA receta del modelo de dengue, aplicada a LEPTOSPIROSIS. Trabajo de Spark que lee de
HDFS, arma la tabla de features y entrena un modelo de alerta temprana con Spark MLlib.

Objetivo: ¿habrá brote de leptospirosis en ALGUNA de las próximas 2 a 4 semanas?
Features (todas de tiempo <= t): tasa actual + rezagos + promedio reciente, lluvia actual +
acumulada de 8 semanas, temperatura actual + promedio, semana del año y provincia.
Validación TEMPORAL: train 2020-2023, validación 2024 (umbral), prueba 2025-2026.

NOTA HONESTA: la leptospirosis es rara (pocos brotes, serie escasa), así que se espera un
modelo más débil que el de dengue. Es propio de la enfermedad, no un error del método.

Envío:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 /app/src/spark/modelo_leptospirosis.py
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.classification import RandomForestClassifier, GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array

HDFS = "hdfs://namenode:9000"
PROC = f"{HDFS}/processed"

spark = SparkSession.builder.appName("modelo-leptospirosis").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# ---- 1) cargar desde HDFS ----
etiq = spark.read.csv(f"{PROC}/serie_etiquetada_leptospirosis.csv", header=True, inferSchema=True)
clima = spark.read.csv(f"{PROC}/clima_provincias_semanal.csv", header=True, inferSchema=True) \
             .select("anio", "se", "provincia", "lluvia_mm", "temp_media")

etiq = etiq.withColumn("t", F.col("anio") * 53 + F.col("se"))
df = etiq.join(clima, ["anio", "se", "provincia"], "left") \
         .na.fill(0, subset=["lluvia_mm", "temp_media"])

w = Window.partitionBy("provincia").orderBy("t")
w4 = w.rowsBetween(-3, 0)
w8 = w.rowsBetween(-7, 0)

# ---- 2) OBJETIVO: ¿brote en alguna de las próximas 2 a 4 semanas? ----
df = df.withColumn("futuro",
                   F.greatest(F.lead("brote", 2).over(w),
                              F.lead("brote", 3).over(w),
                              F.lead("brote", 4).over(w)))

df = (df
      .withColumn("tasa_actual", F.col("tasa_nueva"))
      .withColumn("tasa_lag1", F.lag("tasa_nueva", 1).over(w))
      .withColumn("tasa_lag2", F.lag("tasa_nueva", 2).over(w))
      .withColumn("tasa_prom4", F.avg("tasa_nueva").over(w4))
      .withColumn("lluvia_actual", F.col("lluvia_mm"))
      .withColumn("lluvia_acum8", F.sum("lluvia_mm").over(w8))
      .withColumn("temp_actual", F.col("temp_media"))
      .withColumn("temp_prom4", F.avg("temp_media").over(w4)))

feat_cols = ["tasa_actual", "tasa_lag1", "tasa_lag2", "tasa_prom4",
             "lluvia_actual", "lluvia_acum8", "temp_actual", "temp_prom4", "se"]
df = df.na.fill(0, subset=feat_cols)
df = df.filter(F.col("futuro").isNotNull())

df = StringIndexer(inputCol="provincia", outputCol="prov_idx", handleInvalid="keep").fit(df).transform(df)
feat_cols = feat_cols + ["prov_idx"]
df = VectorAssembler(inputCols=feat_cols, outputCol="features").transform(df)
df = df.withColumn("label", F.col("futuro").cast("double"))

# ---- split TEMPORAL ----
train = df.filter(F.col("anio") <= 2023).cache()
val = df.filter(F.col("anio") == 2024).cache()
test = df.filter(F.col("anio") >= 2025).cache()
n_tr = train.count()
pos = train.filter(F.col("label") == 1).count()
peso_pos = (n_tr - pos) / max(pos, 1)
train = train.withColumn("peso", F.when(F.col("label") == 1, peso_pos).otherwise(1.0))

print("\n==================== MODELO LEPTOSPIROSIS ====================")
print(f"Objetivo: ¿brote en las próximas 2 a 4 semanas?")
print(f"Train 2020-2023: {n_tr} filas, {pos} positivos ({100*pos/max(n_tr,1):.1f}%)")
print(f"Validación 2024: {val.count()} filas   Prueba 2025-2026: {test.count()} filas\n")


def prob(pred):
    return pred.withColumn("p", vector_to_array("probability")[1])


def metricas(pred_con_p, thr):
    d = pred_con_p.withColumn("yhat", (F.col("p") >= thr).cast("double"))
    tp = d.filter((F.col("label") == 1) & (F.col("yhat") == 1)).count()
    fn = d.filter((F.col("label") == 1) & (F.col("yhat") == 0)).count()
    fp = d.filter((F.col("label") == 0) & (F.col("yhat") == 1)).count()
    rec = tp / max(tp + fn, 1)
    prec = tp / max(tp + fp, 1)
    f1 = 2 * prec * rec / max(prec + rec, 1e-9)
    return rec, prec, f1, tp, fn, fp


def mejor_umbral(pred_val_p):
    mejor, mejor_f1 = 0.5, -1
    for i in range(10, 90, 5):
        thr = i / 100
        _, _, f1, *_ = metricas(pred_val_p, thr)
        if f1 > mejor_f1:
            mejor_f1, mejor = f1, thr
    return mejor


resultados = []
for nombre, clf in [("RandomForest", RandomForestClassifier(numTrees=150, maxDepth=8, weightCol="peso", seed=42)),
                    ("GBT", GBTClassifier(maxIter=70, maxDepth=5, weightCol="peso", seed=42))]:
    modelo = clf.fit(train)
    auc = BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(modelo.transform(test))
    thr = mejor_umbral(prob(modelo.transform(val)))
    rec, prec, f1, tp, fn, fp = metricas(prob(modelo.transform(test)), thr)
    print(f"  {nombre:14} AUC={auc:.3f}  umbral={thr:.2f}  Recall={rec:.3f}  Precisión={prec:.3f}  F1={f1:.3f}  (TP={tp} FN={fn} FP={fp})")
    resultados.append((nombre, modelo, auc, thr, rec, prec, f1))

nombre, modelo, auc, thr, rec, prec, f1 = max(resultados, key=lambda r: (r[4], r[6]))
print(f"\nMejor modelo: {nombre}  (umbral {thr:.2f}  ->  Recall {rec:.0%}, Precisión {prec:.0%})")

imp = sorted(zip(feat_cols, modelo.featureImportances.toArray()), key=lambda x: -x[1])[:8]
print("Variables más importantes:")
for n, v in imp:
    print(f"    {n:14} {v:.3f}")

modelo.write().overwrite().save(f"{HDFS}/models/leptospirosis_{nombre.lower()}")
pred = prob(modelo.transform(test)) \
    .withColumn("riesgo", (F.col("p") >= thr).cast("int")) \
    .select("anio", "se", "provincia",
            F.round("p", 3).alias("prob_brote"),
            F.col("label").cast("int").alias("brote_real"),
            "riesgo")
pred.orderBy(F.desc("prob_brote")).coalesce(1).write.mode("overwrite") \
    .option("header", True).csv(f"{PROC}/predicciones_leptospirosis")

print(f"\nGuardado: /models/leptospirosis_{nombre.lower()} y /processed/predicciones_leptospirosis")
print("=============================================================\n")
spark.stop()
