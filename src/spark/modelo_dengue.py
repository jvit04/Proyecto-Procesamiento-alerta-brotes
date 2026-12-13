"""
modelo_dengue.py
================
EL CORAZÓN DEL PROYECTO. Trabajo de Spark MLlib (requisito 4.5):
    - Dos algoritmos (Random Forest y GBT) comparados sobre la MISMA tabla.
    - Validación TEMPORAL honesta (sin fuga del conjunto de prueba):
          Train:      2020-2023  (entrena los dos modelos)
          Validación: 2024       (elige modelo ganador Y umbral operativo)
          Prueba:     2025-2026  (SOLO se mira una vez, al final)
    - Objetivo tipo alerta temprana: "¿habrá brote en ALGUNA de las próximas
      2 a 4 semanas?" (t+2, t+3, t+4). Es lo que de verdad necesita una alerta
      y aprovecha la ventana clínica dengue.
    - Pesos de clase para la clase positiva (brote) + umbral que prioriza
      RECALL (en salud pública no se puede perder un brote).

Entradas (en HDFS /processed):
    serie_etiquetada.csv, clima_provincias_semanal.csv,
    agua_estancada_semanal.csv, densidad_provincias.csv

Salidas (en HDFS):
    /models/dengue_<ganador>/           modelo Spark MLlib
    /processed/predicciones_dengue/     CSV con probabilidad y alerta
    /processed/metricas_modelo.json     JSON con AUC/Recall/Precisión/F1
                                        + umbral elegido + importancias
                                        (lo lee el dashboard; sin reescribir
                                        a mano, requisito 4.5 trazable).

Envío:
    docker exec spark-master /opt/spark/bin/spark-submit \\
        --master spark://spark-master:7077 /app/src/spark/modelo_dengue.py
"""
import json

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.classification import RandomForestClassifier, GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array

HDFS = "hdfs://namenode:9000"
PROC = f"{HDFS}/processed"

spark = SparkSession.builder.appName("modelo-dengue").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# ---- 1) cargar desde HDFS ----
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
w4 = w.rowsBetween(-3, 0)     # últimas 4 semanas (actual incluida)
w8 = w.rowsBetween(-7, 0)     # últimas 8 semanas

# ---- 2) OBJETIVO: brote en próximas 2-4 semanas (alerta temprana) ----
df = df.withColumn("futuro",
                   F.greatest(F.lead("brote", 2).over(w),
                              F.lead("brote", 3).over(w),
                              F.lead("brote", 4).over(w)))

# ---- features (todas con info <= t) ----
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
df = df.filter(F.col("futuro").isNotNull())

df = StringIndexer(inputCol="provincia", outputCol="prov_idx", handleInvalid="keep") \
        .fit(df).transform(df)
feat_cols = feat_cols + ["prov_idx"]
df = VectorAssembler(inputCols=feat_cols, outputCol="features").transform(df)
df = df.withColumn("label", F.col("futuro").cast("double"))

# ---- 3) split TEMPORAL ----
train = df.filter(F.col("anio") <= 2023).cache()
val = df.filter(F.col("anio") == 2024).cache()
test = df.filter(F.col("anio") >= 2025).cache()
n_tr = train.count()
pos = train.filter(F.col("label") == 1).count()
peso_pos = (n_tr - pos) / max(pos, 1)
train = train.withColumn("peso", F.when(F.col("label") == 1, peso_pos).otherwise(1.0))

print("\n==================== MODELO DENGUE (sin fuga) ====================")
print(f"Train 2020-2023: {n_tr} filas, {pos} positivos ({100*pos/max(n_tr,1):.1f}%)")
print(f"Validación 2024: {val.count()} filas   Prueba 2025-2026: {test.count()} filas\n")


def prob(pred):
    return pred.withColumn("p", vector_to_array("probability")[1])


def metricas(pred_con_p, thr):
    d = pred_con_p.withColumn("yhat", (F.col("p") >= thr).cast("double"))
    tp = d.filter((F.col("label") == 1) & (F.col("yhat") == 1)).count()
    fn = d.filter((F.col("label") == 1) & (F.col("yhat") == 0)).count()
    fp = d.filter((F.col("label") == 0) & (F.col("yhat") == 1)).count()
    tn = d.filter((F.col("label") == 0) & (F.col("yhat") == 0)).count()
    rec = tp / max(tp + fn, 1)
    prec = tp / max(tp + fp, 1)
    f1 = 2 * prec * rec / max(prec + rec, 1e-9)
    return rec, prec, f1, tp, fn, fp, tn


def mejor_umbral_por_f1(pred_val_p):
    """Umbral que maximiza F1 en VALIDACIÓN (2024)."""
    mejor, mejor_f1 = 0.5, -1
    for i in range(10, 90, 5):
        thr = i / 100
        _, _, f1, *_ = metricas(pred_val_p, thr)
        if f1 > mejor_f1:
            mejor_f1, mejor = f1, thr
    return mejor


# ---- 4) entrenar ambos modelos ----
resultados = []
for nombre, clf in [
    ("RandomForest", RandomForestClassifier(numTrees=150, maxDepth=8,
                                            weightCol="peso", seed=42)),
    ("GBT", GBTClassifier(maxIter=70, maxDepth=5, weightCol="peso", seed=42)),
]:
    modelo = clf.fit(train)
    pred_val = prob(modelo.transform(val))
    thr = mejor_umbral_por_f1(pred_val)
    auc_val = BinaryClassificationEvaluator(metricName="areaUnderROC") \
        .evaluate(modelo.transform(val))
    rec_v, prec_v, f1_v, *_ = metricas(pred_val, thr)
    print(f"  VAL  {nombre:14} AUC={auc_val:.3f}  umbral={thr:.2f}"
          f"  Recall={rec_v:.3f}  Precisión={prec_v:.3f}  F1={f1_v:.3f}")
    resultados.append({"nombre": nombre, "modelo": modelo, "thr": thr,
                       "auc_val": auc_val, "rec_val": rec_v, "prec_val": prec_v,
                       "f1_val": f1_v})

# ---- 5) elegir ganador SOLO con validación (2024). Prioriza recall, desempata F1 ----
ganador = max(resultados, key=lambda r: (r["rec_val"], r["f1_val"]))
otro = next(r for r in resultados if r["nombre"] != ganador["nombre"])
nombre = ganador["nombre"]
modelo = ganador["modelo"]
thr = ganador["thr"]
print(f"\nGanador (elegido en 2024): {nombre}  umbral operativo {thr:.2f}")

# ---- 6) evaluar UNA SOLA VEZ en prueba (2025-2026) ----
pred_test = prob(modelo.transform(test))
auc_test = BinaryClassificationEvaluator(metricName="areaUnderROC") \
    .evaluate(modelo.transform(test))
rec, prec, f1, tp, fn, fp, tn = metricas(pred_test, thr)
print(f"PRUEBA 2025-2026  AUC={auc_test:.3f}  Recall={rec:.3f}  "
      f"Precisión={prec:.3f}  F1={f1:.3f}  (TP={tp} FN={fn} FP={fp} TN={tn})")

# métricas del "otro" modelo en prueba, con SU umbral (para comparar en el informe)
pred_otro = prob(otro["modelo"].transform(test))
auc_otro = BinaryClassificationEvaluator(metricName="areaUnderROC") \
    .evaluate(otro["modelo"].transform(test))
rec_o, prec_o, f1_o, *_ = metricas(pred_otro, otro["thr"])
print(f"PRUEBA (otro)    {otro['nombre']:14} AUC={auc_otro:.3f}  Recall={rec_o:.3f}  "
      f"Precisión={prec_o:.3f}  F1={f1_o:.3f}  (umbral {otro['thr']:.2f})")

# importancias
try:
    imp_raw = sorted(zip(feat_cols, modelo.featureImportances.toArray()),
                     key=lambda x: -x[1])
    imp = [[n, round(float(v), 4)] for n, v in imp_raw[:12]]
except Exception:
    imp = []
print("Variables más importantes:")
for n, v in imp[:10]:
    print(f"    {n:14} {v:.3f}")

# ---- 7) guardar modelo + predicciones + metricas JSON ----
modelo.write().overwrite().save(f"{HDFS}/models/dengue_{nombre.lower()}")
pred_out = pred_test \
    .withColumn("riesgo", (F.col("p") >= thr).cast("int")) \
    .withColumn("nivel",
                F.when(F.col("p") >= 0.66, "ALTO")
                 .when(F.col("p") >= thr, "MEDIO")
                 .otherwise("BAJO")) \
    .select("anio", "se", "provincia",
            F.round("p", 3).alias("prob_brote"),
            F.col("label").cast("int").alias("brote_real"),
            "riesgo", "nivel")
pred_out.orderBy(F.desc("prob_brote")).coalesce(1).write.mode("overwrite") \
    .option("header", True).csv(f"{PROC}/predicciones_dengue")

met = {
    "enfermedad": "dengue",
    "ok": True,
    "ganador": nombre,
    "umbral": round(thr, 2),
    "train": "2020-2023", "validacion": "2024", "prueba": "2025-2026",
    "auc": round(auc_test, 3),
    "recall": round(rec, 3),
    "prec": round(prec, 3),
    "f1": round(f1, 3),
    "tp": tp, "fn": fn, "fp": fp, "tn": tn,
    "otro": {
        "nombre": otro["nombre"],
        "auc": round(auc_otro, 3),
        "recall": round(rec_o, 3),
        "prec": round(prec_o, 3),
        "f1": round(f1_o, 3),
        "umbral": round(otro["thr"], 2),
    },
    "importances": imp,
    "nota_recall": (
        "Priorizamos recall porque en salud pública perder un brote tiene "
        "un costo mucho mayor que una falsa alarma: una alarma extra se "
        "resuelve con una brigada de verificación; una omisión deja al MSP "
        "sin tiempo de reaccionar."
    ),
}

# escribir métricas JSON a HDFS (trazabilidad) y a local (lo lee el dashboard)
spark.createDataFrame([(json.dumps(met, ensure_ascii=False),)], ["json"]) \
     .coalesce(1).write.mode("overwrite").text(f"{PROC}/metricas_modelo_dengue")

import os
destino_local = "/app/data/processed/metricas_modelo_dengue.json"
os.makedirs(os.path.dirname(destino_local), exist_ok=True)
with open(destino_local, "w", encoding="utf-8") as fh:
    json.dump(met, fh, ensure_ascii=False, indent=2)
print(f"\nMetricas JSON   : {destino_local}")
print(f"Modelo guardado : /models/dengue_{nombre.lower()}")
print(f"Predicciones    : /processed/predicciones_dengue")
print("================================================================\n")
spark.stop()
