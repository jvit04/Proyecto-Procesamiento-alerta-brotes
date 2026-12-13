"""
guardar_parquet.py
==================
Convierte los datos procesados (CSV en HDFS /processed) a formato **Parquet**,
**particionado por anio y semana epidemiologica (se)**, como exige el examen (4.2).

Parquet es columnar y comprimido: ocupa menos y Spark lo lee mucho mas rapido que CSV,
y al particionar por anio/se, una consulta de "semana 45 de 2024" solo lee esa carpeta.

Escribe en:  /processed/parquet/<dataset>/anio=YYYY/se=NN/part-*.parquet

Envio:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 /app/src/spark/guardar_parquet.py
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

HDFS = "hdfs://namenode:9000"
PROC = f"{HDFS}/processed"
OUT = f"{PROC}/parquet"

spark = SparkSession.builder.appName("guardar-parquet").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# datasets con anio + se  ->  se particionan por [anio, se]
POR_ANIO_SE = [
    ("serie_etiquetada.csv", "serie_dengue"),
    ("serie_etiquetada_leptospirosis.csv", "serie_leptospirosis"),
    ("incidencia_dengue_tasa.csv", "incidencia_dengue"),
    ("incidencia_leptospirosis_tasa.csv", "incidencia_leptospirosis"),
    ("clima_provincias_semanal.csv", "clima"),
]
# el canal endemico es historico (no tiene anio) -> se particiona solo por se
POR_SE = [
    ("canal_endemico.csv", "canal_dengue"),
    ("canal_leptospirosis.csv", "canal_leptospirosis"),
]

print("\n==================== GUARDAR EN PARQUET ====================")

for archivo, nombre in POR_ANIO_SE:
    df = spark.read.csv(f"{PROC}/{archivo}", header=True, inferSchema=True)
    n = df.count()
    (df.repartition("anio", "se")
       .write.mode("overwrite")
       .partitionBy("anio", "se")
       .parquet(f"{OUT}/{nombre}"))
    print(f"  {nombre:26} {n:6} filas  ->  parquet/{nombre}  (particionado anio/se)")

for archivo, nombre in POR_SE:
    df = spark.read.csv(f"{PROC}/{archivo}", header=True, inferSchema=True)
    n = df.count()
    (df.repartition("se")
       .write.mode("overwrite")
       .partitionBy("se")
       .parquet(f"{OUT}/{nombre}"))
    print(f"  {nombre:26} {n:6} filas  ->  parquet/{nombre}  (particionado se)")

# ---- verificacion: releer un parquet y confirmar que funciona ----
print("\n--- verificacion (releyendo parquet/serie_dengue) ---")
chk = spark.read.parquet(f"{OUT}/serie_dengue")
print(f"  filas leidas desde Parquet: {chk.count()}")
print(f"  columnas: {chk.columns}")
ejemplo = chk.filter((F.col('anio') == 2024) & (F.col('se') == 45)) \
             .select('provincia', 'tasa_nueva', 'brote').limit(3)
print("  ejemplo (anio=2024, se=45):")
for r in ejemplo.collect():
    print("   ", r['provincia'], "tasa=", r['tasa_nueva'], "brote=", r['brote'])

print("\nGuardado en /processed/parquet/  (7 datasets)")
print("===========================================================\n")
spark.stop()
