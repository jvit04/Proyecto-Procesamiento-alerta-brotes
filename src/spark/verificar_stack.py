"""
verificar_stack.py
==================
Prueba de integración del stack: Spark lee un archivo DIRECTO desde HDFS y lo resume.
Si esto corre, significa que Spark + HDFS están conectados y trabajando juntos.

Se envía al clúster con:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 /app/src/spark/verificar_stack.py
"""
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .appName("verificar-stack")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

ruta = "hdfs://namenode:9000/processed/serie_etiquetada.csv"
df = spark.read.csv(ruta, header=True, inferSchema=True)

print("\n==================== PRUEBA DE INTEGRACIÓN ====================")
print(f"Leído desde HDFS: {ruta}")
print(f"Filas: {df.count():,}   Columnas: {df.columns}")
print("\nBrotes de dengue por año (leído con Spark desde HDFS):")
(df.groupBy("anio")
   .sum("brote")
   .withColumnRenamed("sum(brote)", "brotes")
   .orderBy("anio")
   .show())
print("==============================================================\n")

spark.stop()
