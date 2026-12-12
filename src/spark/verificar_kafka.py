
"""
Visio - Verificacion de integracion Spark y Kafka.

Comprueba la lectura de mensajes, los identificadores
de eventos y la existencia de duplicados.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BROKER = "kafka:9092"

TOPICOS = [
    "casos-reportados",
    "clima",
    "alertas-riesgo"
]


def main():

    spark = (
        SparkSession.builder
        .appName("Visio-Verificacion-Kafka")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("\n========================================")
        print(" VISIO - Verificacion Spark-Kafka")
        print("========================================")

        df = (
            spark.read
            .format("kafka")
            .option("kafka.bootstrap.servers", BROKER)
            .option("subscribe", ",".join(TOPICOS))
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )

        mensajes = df.select(
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("key").cast("string").alias("clave"),
            F.col("value").cast("string").alias("contenido")
        )

        eventos = mensajes.withColumn(
            "event_id",
            F.get_json_object(
                F.col("contenido"),
                "$.event_id"
            )
        )

        eventos.cache()

        print("\n[1/4] Mensajes por topico")

        eventos.groupBy("topic").count().show(
            truncate=False
        )

        print("\n[2/4] Mensajes por particion")

        (
            eventos.groupBy("topic", "partition")
            .count()
            .orderBy("topic", "partition")
            .show(truncate=False)
        )

        print("\n[3/4] Ejemplos de eventos")

        eventos.select(
            "topic",
            "clave",
            "event_id"
        ).show(10, truncate=False)

        print("\n[4/4] Verificacion de duplicados")

        total = eventos.count()

        invalidos = eventos.filter(
            F.col("event_id").isNull()
        ).count()

        validos = eventos.filter(
            F.col("event_id").isNotNull()
        )

        unicos = validos.dropDuplicates(
            ["topic", "event_id"]
        ).count()

        duplicados = total - invalidos - unicos

        print("\n========================================")
        print(" RESUMEN DE VERIFICACION")
        print("========================================")
        print(f"Mensajes totales: {total}")
        print(f"Eventos unicos: {unicos}")
        print(f"Eventos duplicados: {duplicados}")
        print(f"Eventos sin identificador: {invalidos}")

        if total == 0 or invalidos > 0:
            raise RuntimeError(
                "La verificacion de eventos fallo"
            )

        print("Estado: COMPLETADO")
        print("========================================")

        eventos.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
