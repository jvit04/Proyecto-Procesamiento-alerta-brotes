
"""
Visio - Verificacion de eventos almacenados
por Spark Structured Streaming.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


RUTA = (
    "hdfs://namenode:9000"
    "/processed/streaming/eventos"
)


def main():

    spark = (

        SparkSession.builder

        .appName("Visio-Verificacion-Streaming")

        .config("spark.sql.shuffle.partitions", "2")

        .getOrCreate()

    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        df = spark.read.parquet(RUTA)

        print("\n========================================")
        print(" VISIO - Verificacion de Streaming")
        print("========================================")

        print("\n[1/4] Eventos por topico")

        df.groupBy("topic").count().show(
            truncate=False
        )

        print("\n[2/4] Eventos epidemiologicos")

        (

            df.filter(
                F.col("topic") == "casos-reportados"
            )

            .groupBy("enfermedad")

            .count()

            .show(truncate=False)

        )

        print("\n[3/4] Eventos por semana")

        (

            df.groupBy("anio", "se", "topic")

            .count()

            .orderBy("anio", "se", "topic")

            .show(30, truncate=False)

        )

        print("\n[4/4] Verificacion de duplicados")

        total = df.count()

        unicos = df.dropDuplicates([
            "topic",
            "event_id"
        ]).count()

        duplicados = total - unicos

        print("\n========================================")
        print(" RESUMEN")
        print("========================================")
        print(f"Eventos almacenados: {total}")
        print(f"Eventos unicos: {unicos}")
        print(f"Duplicados almacenados: {duplicados}")

        if total == 0 or duplicados > 0:

            raise RuntimeError(
                "La verificacion de streaming fallo"
            )

        print("Estado: COMPLETADO")
        print("========================================")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
