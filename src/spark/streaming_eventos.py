
"""
Visio - Recepcion de eventos en tiempo real.

Consume reportes epidemiologicos y climaticos
desde Kafka, valida los mensajes, elimina duplicados
y almacena los eventos en HDFS mediante Parquet.
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    BooleanType
)


BROKER = "kafka:9092"

HDFS = "hdfs://namenode:9000"

DESTINO = f"{HDFS}/processed/streaming/eventos"

CHECKPOINT = f"{HDFS}/checkpoints/streaming/eventos_v1"

TOPICOS = "casos-reportados,clima"


# Esquema compartido por los dos tipos de eventos.
ESQUEMA = StructType([

    StructField("event_id", StringType(), True),
    StructField("schema_version", IntegerType(), True),

    StructField("anio", IntegerType(), True),
    StructField("se", IntegerType(), True),
    StructField("provincia", StringType(), True),

    # Campos epidemiologicos.
    StructField("enfermedad", StringType(), True),
    StructField("tasa_acum", DoubleType(), True),
    StructField("tasa_nueva", DoubleType(), True),
    StructField("casos_nuevos", DoubleType(), True),
    StructField("origen", StringType(), True),
    StructField("corregido", IntegerType(), True),
    StructField("gap_semanas", IntegerType(), True),

    # Campos climaticos.
    StructField("lluvia_mm", DoubleType(), True),
    StructField("temp_media", DoubleType(), True),
    StructField("dias", IntegerType(), True),

    StructField("simulado", BooleanType(), True)

])


def argumentos():

    parser = argparse.ArgumentParser(
        description="Visio - Spark Structured Streaming"
    )

    parser.add_argument(
        "--modo",
        choices=["prueba", "continuo"],
        default="prueba"
    )

    return parser.parse_args()


def leer_kafka(spark):

    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BROKER)
        .option("subscribe", TOPICOS)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", "500")
        .option("failOnDataLoss", "true")
        .load()
    )


def interpretar_eventos(df):

    mensajes = df.select(

        F.col("topic"),

        F.col("partition").alias(
            "kafka_partition"
        ),

        F.col("offset").alias(
            "kafka_offset"
        ),

        F.col("timestamp").alias(
            "kafka_timestamp"
        ),

        F.col("key").cast("string").alias(
            "clave"
        ),

        F.from_json(
            F.col("value").cast("string"),
            ESQUEMA
        ).alias("evento")

    )

    return mensajes.select(

        "topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "clave",
        "evento.*"

    )


def validar_eventos(df):

    condiciones_comunes = (

        F.col("event_id").isNotNull()

        & (F.length(F.trim(F.col("event_id"))) > 0)

        & (F.col("schema_version") == 1)

        & F.col("anio").between(2020, 2100)

        & F.col("se").between(1, 53)

        & F.col("provincia").isNotNull()

        & (F.length(F.trim(F.col("provincia"))) > 0)

        & (F.col("clave") == F.col("provincia"))

        & F.col("simulado").isNotNull()

    )

    condiciones_casos = (

        (F.col("topic") == "casos-reportados")

        & F.col("enfermedad").isin(
            "dengue",
            "leptospirosis"
        )

        & F.col("tasa_nueva").isNotNull()

        & (F.col("tasa_nueva") >= 0)

    )

    condiciones_clima = (

        (F.col("topic") == "clima")

        & F.col("lluvia_mm").isNotNull()

        & (F.col("lluvia_mm") >= 0)

        & F.col("temp_media").isNotNull()

        & F.col("dias").between(1, 7)

    )

    return df.filter(

        condiciones_comunes

        & (
            condiciones_casos
            | condiciones_clima
        )

    )


def eliminar_duplicados(df):

    return df.dropDuplicates([
        "topic",
        "event_id"
    ])


def main():

    args = argumentos()

    spark = (

        SparkSession.builder

        .appName("Visio-Streaming-Eventos")

        .config(
            "spark.sql.shuffle.partitions",
            "2"
        )

        .config(
            "spark.sql.session.timeZone",
            "UTC"
        )

        .getOrCreate()

    )

    spark.sparkContext.setLogLevel("WARN")

    consulta = None

    try:

        print("\n========================================")
        print(" VISIO - Structured Streaming")
        print("========================================")
        print(f"Broker: {BROKER}")
        print(f"Topicos: {TOPICOS}")
        print(f"Modo: {args.modo}")
        print(f"Destino: {DESTINO}")
        print(f"Checkpoint: {CHECKPOINT}")
        print("========================================")

        kafka = leer_kafka(spark)

        eventos = interpretar_eventos(kafka)

        validos = validar_eventos(eventos)

        unicos = eliminar_duplicados(validos)

        resultado = unicos.withColumn(

            "procesado_en",

            F.current_timestamp()

        )

        escritor = (

            resultado.writeStream

            .queryName("visio_eventos")

            .format("parquet")

            .outputMode("append")

            .option("path", DESTINO)

            .option(
                "checkpointLocation",
                CHECKPOINT
            )

            .option("compression", "snappy")

            .partitionBy(
                "topic",
                "anio",
                "se"
            )

        )

        if args.modo == "prueba":

            escritor = escritor.trigger(
                availableNow=True
            )

        else:

            escritor = escritor.trigger(
                processingTime="10 seconds"
            )

        consulta = escritor.start()

        print("\nConsulta iniciada correctamente.")

        ultimo_batch = -1

        while consulta.isActive:

            progreso = consulta.lastProgress

            if progreso:

                batch_id = progreso["batchId"]

                if batch_id != ultimo_batch:

                    ultimo_batch = batch_id

                    print("\n--------------------------------")
                    print(f"Microbatch: {batch_id}")

                    print(
                        "Mensajes recibidos:",
                        progreso["numInputRows"]
                    )

                    for estado in progreso.get(
                        "stateOperators", []
                    ):

                        print(
                            "Eventos unicos en estado:",
                            estado.get("numRowsTotal", 0)
                        )

                        print(
                            "Nuevos eventos unicos:",
                            estado.get("numRowsUpdated", 0)
                        )

                        metricas = estado.get(
                            "customMetrics", {}
                        )

                        print(
                            "Duplicados descartados:",
                            metricas.get(
                                "numDroppedDuplicateRows",
                                "No disponible"
                            )
                        )

                    print("--------------------------------")

            consulta.awaitTermination(2)

        consulta.awaitTermination()

        print("\n========================================")
        print(" Estado: COMPLETADO")
        print("========================================")

    except KeyboardInterrupt:

        print("\nDeteniendo streaming...")

    finally:

        if consulta is not None:

            if consulta.isActive:
                consulta.stop()

        spark.stop()


if __name__ == "__main__":
    main()
