
"""
VISIO - Integracion epidemiologica y climatica.

Construye una vista integrada de los eventos disponibles
en HDFS, conservando su trazabilidad y calidad.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


HDFS = "hdfs://namenode:9000"

RUTA_EVENTOS = f"{HDFS}/processed/streaming/eventos"

RUTA_POBLACION = (
    f"{HDFS}/processed/parquet/poblacion_provincias"
)

RUTA_DESTINO = f"{HDFS}/processed/integrados/eventos"

CLAVES = ["anio", "se", "provincia"]


def seccion(titulo):
    print("\n" + "=" * 65)
    print(titulo)
    print("=" * 65)


def validar_claves(df, claves, nombre):

    condicion_nulos = F.lit(False)

    for clave in claves:
        condicion_nulos = (
            condicion_nulos | F.col(clave).isNull()
        )

    nulos = df.filter(condicion_nulos).count()

    duplicados = (
        df.groupBy(*claves)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(f"{nombre}:")
    print(f"  Claves nulas: {nulos}")
    print(f"  Claves duplicadas: {duplicados}")

    if nulos or duplicados:
        raise ValueError(
            f"Claves invalidas en {nombre}"
        )


def main():

    spark = (
        SparkSession.builder
        .appName("Visio-Integracion-Eventos")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        seccion("[1/6] CARGA DE FUENTES")

        eventos = spark.read.parquet(RUTA_EVENTOS)

        casos = (
            eventos
            .filter(F.col("topic") == "casos-reportados")
            .select(
                *CLAVES,
                "enfermedad",
                F.col("event_id").alias("evento_casos_id"),
                "tasa_acum",
                "tasa_nueva",
                "casos_nuevos",
                "origen",
                "corregido",
                "gap_semanas",
                "simulado",
                F.col("kafka_timestamp").alias(
                    "casos_recibido_en"
                )
            )
        )

        clima = (
            eventos
            .filter(F.col("topic") == "clima")
            .select(
                *CLAVES,
                F.col("event_id").alias("evento_clima_id"),
                "lluvia_mm",
                "temp_media",
                "dias",
                F.col("kafka_timestamp").alias(
                    "clima_recibido_en"
                )
            )
        )

        poblacion = (
            spark.read.parquet(RUTA_POBLACION)
            .select("provincia", "poblacion")
        )

        n_casos = casos.count()
        n_clima = clima.count()

        print(f"Eventos epidemiologicos: {n_casos}")
        print(f"Eventos climaticos: {n_clima}")
        print(f"Registros poblacionales: {poblacion.count()}")

        if n_casos == 0:
            raise ValueError(
                "No existen eventos epidemiologicos"
            )

        seccion("[2/6] VALIDACION DE CLAVES")

        validar_claves(
            casos,
            CLAVES + ["enfermedad"],
            "Casos"
        )

        validar_claves(
            clima,
            CLAVES,
            "Clima"
        )

        validar_claves(
            poblacion,
            ["provincia"],
            "Poblacion"
        )

        seccion("[3/6] INTEGRACION DE FUENTES")

        integrados = (
            casos
            .join(clima, CLAVES, "left")
            .join(
                F.broadcast(poblacion),
                ["provincia"],
                "left"
            )
        )

        integrados = (
            integrados
            .withColumn(
                "tiene_clima",
                F.col("evento_clima_id").isNotNull()
            )
            .withColumn(
                "clima_completo",
                F.col("lluvia_mm").isNotNull()
                & F.col("temp_media").isNotNull()
                & F.coalesce(
                    F.col("dias") == 7,
                    F.lit(False)
                )
            )
            .withColumn(
                "tiene_poblacion",
                F.coalesce(
                    F.col("poblacion") > 0,
                    F.lit(False)
                )
            )
            .withColumn(
                "integrado_en",
                F.current_timestamp()
            )
            .withColumn(
                "schema_version",
                F.lit(1)
            )
        )

        integrados = integrados.cache()

        n_integrados = integrados.count()

        if n_integrados != n_casos:
            raise ValueError(
                "La integracion altero la cantidad "
                "de registros epidemiologicos"
            )

        print(f"Registros integrados: {n_integrados}")

        seccion("[4/6] CONTROL DE CALIDAD")

        sin_clima = integrados.filter(
            ~F.col("tiene_clima")
        ).count()

        clima_incompleto = integrados.filter(
            ~F.col("clima_completo")
        ).count()

        sin_poblacion = integrados.filter(
            ~F.col("tiene_poblacion")
        ).count()

        sin_tasa = integrados.filter(
            F.col("tasa_nueva").isNull()
        ).count()

        print(f"Sin coincidencia climatica: {sin_clima}")
        print(f"Clima incompleto: {clima_incompleto}")
        print(f"Sin poblacion valida: {sin_poblacion}")
        print(f"Sin tasa epidemiologica: {sin_tasa}")

        print(
            f"Cobertura climatica: "
            f"{(n_integrados - sin_clima) / n_integrados:.2%}"
        )

        integrados.groupBy("enfermedad").count().show()

        integrados.select(
            "anio",
            "se",
            "provincia",
            "enfermedad",
            "tasa_nueva",
            "lluvia_mm",
            "temp_media",
            "poblacion",
            "clima_completo"
        ).orderBy(
            "anio",
            "se",
            "provincia",
            "enfermedad"
        ).show(15, truncate=False)

        seccion("[5/6] ALMACENAMIENTO PARQUET")

        (
            integrados
            .repartition(
                2,
                "enfermedad",
                "anio",
                "se"
            )
            .write
            .mode("overwrite")
            .option("compression", "snappy")
            .partitionBy(
                "enfermedad",
                "anio",
                "se"
            )
            .parquet(RUTA_DESTINO)
        )

        integrados.unpersist()

        seccion("[6/6] VERIFICACION DE RESULTADOS")

        resultado = spark.read.parquet(RUTA_DESTINO)

        n_almacenados = resultado.count()

        validar_claves(
            resultado,
            CLAVES + ["enfermedad"],
            "Registros almacenados"
        )

        if n_almacenados != n_integrados:
            raise ValueError(
                "La cantidad almacenada no coincide"
            )

        resultado.groupBy(
            "enfermedad",
            "anio"
        ).count().show()

        seccion("RESUMEN DE INTEGRACION")

        print(f"Eventos epidemiologicos: {n_casos}")
        print(f"Eventos climaticos: {n_clima}")
        print(f"Registros integrados: {n_integrados}")
        print(f"Registros almacenados: {n_almacenados}")
        print(f"Sin clima: {sin_clima}")
        print(f"Clima incompleto: {clima_incompleto}")
        print(f"Sin poblacion valida: {sin_poblacion}")
        print(f"Sin tasa epidemiologica: {sin_tasa}")
        print(f"Destino: {RUTA_DESTINO}")
        print("Estado: COMPLETADO")
        print("=" * 65)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
