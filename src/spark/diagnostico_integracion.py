
"""
VISIO - Diagnostico de integracion epidemiologica y climatica.
Auditoria de solo lectura.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

HDFS = "hdfs://namenode:9000"

RUTA_EVENTOS = f"{HDFS}/processed/streaming/eventos"
RUTA_HISTORICOS = f"{HDFS}/processed/parquet"

CLAVES = ["anio", "se", "provincia"]


def seccion(titulo):
    print("\n" + "=" * 65)
    print(titulo)
    print("=" * 65)


def main():

    spark = (
        SparkSession.builder
        .appName("Visio-Diagnostico-Integracion")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        eventos = spark.read.parquet(RUTA_EVENTOS)

        seccion("[1/6] ESQUEMA DE EVENTOS STREAMING")

        eventos.printSchema()

        casos = eventos.filter(
            F.col("topic") == "casos-reportados"
        )

        clima = eventos.filter(
            F.col("topic") == "clima"
        )

        seccion("[2/6] COBERTURA DE EVENTOS")

        print(f"Eventos epidemiologicos: {casos.count()}")
        print(f"Eventos climaticos: {clima.count()}")

        casos.groupBy("enfermedad").count().show(
            truncate=False
        )

        seccion("[3/6] VALIDACION DE CLAVES")

        duplicados_clima = (
            clima.groupBy(*CLAVES)
            .count()
            .filter(F.col("count") > 1)
        )

        duplicados_casos = (
            casos.groupBy(*CLAVES, "enfermedad")
            .count()
            .filter(F.col("count") > 1)
        )

        n_dup_clima = duplicados_clima.count()
        n_dup_casos = duplicados_casos.count()

        print(
            "Claves climaticas duplicadas:",
            n_dup_clima
        )

        print(
            "Claves epidemiologicas duplicadas:",
            n_dup_casos
        )

        if n_dup_clima or n_dup_casos:
            raise ValueError(
                "Existen claves duplicadas. Revisar antes de integrar."
            )

        seccion("[4/6] COMPATIBILIDAD ENTRE FUENTES")

        clima_claves = clima.select(*CLAVES).distinct()

        coincidencias = casos.join(
            clima_claves,
            CLAVES,
            "left_semi"
        )

        sin_clima = casos.join(
            clima_claves,
            CLAVES,
            "left_anti"
        )

        print(
            "Eventos con coincidencia climatica:",
            coincidencias.count()
        )

        print(
            "Eventos sin coincidencia climatica:",
            sin_clima.count()
        )

        sin_clima.select(
            *CLAVES,
            "enfermedad"
        ).show(30, truncate=False)

        seccion("[5/6] PRUEBA DE INTEGRACION")

        casos_base = casos.select(
            *CLAVES,
            "enfermedad",
            "tasa_nueva"
        )

        clima_base = clima.select(
            *CLAVES,
            "lluvia_mm",
            "temp_media",
            "dias"
        )

        integrados = casos_base.join(
            clima_base,
            CLAVES,
            "left"
        )

        integrados.orderBy(
            "anio",
            "se",
            "provincia",
            "enfermedad"
        ).show(15, truncate=False)

        print("Registros integrados:", integrados.count())

        print("Registros con lluvia desconocida:")

        integrados.filter(
            F.col("lluvia_mm").isNull()
        ).groupBy("enfermedad").count().show()

        seccion("[6/6] ESQUEMAS DE DATOS HISTORICOS")

        datasets = [
            "serie_etiquetada",
            "serie_etiquetada_leptospirosis",
            "clima_provincias_semanal",
            "poblacion_provincias"
        ]

        for nombre in datasets:

            print(f"\nDataset: {nombre}")

            df = spark.read.parquet(
                f"{RUTA_HISTORICOS}/{nombre}"
            )

            df.printSchema()

        seccion("DIAGNOSTICO COMPLETADO")

        print("Modo: SOLO LECTURA")
        print("Archivos modificados: 0")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
