
"""
procesamiento_batch_v2.py

Proyecto Procesamiento.
Conversion de datasets CSV almacenados en HDFS
a formato Parquet con particionamiento temporal.

Incluye tratamiento especial para las bitacoras
de cobertura con semanas epidemiologicas desconocidas.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# Configuracion de almacenamiento HDFS
HDFS = "hdfs://namenode:9000"
ORIGEN = f"{HDFS}/processed/v2/csv"
DESTINO = f"{HDFS}/processed/v2/parquet"


# Datasets disponibles
DATASETS = [
    "agua_estancada_ecuador",
    "agua_estancada_semanal",
    "densidad_provincias",
    "features_dengue",
    "lluvia_chirps_progreso",
    "lluvia_chirps_semanal",
    "canal_endemico",
    "canal_leptospirosis",
    "casos_dengue_acumulado",
    "casos_leptospirosis_acumulado",
    "clima_provincias_semanal",
    "cobertura_extraccion",
    "cobertura_leptospirosis",
    "incidencia_dengue_semanal",
    "incidencia_dengue_tasa",
    "incidencia_leptospirosis_tasa",
    "poblacion_provincias",
    "serie_etiquetada",
    "serie_etiquetada_leptospirosis",
    "tasas_dengue_acumulado",
]


# Bitacoras que permiten semanas desconocidas
DATASETS_COBERTURA = {
    "cobertura_extraccion",
    "cobertura_leptospirosis",
}


def procesar_dataset(spark, nombre):
    """
    Lee un dataset CSV desde HDFS, valida sus claves
    temporales y lo almacena en formato Parquet.
    """

    entrada = f"{ORIGEN}/{nombre}.csv"
    salida = f"{DESTINO}/{nombre}"

    print(f"\nProcesando: {nombre}")

    # 1. Leer CSV desde HDFS
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .option("mode", "FAILFAST")
        .csv(entrada)
    )

    particiones = []
    es_cobertura = nombre in DATASETS_COBERTURA

    # 2. Identificar y validar la columna anio
    if "anio" in df.columns:
        df = df.withColumn(
            "anio",
            F.col("anio").cast("int")
        )

        anios_invalidos = df.filter(
            F.col("anio").isNull()
        ).count()

        if anios_invalidos > 0:
            raise ValueError(
                f"{nombre}: {anios_invalidos} "
                "registros con anio invalido"
            )

        particiones.append("anio")

    # 3. Identificar y validar la semana epidemiologica
    if "se" in df.columns:

        # Conservar temporalmente el valor original
        df = df.withColumn(
            "_se_original",
            F.col("se").cast("string")
        )

        df = df.withColumn(
            "se",
            F.col("se").cast("int")
        )

        # Detectar valores no vacios que no pudieron
        # convertirse a numeros enteros.
        conversiones_invalidas = df.filter(
            F.col("_se_original").isNotNull()
            & (F.trim(F.col("_se_original")) != "")
            & F.col("se").isNull()
        ).count()

        if conversiones_invalidas > 0:
            raise ValueError(
                f"{nombre}: {conversiones_invalidas} "
                "semanas con formato invalido"
            )

        df = df.drop("_se_original")

        # Las semanas no nulas deben estar entre 1 y 53.
        semanas_fuera_rango = df.filter(
            F.col("se").isNotNull()
            & ~F.col("se").between(1, 53)
        ).count()

        if semanas_fuera_rango > 0:
            raise ValueError(
                f"{nombre}: {semanas_fuera_rango} "
                "semanas fuera del rango 1-53"
            )

        semanas_desconocidas = df.filter(
            F.col("se").isNull()
        ).count()

        if es_cobertura:

            # Las bitacoras pueden contener semanas
            # desconocidas. Se conservan estos registros.
            print(
                f"  Semanas desconocidas: "
                f"{semanas_desconocidas}"
            )

            print(
                "  Bitacora particionada solo por anio"
            )

        else:

            # Los datasets epidemiologicos y climaticos
            # requieren semanas epidemiologicas validas.
            if semanas_desconocidas > 0:
                raise ValueError(
                    f"{nombre}: {semanas_desconocidas} "
                    "registros sin semana epidemiologica"
                )

            particiones.append("se")

    # 4. Contar registros originales
    filas_originales = df.count()

    if filas_originales == 0:
        raise ValueError(
            f"{nombre}: dataset vacio"
        )

    # 5. Distribuir los datos antes de escribir
    if particiones:
        df = df.repartition(4, *particiones)
    else:
        df = df.coalesce(1)

    # 6. Configurar escritura en formato Parquet
    writer = (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
    )

    if particiones:
        writer = writer.partitionBy(*particiones)

    # 7. Almacenar en HDFS
    writer.parquet(salida)

    # 8. Leer el resultado para verificar integridad
    resultado = spark.read.parquet(salida)
    filas_parquet = resultado.count()

    if filas_originales != filas_parquet:
        raise ValueError(
            f"{nombre}: diferencia en el numero de filas. "
            f"CSV={filas_originales}, "
            f"Parquet={filas_parquet}"
        )

    # 9. Mostrar resultados
    print(f"  Filas CSV: {filas_originales:,}")
    print(f"  Filas Parquet: {filas_parquet:,}")
    print(f"  Particiones: {particiones or 'Ninguna'}")
    print(f"  Destino: {salida}")
    print("  Estado: OK")

    return filas_parquet


def main():
    """
    Ejecuta el procesamiento batch de todos los datasets.
    """

    spark = (
        SparkSession.builder
        .appName("Visio-Procesamiento-Batch-V2")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    total_filas = 0
    completados = 0

    try:
        print("\n========================================")
        print(" VISIO - Procesamiento Batch")
        print("========================================")

        for nombre in DATASETS:

            filas = procesar_dataset(spark, nombre)

            total_filas += filas
            completados += 1

        print("\n========================================")
        print(" RESUMEN DEL PROCESAMIENTO")
        print("========================================")
        print(
            f"Datasets procesados: "
            f"{completados}/{len(DATASETS)}"
        )
        print(f"Total de filas: {total_filas:,}")
        print(f"Destino: {DESTINO}")
        print("Estado: COMPLETADO")
        print("========================================")

    except Exception as error:

        print("\n========================================")
        print(" ERROR EN EL PROCESAMIENTO")
        print("========================================")
        print(f"Datasets completados: {completados}")
        print(f"Error: {error}")
        print("========================================")

        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
