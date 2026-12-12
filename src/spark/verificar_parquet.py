
"""
Visio - Auditoria de datasets historicos en HDFS.
No modifica los archivos existentes.
"""

from pyspark.sql import SparkSession

RUTA = "hdfs://namenode:9000/processed/parquet"

spark = (
    SparkSession.builder
    .appName("Visio-Auditoria-Parquet")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    jvm = spark._jvm

    conf = spark._jsc.hadoopConfiguration()

    ruta = jvm.org.apache.hadoop.fs.Path(RUTA)

    fs = ruta.getFileSystem(conf)

    datasets = sorted(
        archivo.getPath().getName()
        for archivo in fs.listStatus(ruta)
        if archivo.isDirectory()
        and not archivo.getPath().getName().startswith("_")
    )

    total = 0

    print("\n" + "=" * 65)
    print(" VISIO - AUDITORIA DE DATASETS PARQUET")
    print("=" * 65)

    for nombre in datasets:
        df = spark.read.parquet(f"{RUTA}/{nombre}")

        filas = df.count()

        total += filas

        print(f"{nombre:<45} {filas:>8,}")

    print("=" * 65)
    print(f"Datasets disponibles: {len(datasets)}")
    print(f"Total de filas: {total:,}")
    print(f"Origen: {RUTA}")
    print("Modo: SOLO LECTURA")

    if len(datasets) == 14 and total == 44520:
        print("Estado: VERIFICADO")
    else:
        print("Estado: REVISAR CAMBIOS EN LOS DATOS")

    print("=" * 65)

finally:
    spark.stop()
