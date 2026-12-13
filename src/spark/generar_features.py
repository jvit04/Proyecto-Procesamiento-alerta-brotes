
"""
VISIO - Generacion de variables predictivas.

Utiliza historicos anteriores a la reproduccion
y eventos recibidos mediante Structured Streaming.

No utiliza etiquetas futuras ni sustituye
registros ausentes por cero.
"""

from datetime import date, timedelta

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType


HDFS = "hdfs://namenode:9000"

HISTORICOS = f"{HDFS}/processed/parquet"
EVENTOS = f"{HDFS}/processed/streaming/eventos"
INTEGRADOS = f"{HDFS}/processed/integrados/eventos"
DESTINO = f"{HDFS}/processed/features/eventos"

CLAVES = ["anio", "se", "provincia"]


@F.udf(DateType())
def fecha_semana(anio, se):
    if anio is None or se is None:
        return None

    try:
        return date.fromisocalendar(
            int(anio), int(se), 1
        )
    except ValueError:
        return None


def seccion(titulo):
    print("\n" + "=" * 65)
    print(titulo)
    print("=" * 65)


def agregar_fecha(df):

    df = (
        df.withColumn(
            "fecha_semana",
            fecha_semana("anio", "se")
        )
        .withColumn(
            "dia_indice",
            F.datediff(
                "fecha_semana",
                F.lit("1970-01-01")
            )
        )
    )

    if df.filter(
        F.col("fecha_semana").isNull()
    ).count():

        raise ValueError(
            "Existen semanas incompatibles "
            "con el calendario ISO"
        )

    return df

def seleccionar_contexto(df, inicio, semanas=7):
    """
    Selecciona el contexto historico necesario
    antes de validar las fechas ISO.

    No modifica los datos originales.
    """

    limite = inicio - timedelta(weeks=semanas)

    iso_inicio = inicio.isocalendar()
    iso_limite = limite.isocalendar()

    clave_inicio = iso_inicio[0] * 100 + iso_inicio[1]

    clave_limite = iso_limite[0] * 100 + iso_limite[1]

    print(
        f"Ventana historica: {limite} "
        f"hasta {inicio} (exclusivo)"
    )

    contexto = (
        df.withColumn(
            "_clave_temporal",
            F.col("anio") * 100 + F.col("se")
        )
        .filter(
            (F.col("_clave_temporal") >= clave_limite)
            & (F.col("_clave_temporal") < clave_inicio)
        )
        .drop("_clave_temporal")
    )

    contexto = agregar_fecha(contexto)

    return contexto.filter(
        (F.col("fecha_semana") >= F.lit(limite))
        & (F.col("fecha_semana") < F.lit(inicio))
    )

def validar_unicidad(df, claves, nombre):

    duplicados = (
        df.groupBy(*claves)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicados:
        raise ValueError(
            f"{nombre}: {duplicados} claves duplicadas"
        )

    print(f"{nombre}: claves duplicadas = 0")


def rezago(ventana, columna, semanas):

    desplazamiento = -7 * semanas

    return F.first(
        columna,
        ignorenulls=False
    ).over(
        ventana.rangeBetween(
            desplazamiento,
            desplazamiento
        )
    )


def ventana_completa(
    ventana, columna, semanas, operacion
):

    rango = ventana.rangeBetween(
        -7 * (semanas - 1),
        0
    )

    cantidad = F.count(columna).over(rango)

    if operacion == "sum":
        valor = F.sum(columna).over(rango)
    else:
        valor = F.avg(columna).over(rango)

    return F.when(
        cantidad == semanas,
        valor
    )


def main():

    spark = (
        SparkSession.builder
        .appName("Visio-Generacion-Features")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        seccion("[1/7] CARGA DE EVENTOS")

        integrados = spark.read.parquet(INTEGRADOS)
        eventos = spark.read.parquet(EVENTOS)

        n_integrados = integrados.count()

        print(
            "Registros integrados:",
            n_integrados
        )

        if n_integrados == 0:
            raise ValueError(
                "No existen registros integrados"
            )

        casos_actuales = (
            eventos
            .filter(
                F.col("topic") == "casos-reportados"
            )
            .select(
                *CLAVES,
                "enfermedad",
                "tasa_nueva"
            )
            .withColumn(
                "es_evento",
                F.lit(True)
            )
        )

        clima_actual = (
            eventos
            .filter(F.col("topic") == "clima")
            .select(
                *CLAVES,
                "lluvia_mm",
                "temp_media",
                "dias"
            )
            .withColumn(
                "es_evento",
                F.lit(True)
            )
        )

        casos_actuales = agregar_fecha(
            casos_actuales
        )

        clima_actual = agregar_fecha(
            clima_actual
        )

        validar_unicidad(
            casos_actuales,
            CLAVES + ["enfermedad"],
            "Eventos epidemiologicos"
        )

        validar_unicidad(
            clima_actual,
            CLAVES,
            "Eventos climaticos"
        )

        seccion("[2/7] CONTEXTO HISTORICO")

        inicio_casos = casos_actuales.agg(
            F.min("fecha_semana")
        ).first()[0]

        inicio_clima = clima_actual.agg(
            F.min("fecha_semana")
        ).first()[0]

        if inicio_casos is None or inicio_clima is None:
            raise ValueError(
                "Faltan eventos de alguna fuente"
            )

        inicio = min(inicio_casos, inicio_clima)

        print("Inicio de reproduccion:", inicio)

        dengue = (
            spark.read.parquet(
                f"{HISTORICOS}/incidencia_dengue_tasa"
            )
            .select(*CLAVES, "tasa_nueva")
            .withColumn(
                "enfermedad",
                F.lit("dengue")
            )
        )

        leptospirosis = (
            spark.read.parquet(
                f"{HISTORICOS}/incidencia_leptospirosis_tasa"
            )
            .select(*CLAVES, "tasa_nueva")
            .withColumn(
                "enfermedad",
                F.lit("leptospirosis")
            )
        )

        casos_historicos = (
            dengue.unionByName(leptospirosis)
            .withColumn(
                "es_evento",
                F.lit(False)
            )
        )

        clima_historico = (
            spark.read.parquet(
                f"{HISTORICOS}/clima_provincias_semanal"
            )
            .select(
                *CLAVES,
                "lluvia_mm",
                "temp_media",
                "dias"
            )
            .withColumn(
                "es_evento",
                F.lit(False)
            )
        )

        casos_historicos = seleccionar_contexto(
            casos_historicos,
            inicio,
            semanas=7
        )

        clima_historico = seleccionar_contexto(
            clima_historico,
            inicio,
            semanas=7
        )

        print(
            "Contexto epidemiologico:",
            casos_historicos.count()
        )

        print(
            "Contexto climatico:",
            clima_historico.count()
        )

        casos = casos_historicos.unionByName(
            casos_actuales
        )

        clima = clima_historico.unionByName(
            clima_actual
        )

        validar_unicidad(
            casos,
            CLAVES + ["enfermedad"],
            "Serie epidemiologica"
        )

        validar_unicidad(
            clima,
            CLAVES,
            "Serie climatica"
        )

        seccion("[3/7] VARIABLES EPIDEMIOLOGICAS")

        ventana_casos = (
            Window.partitionBy(
                "provincia",
                "enfermedad"
            )
            .orderBy("dia_indice")
        )

        features_casos = (
            casos
            .withColumn(
                "tasa_lag1",
                rezago(
                    ventana_casos,
                    "tasa_nueva",
                    1
                )
            )
            .withColumn(
                "tasa_lag2",
                rezago(
                    ventana_casos,
                    "tasa_nueva",
                    2
                )
            )
            .withColumn(
                "tasa_media4",
                ventana_completa(
                    ventana_casos,
                    "tasa_nueva",
                    4,
                    "avg"
                )
            )
        )

        features_casos = (
            features_casos
            .filter(F.col("es_evento"))
            .select(
                *CLAVES,
                "enfermedad",
                "fecha_semana",
                "tasa_lag1",
                "tasa_lag2",
                "tasa_media4"
            )
        )

        seccion("[4/7] VARIABLES CLIMATICAS")

        # No considerar semanas climaticas parciales
        # como observaciones semanales completas.

        clima = (
            clima
            .withColumn(
                "lluvia_valida",
                F.when(
                    (F.col("dias") == 7)
                    & (F.col("lluvia_mm") >= 0),
                    F.col("lluvia_mm")
                )
            )
            .withColumn(
                "temperatura_valida",
                F.when(
                    F.col("dias") == 7,
                    F.col("temp_media")
                )
            )
        )

        ventana_clima = (
            Window.partitionBy("provincia")
            .orderBy("dia_indice")
        )

        features_clima = clima

        for semanas in range(1, 5):

            features_clima = (
                features_clima.withColumn(
                    f"lluvia_lag{semanas}",
                    rezago(
                        ventana_clima,
                        "lluvia_valida",
                        semanas
                    )
                )
            )

        features_clima = (
            features_clima
            .withColumn(
                "lluvia_acum4",
                ventana_completa(
                    ventana_clima,
                    "lluvia_valida",
                    4,
                    "sum"
                )
            )
            .withColumn(
                "lluvia_acum8",
                ventana_completa(
                    ventana_clima,
                    "lluvia_valida",
                    8,
                    "sum"
                )
            )
            .withColumn(
                "temp_media4",
                ventana_completa(
                    ventana_clima,
                    "temperatura_valida",
                    4,
                    "avg"
                )
            )
            .filter(F.col("es_evento"))
            .select(
                *CLAVES,
                "lluvia_lag1",
                "lluvia_lag2",
                "lluvia_lag3",
                "lluvia_lag4",
                "lluvia_acum4",
                "lluvia_acum8",
                "temp_media4"
            )
        )

        seccion("[5/7] INTEGRACION DE FEATURES")

        resultado = (
            integrados
            .join(
                features_casos,
                CLAVES + ["enfermedad"],
                "left"
            )
            .join(
                features_clima,
                CLAVES,
                "left"
            )
        )

        variables = [
            "tasa_nueva",
            "tasa_lag1",
            "tasa_lag2",
            "tasa_media4",
            "lluvia_mm",
            "lluvia_lag1",
            "lluvia_lag2",
            "lluvia_lag3",
            "lluvia_lag4",
            "lluvia_acum4",
            "lluvia_acum8",
            "temp_media",
            "temp_media4"
        ]

        faltantes = F.lit(0)

        for variable in variables:

            invalida = (
                F.col(variable).isNull()
                | F.isnan(F.col(variable))
            )

            faltantes = (
                faltantes
                + F.when(invalida, 1).otherwise(0)
            )

        resultado = (
            resultado
            .withColumn(
                "features_faltantes",
                faltantes
            )
            .withColumn(
                "features_completas",
                (F.col("features_faltantes") == 0)
                & F.coalesce(
                    F.col("clima_completo"),
                    F.lit(False)
                )
            )
            .withColumn(
                "features_version",
                F.lit(1)
            )
            .withColumn(
                "features_generadas_en",
                F.current_timestamp()
            )
            .cache()
        )

        n_resultado = resultado.count()

        if n_resultado != n_integrados:
            raise ValueError(
                "La generacion de features "
                "altero el numero de registros"
            )

        validar_unicidad(
            resultado,
            CLAVES + ["enfermedad"],
            "Features generadas"
        )

        seccion("[6/7] CONTROL DE CALIDAD")

        resultado.groupBy(
            "enfermedad",
            "features_completas"
        ).count().show(truncate=False)

        resultado.agg(
            *[
                F.sum(
                    F.when(
                        F.col(c).isNull()
                        | F.isnan(F.col(c)),
                        1
                    ).otherwise(0)
                ).alias(c)
                for c in variables
            ]
        ).show(vertical=True)

        print("\nEjemplo: GUAYAS - DENGUE")

        resultado.filter(
            (F.col("provincia") == "GUAYAS")
            & (F.col("enfermedad") == "dengue")
        ).select(
            "anio",
            "se",
            "tasa_nueva",
            "tasa_lag1",
            "lluvia_mm",
            "lluvia_lag1",
            "lluvia_lag2",
            "lluvia_lag3",
            "lluvia_lag4",
            "features_completas"
        ).orderBy(
            "anio", "se"
        ).show(20, truncate=False)

        completos = resultado.filter(
            F.col("features_completas")
        ).count()

        seccion("[7/7] ALMACENAMIENTO")

        (
            resultado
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
            .parquet(DESTINO)
        )

        resultado.unpersist()

        almacenados = spark.read.parquet(
            DESTINO
        ).count()

        if almacenados != n_integrados:
            raise ValueError(
                "Cantidad almacenada incorrecta"
            )

        seccion("RESUMEN DE FEATURES")

        print("Registros de entrada:", n_integrados)
        print("Registros generados:", n_resultado)
        print("Registros almacenados:", almacenados)
        print("Features completas:", completos)

        print(
            "Features incompletas:",
            n_resultado - completos
        )

        print(
            "Cobertura de features:",
            f"{completos / n_resultado:.2%}"
        )

        print("Destino:", DESTINO)
        print("Estado: COMPLETADO")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
