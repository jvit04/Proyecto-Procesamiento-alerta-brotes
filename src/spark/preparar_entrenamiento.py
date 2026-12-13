"""VISIO V2: features historicas y objetivo exacto a 2-4 semanas."""
from pyspark.sql import SparkSession, functions as F
from features_comunes import generar, calendario, validar, VARIABLES

BASE='hdfs://namenode:9000/processed/v2'
DESTINO=f'{BASE}/features/entrenamiento'

def main():
    spark=SparkSession.builder.appName('Visio-Preparar-Entrenamiento-V2').config('spark.sql.shuffle.partitions','4').getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    try:
        def leer(n): return spark.read.parquet(f'{BASE}/parquet/{n}')
        casos=leer('incidencia_dengue_tasa').select('anio','se','provincia','tasa_nueva').withColumn('enfermedad',F.lit('dengue')).unionByName(leer('incidencia_leptospirosis_tasa').select('anio','se','provincia','tasa_nueva').withColumn('enfermedad',F.lit('leptospirosis')))
        c=calendario(casos).cache()
        print('Registros incompatibles ISO:',c.filter('fecha_semana IS NULL').count())
        c=c.filter('fecha_semana IS NOT NULL')
        validar(c,['enfermedad','provincia','anio','se'],'incidencia')
        # Canal de entrenamiento leave-one-year-out; validacion y prueba contra 2020-2023.
        k=['enfermedad','provincia','se']
        base=c.filter(F.col('anio').between(2020,2023))
        a=base.groupBy(*k).agg(F.count('tasa_nueva').alias('n'),F.sum('tasa_nueva').alias('s'),F.sum(F.col('tasa_nueva')**2).alias('ss'))
        etiquetas=c.join(a,k,'left')
        train=F.col('anio').between(2020,2023)
        etiquetas=etiquetas.withColumn('n_ref',F.col('n')-F.when(train,1).otherwise(0)).withColumn('s_ref',F.col('s')-F.when(train,F.col('tasa_nueva')).otherwise(0)).withColumn('ss_ref',F.col('ss')-F.when(train,F.col('tasa_nueva')**2).otherwise(0)).filter('n_ref >= 3')
        media=F.col('s_ref')/F.col('n_ref')
        limite=media+2*F.sqrt(F.greatest(F.lit(0.0),F.col('ss_ref')/F.col('n_ref')-media**2))
        piso=F.when(F.col('enfermedad')=='dengue',1.0).otherwise(0.3)
        etiquetas=etiquetas.select('enfermedad','provincia','fecha_semana',((F.col('tasa_nueva')>limite)&(F.col('tasa_nueva')>=piso)).cast('int').alias('brote')).cache()
        features=generar(casos,leer('clima_provincias_semanal'),leer('agua_estancada_ecuador'),leer('densidad_provincias')).cache()
        print('Cobertura de features antes de etiquetar:')
        features.groupBy('enfermedad').agg(F.count('*').alias('filas'),F.avg('features_faltantes').alias('faltantes_promedio')).show()
        df=features
        for h in (2,3,4):
            e=etiquetas.select('enfermedad','provincia',F.date_sub('fecha_semana',7*h).alias('fecha_semana'),F.col('brote').alias(f'brote_t{h}'))
            df=df.join(e,['enfermedad','provincia','fecha_semana'],'left')
        # Positivo: al menos un brote confirmado.
        # Negativo: las tres semanas observadas sin brote.
        # Desconocido: evidencia insuficiente.

        positivo = (
            (F.col("brote_t2") == 1)
            | (F.col("brote_t3") == 1)
            | (F.col("brote_t4") == 1)
        )

        negativo = (
            (F.col("brote_t2") == 0)
            & (F.col("brote_t3") == 0)
            & (F.col("brote_t4") == 0)
        )

        df = (
            df.withColumn(
                "label",
                F.when(positivo, F.lit(1.0))
                .when(negativo, F.lit(0.0))
                .otherwise(F.lit(None).cast("double"))
            )
            .filter(F.col("label").isNotNull())
        )
        # No cruzar el limite de la particion, usando el anio ISO de la fecha objetivo.
        fin=F.year(F.date_add('fecha_semana',31)) # jueves de la semana t+4
        df=df.withColumn('particion',F.when((F.col('anio')<=2023)&(fin<=2023),'train').when((F.col('anio')==2024)&(fin==2024),'validacion').when((F.col('anio')>=2025)&(fin<=2026),'test')).filter('particion IS NOT NULL')
        df=df.select('enfermedad','provincia','anio','fecha_semana','particion','label','features_faltantes','features_version',*VARIABLES).cache()
        print('=== VISIO: DISTRIBUCION FINAL ===')
        df.groupBy('enfermedad','particion','label').count().orderBy('enfermedad','particion','label').show(30,False)
        print('=== FALTANTES POR ENFERMEDAD ===')
        df.groupBy('enfermedad').agg(*[F.sum(F.when(F.col(v).isNull(),1).otherwise(0)).alias(v) for v in VARIABLES]).show(vertical=True)
        n=df.count()
        if not n: raise ValueError('Sin filas elegibles')
        df.coalesce(2).write.mode('overwrite').partitionBy('enfermedad','particion').parquet(DESTINO)
        almacenadas=spark.read.parquet(DESTINO).count()
        if n!=almacenadas: raise ValueError('Conteo inconsistente')
        print(f'VISIO: {almacenadas} filas almacenadas en {DESTINO}')
    finally:
        spark.stop()

if __name__=='__main__': main()
