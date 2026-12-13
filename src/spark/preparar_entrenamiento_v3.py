"""VISIO V3: incidencias reconstruidas, objetivo futuro y cobertura explícita."""
from pyspark.sql import SparkSession, functions as F
from features_comunes import generar, calendario, validar, VARIABLES

BASE='hdfs://namenode:9000/processed/v3'
BASE_V2='hdfs://namenode:9000/processed/v2/parquet'
CORREGIDOS={'incidencia_dengue_tasa','incidencia_leptospirosis_tasa','clima_provincias_semanal'}
DESTINO=f'{BASE}/features/entrenamiento'

def main():
    spark=SparkSession.builder.appName('Visio-Preparar-Entrenamiento-V3').config('spark.sql.shuffle.partitions','4').getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    try:
        for nombre in sorted(CORREGIDOS):
            datos=spark.read.option('header',True).option('inferSchema',True).option('mode','FAILFAST').csv(f'{BASE}/csv/{nombre}.csv')
            for columna in ['anio','se']:
                datos=datos.withColumn(columna,F.col(columna).cast('int'))
            n=datos.count()
            validar(datos,['anio','se','provincia'],nombre)
            datos.repartition(4).write.mode('overwrite').partitionBy('anio','se').parquet(f'{BASE}/parquet/{nombre}')
            if spark.read.parquet(f'{BASE}/parquet/{nombre}').count()!=n:
                raise ValueError(f'Conteo inconsistente: {nombre}')
            print(f'VISIO V3: {nombre}: {n} filas',flush=True)
        def leer(n):
            ruta=f'{BASE}/parquet/{n}' if n in CORREGIDOS else f'{BASE_V2}/{n}'
            return spark.read.parquet(ruta)
        casos=leer('incidencia_dengue_tasa').select('anio','se','provincia','tasa_nueva').withColumn('enfermedad',F.lit('dengue')).unionByName(leer('incidencia_leptospirosis_tasa').select('anio','se','provincia','tasa_nueva').withColumn('enfermedad',F.lit('leptospirosis')))
        c=calendario(casos).cache()
        print('Registros incompatibles ISO:',c.filter('fecha_semana IS NULL').count())
        c=c.filter('fecha_semana IS NOT NULL')
        validar(c,['enfermedad','provincia','anio','se'],'incidencia')
        # Canal de entrenamiento leave-one-year-out; validacion y prueba contra 2020-2023.
        k=['enfermedad','provincia','se']
        base=c.filter(F.col('anio').between(2020,2023))
        # Referencia fija de 2020-2023; excluir el propio año de train.
        # stddev_pop calcula la desviación de forma numéricamente estable.
        actual=c.select(*k,'anio','fecha_semana','tasa_nueva').alias('a')
        ref=base.select(*k,'anio','tasa_nueva').alias('r')
        pares=actual.join(ref, (F.col('a.enfermedad')==F.col('r.enfermedad')) & (F.col('a.provincia')==F.col('r.provincia')) & (F.col('a.se')==F.col('r.se')) & (F.col('a.anio')!=F.col('r.anio')), 'inner')
        referencias=pares.select(*[F.col('a.'+x).alias(x) for x in ['enfermedad','provincia','fecha_semana','tasa_nueva']],F.col('r.tasa_nueva').alias('referencia'))
        etiquetas=referencias.groupBy('enfermedad','provincia','fecha_semana','tasa_nueva').agg(F.count('referencia').alias('n_ref'),F.avg('referencia').alias('media'),F.stddev_pop('referencia').alias('desv')).filter('n_ref >= 3')
        etiquetas=etiquetas.withColumn('limite',F.col('media')+2*F.col('desv'))
        etiquetas=etiquetas.select('enfermedad','provincia','fecha_semana',(F.col('tasa_nueva')>F.col('limite')).cast('int').alias('brote')).cache()
        features=generar(casos,leer('clima_provincias_semanal'),leer('agua_estancada_ecuador'),leer('densidad_provincias')).withColumn('features_version',F.lit(3)).cache()
        print('Cobertura de features antes de etiquetar:')
        features.groupBy('enfermedad').agg(F.count('*').alias('filas'),F.avg('features_faltantes').alias('faltantes_promedio')).show()
        df=features
        for h in (2,3,4):
            e=etiquetas.select('enfermedad','provincia',F.date_sub('fecha_semana',7*h).alias('fecha_semana'),F.col('brote').alias(f'brote_t{h}'))
            df=df.join(e,['enfermedad','provincia','fecha_semana'],'left')
        completo=F.col('brote_t2').isNotNull() & F.col('brote_t3').isNotNull() & F.col('brote_t4').isNotNull()
        positivo=F.greatest('brote_t2','brote_t3','brote_t4')==1
        df=df.withColumn('cobertura_completa',completo).withColumn('label',F.when(positivo,1.0).when(completo,0.0)).filter('label IS NOT NULL')
        # Jueves de t+4 determina el año ISO. Excluir horizontes entre particiones.
        fin=F.year(F.date_add('fecha_semana',31))
        df=df.withColumn('particion',F.when((F.col('anio').between(2020,2023))&(fin<=2023),'train').when((F.col('anio')==2024)&(fin==2024),'validacion').when((F.col('anio').between(2025,2026))&(fin<=2026),'test')).filter('particion IS NOT NULL')
        # Misma condición de disponibilidad mínima que el streaming V2.
        elegible=F.lit(True)
        for v in ['tasa_actual','lluvia_actual','temp_actual','hum_actual']:
            elegible=elegible & F.col(v).isNotNull() & ~F.isnan(F.col(v).cast('double'))
        df=df.withColumn('elegible',elegible).cache()
        print('=== VISIO V3: COBERTURA OPERATIVA ANTES DE FILTRAR ===')
        df.groupBy('enfermedad','particion','elegible').count().orderBy('enfermedad','particion','elegible').show(30,False)
        df=df.filter('elegible').select('enfermedad','provincia','anio','fecha_semana','particion','label','cobertura_completa','features_faltantes','features_version',*VARIABLES).cache()
        print('=== VISIO V3: HORIZONTES COMPLETOS ===')
        df.filter('cobertura_completa').groupBy('enfermedad','particion','label').count().orderBy('enfermedad','particion','label').show(30,False)
        print('=== VISIO: DISTRIBUCION FINAL ===')
        df.groupBy('enfermedad','particion','label').count().orderBy('enfermedad','particion','label').show(30,False)
        print('=== FALTANTES POR ENFERMEDAD ===')
        df.groupBy('enfermedad').agg(*[F.sum(F.when(F.col(v).isNull(),1).otherwise(0)).alias(v) for v in VARIABLES]).show(vertical=True)
        n=df.count()
        if not n: raise ValueError('Sin filas elegibles')
        for enfermedad in ('dengue','leptospirosis'):
            for particion in ('train','validacion','test'):
                q=df.filter((F.col('enfermedad')==enfermedad)&(F.col('particion')==particion))
                if particion!='train': q=q.filter('cobertura_completa')
                clases={r.label for r in q.select('label').distinct().collect()}
                if clases!={0.0,1.0}: raise ValueError(f'{enfermedad}/{particion}: falta una clase en población evaluable')
        df.coalesce(2).write.mode('overwrite').partitionBy('enfermedad','particion').parquet(DESTINO)
        almacenadas=spark.read.parquet(DESTINO).count()
        if n!=almacenadas: raise ValueError('Conteo inconsistente')
        print(f'VISIO: {almacenadas} filas almacenadas en {DESTINO}')
    finally:
        spark.stop()

if __name__=='__main__': main()
