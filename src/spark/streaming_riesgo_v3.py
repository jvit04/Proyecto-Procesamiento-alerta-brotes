"""Visio: replay V2, inferencia por microbatch, sin etiquetas futuras."""
import argparse, json
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from features_comunes import generar, calendario, CLAVES, VARIABLES

HDFS='hdfs://namenode:9000'
BASE=HDFS+'/processed/v3/parquet'
EVENTOS=HDFS+'/processed/v3/streaming/lotes_riesgo'
CHECK=HDFS+'/checkpoints/streaming/v3/riesgo'
BROKER='kafka:9092'
SCHEMA=StructType([StructField(c,StringType()) for c in ['event_id','provincia','enfermedad','fuente_lluvia']]+[StructField(c,IntegerType()) for c in ['schema_version','anio','se','dias']]+[StructField(c,DoubleType()) for c in ['tasa_nueva','lluvia_mm','temp_media','humedad']])

def main():
    p=argparse.ArgumentParser(); p.add_argument('--modo',choices=['prueba','continuo'],default='prueba'); args=p.parse_args()
    spark=SparkSession.builder.appName('Visio-Streaming-Riesgo-V3').config('spark.sql.shuffle.partitions','2').getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    modelos={}; config={}
    for e in ['dengue','leptospirosis']:
        config[e]=json.loads(spark.read.text(HDFS+f'/models/v3/{e}/metricas').first().value)
        modelos[e]=PipelineModel.load(config[e]['ruta_modelo'])
    def leer(n): return spark.read.parquet((HDFS+'/processed/v2/parquet' if n in ('agua_estancada_ecuador','densidad_provincias') else BASE)+'/'+n)
    casos_hist=leer('incidencia_dengue_tasa').select(*CLAVES,'tasa_nueva').withColumn('enfermedad',F.lit('dengue')).unionByName(leer('incidencia_leptospirosis_tasa').select(*CLAVES,'tasa_nueva').withColumn('enfermedad',F.lit('leptospirosis')))
    clima_hist=leer('clima_provincias_semanal').select(*CLAVES,'lluvia_mm','temp_media','humedad','dias')
    agua=leer('agua_estancada_ecuador'); densidad=leer('densidad_provincias')
    def lote(batch, bid):
        batch=batch.cache()
        try:
            if not batch.take(1): return
            batch.write.mode('overwrite').parquet(EVENTOS+f'/lote_{bid:020d}')
            # Los lotes persistidos permiten recuperar contexto tras reinicio.
            eventos=spark.read.parquet(EVENTOS+'/lote_*').dropDuplicates(['event_id'])
            eventos=calendario(eventos).filter('fecha_semana IS NOT NULL').cache()
            try:
                inicio=eventos.agg(F.min('fecha_semana')).first()[0]
                if inicio is None: return
                def contexto(df):
                    return calendario(df).filter(F.col('fecha_semana')<F.lit(inicio)).filter(F.col('fecha_semana')>=F.date_sub(F.lit(inicio),49)).drop('fecha_semana','dia_indice')
                cc=eventos.filter("topic='casos-reportados'").select(*CLAVES,'enfermedad','tasa_nueva')
                cm=eventos.filter("topic='clima'").select(*CLAVES,'lluvia_mm','temp_media','humedad','dias')
                # Solo emitir para claves con ambos eventos recibidos; no rellenar desde el futuro.
                claves=cc.select(*CLAVES,'enfermedad').join(cm.select(*CLAVES),CLAVES,'inner').distinct()
                if not claves.take(1): return
                features=generar(contexto(casos_hist).unionByName(cc),contexto(clima_hist).unionByName(cm),agua,densidad).join(claves,CLAVES+['enfermedad'],'inner').withColumn('features_version',F.lit(3)).cache()
                try:
                    salidas=[]
                    for e,modelo in modelos.items():
                        c=config[e]; u=c['umbral']; alto=.70 if e=='dengue' else .60
                        if not 0 <= u < alto <= 1: raise ValueError('Umbral operativo incompatible con bandas')
                        df=features.filter(F.col('enfermedad')==e)
                        pred=modelo.transform(df).withColumn('score',vector_to_array('probability')[1])
                        suficiente=F.col('tasa_actual').isNotNull() & F.col('lluvia_actual').isNotNull() & F.col('temp_actual').isNotNull() & F.col('hum_actual').isNotNull()
                        pred=pred.withColumn('version_modelo',F.lit(3)).withColumn('score',F.when(suficiente,F.col('score'))).withColumn('nivel',F.when(~suficiente,'INSUFICIENTE').when(F.col('score')>=alto,'ALTO').when(F.col('score')>=u,'MEDIO').otherwise('BAJO'))
                        pred=pred.withColumn('alerta_id',F.concat_ws(':',F.lit('v3'), 'enfermedad','anio','se','provincia')).withColumn('modelo',F.lit(c['ganador'])).withColumn('umbral',F.lit(u)).withColumn('experimental',F.lit(c['experimental'])).withColumn('schema_version',F.lit(3)).withColumn('simulado',F.lit(True)).withColumn('horizonte_min',F.lit(2)).withColumn('horizonte_max',F.lit(4)).withColumn('lote',F.lit(bid))
                        salidas.append(pred.select('alerta_id',*CLAVES,'enfermedad','score','nivel','modelo','umbral','experimental','schema_version','simulado','horizonte_min','horizonte_max','features_faltantes','features_version','version_modelo','lote'))
                    out=salidas[0].unionByName(salidas[1]).cache()
                    try:
                        out.groupBy('enfermedad','nivel').count().show(truncate=False)
                        out.select(F.col('alerta_id').alias('key'),F.to_json(F.struct(*out.columns)).alias('value')).write.format('kafka').option('kafka.bootstrap.servers',BROKER).option('topic','alertas-riesgo').save()
                        print(f'VISIO: lote {bid}, alertas publicadas: {out.count()}',flush=True)
                    finally: out.unpersist()
                finally: features.unpersist()
            finally: eventos.unpersist()
        finally: batch.unpersist()
    stream=spark.readStream.format('kafka').option('kafka.bootstrap.servers',BROKER).option('subscribe','casos-reportados,clima').option('startingOffsets','earliest').load().select('topic',F.from_json(F.col('value').cast('string'),SCHEMA).alias('e')).select('topic','e.*').filter('schema_version=3 AND event_id IS NOT NULL AND provincia IS NOT NULL')
    writer=stream.writeStream.option('checkpointLocation',CHECK).foreachBatch(lote)
    query=(writer.trigger(availableNow=True) if args.modo=='prueba' else writer.trigger(processingTime='30 seconds')).start()
    try: query.awaitTermination()
    finally: spark.stop()

if __name__=='__main__': main()
