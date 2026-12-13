"""VISIO V3: entrenamiento parcial, selección con cobertura completa."""
import argparse
import json
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import SQLTransformer, Imputer, StringIndexer, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier, GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from features_comunes import VARIABLES

HDFS = 'hdfs://namenode:9000'
BASE = HDFS + '/processed/v3/features'
MODELOS = HDFS + '/models/v3'

def puntuar(modelo, df):
    return modelo.transform(df).select('label', vector_to_array('probability')[1].alias('score'))

def metricas(filas, umbral):
    tp = sum(y == 1 and p >= umbral for y,p in filas)
    fp = sum(y == 0 and p >= umbral for y,p in filas)
    fn = sum(y == 1 and p < umbral for y,p in filas)
    tn = sum(y == 0 and p < umbral for y,p in filas)
    r = tp/(tp+fn) if tp+fn else 0.0
    pr = tp/(tp+fp) if tp+fp else 0.0
    return dict(tp=tp,fp=fp,fn=fn,tn=tn,recall=r,prec=pr,f1=2*r*pr/(r+pr) if r+pr else 0.0,umbral=umbral)

def evaluar(modelo, df, umbral=None):
    pred = puntuar(modelo,df).cache()
    try:
        filas = [(r.label,r.score) for r in pred.collect()]
        if set(y for y,p in filas) != {0.0,1.0}:
            raise ValueError('Evaluacion requiere ambas clases')
        auc = BinaryClassificationEvaluator(rawPredictionCol='score',metricName='areaUnderROC').evaluate(pred)
        if umbral is None:
            m = max((metricas(filas,i/100) for i in range(5,96,5)),key=lambda x:(x['f1'],x['recall'],x['prec']))
        else:
            m = metricas(filas,umbral)
        m['auc']=auc
        return m
    finally:
        pred.unpersist()

def entrenar(spark, enfermedad):
    df=spark.read.parquet(BASE+'/entrenamiento').filter(F.col('enfermedad')==enfermedad)
    train=df.filter("particion='train'").cache()
    val=df.filter("particion='validacion' AND cobertura_completa").cache()
    test=df.filter("particion='test'")
    try:
        conteos={r.label:r['count'] for r in train.groupBy('label').count().collect()}
        for v in VARIABLES:
            if not train.filter(F.col(v).isNotNull() & ~F.isnan(F.col(v).cast('double'))).take(1):
                raise ValueError(f'Variable sin observaciones en train: {v}')
        if set(conteos)!={0.0,1.0}: raise ValueError('Train requiere ambas clases')
        n=sum(conteos.values())
        train_w=train.withColumn('peso',F.when(F.col('label')==1,n/(2*conteos[1.0])).otherwise(n/(2*conteos[0.0])))
        # Indicadores persistidos en SQLTransformer; ninguna etiqueta necesaria en inferencia.
        flags=[v+'_ausente' for v in VARIABLES]
        sql='SELECT *, '+', '.join(f'CASE WHEN `{v}` IS NULL OR isnan(CAST(`{v}` AS DOUBLE)) THEN 1.0 ELSE 0.0 END AS `{f}`' for v,f in zip(VARIABLES,flags))+' FROM __THIS__'
        imp=[v+'_imp' for v in VARIABLES]
        # Imputer acepta columnas numericas; se conserva el esquema original.
        comunes=[SQLTransformer(statement=sql),Imputer(inputCols=VARIABLES,outputCols=imp,strategy='median'),StringIndexer(inputCol='provincia',outputCol='prov_idx',handleInvalid='keep'),VectorAssembler(inputCols=imp+flags+['prov_idx'],outputCol='features')]
        candidatos={'RandomForest':RandomForestClassifier(numTrees=60,maxDepth=5,maxBins=64,seed=42,weightCol='peso'), 'GBT':GBTClassifier(maxIter=30,maxDepth=3,maxBins=64,seed=42,weightCol='peso')}
        resultados={}
        for nombre,clf in candidatos.items():
            print(f'VISIO: entrenando {enfermedad} {nombre}',flush=True)
            modelo=Pipeline(stages=comunes+[clf]).fit(train_w)
            m=evaluar(modelo,val)
            ruta=f'{MODELOS}/{enfermedad}/{nombre}'
            modelo.write().overwrite().save(ruta)
            resultados[nombre]={'validacion':m,'ruta':ruta}
            print(json.dumps({'modelo':nombre,'validacion':m}),flush=True)
        ganador=max(resultados,key=lambda k:(resultados[k]['validacion']['f1'],resultados[k]['validacion']['recall']))
        from pyspark.ml import PipelineModel
        for nombre,r in resultados.items():
            modelo=PipelineModel.load(r['ruta'])
            u=r['validacion']['umbral']
            r['prueba']=evaluar(modelo,test,u)
            r['prueba_cobertura_completa']=evaluar(modelo,test.filter('cobertura_completa'),u)
        elegido=resultados[ganador]
        resumen={'enfermedad':enfermedad,'ganador':ganador,'umbral':elegido['validacion']['umbral'],'ruta_modelo':elegido['ruta'],'features_version':3,'version_modelo':3,'seleccion':'F1 y recall en validacion de cobertura completa','evaluacion_principal':'prueba_cobertura_completa','entrenamiento':'positivos determinables y negativos completos','experimental':enfermedad=='leptospirosis','train':conteos,'modelos':resultados}
        spark.createDataFrame([(json.dumps(resumen,ensure_ascii=False),)],['value']).coalesce(1).write.mode('overwrite').text(f'{MODELOS}/{enfermedad}/metricas')
        print('=== VISIO: RESULTADO FINAL ===',flush=True)
        print(json.dumps(resumen,indent=2,ensure_ascii=False),flush=True)
    finally:
        train.unpersist(); val.unpersist()

def main():
    p=argparse.ArgumentParser(); p.add_argument('--enfermedad',choices=['dengue','leptospirosis'],required=True); args=p.parse_args()
    spark=SparkSession.builder.appName('Visio-Entrenamiento-V3').config('spark.sql.shuffle.partitions','4').getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    try: entrenar(spark,args.enfermedad)
    finally: spark.stop()

if __name__=='__main__': main()
