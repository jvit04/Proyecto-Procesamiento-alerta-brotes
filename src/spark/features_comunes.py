"""VISIO V2: transformaciones compartidas, sin etiquetas ni imputacion."""
from datetime import date
from pyspark.sql import Window, functions as F
from pyspark.sql.types import DateType

CLAVES = ['anio', 'se', 'provincia']
VARIABLES = ['tasa_actual', 'tasa_lag1', 'tasa_lag2', 'tasa_prom4',
             'lluvia_actual', 'lluvia_acum8'] + [f'lluvia_lag{i}' for i in range(1,5)] + [
             'temp_actual', 'temp_prom4', 'hum_actual', 'hum_prom4', 'agua_actual', 'densidad_hab', 'se']

@F.udf(DateType())
def fecha_iso(anio, se):
    try:
        return date.fromisocalendar(int(anio), int(se), 1)
    except (ValueError, TypeError):
        return None

def normalizar(df):
    return df.withColumn('provincia', F.translate(F.upper(F.trim('provincia')), 'ÁÉÍÓÚÜ', 'AEIOUU'))

def validar(df, claves, nombre):
    if df.groupBy(*claves).count().filter('count > 1').limit(1).count():
        raise ValueError(f'{nombre}: claves duplicadas')
    if df.filter(' OR '.join(f'{c} IS NULL' for c in claves)).limit(1).count():
        raise ValueError(f'{nombre}: claves nulas')

def calendario(df):
    df = normalizar(df).withColumn('fecha_semana', fecha_iso('anio','se'))
    return df.withColumn('dia_indice', F.datediff('fecha_semana', F.lit('1970-01-01')))

def rezago(w, c, n):
    return F.first(c, ignorenulls=False).over(w.rangeBetween(-7*n,-7*n))

def completa(w,c,n,suma=False):
    r = w.rangeBetween(-7*(n-1),0)
    return F.when(F.count(c).over(r)==n, (F.sum(c) if suma else F.avg(c)).over(r))

def generar(casos, clima, agua, densidad):
    """Entradas semanales observadas hasta el corte; agua mensual y densidad."""
    densidad = normalizar(densidad).select('provincia', F.col('densidad').cast('double').alias('densidad_hab'))
    validar(densidad,['provincia'],'densidad')
    casos = calendario(casos).filter('fecha_semana IS NOT NULL').join(densidad,'provincia','inner')
    clima = calendario(clima).filter('fecha_semana IS NOT NULL')
    validar(casos,CLAVES+['enfermedad'],'casos')
    validar(clima,CLAVES,'clima')
    wc = Window.partitionBy('provincia','enfermedad').orderBy('dia_indice')
    wm = Window.partitionBy('provincia').orderBy('dia_indice')
    casos = casos.withColumn('tasa_actual',F.when(F.col('tasa_nueva')>=0,F.col('tasa_nueva').cast('double')))
    casos = casos.withColumn('tasa_lag1',rezago(wc,'tasa_actual',1)).withColumn('tasa_lag2',rezago(wc,'tasa_actual',2)).withColumn('tasa_prom4',completa(wc,'tasa_actual',4))
    clima = clima.withColumn('lluvia_actual',F.when((F.col('dias')==7)&(F.col('lluvia_mm')>=0),F.col('lluvia_mm').cast('double')))
    clima = clima.withColumn('temp_actual',F.when(F.col('dias')==7,F.col('temp_media').cast('double')))
    clima = clima.withColumn('hum_actual',F.when((F.col('dias')==7)&F.col('humedad').between(0,100),F.col('humedad').cast('double')))
    for i in range(1,5):
        clima = clima.withColumn(f'lluvia_lag{i}',rezago(wm,'lluvia_actual',i))
    clima = clima.withColumn('lluvia_acum8',completa(wm,'lluvia_actual',8,True)).withColumn('temp_prom4',completa(wm,'temp_actual',4)).withColumn('hum_prom4',completa(wm,'hum_actual',4))
    columnas = ['lluvia_actual','lluvia_acum8']+[f'lluvia_lag{i}' for i in range(1,5)]+['temp_actual','temp_prom4','hum_actual','hum_prom4']
    resultado = casos.join(clima.select(*CLAVES,*columnas),CLAVES,'left')
    agua = normalizar(agua).select('provincia',F.col('anio').alias('agua_anio'),F.col('mes').alias('agua_mes'),F.when((F.col('n_img')>0)&F.col('pct_agua').between(0,100),F.col('pct_agua').cast('double')).alias('agua_actual'))
    validar(agua,['provincia','agua_anio','agua_mes'],'agua mensual')
    anterior = F.add_months(F.trunc('fecha_semana','month'),-1)
    resultado = resultado.withColumn('agua_anio',F.year(anterior)).withColumn('agua_mes',F.month(anterior)).join(agua,['provincia','agua_anio','agua_mes'],'left')
    faltantes = sum((F.when(F.col(c).isNull()|F.isnan(F.col(c).cast('double')),1).otherwise(0) for c in VARIABLES),F.lit(0))
    return resultado.withColumn('features_faltantes',faltantes).withColumn('features_version',F.lit(2))
