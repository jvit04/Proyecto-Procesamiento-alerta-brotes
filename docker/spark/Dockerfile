# Imagen de Spark con las librerías de Python que necesita MLlib (numpy, pandas).
# La imagen base apache/spark no las trae; sin ellas, pyspark.ml falla.
FROM apache/spark:3.5.1
USER root
RUN pip install --no-cache-dir numpy==1.24.4 pandas==1.5.3 pyarrow==12.0.1 kafka-python==2.0.2
USER spark
