
# VISIO
# Imagen de Spark con soporte para MLlib y Kafka.

FROM apache/spark:3.5.1

USER root

# Dependencias de Python utilizadas por MLlib.
RUN pip install --no-cache-dir \
    numpy==1.24.4 \
    pandas==1.5.3 \
    pyarrow==12.0.1

# Dependencias del conector Spark Structured Streaming - Kafka.
RUN python3 -c '\
import urllib.request; \
base = "https://repo.maven.apache.org/maven2"; \
jars = [ \
    "org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar", \
    "org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar", \
    "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar", \
    "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar" \
]; \
[urllib.request.urlretrieve( \
    f"{base}/{jar}", \
    f"/opt/spark/jars/{jar.split(chr(47))[-1]}" \
) for jar in jars]'

USER spark
