# Image unique de P3 : spark-master, spark-worker, spark-streaming (driver) et, en phase 3, les jobs Airflow.
# Même image partout = même Java, même Python, mêmes JAR (évite "Python in worker has different version").
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

# ---------------------------------------------------------------- JAR dans /opt/spark/jars
# Présents dès le démarrage : pas de --packages (lent, et impossible sans réseau le jour de la démo).
# Versions alignées sur le pom de Spark 3.5.3 (kafka 3.4.1, commons-pool2 2.11.1, hadoop 3.3.4).
ARG MAVEN=https://repo1.maven.org/maven2
RUN set -eux; \
    cd /opt/spark/jars; \
    for p in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
      io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar ; \
    do \
      f="$(basename "$p")"; \
      wget -q "$MAVEN/$p" -O "$f"; \
      wget -q "$MAVEN/$p.sha1" -O "$f.sha1"; \
      echo "$(cut -d' ' -f1 "$f.sha1")  $f" | sha1sum -c -; \
      rm "$f.sha1"; \
    done; \
    chmod 644 /opt/spark/jars/*.jar

# ---------------------------------------------------------------- Python
# PySpark est celui de l'image (/opt/spark/python) : on le rend visible à python3 hors spark-submit.
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
COPY requirements.txt /tmp/requirements.txt
RUN set -eux; \
    pip3 install --no-cache-dir -r /tmp/requirements.txt; \
    # --no-deps : delta-spark exige le paquet pyspark, qui installerait un 2e PySpark masquant celui de l'image
    pip3 install --no-cache-dir --no-deps delta-spark==3.2.1; \
    rm /tmp/requirements.txt

# ---------------------------------------------------------------- configuration Spark
COPY spark-defaults.conf metrics.properties /opt/spark/conf/

# Contrôle à la construction : l'image échoue tout de suite s'il manque une brique
RUN python3 -c "import sys, pyspark, delta, psycopg2, pymongo, confluent_kafka; \
print('python', sys.version.split()[0], '| pyspark', pyspark.__version__, '| psycopg2', psycopg2.__version__.split()[0], '| pymongo', pymongo.version, '| confluent-kafka', confluent_kafka.version()[0]); \
from delta.tables import DeltaTable; print('delta-spark OK')"

# Retour à l'utilisateur non-root de l'image de base (uid 185)
USER 185
