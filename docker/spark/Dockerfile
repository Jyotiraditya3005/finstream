FROM bitnami/spark:3.5.0

USER root

# Install Delta Lake, Kafka, and Avro JARs
RUN mkdir -p /opt/spark/jars && \
    cd /opt/spark/jars && \
    curl -sO https://repo1.maven.org/maven2/io/delta/delta-core_2.12/2.4.0/delta-core_2.12-2.4.0.jar && \
    curl -sO https://repo1.maven.org/maven2/io/delta/delta-storage/2.4.0/delta-storage-2.4.0.jar && \
    curl -sO https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.0/spark-sql-kafka-0-10_2.12-3.5.0.jar && \
    curl -sO https://repo1.maven.org/maven2/org/apache/spark/spark-avro_2.12/3.5.0/spark-avro_2.12-3.5.0.jar && \
    curl -sO https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar

# Python deps for Spark jobs
RUN pip install --no-cache-dir \
    delta-spark==2.4.0 \
    confluent-kafka==2.3.0 \
    pyspark==3.5.0

# Spark config
COPY spark-defaults.conf /opt/bitnami/spark/conf/spark-defaults.conf

USER 1001
