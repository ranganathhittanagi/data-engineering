FROM jupyter/pyspark-notebook:spark-3.5.0

USER root

# Spark version pinned by the base image tag above
ENV SPARK_KAFKA_VERSION=3.5.0
ENV SCALA_VERSION=2.12
ENV KAFKA_CLIENTS_VERSION=3.4.1
ENV COMMONS_POOL2_VERSION=2.11.1

# Bake the Kafka structured-streaming connector jars into Spark so the
# notebook works offline (no --packages downloads at runtime).
RUN cd "${SPARK_HOME}/jars" && \
    wget -q https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_${SCALA_VERSION}/${SPARK_KAFKA_VERSION}/spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_KAFKA_VERSION}.jar && \
    wget -q https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_VERSION}/${SPARK_KAFKA_VERSION}/spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_KAFKA_VERSION}.jar && \
    wget -q https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar && \
    wget -q https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

USER ${NB_UID}

WORKDIR /home/jovyan/work

EXPOSE 8888

CMD ["start-notebook.sh", "--NotebookApp.token=", "--NotebookApp.password="]
