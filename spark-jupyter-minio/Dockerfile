FROM jupyter/scipy-notebook:latest

USER root

# Install Java (required for Spark)
RUN apt-get update && \
    apt-get install -y openjdk-11-jdk-headless && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set JAVA_HOME
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

# Install Apache Spark
ENV SPARK_VERSION=3.5.0
ENV SPARK_HOME=/opt/spark
ENV PATH=$SPARK_HOME/bin:$SPARK_HOME/sbin:$PATH

RUN wget -q https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz && \
    tar -xzf spark-${SPARK_VERSION}-bin-hadoop3.tgz -C /opt && \
    mv /opt/spark-${SPARK_VERSION}-bin-hadoop3 $SPARK_HOME && \
    rm spark-${SPARK_VERSION}-bin-hadoop3.tgz

# Install MinIO client
RUN wget -q https://dl.min.io/client/mc/release/linux-amd64/mc -O /usr/local/bin/mc && \
    chmod +x /usr/local/bin/mc

# Configure Spark for S3A
RUN mkdir -p $SPARK_HOME/jars && \
    cd $SPARK_HOME/jars && \
    wget -q https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    wget -q https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.362/aws-java-sdk-bundle-1.12.362.jar

# Create Spark configuration
RUN mkdir -p $SPARK_HOME/conf && \
    echo 'spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem' > $SPARK_HOME/conf/spark-defaults.conf && \
    echo 'spark.hadoop.fs.s3a.access.key=MINIO_ACCESS_KEY' >> $SPARK_HOME/conf/spark-defaults.conf && \
    echo 'spark.hadoop.fs.s3a.secret.key=MINIO_SECRET_KEY' >> $SPARK_HOME/conf/spark-defaults.conf && \
    echo 'spark.hadoop.fs.s3a.endpoint=http://minio:9000' >> $SPARK_HOME/conf/spark-defaults.conf && \
    echo 'spark.hadoop.fs.s3a.path.style.access=true' >> $SPARK_HOME/conf/spark-defaults.conf && \
    echo 'spark.hadoop.fs.s3a.connection.ssl.enabled=false' >> $SPARK_HOME/conf/spark-defaults.conf

# Install PySpark
RUN pip install pyspark

# Install additional Python packages
RUN pip install s3fs boto3

# Switch back to jovyan user
USER jovyan

WORKDIR /home/jovyan

# Expose Jupyter port
EXPOSE 8888

# Start Jupyter notebook
CMD ["start-notebook.sh", "--NotebookApp.token=''", "--NotebookApp.password=''"]
