FROM apache/airflow:2.7.1-python3.10

USER root

# Install Java (required for Spark) and procps (for ps command)
RUN apt-get update && apt-get install -y openjdk-11-jdk wget curl procps && apt-get clean

ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

# Install Spark 3.5.0
RUN wget https://archive.apache.org/dist/spark/spark-3.5.0/spark-3.5.0-bin-hadoop3.tgz && \
    tar -xvzf spark-3.5.0-bin-hadoop3.tgz -C /opt/ && \
    mv /opt/spark-3.5.0-bin-hadoop3 /opt/spark && \
    rm spark-3.5.0-bin-hadoop3.tgz

ENV SPARK_HOME=/opt/spark
ENV PATH=$SPARK_HOME/bin:$PATH

USER airflow

# Install Python dependencies
RUN pip install --no-cache-dir pyspark boto3 kafka-python pandas \
    snowflake-connector-python pyarrow minio
