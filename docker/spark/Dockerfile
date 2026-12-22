# Image Spark 3.5.3 unique pour le Master, les Workers et le conteneur Jupyter (driver).
# Tous les jars nécessaires (Delta Lake, GraphFrames, connecteur Kafka, S3A/MinIO)
# sont embarqués dans $SPARK_HOME/jars afin que les drivers ET les executors les aient
# sur leur classpath sans résolution Maven à l'exécution.
FROM quay.io/jupyter/pyspark-notebook:spark-3.5.3

USER root

ARG MAVEN=https://repo1.maven.org/maven2

# --- Delta Lake 3.2.0 (compatible Spark 3.5.x) ---
RUN cd "${SPARK_HOME}/jars" && \
    curl -fsSLO ${MAVEN}/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar && \
    curl -fsSLO ${MAVEN}/io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar

# --- GraphFrames 0.12.3 (Spark 3.x / Scala 2.12) ---
RUN cd "${SPARK_HOME}/jars" && \
    curl -fsSLO ${MAVEN}/io/graphframes/graphframes-spark3_2.12/0.12.3/graphframes-spark3_2.12-0.12.3.jar && \
    curl -fsSLO ${MAVEN}/io/graphframes/graphframes-graphx-spark3_2.12/0.12.3/graphframes-graphx-spark3_2.12-0.12.3.jar

# --- Connecteur Structured Streaming <-> Kafka 3.5.3 ---
RUN cd "${SPARK_HOME}/jars" && \
    curl -fsSLO ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar && \
    curl -fsSLO ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar && \
    curl -fsSLO ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar && \
    curl -fsSLO ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

# --- Filesystem S3A (MinIO) ---
RUN cd "${SPARK_HOME}/jars" && \
    curl -fsSLO ${MAVEN}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -fsSLO ${MAVEN}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# --- Dépendances Python ---
RUN pip install --no-cache-dir \
        graphframes-py==0.12.3 \
        delta-spark==3.2.0 \
        kafka-python==2.0.2 \
        boto3==1.35.99 \
        networkx==3.3 \
        matplotlib==3.9.2

# Variables pour que les executors utilisent le bon Python
ENV PYSPARK_PYTHON=/opt/conda/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python \
    SPARK_JARS_DIR=${SPARK_HOME}/jars

USER ${NB_UID}
WORKDIR /home/jovyan
