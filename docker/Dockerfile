# Image unique pour Master, Workers et Jupyter (driver) : même Python (3.10), même Spark 3.5.3,
# mêmes jars -> pas de désaccord de version entre driver et executors.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
ENV SPARK_HOME=/opt/spark \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/graphframes-py \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

RUN apt-get update && apt-get install -y --no-install-recommends curl unzip procps && rm -rf /var/lib/apt/lists/*

# ---- dépendances Python (pyspark vient de /opt/spark, pas de pip) -------------------------------
RUN pip install --no-cache-dir jupyterlab pandas numpy matplotlib networkx pyarrow kafka-python boto3 \
 && pip install --no-cache-dir --no-deps delta-spark==3.2.1 importlib-metadata zipp

# ---- jars : Kafka, Delta Lake, S3A (MinIO), GraphFrames -----------------------------------------
ARG MVN=https://repo1.maven.org/maven2
WORKDIR /opt/spark/jars
RUN set -e; \
    for u in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
      io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar \
      org/antlr/antlr4-runtime/4.9.3/antlr4-runtime-4.9.3.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      com/typesafe/scala-logging/scala-logging_2.12/3.7.2/scala-logging_2.12-3.7.2.jar ; do \
        curl -fsSL -O "$MVN/$u"; \
    done

# GraphFrames (jar publié sur spark-packages, il embarque aussi le module Python)
ARG GF=0.8.3-spark3.5-s_2.12
RUN set -e; \
    curl -fsSL -o /opt/spark/jars/graphframes-$GF.jar \
      https://repos.spark-packages.org/graphframes/graphframes/$GF/graphframes-$GF.jar; \
    mkdir -p /opt/graphframes-py && unzip -q -o /opt/spark/jars/graphframes-$GF.jar 'graphframes/*' -d /opt/graphframes-py \
 || echo "ATTENTION : GraphFrames non installé au build -> utiliser spark.jars.packages (voir README)"

WORKDIR /workspace
