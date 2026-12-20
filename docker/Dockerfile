# Image unique pour le Master, les Workers et Jupyter : même Python et mêmes bibliothèques
# partout (une différence de version de Python entre driver et executors fait échouer PySpark).
FROM apache/spark:3.5.3-python3
USER root

ENV PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    TZ=UTC \
    SPARK_IVY=/opt/ivy

RUN pip3 install --no-cache-dir pyspark==3.5.3 jupyterlab pandas matplotlib kafka-python \
        graphframes==0.6 networkx pytest

# Pré-télécharge les JARs (Kafka, Delta, S3A, GraphFrames) dans un cache Ivy intégré à l'image :
# les démarrages suivants ne dépendent plus d'Internet.
RUN mkdir -p /opt/ivy && echo 'print("warm-up ok")' > /tmp/warm.py && \
    /opt/spark/bin/spark-submit --master local[1] \
      --conf spark.jars.ivy=/opt/ivy \
      --repositories https://repos.spark-packages.org \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,graphframes:graphframes:0.8.3-spark3.5-s_2.12 \
      /tmp/warm.py && rm /tmp/warm.py

WORKDIR /workspace
