# syntax=docker/dockerfile:1
# Deux images construites avec la MEME copie de Spark : le pilote (Airflow) et les workers font tourner
# exactement la même version, ce qui évite les différences de comparaison entre les deux.
#   target spark   : master et workers Spark
#   target airflow : Airflow + Java + Spark (le pilote spark-submit tourne dans ce conteneur)

ARG SPARK_VERSION=4.0.5

FROM python:3.10-slim-bookworm AS spark
ARG SPARK_VERSION
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && pip install --no-cache-dir pyspark==${SPARK_VERSION} \
 && mv /usr/local/lib/python3.10/site-packages/pyspark /opt/spark \
 && ln -s /opt/spark /usr/local/lib/python3.10/site-packages/pyspark
ENV SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    SPARK_LOG_DIR=/tmp/spark-logs \
    SPARK_WORKER_DIR=/tmp/spark-work \
    SPARK_DAEMON_MEMORY=256m
# Même identifiant d'utilisateur (50000) que dans l'image Airflow : les fichiers écrits par les workers
# dans le volume partagé /benchmark peuvent être renommés et supprimés par le pilote.
RUN useradd --create-home --uid 50000 --gid 0 spark \
 && mkdir -p /benchmark \
 && chown 50000:0 /benchmark
USER 50000

FROM apache/airflow:2.10.5-python3.10 AS airflow
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /benchmark \
 && chown 50000:0 /benchmark
COPY --from=spark /opt/spark /opt/spark
USER airflow
ENV SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3
