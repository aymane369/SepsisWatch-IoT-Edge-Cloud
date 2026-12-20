# syntax=docker/dockerfile:1
# Une seule copie de Spark pour tout : l'image officielle apache/spark (Spark + Java 17, téléchargée par Docker,
# donc vérifiée et reprise en cas de coupure). Le pilote (Airflow) en copie Spark et Java : le pilote et les workers
# font tourner exactement la même version, ce qui évite les écarts dans les comparaisons.
#   target spark   : master et workers Spark
#   target airflow : Airflow + Java + Spark (le pilote spark-submit tourne dans ce conteneur)

ARG SPARK_IMAGE=apache/spark:4.0.1-scala2.13-java17-python3-ubuntu

FROM ${SPARK_IMAGE} AS spark
USER root
# Même identifiant d'utilisateur (50000) que dans l'image Airflow : les fichiers écrits par les workers
# dans le volume partagé /benchmark peuvent être renommés et supprimés par le pilote.
RUN useradd --create-home --uid 50000 --gid 0 benchmark \
 && mkdir -p /benchmark \
 && chown 50000:0 /benchmark
USER 50000
ENV SPARK_LOG_DIR=/tmp/spark-logs \
    SPARK_WORKER_DIR=/tmp/spark-work \
    SPARK_DAEMON_MEMORY=256m

FROM apache/airflow:2.10.5-python3.10 AS airflow
USER root
RUN mkdir -p /benchmark && chown 50000:0 /benchmark
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
USER airflow
ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PATH="/opt/java/openjdk/bin:${PATH}" \
    PYSPARK_PYTHON=python3
