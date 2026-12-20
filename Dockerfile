# The whole build runs as the unprivileged `airflow` user of the base image:
# no `USER root`, no apt-get. Java comes from the official Temurin image.
FROM eclipse-temurin:17-jre AS java

FROM apache/airflow:3.4.1-python3.12

# Spark 4.x needs Java 17+. Temurin builds are glibc binaries and run on the
# Debian-based Airflow image.
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH="/opt/java/openjdk/bin:${PATH}"

# S3A connector for MinIO. hadoop-aws must match the Hadoop version bundled with
# pyspark 4.3.0 (3.5.0); the AWS SDK v2 bundle and analytics accelerator versions
# are the ones declared by hadoop-aws 3.5.0. Downloaded in their own layer so that
# changing requirements.txt does not download the ~690 MB SDK bundle again.
ARG HADOOP_AWS_VERSION=3.5.0
ARG AWS_SDK_V2_VERSION=2.35.4
ARG S3_ANALYTICS_ACCELERATOR_VERSION=1.3.1
ARG MAVEN_REPO=https://repo1.maven.org/maven2
ARG SPARK_EXTRA_JARS_DIR=/home/airflow/spark-extra-jars
RUN set -eux; \
    mkdir -p "${SPARK_EXTRA_JARS_DIR}"; \
    cd "${SPARK_EXTRA_JARS_DIR}"; \
    for url in \
        "${MAVEN_REPO}/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
        "${MAVEN_REPO}/software/amazon/awssdk/bundle/${AWS_SDK_V2_VERSION}/bundle-${AWS_SDK_V2_VERSION}.jar" \
        "${MAVEN_REPO}/software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/${S3_ANALYTICS_ACCELERATOR_VERSION}/analyticsaccelerator-s3-${S3_ANALYTICS_ACCELERATOR_VERSION}.jar"; \
    do \
        curl -fsSL --retry 5 --retry-all-errors --retry-delay 5 -O "$url"; \
    done

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt"

# Put the S3A jars on Spark's default classpath, then print the bundled Hadoop
# client version so a version mismatch is visible in the build log.
RUN set -eux; \
    jars_dir="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"; \
    ln -s "${SPARK_EXTRA_JARS_DIR}"/*.jar "$jars_dir"/; \
    ls "$jars_dir" | grep -E '^hadoop-(client-api|aws)'; \
    java -version

# Pre-install the DuckDB httpfs extension so SQL queries on MinIO work offline.
RUN python -c "import duckdb; duckdb.sql('INSTALL httpfs')"
