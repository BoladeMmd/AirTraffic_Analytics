FROM apache/spark:3.5.3 AS spark

# Téléchargement du pilote PostgreSQL JDBC
FROM curlimages/curl:8.12.1 AS jdbc
USER root
RUN curl -fL \
    https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.7/postgresql-42.7.7.jar \
    -o /postgresql-42.7.7.jar

FROM apache/airflow:3.1.5

USER root

# Installation de Java 17
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Copie de Spark 3.5.3
COPY --from=spark /opt/spark /opt/spark

# Ajout du pilote PostgreSQL JDBC
COPY --from=jdbc /postgresql-42.7.7.jar /opt/spark/jars/postgresql-42.7.7.jar

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${JAVA_HOME}/bin:${PATH}"

USER airflow

# Installation des providers avec les contraintes Airflow 3.1.5
RUN PYTHON_VERSION="$(python -c 'import sys; print(".".join(map(str, sys.version_info[:2])))')" \
    && pip install --no-cache-dir \
    "apache-airflow==3.1.5" \
    apache-airflow-providers-apache-spark \
    apache-airflow-providers-postgres \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.1.5/constraints-${PYTHON_VERSION}.txt"

# Remplacement de PySpark 4.0.1 par PySpark 3.5.3
RUN pip install --no-cache-dir --no-deps "pyspark==3.5.3"