FROM apache/airflow:2.10.5-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
USER airflow
WORKDIR /opt/airflow/payment
COPY requirements.txt .
RUN python -m venv /opt/airflow/jobs \
    && /opt/airflow/jobs/bin/pip install --no-cache-dir -r requirements.txt pyspark==3.5.5 dbt-postgres==1.9.1
RUN mkdir -p /opt/airflow/spark-jars /opt/airflow/state && cd /opt/airflow/spark-jars \
    && repo=https://repo.maven.apache.org/maven2 \
    && curl -fsSLO "$repo/io/delta/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2.jar" \
    && curl -fsSLO "$repo/io/delta/delta-storage/3.3.2/delta-storage-3.3.2.jar" \
    && curl -fsSLO "$repo/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar" \
    && curl -fsSLO "$repo/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar" \
    && curl -fsSLO "$repo/org/postgresql/postgresql/42.7.7/postgresql-42.7.7.jar"
COPY --chown=airflow:root payment payment
COPY --chown=airflow:root db db
COPY --chown=airflow:root dbt dbt
COPY --chown=airflow:root airflow/dags /opt/airflow/dags
ENV SPARK_LOCAL_IP=127.0.0.1
