# syntax=docker/dockerfile:1
# Docker Compose resolves sparkengine from the existing service build.
# This is a local service context supplied by BuildKit.
# hadolint ignore=DL3006
FROM sparkengine AS engine
FROM apache/airflow:3.2.2-python3.12
USER root
COPY --from=engine /opt/java/openjdk /opt/java/openjdk
COPY --from=engine /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark
RUN python -m venv /opt/sale && \
    /opt/sale/bin/python -m pip install --no-cache-dir 'psycopg[binary]==3.3.11' 'confluent-kafka==2.12.2' && \
    /opt/sale/bin/python -m pip check && /opt/java/openjdk/bin/java -version && \
    test -x /opt/spark/bin/spark-submit && \
    mkdir -p /opt/airflow/state /project && chown 185:0 /opt/airflow/state && chmod 0770 /opt/airflow/state
USER airflow
# The scheduler uses Airflow's Python environment, separate from /opt/sale.
RUN python -c "import psycopg2, asyncpg" || python -m pip install --no-cache-dir --no-deps 'psycopg2-binary==2.9.12' 'asyncpg==0.31.0'
