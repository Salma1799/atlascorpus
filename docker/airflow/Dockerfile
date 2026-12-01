FROM apache/airflow:2.9.3-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java
ENV JAVA_HOME=/opt/java PYTHONPATH=/opt/atlas
USER airflow
RUN mkdir -p /home/airflow/.ivy2
# Airflow n'a besoin que de Spark, Delta, MLflow (client léger) et matplotlib
RUN pip install --no-cache-dir pyspark==3.5.3 delta-spark==3.2.1 mlflow-skinny==2.16.2 \
    matplotlib==3.9.2 psycopg2-binary==2.9.9
