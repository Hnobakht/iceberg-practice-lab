# syntax=docker/dockerfile:1.7
FROM spark:4.1.2-scala2.13-java17-python3-ubuntu AS spark_dist

FROM apache/airflow:3.2.2-python3.11 AS airflow
USER root
COPY --from=spark_dist /opt/spark /opt/spark
COPY --from=spark_dist /opt/java/openjdk /opt/java/openjdk
RUN apt-get update && apt-get install -y --no-install-recommends gdb procps && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    SPARK_CONF_DIR=/opt/spark/conf \
    HADOOP_CONF_DIR=/opt/spark/conf \
    PATH=/opt/spark/bin:${PATH} \
    PYTHONPATH=/opt/mtn-airflow
COPY core-site.xml /opt/spark/conf/core-site.xml
COPY --from=airflow_src --chown=50000:0 airflow_utils/ /opt/mtn-airflow/airflow_utils/
COPY --chown=50000:0 metadata/ /opt/mtn-airflow/metadata/
COPY --chown=50000:0 dags/ /opt/mtn-debug/dags/
COPY --chown=50000:0 worker-pod.yaml /opt/mtn-debug/worker-pod.yaml
USER airflow
RUN pip install --no-cache-dir "apache-airflow==3.2.2" \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.11.txt \
    apache-airflow-providers-apache-spark apache-airflow-providers-cncf-kubernetes \
    apache-airflow-providers-postgres apache-airflow-providers-ssh apache-airflow-providers-fab debugpy

FROM spark_dist AS spark
USER root
ARG ICEBERG_VERSION=1.11.0
RUN apt-get update && apt-get install -y --no-install-recommends python3-venv curl \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -m venv /opt/mtn-venv
COPY --from=spark_src Docker/requirements.txt /tmp/mtn-requirements.txt
RUN /opt/mtn-venv/bin/pip install --no-cache-dir -r /tmp/mtn-requirements.txt debugpy \
    && curl -fsSL "https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar" \
       -o /opt/spark/jars/iceberg-spark-runtime.jar
COPY core-site.xml /opt/spark/conf/core-site.xml
COPY --from=spark_src engine/ /opt/spark/engine/
COPY spark_controller_debug.py /opt/spark/engine/spark_controller_debug.py
ENV PYTHONPATH=/opt/spark/engine \
    PYSPARK_PYTHON=/opt/mtn-venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/mtn-venv/bin/python \
    HADOOP_CONF_DIR=/opt/spark/conf
USER 185
