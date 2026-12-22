FROM apache/airflow:2.9.3-python3.11

USER root
RUN useradd --uid 1000 --non-unique --gid 0 --no-create-home --home-dir /home/airflow --shell /bin/bash airflow_host

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       openjdk-17-jre-headless \
       procps \
       curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

RUN mkdir -p /opt/airflow/jars \
    && curl -fSL \
       https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
       -o /opt/airflow/jars/postgresql-42.7.4.jar \
    && chown -R airflow:root /opt/airflow/jars

USER airflow

COPY requirements.txt /requirements.txt

RUN pip install --no-cache-dir \
    "apache-airflow==2.9.3" \
    -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.3/constraints-3.11.txt"
