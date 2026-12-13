FROM apache/airflow:2.11.2-python3.11@sha256:aac8468234dfa802c5ac4d6318bbf3b620793b55569ac230f584dc3c1f0ca49d

USER root

RUN apt-get -o Acquire::Retries=5 update \
    && apt-get -o Acquire::Retries=5 install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

RUN ln -sfn "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

USER airflow

ARG AIRFLOW_VERSION=2.11.2
ARG PYTHON_VERSION=3.11
COPY docker/airflow/requirements.txt /tmp/requirements.txt
RUN curl -fsSL --retry 5 "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
        | grep -vE '^(pyspark|py4j)==' > /tmp/constraints.txt \
    && pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt -c /tmp/constraints.txt \
    && pip check

ARG MAVEN=https://repo1.maven.org/maven2
ARG MAVEN_MIRROR=https://maven-central.storage-download.googleapis.com/maven2
RUN set -eu; \
    jars="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"; \
    cd "$jars"; \
    fetch() { \
        curl -fsSL --retry 5 -o "$(basename "$1")" "$MAVEN/$1" \
            || curl -fsSL --retry 5 -o "$(basename "$1")" "$MAVEN_MIRROR/$1"; \
        echo "$2  $(basename "$1")" | sha256sum -c -; \
    }; \
    fetch org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar 53f9ae03c681a30a50aa17524bd9790ab596b28481858e54efd989a826ed3a4a; \
    fetch com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar 873fe7cf495126619997bec21c44de5d992544aea7e632fdc77adb1a0915bae5

COPY --chown=airflow:root pyproject.toml /opt/airflow/package/pyproject.toml
COPY --chown=airflow:root src /opt/airflow/package/src
RUN pip install --no-cache-dir --no-deps /opt/airflow/package \
    && python -c "from taxi_pipeline.gold.zones import load_zones; load_zones()"

COPY --chown=airflow:root dags /opt/airflow/dags
