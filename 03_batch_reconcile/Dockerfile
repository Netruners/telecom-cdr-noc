
FROM python:3.12-slim-bookworm

ARG DEBIAN_FRONTEND=noninteractive
ARG APP_UID=1000
ARG APP_GID=1000

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TZ=UTC \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYSPARK_PYTHON=/usr/local/bin/python \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python \
    SPARK_LOCAL_DIRS=/tmp/spark \
    HADOOP_CONF_DIR=/opt/hadoop-conf \
    CLICKHOUSE_JDBC_JAR=/opt/cdr-batch/jars/clickhouse-jdbc-all-0.9.5.jar

ENV PATH="${JAVA_HOME}/bin:${PATH}"

# 1. Install Java runtime and system dependencies
RUN apt-get \
        -o Acquire::Retries=3 \
        -o Acquire::http::Timeout=30 \
        -o Acquire::https::Timeout=30 \
        update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        ca-certificates \
        curl \
        tzdata && \
    ln -snf /usr/share/zoneinfo/UTC /etc/localtime && \
    echo UTC > /etc/timezone && \
    rm -rf /var/lib/apt/lists/*

# 2. Create non-root application user
RUN groupadd --gid "${APP_GID}" app && \
    useradd \
        --uid "${APP_UID}" \
        --gid app \
        --create-home \
        --shell /usr/sbin/nologin \
        app

WORKDIR /opt/cdr-batch

# 3. Install Python dependencies
COPY requirements.txt .

RUN python -m pip install \
    --no-cache-dir \
    --retries 3 \
    --timeout 30 \
    -r requirements.txt

# 4. Download and verify ClickHouse JDBC driver
RUN mkdir -p /opt/cdr-batch/jars && \
    curl -fL --retry 3 \
        https://repo.maven.apache.org/maven2/com/clickhouse/clickhouse-jdbc-all/0.9.5/clickhouse-jdbc-all-0.9.5.jar \
        -o /opt/cdr-batch/jars/clickhouse-jdbc-all-0.9.5.jar && \
    echo "da4324c6db5a7925cab9e60b5d9a5f40053ebd05a1af41af075d78b47239e146  /opt/cdr-batch/jars/clickhouse-jdbc-all-0.9.5.jar" \
        | sha256sum -c -

# 5. Copy application source
COPY --chown=app:app batch/ ./batch/
COPY --chown=app:app scripts/ ./scripts/

# 6. Prepare runtime directories
RUN mkdir -p \
        /opt/cdr-batch/data \
        /opt/cdr-batch/reports \
        /opt/cdr-batch/evidence \
        /opt/hadoop-conf \
        /tmp/spark && \
    chown -R app:app \
        /opt/cdr-batch \
        /opt/hadoop-conf \
        /tmp/spark

# 7. Run as non-root user
USER app

# 8. Batch integration entrypoint
ENTRYPOINT ["python", "-m", "batch.integration"]

CMD ["--help"]
