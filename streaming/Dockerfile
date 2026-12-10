FROM python:3.11-slim

WORKDIR /app

# Install Java (required for Spark)
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-21-jre-headless \
    curl \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
ENV SPARK_VERSION=3.5.1
ENV HADOOP_VERSION=3
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

# Install PySpark with Kafka package pre-baked
RUN pip install --no-cache-dir \
    pyspark==3.5.1 \
    clickhouse-connect==0.7.3

# Create non-root user
RUN useradd -m -u 1000 appuser && mkdir -p /data/checkpoints /data/quarantine /data/output/metrics /data/output/stats && chown -R appuser:appuser /app /data
USER appuser

COPY job.py schema.py listener.py sink.py /app/

ENTRYPOINT ["python", "job.py"]