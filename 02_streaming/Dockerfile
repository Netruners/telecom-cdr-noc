FROM python:3.11-slim-bookworm

WORKDIR /app

# Install Java 17 (compatible with Spark 3.5.x) and curl for healthchecks
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    curl \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

# Install PySpark, ClickHouse client, pandas, and pytest from requirements.txt
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Create non-root user and data directories
RUN useradd -m -u 1000 appuser \
    && mkdir -p /data/checkpoints /data/quarantine /data/output/events /data/output/stats /data/output/summary \
    && chown -R appuser:appuser /app /data
USER appuser

COPY streaming/ /app/streaming/

ENTRYPOINT ["python", "-m", "streaming.job"]