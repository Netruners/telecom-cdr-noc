# Telecom CDR NOC Pipeline - Makefile
# Usage: make <target>

.PHONY: up up-streaming down build produce produce-slow logs logs-all replay test status clean

DATASET ?= dev
SINK ?= clickhouse
DATA_DIR ?= ./data
COMPOSE = docker compose

# Start core services (ClickHouse + Grafana + Kafka + FastAPI)
up:
	$(COMPOSE) up -d clickhouse grafana kafka kafka-init api
	$(COMPOSE) ps

# Start streaming profile (Kafka + Spark Streaming + ClickHouse)
up-streaming:
	SINK=$(SINK) DATASET_SCALE=$(DATASET) DATA_DIR=$(DATA_DIR) \
		$(COMPOSE) --profile streaming up -d clickhouse kafka kafka-init spark-streaming
	$(COMPOSE) --profile streaming ps

# Stop all services across profiles
down:
	$(COMPOSE) --profile streaming --profile batch down

# Build all service images
build:
	$(COMPOSE) --profile streaming --profile batch build

# Produce dataset records to Kafka
produce:
	DATA_DIR=$(DATA_DIR) $(COMPOSE) --profile streaming run --rm producer \
		--file /data/$(DATASET)/cdr.jsonl.gz --rate 0

# Produce with rate limit
produce-slow:
	DATA_DIR=$(DATA_DIR) $(COMPOSE) --profile streaming run --rm producer \
		--file /data/$(DATASET)/cdr.jsonl.gz --rate 1000

# Stream logs
logs:
	$(COMPOSE) --profile streaming logs -f spark-streaming

logs-all:
	$(COMPOSE) --profile streaming logs -f

# Reset checkpoints and replay from earliest (Acceptance Test 5)
replay:
	$(COMPOSE) --profile streaming stop spark-streaming
	docker volume rm telecom-cdr-noc_spark_checkpoints 2>/dev/null || true
	SINK=$(SINK) DATASET_SCALE=$(DATASET) DATA_DIR=$(DATA_DIR) STARTING_OFFSETS=earliest \
		$(COMPOSE) --profile streaming up -d spark-streaming

# Run unified unit tests (streaming, batch, API)
test:
	docker run --rm --entrypoint pytest -v "$(PWD)":/work -w /work \
		-e PYTHONPATH=/work:/work/05_api_grafana telecom-cdr-noc-api tests/api/ -v
	docker run --rm --entrypoint pytest -v "$(PWD)":/work -w /work \
		-e PYTHONPATH=/work:/work/02_streaming:/work/03_batch_reconcile telecom-cdr-noc-spark-streaming tests/streaming/ tests/batch/ -v

status:
	$(COMPOSE) --profile streaming --profile batch ps

clean:
	$(COMPOSE) --profile streaming --profile batch down -v