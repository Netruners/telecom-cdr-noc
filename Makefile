# Telecom CDR NOC Pipeline - Makefile
# Usage: make <target>

.PHONY: up down build produce produce-slow logs logs-all replay test test-cov status clean

DATASET ?= dev
SINK ?= parquet
DATA_DIR ?= ./data
COMPOSE = docker compose

# Start core services (Grafana + Kafka KRaft)
up:
	$(COMPOSE) up -d grafana kafka kafka-init
	$(COMPOSE) ps

# Start streaming profile (Kafka + Spark Streaming)
up-streaming:
	SINK=$(SINK) DATASET_SCALE=$(DATASET) DATA_DIR=$(DATA_DIR) \
		$(COMPOSE) --profile streaming up -d kafka kafka-init spark-streaming
	$(COMPOSE) --profile streaming ps

# Stop all services
down:
	$(COMPOSE) --profile streaming down

# Build ingestion & streaming images
build:
	$(COMPOSE) --profile streaming build

# Produce dataset records to Kafka
produce:
	DATA_DIR=$(DATA_DIR) $(COMPOSE) --profile streaming run --rm producer \
		--file /data/$(DATASET)/cdr.jsonl.gz

# Produce with rate limit
produce-slow:
	DATA_DIR=$(DATA_DIR) $(COMPOSE) --profile streaming run --rm producer \
		--file /data/$(DATASET)/cdr.jsonl.gz --rate 1000

# Stream logs
logs:
	$(COMPOSE) --profile streaming logs -f spark-streaming

logs-all:
	$(COMPOSE) --profile streaming logs -f

# Reset checkpoints and replay from earliest
replay:
	$(COMPOSE) --profile streaming stop spark-streaming
	docker volume rm telecom-cdr-noc_spark_checkpoints 2>/dev/null || true
	SINK=$(SINK) DATASET_SCALE=$(DATASET) DATA_DIR=$(DATA_DIR) STARTING_OFFSETS=earliest \
		$(COMPOSE) --profile streaming up -d spark-streaming

# Run unit tests inside 02_streaming container (overrides ENTRYPOINT)
test:
	$(COMPOSE) --profile streaming run --rm --no-deps --entrypoint python \
		-v $(PWD)/02_streaming:/app -w /app \
		spark-streaming -m pytest test_validation.py -v

# Run unit tests with coverage
test-cov:
	$(COMPOSE) --profile streaming run --rm --no-deps --entrypoint python \
		-v $(PWD)/02_streaming:/app -w /app \
		spark-streaming -m pytest test_validation.py -v --cov=.

status:
	$(COMPOSE) --profile streaming ps

clean:
	$(COMPOSE) --profile streaming down -v