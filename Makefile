# Telecom CDR NOC Pipeline - Makefile
# Usage: make <target>

.PHONY: up up-streaming stream finish-streaming batch down build produce produce-slow logs logs-all replay test status clean

DATASET ?= dev
RUN_ID ?= $(DATASET)-$(shell date -u +%Y%m%dT%H%M%SZ)
SINK ?= clickhouse
DATA_DIR ?= ./data
PUBLICATION_MODE ?= performance
WINDOW_PUBLISH_INTERVAL_SECONDS ?= 0
RATE ?= 0
COMPOSE = docker compose

# Standard ordered startup with authenticated SQL ping, init, and inventory load (I-18, I-19)
up:
	DATASET=$(DATASET) DATA_DIR=$(DATA_DIR) bash scripts/infra/up.sh

# Managed streaming run: register run_id, per-run topic/checkpoint, produce, freeze offsets (I-03, I-17)
stream:
	python3 scripts/infra/stream_run.py start \
		--dataset $(DATASET) --run-id $(RUN_ID) --data-dir $(DATA_DIR) \
		--mode $(PUBLICATION_MODE) --publish-interval $(WINDOW_PUBLISH_INTERVAL_SECONDS) --rate $(RATE)

# Graceful streaming shutdown after verifying frozen offsets on main + audit queries (I-04, I-06)
finish-streaming:
	python3 scripts/infra/stream_run.py finish --dataset $(DATASET) --run-id $(RUN_ID)

# Official Batch & HDFS execution routed strictly through Storage manage.py batch (I-13, I-14, I-15)
batch:
	DATASET=$(DATASET) RUN_ID=$(RUN_ID) DATA_DIR=$(DATA_DIR) bash scripts/infra/run_batch.sh

# Start optional Apache Airflow orchestration profile (LocalExecutor + Postgres 16) (#54)
up-airflow:
	$(COMPOSE) --profile airflow up -d airflow-postgres airflow-init airflow-webserver airflow-scheduler
	$(COMPOSE) --profile airflow ps

# Legacy low-level streaming profile startup (prefer `make stream` for managed runs)
up-streaming:
	SINK=$(SINK) DATASET_SCALE=$(DATASET) DATA_DIR=$(DATA_DIR) \
		$(COMPOSE) --profile streaming up -d clickhouse kafka kafka-init spark-streaming
	$(COMPOSE) --profile streaming ps

# Stop all services across profiles
down:
	$(COMPOSE) --profile streaming --profile airflow down

# Build all service images
build:
	$(COMPOSE) --profile streaming build

# Produce dataset records to Kafka
produce:
	DATA_DIR=$(DATA_DIR) $(COMPOSE) --profile streaming run --rm producer \
		--file /data/$(DATASET)/cdr.jsonl.gz --rate $(RATE)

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
	$(COMPOSE) --profile streaming ps

clean:
	$(COMPOSE) --profile streaming down -v