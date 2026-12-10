# CDR Monitoring Pipeline - Makefile
# Usage: make <target>
# Targets: up, down, produce, logs, replay, test, status, clean

.PHONY: up down produce logs replay test status clean build dev-sink-up dev-sink-down

# Default dataset
DATASET ?= dev
SINK ?= parquet

# Docker compose command
COMPOSE = docker compose

# Up: start core services (Kafka, Spark Streaming)
up:
	@echo "Starting core services..."
	$(COMPOSE) up -d kafka kafka-init spark-streaming
	@echo "Waiting for services to be healthy..."
	$(COMPOSE) ps

# Down: stop all services
down:
	@echo "Stopping all services..."
	$(COMPOSE) down

# Build: build all images
build:
	$(COMPOSE) build

# Produce: run producer to stream data to Kafka
produce:
	@echo "Producing $(DATASET) data to Kafka..."
	$(COMPOSE) run --rm \
		-e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
		-e KAFKA_TOPIC=telecom.cdr.raw \
		-v $(PWD)/$(DATASET):/data/$(DATASET):ro \
		producer --file /data/$(DATASET)/cdr.jsonl.gz

# Produce with rate limit
produce-slow:
	$(COMPOSE) run --rm \
		-e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
		-e KAFKA_TOPIC=telecom.cdr.raw \
		-v $(PWD)/$(DATASET):/data/$(DATASET):ro \
		producer --file /data/$(DATASET)/cdr.jsonl.gz --rate 1000

# Logs: show logs for streaming job
logs:
	$(COMPOSE) logs -f spark-streaming

# Logs for all services
logs-all:
	$(COMPOSE) logs -f

# Replay: reset checkpoint and replay from earliest
replay:
	@echo "Resetting checkpoint and replaying from earliest..."
	$(COMPOSE) down
	docker volume rm cdr-monitoring_spark_checkpoints 2>/dev/null || true
	$(COMPOSE) up -d kafka kafka-init
	$(COMPOSE) run --rm \
		-e STARTING_OFFSETS=earliest \
		-e CHECKPOINT_LOCATION=/data/checkpoints \
		-e DATASET=$(DATASET) \
		spark-streaming

# Test: run unit tests inside container
test:
	@echo "Running unit tests..."
	$(COMPOSE) run --rm \
		-v $(PWD)/streaming:/app \
		-w /app \
		spark-streaming python -m pytest test_validation.py -v

# Test with coverage
test-cov:
	$(COMPOSE) run --rm \
		-v $(PWD)/streaming:/app \
		-w /app \
		spark-streaming python -m pytest test_validation.py -v --cov=.

# Status: show service status
status:
	$(COMPOSE) ps

# Dev-sink: start with embedded ClickHouse for end-to-end testing
dev-sink-up:
	@echo "Starting with dev-sink profile (ClickHouse)..."
	$(COMPOSE) --profile dev-sink up -d kafka kafka-init clickhouse spark-streaming
	@echo "Waiting for ClickHouse to be ready..."
	sleep 10
	$(COMPOSE) --profile dev-sink ps

dev-sink-down:
	$(COMPOSE) --profile dev-sink down

# Produce to dev-sink
dev-sink-produce: dev-sink-up
	$(COMPOSE) run --rm \
		-e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
		-e KAFKA_TOPIC=telecom.cdr.raw \
		-v $(PWD)/$(DATASET):/data/$(DATASET):ro \
		producer --file /data/$(DATASET)/cdr.jsonl.gz

# Run streaming with ClickHouse sink
dev-sink-stream:
	$(COMPOSE) run --rm \
		-e SINK=clickhouse \
		-e DATASET=$(DATASET) \
		spark-streaming

# Measure lateness for watermark tuning
measure-lateness:
	python3 scripts/measure_lateness.py $(DATASET)/cdr.jsonl.gz

# Check replay correctness
check-replay:
	bash scripts/check_replay.sh

# Clean: remove volumes and build artifacts
clean:
	$(COMPOSE) down -v
	docker volume prune -f
	rm -rf streaming/__pycache__ streaming/.pytest_cache
	rm -rf producer/__pycache__

# Verify data integrity
verify:
	python3 verify_integrity.py $(DATASET)

# Show help
help:
	@echo "CDR Monitoring Pipeline - Available targets:"
	@echo "  up              - Start core services (Kafka, Spark Streaming)"
	@echo "  down            - Stop all services"
	@echo "  build           - Build all Docker images"
	@echo "  produce         - Stream data to Kafka (DATASET=dev|standard)"
	@echo "  produce-slow    - Stream with rate limit (1000 rec/s)"
	@echo "  logs            - Follow Spark Streaming logs"
	@echo "  logs-all        - Follow all service logs"
	@echo "  replay          - Reset checkpoint and replay from earliest"
	@echo "  test            - Run unit tests"
	@echo "  test-cov        - Run tests with coverage"
	@echo "  status          - Show service status"
	@echo "  dev-sink-up     - Start with embedded ClickHouse"
	@echo "  dev-sink-down   - Stop dev-sink profile"
	@echo "  dev-sink-produce- Produce data with ClickHouse running"
	@echo "  dev-sink-stream - Run streaming with ClickHouse sink"
	@echo "  measure-lateness- Analyze data lateness for watermark"
	@echo "  check-replay    - Run replay correctness check"
	@echo "  clean           - Remove volumes and build artifacts"
	@echo "  verify          - Verify data integrity (SHA256)"
	@echo ""
	@echo "Environment variables:"
	@echo "  DATASET=dev|standard (default: dev)"
	@echo "  SINK=parquet|clickhouse|console (default: parquet)"