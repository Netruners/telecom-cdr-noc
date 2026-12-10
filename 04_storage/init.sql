CREATE DATABASE IF NOT EXISTS telecom;

-- 1. جدول مرجع سلول‌ها (از cell_inventory.csv)
CREATE TABLE IF NOT EXISTS telecom.cell_inventory
(
    cell_id LowCardinality(String),
    region_id LowCardinality(String),
    technology LowCardinality(String),
    capacity_mbps UInt16,
    active UInt8
)
ENGINE = ReplacingMergeTree()
ORDER BY cell_id;

-- 2. جدول متریک‌های استریمینگ (کلید ترکیبی cell_id + start_window برای Idempotency در Replay)
CREATE TABLE IF NOT EXISTS telecom.cell_metrics_1min
(
    cell_id LowCardinality(String),
    start_window DateTime('UTC'),
    region_id LowCardinality(String),
    technology LowCardinality(String),
    completed_calls UInt32,
    dropped_calls UInt32,
    failed_calls UInt32,
    total_attempts UInt32,
    established_calls UInt32,
    drop_rate Nullable(Float32),
    fail_rate Nullable(Float32),
    updated_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMMDD(start_window)
ORDER BY (cell_id, start_window);

-- 3. جدول مرجع Batch برای تطبیق (Reconciliation)
CREATE TABLE IF NOT EXISTS telecom.cell_metrics_batch_1min
(
    cell_id LowCardinality(String),
    start_window DateTime('UTC'),
    region_id LowCardinality(String),
    technology LowCardinality(String),
    completed_calls UInt32,
    dropped_calls UInt32,
    failed_calls UInt32,
    total_attempts UInt32,
    established_calls UInt32,
    drop_rate Nullable(Float32),
    fail_rate Nullable(Float32),
    updated_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMMDD(start_window)
ORDER BY (cell_id, start_window);

-- 4. جدول قرنطینه رکوردهای نامعتبر (Quarantine)
CREATE TABLE IF NOT EXISTS telecom.cdr_quarantine
(
    raw_payload String,
    event_id String,
    rejection_reason LowCardinality(String),
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(ingested_at)
ORDER BY (rejection_reason, ingested_at);
