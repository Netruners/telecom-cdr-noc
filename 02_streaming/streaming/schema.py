"""
Explicit schema definitions for CDR data.
No schema inference - all fields explicitly defined.
"""

from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType,
    IntegerType, LongType
)


# Raw CDR schema from Kafka (string value; nullable=True so missing fields are caught by validation)
CDR_RAW_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("subscriber_id", StringType(), True),
    StructField("cell_id", StringType(), True),
    StructField("start_ts", StringType(), True),
    StructField("end_ts", StringType(), True),
    StructField("outcome", StringType(), True),
    StructField("schema_version", IntegerType(), True),
])

# Valid outcomes
VALID_OUTCOMES = {"COMPLETED", "DROPPED", "FAILED"}

# Parsed/validated CDR schema (with proper timestamps)
CDR_PARSED_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("subscriber_id", StringType(), False),
    StructField("cell_id", StringType(), False),
    StructField("start_ts", TimestampType(), False),
    StructField("end_ts", TimestampType(), False),
    StructField("outcome", StringType(), False),
    StructField("schema_version", IntegerType(), False),
])

# Cell inventory schema
CELL_INVENTORY_SCHEMA = StructType([
    StructField("cell_id", StringType(), False),
    StructField("region_id", StringType(), True),
    StructField("technology", StringType(), True),
    StructField("capacity_mbps", IntegerType(), True),
    StructField("active", StringType(), True),  # CSV has 'true'/'false' strings
])

# Quarantine schema (raw record + reason)
QUARANTINE_SCHEMA = StructType([
    StructField("raw_value", StringType(), False),
    StructField("reason", StringType(), False),
    StructField("received_at", TimestampType(), False),
])

# CDR Clean Stream output schema (11 columns per ClickHouse v1.7)
CDR_CLEAN_STREAM_COLS = [
    "run_id",
    "batch_id",
    "event_id",
    "subscriber_id",
    "cell_id",
    "region_id",
    "start_ts",
    "end_ts",
    "window_start",
    "outcome",
    "schema_version",
]

CDR_CLEAN_STREAM_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("batch_id", LongType(), False),
    StructField("event_id", StringType(), False),
    StructField("subscriber_id", StringType(), False),
    StructField("cell_id", StringType(), False),
    StructField("region_id", StringType(), False),
    StructField("start_ts", TimestampType(), False),
    StructField("end_ts", TimestampType(), False),
    StructField("window_start", TimestampType(), False),
    StructField("outcome", StringType(), False),
    StructField("schema_version", IntegerType(), False),
])

# Stream progress marker schema
STREAM_PROGRESS_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("published_batch_id", LongType(), False),
])

# Pipeline metrics schema (v1.7)
PIPELINE_STATS_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("pipeline_type", StringType(), False),
    StructField("input_rows", LongType(), True),
    StructField("valid_rows", LongType(), True),
    StructField("duplicate_rows", LongType(), True),
    StructField("rejected_rows", LongType(), True),
    StructField("duration_sec", LongType(), False),
    StructField("status", StringType(), False),
    StructField("kafka_lag", LongType(), True),
])