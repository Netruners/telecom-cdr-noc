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
    StructField("subscriber_id", StringType(), True),
    StructField("cell_id", StringType(), False),
    StructField("start_ts", TimestampType(), False),
    StructField("end_ts", TimestampType(), False),
    StructField("outcome", StringType(), False),
    StructField("schema_version", IntegerType(), True),
])

# Cell inventory schema
CELL_INVENTORY_SCHEMA = StructType([
    StructField("cell_id", StringType(), False),
    StructField("region_id", StringType(), True),
    StructField("technology", StringType(), True),
    StructField("capacity_mbps", IntegerType(), True),
    StructField("active", StringType(), True),  # CSV has 'true'/'false' strings
])

# Windowed aggregation output schema
WINDOW_AGG_SCHEMA = StructType([
    StructField("cell_id", StringType(), False),
    StructField("start_window", TimestampType(), False),
    StructField("region_id", StringType(), True),
    StructField("completed", LongType(), False),
    StructField("dropped", LongType(), False),
    StructField("failed", LongType(), False),
    StructField("version", LongType(), False),
])

# Quarantine schema (raw record + reason)
QUARANTINE_SCHEMA = StructType([
    StructField("raw_value", StringType(), False),
    StructField("reason", StringType(), False),
    StructField("received_at", TimestampType(), False),
])

# Pipeline stats schema
PIPELINE_STATS_SCHEMA = StructType([
    StructField("ts", TimestampType(), False),
    StructField("batch_id", LongType(), False),
    StructField("input_rows", LongType(), False),
    StructField("valid_rows", LongType(), False),
    StructField("rejected_rows", LongType(), False),
    StructField("duplicate_rows", LongType(), False),
    StructField("batch_ms", LongType(), False),
    StructField("lag_records", LongType(), False),
    StructField("watermark", TimestampType(), True),
])