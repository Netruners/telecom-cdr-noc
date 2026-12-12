
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
)


# Canonical raw CDR schema
CDR_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("subscriber_id", StringType(), True),
    StructField("cell_id", StringType(), True),
    StructField("start_ts", StringType(), True),
    StructField("end_ts", StringType(), True),
    StructField("outcome", StringType(), True),
    StructField("schema_version", IntegerType(), True),
])


# Typed parsing schema
CDR_PARSE_SCHEMA = StructType([
    *CDR_SCHEMA.fields,
    StructField("_corrupt_record", StringType(), True),
])


# JSON syntax validation schema
# All fields are strings to avoid conflating
# JSON syntax errors with typed schema errors.
CDR_SYNTAX_SCHEMA = StructType([
    *[
        StructField(field.name, StringType(), True)
        for field in CDR_SCHEMA.fields
    ],
    StructField("_corrupt_record", StringType(), True),
])


# Raw cell inventory schema
CELL_INVENTORY_SCHEMA = StructType([
    StructField("cell_id", StringType(), True),
    StructField("region_id", StringType(), True),
    StructField("technology", StringType(), True),
    StructField("capacity_mbps", StringType(), True),
    StructField("active", StringType(), True),
])
