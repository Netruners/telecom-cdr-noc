from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from batch.schemas import (
    CDR_SCHEMA,
    CDR_PARSE_SCHEMA,
    CELL_INVENTORY_SCHEMA,
    CDR_SYNTAX_SCHEMA
)



def _schema_to_ddl(schema):
    return ", ".join(
        f"{field.name} {field.dataType.simpleString()}"
        for field in schema.fields
    )


def read_cdr_raw(
    spark: SparkSession,
    input_path: str,
) -> DataFrame:
    """
    Read compressed JSONL while preserving original payload.

    Returns:
        DataFrame with:
        - _raw_json
        - _source_file
        - _parsed
        - _corrupt_record
        - _json_corrupt_record
    """

    raw_df = (
        spark.read
        .text(input_path)
        .withColumnRenamed("value", "_raw_json")
        .withColumn("_source_file", F.input_file_name())
    )

    parse_options = {
        "mode": "PERMISSIVE",
        "columnNameOfCorruptRecord": "_corrupt_record",
    }

    parsed_df = (
        raw_df
        .withColumn(
            "_syntax_result",
            F.from_json(
                F.col("_raw_json"),
                CDR_SYNTAX_SCHEMA,
                parse_options,
            ),
        )
        .withColumn(
            "_parse_result",
            F.from_json(
                F.col("_raw_json"),
                CDR_PARSE_SCHEMA,
                parse_options,
            ),
        )
        .withColumn(
            "_parsed",
            F.struct(*[
                F.col(f"_parse_result.{field.name}").alias(field.name)
                for field in CDR_SCHEMA.fields
            ]),
        )
        .withColumn(
            "_corrupt_record",
            F.col("_parse_result._corrupt_record"),
        )
        .withColumn(
            "_json_corrupt_record",
            F.col("_syntax_result._corrupt_record"),
        )
        .drop("_parse_result", "_syntax_result")
    )

    return parsed_df





def read_cell_inventory_raw(
    spark: SparkSession,
    input_path: str,
) -> DataFrame:
    """
    Read cell inventory CSV while preserving original rows.

    Returns:
        DataFrame with:
        - _raw_csv
        - _source_file
        - _parsed
    """

    raw_df = (
        spark.read
        .text(input_path)
        .withColumnRenamed("value", "_raw_csv")
        .withColumn("_source_file", F.input_file_name())
    )

    expected_header = ",".join(
        CELL_INVENTORY_SCHEMA.fieldNames()
    )

    data_df = raw_df.filter(
        F.col("_raw_csv") != expected_header
    )

    parsed_df = data_df.withColumn(
    "_parsed",
    F.from_csv(
        F.col("_raw_csv"),
        _schema_to_ddl(CELL_INVENTORY_SCHEMA),
        {
            "mode": "PERMISSIVE",
            "sep": ",",
        },
    ),)

    return parsed_df