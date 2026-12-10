
import os
import re
import shutil
import uuid

from pathlib import Path
from typing import NamedTuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    StringType,
    TimestampType,
)

from batch.quarantine import QUARANTINE_COLUMNS


ALLOWED_SOURCE_TYPES = (
    "CDR",
    "CELL_INVENTORY",
)

EXPECTED_TYPES = {
    "dataset": StringType(),
    "run_id": StringType(),
    "source_type": StringType(),
    "source_file": StringType(),
    "source_record_id": StringType(),
    "event_id": StringType(),
    "raw_payload": StringType(),
    "reason_codes": ArrayType(StringType()),
    "observed_at": TimestampType(),
}

PATH_COMPONENT_PATTERN = re.compile(
    r"^[A-Za-z0-9][A-Za-z0-9._-]*$"
)


class QuarantineWriteResult(NamedTuple):
    output_path: str
    row_count: int
    verified: bool
    reused_existing: bool


def _validate_path_component(
    value: str,
    name: str,
) -> None:

    if not isinstance(value, str):
        raise TypeError(f"{name} must be a string")

    if not PATH_COMPONENT_PATTERN.fullmatch(value):
        raise ValueError(
            f"Invalid {name}: {value}"
        )


def _validate_dataframe(
    df: DataFrame,
    dataset: str,
    run_id: str,
) -> None:

    if df.columns != QUARANTINE_COLUMNS:
        raise ValueError(
            "Unexpected quarantine columns or column order"
        )

    for column, expected_type in EXPECTED_TYPES.items():

        actual_type = df.schema[column].dataType

        if actual_type != expected_type:
            raise TypeError(
                f"Invalid type for {column}: "
                f"expected {expected_type}, "
                f"got {actual_type}"
            )

    session_timezone = (
        df.sparkSession.conf.get(
            "spark.sql.session.timeZone"
        )
    )

    if session_timezone.upper() != "UTC":
        raise ValueError(
            "Spark session timezone must be UTC"
        )

    invalid_rows = df.filter(
        F.col("dataset").isNull()
        | (F.col("dataset") != dataset)
        | F.col("run_id").isNull()
        | (F.col("run_id") != run_id)
        | F.col("source_type").isNull()
        | (~F.col("source_type").isin(
            *ALLOWED_SOURCE_TYPES
        ))
        | F.col("source_file").isNull()
        | (F.trim("source_file") == "")
        | F.col("source_record_id").isNull()
        | (F.trim("source_record_id") == "")
        | F.col("raw_payload").isNull()
        | F.col("reason_codes").isNull()
        | (F.size("reason_codes") == 0)
        | F.exists(
            F.col("reason_codes"),
            lambda item: (
                item.isNull() | (F.trim(item) == "")
            ),
        )
        | F.col("observed_at").isNull()
            )

    if invalid_rows.limit(1).count() > 0:
        raise ValueError(
            "Quarantine DataFrame contains invalid records"
        )

    duplicate_ids = (
        df
        .groupBy("source_record_id")
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicate_ids.limit(1).count() > 0:
        raise ValueError(
            "Duplicate source_record_id detected"
        )


def _canonical_rows(df: DataFrame) -> DataFrame:

    return df.select(
        F.to_json(
            F.struct(*[
                F.col(column)
                for column in QUARANTINE_COLUMNS
            ]),
            options={
                "timestampFormat":
                    "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"
            },
        ).alias("_canonical_row")
    )


def _verify_parquet(
    source_df: DataFrame,
    parquet_path: Path,
    expected_count: int,
) -> None:

    spark = source_df.sparkSession

    readback_df = (
        spark.read
        .parquet(str(parquet_path))
        .select(*QUARANTINE_COLUMNS)
    )

    # Verify schema.
    for column in QUARANTINE_COLUMNS:

        if (
            readback_df.schema[column].dataType
            != source_df.schema[column].dataType
        ):
            raise RuntimeError(
                f"Schema verification failed: {column}"
            )

    # Verify row count.
    actual_count = readback_df.count()

    if actual_count != expected_count:
        raise RuntimeError(
            f"Row count mismatch: "
            f"expected={expected_count}, "
            f"actual={actual_count}"
        )

    # Verify complete content, including duplicate rows.
    expected_rows = _canonical_rows(source_df)
    actual_rows = _canonical_rows(readback_df)

    missing = (
        expected_rows
        .exceptAll(actual_rows)
        .limit(1)
        .count()
    )

    unexpected = (
        actual_rows
        .exceptAll(expected_rows)
        .limit(1)
        .count()
    )

    if missing or unexpected:
        raise RuntimeError(
            "Quarantine content verification failed"
        )


def _verify_existing_output(
    source_df: DataFrame,
    existing_path: Path,
    expected_count: int,
) -> None:
    """
    Verify that an existing run output matches the new input.
    """

    try:
        _verify_parquet(
            source_df,
            existing_path,
            expected_count,
        )

    except RuntimeError as exc:
        raise FileExistsError(
            "Quarantine output already exists for this "
            "dataset/run_id with different content or schema. "
            "Use a new run_id."
        ) from exc



def write_quarantine_records(
    df: DataFrame,
    output_root: str,
    *,
    dataset: str,
    run_id: str,
) -> QuarantineWriteResult:
    """
    Write immutable, run-specific quarantine output.

    Existing output is reused only when its complete
    content and schema match the incoming DataFrame.

    Different content under the same run_id is rejected.
    """

    _validate_path_component(dataset, "dataset")
    _validate_path_component(run_id, "run_id")

    _validate_dataframe(
        df,
        dataset,
        run_id,
    )

    spark = df.sparkSession

    default_fs = (
        spark.sparkContext
        ._jsc
        .hadoopConfiguration()
        .get("fs.defaultFS")
    )

    if not default_fs.startswith("file:"):
        raise NotImplementedError(
            "This implementation currently supports "
            "the local filesystem only"
        )

    root = Path(output_root).expanduser().resolve()

    target = (
        root
        / f"dataset={dataset}"
        / f"run_id={run_id}"
    )

    parent = target.parent

    parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    row_count = df.count()

    # Reuse an existing output only if its content matches.
    if target.exists():

        if not target.is_dir():
            raise ValueError(
                "Existing output path is not a directory"
            )

        _verify_existing_output(
            df,
            target,
            row_count,
        )

        return QuarantineWriteResult(
            output_path=str(target),
            row_count=row_count,
            verified=True,
            reused_existing=True,
        )

    token = uuid.uuid4().hex

    staging = parent / (
        f".{target.name}.staging-{token}"
    )

    try:

        # Phase 1: Write to staging.
        if row_count == 0:

            empty_df = spark.createDataFrame(
                spark.sparkContext.parallelize([], 1),
                schema=df.schema,
            )

            empty_df.write.mode(
                "errorifexists"
            ).parquet(str(staging))

        else:

            (
                df.write
                .mode("errorifexists")
                .partitionBy("source_type")
                .parquet(str(staging))
            )

        # Phase 2: Verify before publication.
        _verify_parquet(
            df,
            staging,
            row_count,
        )

        # Phase 3: Publish immutable output.
        try:
            os.replace(staging, target)

        except OSError:
            # Another concurrent attempt may have published
            # the same run output.
            if target.is_dir():
                _verify_existing_output(
                    df,
                    target,
                    row_count,
                )

                shutil.rmtree(
                    staging,
                    ignore_errors=True,
                )

                return QuarantineWriteResult(
                    output_path=str(target),
                    row_count=row_count,
                    verified=True,
                    reused_existing=True,
                )

            raise

    except Exception:

        if staging.exists():
            shutil.rmtree(
                staging,
                ignore_errors=True,
            )

        raise

    return QuarantineWriteResult(
        output_path=str(target),
        row_count=row_count,
        verified=True,
        reused_existing=False,
    )
