
from functools import reduce
from operator import or_

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import BooleanType, StructType
from batch.schemas import CELL_INVENTORY_SCHEMA

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    StringType,
    StructType,
)

ALLOWED_REGIONS = ("R1", "R2", "R3", "R4")

ALLOWED_TECHNOLOGIES = ("4G", "5G")

ALLOWED_ACTIVE_VALUES = ("true", "false")


def validate_cell_inventory(df: DataFrame) -> DataFrame:
    """
    Validate cell inventory records without dropping rows.

    Adds:
        inventory_errors: array<string>
        is_valid_inventory: boolean

    Original CSV payload remains unchanged.
    """

    required_columns = {"_raw_csv", "_parsed"}

    missing_columns = required_columns - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing input columns: {sorted(missing_columns)}"
        )

    parsed_schema = df.schema["_parsed"].dataType

    if not isinstance(parsed_schema, StructType):
        raise TypeError("_parsed must be a StructType")

    if parsed_schema != CELL_INVENTORY_SCHEMA:
        raise ValueError("Unexpected inventory schema")

    parsed = F.col("_parsed")

    # Check missing or empty fields.
    incomplete_conditions = [
        parsed[field].isNull()
        | (F.trim(parsed[field]) == "")
        for field in CELL_INVENTORY_SCHEMA.fieldNames()
    ]

    has_incomplete = (
        parsed.isNull()
        | reduce(or_, incomplete_conditions)
    )

    # Detect duplicate cell IDs.
    cell_id = F.col("_parsed.cell_id")

    duplicate_window = Window.partitionBy(cell_id)

    work_df = df.withColumn(
        "_cell_id_count",
        F.count(F.lit(1)).over(duplicate_window),
    )

    has_duplicate_cell_id = (
        cell_id.isNotNull()
        & (F.trim(cell_id) != "")
        & (F.col("_cell_id_count") > 1)
    )

    # Validate capacity as a finite positive number.
    capacity = F.expr(
        "try_cast(trim(_parsed.capacity_mbps) AS DOUBLE)"
    )

    invalid_capacity = (
        capacity.isNull()
        | F.isnan(capacity)
        | (F.abs(capacity) == float("inf"))
        | (capacity <= 0)
    )

    # Validate categorical fields.
    invalid_region = ~F.coalesce(
        F.col("_parsed.region_id").isin(*ALLOWED_REGIONS),
        F.lit(False),
    )

    invalid_technology = ~F.coalesce(
        F.col("_parsed.technology").isin(*ALLOWED_TECHNOLOGIES),
        F.lit(False),
    )

    invalid_active = ~F.coalesce(
        F.col("_parsed.active").isin(*ALLOWED_ACTIVE_VALUES),
        F.lit(False),
    )

    errors = [
        F.when(
            has_incomplete,
            F.lit("INCOMPLETE_ROW"),
        ),

        F.when(
            ~has_incomplete & invalid_region,
            F.lit("INVALID_REGION"),
        ),

        F.when(
            ~has_incomplete & invalid_technology,
            F.lit("INVALID_TECHNOLOGY"),
        ),

        F.when(
            ~has_incomplete & invalid_active,
            F.lit("INVALID_ACTIVE"),
        ),

        F.when(
            ~has_incomplete & invalid_capacity,
            F.lit("INVALID_CAPACITY"),
        ),

        F.when(
            has_duplicate_cell_id,
            F.lit("DUPLICATE_CELL_ID"),
        ),
    ]

    return (
        work_df
        .withColumn(
            "inventory_errors",
            F.filter(
                F.array(*errors),
                lambda item: item.isNotNull(),
            ),
        )
        .withColumn(
            "is_valid_inventory",
            F.size("inventory_errors") == 0,
        )
        .drop("_cell_id_count")
    )



def build_trusted_inventory_reference(
    validated_df: DataFrame,
) -> DataFrame:
    """
    Build a trusted inventory reference from validated records.

    The function fails if:
    - The inventory is empty.
    - Any invalid record exists.
    - Cell IDs are not unique.

    Returns:
        DataFrame containing:
        cell_id, region_id, technology,
        capacity_mbps, active
    """

    required_columns = {
        "_parsed",
        "inventory_errors",
        "is_valid_inventory",
    }

    missing_columns = required_columns - set(
        validated_df.columns
    )

    if missing_columns:
        raise ValueError(
            f"Missing validation columns: {sorted(missing_columns)}"
        )

    parsed_schema = validated_df.schema["_parsed"].dataType

    if not isinstance(parsed_schema, StructType):
        raise TypeError("_parsed must be a StructType")

    if parsed_schema != CELL_INVENTORY_SCHEMA:
        raise ValueError("Unexpected inventory schema")

    if not isinstance(
        validated_df.schema["is_valid_inventory"].dataType,
        BooleanType,
    ):
        raise TypeError("is_valid_inventory must be BooleanType")

    metrics = validated_df.agg(
        F.count("*").alias("total_rows"),

        F.coalesce(
            F.sum(
                F.when(
                    ~F.coalesce(
                        F.col("is_valid_inventory"),
                        F.lit(False),
                    ),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("invalid_rows"),

        F.countDistinct(
            F.col("_parsed.cell_id")
        ).alias("unique_cell_ids"),
    ).first()

    total_rows = metrics["total_rows"]
    invalid_rows = metrics["invalid_rows"]
    unique_cell_ids = metrics["unique_cell_ids"]

    if total_rows == 0:
        raise ValueError(
            "Cannot build reference from empty inventory"
        )

    if invalid_rows > 0:
        raise ValueError(
            f"Inventory contains {invalid_rows} invalid rows"
        )

    if unique_cell_ids != total_rows:
        raise ValueError(
            "Inventory cell IDs are not unique"
        )

    return validated_df.select(
        F.col("_parsed.cell_id").alias("cell_id"),
        F.col("_parsed.region_id").alias("region_id"),
        F.col("_parsed.technology").alias("technology"),
        F.col("_parsed.capacity_mbps").alias("capacity_mbps"),
        F.col("_parsed.active").alias("active"),
    )



def validate_cdr_inventory_references(
    cdr_df: DataFrame,
    trusted_inventory_df: DataFrame,
) -> DataFrame:
    """
    Validate CDR cell references against trusted inventory.

    Uses Left Anti Join to identify unknown cell IDs.

    Adds UNKNOWN_CELL to validation_errors
    and updates is_valid.

    All input records are preserved.
    """

    required_cdr_columns = {
        "_parsed",
        "validation_errors",
        "is_valid",
    }

    missing_columns = (
        required_cdr_columns - set(cdr_df.columns)
    )

    if missing_columns:
        raise ValueError(
            f"Missing CDR columns: {sorted(missing_columns)}"
        )

    if "cell_id" not in trusted_inventory_df.columns:
        raise ValueError(
            "Trusted inventory must contain cell_id"
        )

    parsed_schema = cdr_df.schema["_parsed"].dataType

    if not isinstance(parsed_schema, StructType):
        raise TypeError("_parsed must be a StructType")

    parsed_fields = {
        field.name: field.dataType
        for field in parsed_schema.fields
    }

    if "cell_id" not in parsed_fields:
        raise ValueError(
            "CDR parsed schema must contain cell_id"
        )

    if not isinstance(
        parsed_fields["cell_id"],
        StringType,
    ):
        raise TypeError(
            "CDR cell_id must be StringType"
        )

    if not isinstance(
        trusted_inventory_df.schema["cell_id"].dataType,
        StringType,
    ):
        raise TypeError(
            "Inventory cell_id must be StringType"
        )

    if not isinstance(
        cdr_df.schema["validation_errors"].dataType,
        ArrayType,
    ) or not isinstance(
        cdr_df.schema["validation_errors"].dataType.elementType,
        StringType,
    ):
        raise TypeError(
            "validation_errors must be array<string>"
        )

    if not isinstance(
        cdr_df.schema["is_valid"].dataType,
        BooleanType,
    ):
        raise TypeError(
            "is_valid must be BooleanType"
        )

    # Verify reference integrity before joining.
    reference_stats = trusted_inventory_df.agg(
        F.count("*").alias("row_count"),
        F.countDistinct("cell_id").alias("unique_count"),
        F.sum(
            F.when(
                F.col("cell_id").isNull()
                | (F.trim(F.col("cell_id")) == ""),
                1,
            ).otherwise(0)
        ).alias("invalid_count"),
    ).first()

    if reference_stats["row_count"] == 0:
        raise ValueError("Trusted inventory is empty")

    if reference_stats["invalid_count"] > 0:
        raise ValueError(
            "Trusted inventory contains invalid cell IDs"
        )

    if (
        reference_stats["row_count"]
        != reference_stats["unique_count"]
    ):
        raise ValueError(
            "Trusted inventory contains duplicate cell IDs"
        )

    # Extract unique cell IDs from valid CDR records.
    cdr_cell_ids = (
        cdr_df
        .filter(
            F.coalesce(
                F.col("is_valid"),
                F.lit(False),
            )
        )
        .select(
            F.col("_parsed.cell_id").alias("_cdr_cell_id")
        )
        .filter(
            F.col("_cdr_cell_id").isNotNull()
            & (F.trim(F.col("_cdr_cell_id")) != "")
        )
        .distinct()
    )

    reference_cell_ids = trusted_inventory_df.select(
        F.col("cell_id").alias("_reference_cell_id")
    )

    # Identify unknown cell IDs using Left Anti Join.
    unknown_cell_ids = (
        cdr_cell_ids.alias("cdr_cells")
        .join(
            F.broadcast(
                reference_cell_ids
            ).alias("inventory_cells"),
            F.col("cdr_cells._cdr_cell_id")
            == F.col("inventory_cells._reference_cell_id"),
            "left_anti",
        )
        .select(
            F.col("cdr_cells._cdr_cell_id").alias(
                "_unknown_cell_id"
            )
        )
    )

    # Join unknown IDs back without dropping original records.
    annotated_df = (
        cdr_df.alias("cdr")
        .join(
            F.broadcast(unknown_cell_ids).alias("unknown"),
            (
                F.col("cdr._parsed.cell_id")
                == F.col("unknown._unknown_cell_id")
            )
            & F.coalesce(
                F.col("cdr.is_valid"),
                F.lit(False),
            ),
            "left",
        )
        .select(
            "cdr.*",
            F.col("unknown._unknown_cell_id").alias(
                "_unknown_cell_id"
            ),
        )
    )

    has_unknown_cell = F.col(
        "_unknown_cell_id"
    ).isNotNull()

    existing_errors = F.coalesce(
        F.col("validation_errors"),
        F.array().cast(ArrayType(StringType())),
    )

    updated_errors = F.when(
        has_unknown_cell
        & ~F.array_contains(
            existing_errors,
            "UNKNOWN_CELL",
        ),
        F.concat(
            existing_errors,
            F.array(F.lit("UNKNOWN_CELL")),
        ),
    ).otherwise(existing_errors)

    return (
        annotated_df
        .withColumn(
            "validation_errors",
            updated_errors,
        )
        .withColumn(
            "is_valid",
            F.coalesce(
                F.col("is_valid"),
                F.lit(False),
            ) & ~has_unknown_cell,
        )
        .drop("_unknown_cell_id")
    )
