import logging
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)

FINWIRE_PREFIX = "FINWIRE"
RECORD_TYPE_SLICE = slice(15, 18)
MIN_RECORD_LENGTH = 18


def load_finwire_files(spark: SparkSession, settings: dict):

    logger.info("Starting FINWIRE load")

    # 1. Validate source directory.
    env_path = os.getenv("HISTORICAL_LOAD_SOURCE_FILES_PATH")

    if not env_path:
        logger.warning("FINWIRE source path is not configured")
        return None

    source_path = Path(env_path)

    if not source_path.is_dir():
        logger.warning("FINWIRE source directory not found: %s", source_path)
        return None

    # 2. Read FINWIRE files using Spark.
    # Find valid FINWIRE data files, excluding audit CSV files.
    finwire_files = sorted(
        file_path
        for file_path in source_path.iterdir()
        if file_path.is_file()
        and file_path.name.startswith(FINWIRE_PREFIX)
        and not file_path.name.endswith(".csv")
    )

    if not finwire_files:
        logger.warning("No FINWIRE files found in %s, skipping", source_path)
        return None

    logger.info("Found %d FINWIRE files in %s", len(finwire_files), source_path)

    # Read only the selected FINWIRE files using Spark.
    # DataFrame API only: Spark Connect has no RDDs (sparkContext) nor Python lambdas.
    raw_records = spark.read.text([str(file_path) for file_path in finwire_files])

    record_type = F.substring("value", RECORD_TYPE_SLICE.start + 1, 3)
    raw_records = (
        raw_records
        .filter(F.trim("value") != "")
        .withColumn(
            "value",
            F.when(
                F.length("value") < MIN_RECORD_LENGTH,
                F.raise_error("Invalid FINWIRE record: record too short"),
            )
            .when(
                ~record_type.isin(*settings.finwire_schemas),
                F.raise_error(F.concat(F.lit("Unknown FINWIRE record type: "), record_type)),
            )
            .otherwise(F.col("value")),
        )
    )

    # 3. Separate record types.
    for rec_type, finwire_schema in settings.finwire_schemas.items():

        # 4. Slice each fixed-width field (1-based); a field without width is the rest of the line.
        columns = []
        offset = 1
        for field in finwire_schema.fields:
            if field.width is None:
                value = F.expr(f"substring(value, {offset})")
            else:
                value = F.substring("value", offset, field.width)
                offset += field.width
            columns.append(F.trim(value).alias(field.name))

        df = raw_records.filter(record_type == rec_type).select(*columns)

        # 5. Register temporary view.
        view_name = f"stg_finwire_{rec_type.lower()}"

        df.createOrReplaceTempView(view_name)

        logger.info("Registered temporary view: %s", view_name)

    logger.info("FINWIRE load completed")
