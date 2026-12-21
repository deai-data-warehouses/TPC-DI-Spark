import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.constant import HISTORICAL_LOAD_SOURCE_FILES_PATH
from src.load_source.source_schemas import FINWIRE_SCHEMAS

logger = logging.getLogger(__name__)

FINWIRE_PREFIX = "FINWIRE"
RECORD_TYPE_SLICE = slice(15, 18)
MIN_RECORD_LENGTH = 18


def load_finwire_files(spark: SparkSession, settings: dict):

    logger.info("Starting FINWIRE load")

    # 2. Read FINWIRE files using Spark.
    # Find valid FINWIRE data files, excluding audit CSV files.
    finwire_files = sorted(
        file_path
        for file_path in HISTORICAL_LOAD_SOURCE_FILES_PATH.iterdir()
        if file_path.is_file()
        and file_path.name.startswith(FINWIRE_PREFIX)
        and not file_path.name.endswith(".csv")
    )

    if not finwire_files:
        logger.warning("No FINWIRE files found in %s, skipping", HISTORICAL_LOAD_SOURCE_FILES_PATH)
        return None

    logger.info("Found %d FINWIRE files in %s", len(finwire_files), HISTORICAL_LOAD_SOURCE_FILES_PATH)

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
                ~record_type.isin(*FINWIRE_SCHEMAS),
                F.raise_error(F.concat(F.lit("Unknown FINWIRE record type: "), record_type)),
            )
            .otherwise(F.col("value")),
        )
    )

    # 3. Separate record types.
    for rec_type, fields in FINWIRE_SCHEMAS.items():

        # 4. Slice each fixed-width field (1-based); a field without width is the rest of the line.
        columns = []
        offset = 1
        for field in fields:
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
