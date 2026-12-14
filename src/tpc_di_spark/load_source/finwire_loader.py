
import logging
import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType

from config.load_config import settings

logger = logging.getLogger(__name__)
load_dotenv()

FINWIRE_PREFIX = "FINWIRE"
RECORD_TYPE_SLICE = slice(15, 18)
MIN_RECORD_LENGTH = 18


def parse_finwire_record(line: str, record_type: str, schemas: dict) -> dict:
    """
    Parse a FINWIRE record using the schema defined in the TOML configuration.
    """

    fields = schemas[record_type].fields

    record = {}
    offset = 0

    for field in fields:
        name = field.name

        # Handle a variable-width field (no width configured): rest of the line.
        if field.width is None:
            value = line[offset:]
            offset = len(line)

        else:
            width = field.width
            value = line[offset:offset + width]

            if len(value) != width:
                raise ValueError(
                    f"Record too short when parsing field {name}"
                )

            offset += width

        record[name] = value.strip()

    return record


def parse_and_classify(line: str, schemas: dict):
    """
    Identify the FINWIRE record type and parse its fields.
    """

    if not line.strip():
        return None

    if len(line) < MIN_RECORD_LENGTH:
        raise ValueError("Invalid FINWIRE record: record too short")

    record_type = line[RECORD_TYPE_SLICE]

    if record_type not in schemas:
        raise ValueError(
            f"Unknown FINWIRE record type: {record_type}"
        )

    record = parse_finwire_record(line, record_type, schemas)

    return record_type, record


def _schema_for(fields: list) -> StructType:
    """Build a Spark schema from the TOML field definitions."""

    return StructType([
        StructField(field.name, StringType(), True)
        for field in fields
    ])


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
    raw_records = spark.sparkContext.textFile(
        ",".join(str(file_path) for file_path in finwire_files)
    )

    # 3. Broadcast the parsing configuration to the workers.
    schemas_broadcast = spark.sparkContext.broadcast(
        settings.finwire_schemas
    )

    # 4. Parse and classify records in a distributed manner.
    parsed_records = (
        raw_records
        .map(
            lambda line: parse_and_classify(
                line,
                schemas_broadcast.value
            )
        )
        .filter(lambda item: item is not None)
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    # 5. Separate record types.
    for record_type in settings.finwire_schemas:

        records = (
            parsed_records
            .filter(lambda item: item[0] == record_type)
            .map(lambda item: item[1])
        )

        # 6. Create DataFrame using the corresponding schema.
        schema = _schema_for(
            settings.finwire_schemas[record_type].fields
        )

        df = spark.createDataFrame(records, schema=schema)

        # 7. Register temporary view.
        view_name = f"finwire_{record_type.lower()}"

        df.createOrReplaceTempView(view_name)

        logger.info("Registered temporary view: %s", view_name)

    logger.info("FINWIRE load completed")

    # Return the persisted RDD so the caller can release it later.
    return parsed_records
