import logging
import os
from pathlib import Path

from pyspark.sql import SparkSession

from src.tpc_di_spark.load_source.simple_files_loader import load_simple_files
from src.tpc_di_spark.load_source.xml_loader import (
    _parse_customer_mgmt_xml,
    get_customer_mgmt_schema,
)
from src.tpc_di_spark.load_source.finwire_loader import load_finwire_files

logger = logging.getLogger(__name__)


def load_xml_files(spark: SparkSession, settings):

    logger.info("========== Starting Historical load of XML source files ==========")

    source_path = os.getenv("HISTORICAL_LOAD_SOURCE_FILES_PATH")

    if not source_path:
        logger.warning(
            "HISTORICAL_LOAD_SOURCE_FILES_PATH is not set, skipping XML load"
        )
        return

    for file_name in settings.xml_sources:

        file_path = Path(source_path) / file_name

        if not file_path.exists():
            logger.warning("XML source file not found, skipping: %s", file_path)
            continue

        try:
            records = _parse_customer_mgmt_xml(file_path)
            schema = get_customer_mgmt_schema()

            df = spark.createDataFrame(records, schema=schema)

            view_name = "stg_" + file_path.stem.lower()
            df.createOrReplaceTempView(view_name)

            logger.info(
                "XML source loaded: %s registered as temporary view '%s'",
                file_name,
                view_name,
            )

        except Exception:
            logger.exception("Failed to load XML source file: %s", file_name)
            raise

    logger.info("========== Finished Historical load of XML source files ==========")


def source_loader(spark, settings):

    load_simple_files(spark=spark, settings=settings)

    load_xml_files(spark=spark, settings=settings)

    load_finwire_files(spark=spark, settings=settings)

    logger.info("========== Source loading finished ==========")

    return spark
