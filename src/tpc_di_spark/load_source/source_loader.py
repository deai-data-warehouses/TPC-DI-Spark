import logging
import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import SparkSession

from config.load_config import settings
from src.tpc_di_spark.spark_session import create_spark_session

logger = logging.getLogger(__name__)
load_dotenv()


def _loader_helper(spark: SparkSession, source_file_name: str):

    file_path = Path(os.getenv("HISTORICAL_LOAD_SOURCE_FILES_PATH")) / source_file_name

    if not file_path.exists():
        logger.warning("Source file not found, skipping: %s", file_path)
        return

    if not (source_file_name.endswith((".txt", ".csv"))):
        raise ValueError(f"Unsupported file format for {source_file_name}")

    cfg = settings.source_files[source_file_name]
    separator = cfg.separator

    # Source files have no header: read raw columns, then rename from the config schema
    df = (
        spark.read.option("sep", separator)
        .option("header", str(cfg.header).lower())
        .csv(str(file_path))
        .toDF(*cfg.columns)
    )

    logger.debug(
        "Table loaded: %s (%d rows, columns=%s)",
        source_file_name,
        df.count(),
        df.columns,
    )
    
    # Create a Temporary View to access it with SQL at another point of the session
    view_name = source_file_name.rsplit(".", 1)[0]
    df.createOrReplaceTempView(view_name)

    logger.info("Loaded source file as Temporary View: %s", view_name)


def load_simple_files(spark: SparkSession, settings: dict):

    logger.info("========== Starting Historical load of simple source files ==========")

    for source_file_name in list(settings.source_files.keys()):
        _loader_helper(spark=spark, source_file_name=source_file_name)

    logger.info("========== Finished Historical load of simple source files ==========")

def load_xml_files(spark: SparkSession, settings: dict):

    logger.info("========== Starting Historical load of XML source files ==========")

    

    logger.info("========== Finished Historical load of XML source files ==========")

def source_loader():

    logger.info("Creating Spark session: %s", settings.spark.app_name)

    spark = create_spark_session(app_name=settings.spark.app_name, options=settings)

    logger.info("Spark session created successfully: %s", settings.spark.app_name)

    load_simple_files(spark=spark, settings=settings)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    source_loader()
