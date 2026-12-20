import logging
import os
from pathlib import Path

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def _loader_helper(
    spark: SparkSession,
    source_dir: Path,
    source_file_name: str,
    cfg,
) -> bool:
    """Load a single delimited source file into a ``stg_`` temporary view."""
    file_path = source_dir / source_file_name

    if not file_path.exists():
        logger.warning("Source file not found, skipping: %s", file_path)
        return False

    if not source_file_name.endswith((".txt", ".csv")):
        raise ValueError(f"Unsupported file format for {source_file_name}")

    # Source files have no header: read raw columns, then rename from the config schema
    df = (
        spark.read.option("sep", cfg.separator)
        .option("header", str(cfg.header).lower())
        .csv(str(file_path))
        .toDF(*cfg.columns)
    )

    logger.debug(
        "Table loaded: %s (columns=%s)",
        source_file_name,
        df.columns,
    )

    # Create a Temporary View to access it with SQL at another point of the session
    view_name = "stg_" + source_file_name.rsplit(".", 1)[0]
    df.createOrReplaceTempView(view_name)

    logger.info("Loaded source file as Temporary View: %s", view_name)
    return True


def load_simple_files(spark: SparkSession, settings):
    """Load Batch 1 simple delimited source files into ``stg_`` temporary views."""
    logger.info("========== Starting Historical load of simple source files ==========")

    source_dir = os.getenv("HISTORICAL_LOAD_SOURCE_FILES_PATH")
    if not source_dir:
        logger.warning(
            "HISTORICAL_LOAD_SOURCE_FILES_PATH is not set, skipping simple files load"
        )
        return

    source_path = Path(source_dir)
    for source_file_name, cfg in settings.source_files.items():
        _loader_helper(
            spark=spark,
            source_dir=source_path,
            source_file_name=source_file_name,
            cfg=cfg,
        )

    logger.info("========== Finished Historical load of simple source files ==========")


def load_incremental_files(
    spark: SparkSession,
    batch_dir: str | Path,
    batch_id: int,
    settings,
) -> None:
    """Load Batch 2+ incremental source files into ``stg_`` views and register ``stg_batch_meta``."""
    batch_path = Path(batch_dir)
    if not batch_path.is_dir():
        raise FileNotFoundError(f"Incremental batch directory not found: {batch_path}")
    if batch_id < 2:
        raise ValueError(f"Incremental batch_id must be >= 2, got {batch_id}")

    logger.info(
        "========== Starting Incremental source load for Batch %d (%s) ==========",
        batch_id,
        batch_path,
    )

    for source_file_name, cfg in settings.incremental_source_files.items():
        _loader_helper(
            spark=spark,
            source_dir=batch_path,
            source_file_name=source_file_name,
            cfg=cfg,
        )

    if not spark.catalog.tableExists("stg_BatchDate"):
        raise FileNotFoundError(
            f"Required BatchDate.txt not found in incremental batch directory: {batch_path}"
        )

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW stg_batch_meta AS
        SELECT
            CAST({batch_id} AS INT) AS BatchID,
            CAST(TRIM(BatchDate) AS DATE) AS BatchDate
        FROM stg_BatchDate
        LIMIT 1
        """
    )
    logger.info("Registered Temporary View: stg_batch_meta (BatchID=%d)", batch_id)
    logger.info(
        "========== Finished Incremental source load for Batch %d ==========",
        batch_id,
    )
