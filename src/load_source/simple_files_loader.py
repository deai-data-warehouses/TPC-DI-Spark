import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.constant import HISTORICAL_LOAD_SOURCE_FILES_PATH
from src.load_source.source_schemas import (
    HISTORICAL_FILES,
    INCREMENTAL_FILES,
    DelimitedFile,
)

logger = logging.getLogger(__name__)


def _loader_helper(
    spark: SparkSession,
    source_dir: Path,
    source_file_name: str,
    cfg: DelimitedFile,
) -> bool:
    """Load a single delimited source file into a ``stg_`` temporary view."""
    file_path = source_dir / source_file_name

    if not file_path.exists():
        logger.warning("Source file not found, skipping: %s", file_path)
        return False

    if not source_file_name.endswith((".txt", ".csv")):
        raise ValueError(f"Unsupported file format for {source_file_name}")

    # Source files have no header: read raw columns, then rename from the spec layout
    df = (
        spark.read.option("sep", cfg.separator)
        .option("header", "false")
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

    for source_file_name, cfg in HISTORICAL_FILES.items():
        _loader_helper(
            spark=spark,
            source_dir=HISTORICAL_LOAD_SOURCE_FILES_PATH,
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

    for source_file_name, cfg in INCREMENTAL_FILES.items():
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
