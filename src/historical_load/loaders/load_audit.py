import logging
import os
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.utils import execute_sql_file, validate_table

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "DataSet",
    "BatchID",
    "Date",
    "Attribute",
    "Value",
    "DValue",
]

NOT_NULL_COLUMNS = [
    "DataSet",
    "Attribute",
]


def _collect_audit_files(batch_dirs: list[Path]) -> list[str]:
    """Collect Generator_audit.csv, Batch*_audit.csv, and per-file *_audit.csv paths."""
    if not batch_dirs:
        raise ValueError("batch_dirs must contain at least one batch directory")

    # Batch directories live directly under the scale-factor root (e.g., data/sf_3/Batch1).
    data_root = batch_dirs[0].parent
    audit_files: list[Path] = []

    generator_audit = data_root / "Generator_audit.csv"
    if generator_audit.is_file():
        audit_files.append(generator_audit)
    else:
        logger.warning("Generator audit file not found: %s", generator_audit)

    for batch_dir in batch_dirs:
        batch_summary_audit = data_root / f"{batch_dir.name}_audit.csv"
        if batch_summary_audit.is_file():
            audit_files.append(batch_summary_audit)
        else:
            logger.warning("Batch summary audit file not found: %s", batch_summary_audit)

        if batch_dir.is_dir():
            audit_files.extend(sorted(batch_dir.glob("*_audit.csv")))
        else:
            logger.warning("Batch directory not found: %s", batch_dir)

    # Deduplicate while preserving order in case overlapping paths were passed.
    unique_paths = list(dict.fromkeys(str(p) for p in audit_files))
    if not unique_paths:
        raise FileNotFoundError(
            f"No *_audit.csv files found for batch directories: {batch_dirs}"
        )
    return unique_paths


def load_audit(
    spark: SparkSession,
    settings,
    schema_path: str,
    insert_path: str,
    batch_dirs: list[Path] | None = None,
) -> None:
    """Load DIGen *_audit.csv ground-truth files into the Audit warehouse table.

    Args:
        spark: Active SparkSession.
        settings: Loaded project configuration (provides ``audit_schema.columns``).
        schema_path: Directory containing ``create_audit.sql``.
        insert_path: Directory containing ``insert_audit.sql``.
        batch_dirs: Optional list of batch directories (e.g. ``[Path("data/sf_3/Batch1")]``).
            Defaults to ``[Path(os.getenv("HISTORICAL_LOAD_SOURCE_FILES_PATH"))]``.
    """
    if batch_dirs is None:
        source_path = os.getenv("HISTORICAL_LOAD_SOURCE_FILES_PATH")
        if not source_path:
            raise ValueError("HISTORICAL_LOAD_SOURCE_FILES_PATH is not set")
        batch_dirs = [Path(source_path)]

    audit_files = _collect_audit_files(batch_dirs)
    logger.info("Loading %d audit CSV files into stg_audit", len(audit_files))

    # Every *_audit.csv file starts with a header row (unlike raw .txt/.csv data files).
    stg_audit_df = (
        spark.read.option("sep", ",")
        .option("header", "true")
        .csv(audit_files)
        .toDF(*settings.audit_schema.columns)
    )
    stg_audit_df.createOrReplaceTempView("stg_audit")

    expected_row_count = stg_audit_df.count() if settings.run.debugging else 0

    execute_sql_file(spark=spark, sql_path=Path(schema_path) / "create_audit.sql")
    logger.info("Audit table created successfully")

    execute_sql_file(spark=spark, sql_path=Path(insert_path) / "insert_audit.sql")
    logger.info("Audit data inserted successfully")

    if settings.run.debugging:
        validate_table(
            spark=spark,
            table_name="Audit",
            expected_columns=EXPECTED_COLUMNS,
            expected_row_count=expected_row_count,
            not_null_columns=NOT_NULL_COLUMNS,
        )
