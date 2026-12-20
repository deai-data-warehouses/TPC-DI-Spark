import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.historical_load.utils import _split_sql_statements, execute_sql_file

logger = logging.getLogger(__name__)


def initialize_warehouse_schemas(spark: SparkSession, schema_path: str | Path) -> None:
    """Create all empty warehouse tables prior to Phase 0 validation.

    TPC-DI requires an empty-warehouse baseline (BatchID = 0) in DImessages
    before Batch 1 starts, because tpcdi_validation.sql queries every table
    and tpcdi_audit.sql computes per-batch additions as Batch N - Batch (N-1).
    """
    schema_dir = Path(schema_path)
    ddl_files = sorted(schema_dir.glob("create_*.sql"))
    if not ddl_files:
        raise FileNotFoundError(f"No create_*.sql files found in {schema_dir}")

    logger.info("Initializing %d warehouse table schemas (Phase 0)", len(ddl_files))
    for ddl_file in ddl_files:
        execute_sql_file(spark=spark, sql_path=ddl_file)


def run_validation(spark: SparkSession, audit_sql_path: str | Path) -> int:
    """Execute tpcdi_validation.sql to snapshot row counts and log a PCR in DImessages.

    Args:
        spark: Active SparkSession with all Data Warehouse tables created.
        audit_sql_path: Directory containing ``tpcdi_validation.sql``.

    Returns:
        The ``BatchID`` just validated (0 after init, 1 after Batch 1, etc.).
    """
    validation_file = Path(audit_sql_path) / "tpcdi_validation.sql"
    execute_sql_file(spark=spark, sql_path=validation_file)

    batch_id = spark.sql("SELECT COALESCE(MAX(BatchID), 0) AS b FROM DImessages").first()["b"]
    summary = spark.sql(
        f"""
        SELECT
            SUM(CASE WHEN MessageType = 'Validation' THEN 1 ELSE 0 END) AS validation_rows,
            SUM(CASE WHEN MessageType = 'PCR' THEN 1 ELSE 0 END) AS pcr_rows
        FROM DImessages
        WHERE BatchID = {batch_id}
        """
    ).first()

    logger.info(
        "Validation complete for BatchID=%d: %d Validation rows, %d PCR rows",
        batch_id,
        summary["validation_rows"],
        summary["pcr_rows"],
    )
    return int(batch_id)


def run_audit(spark: SparkSession, audit_sql_path: str | Path) -> DataFrame:
    """Execute tpcdi_audit.sql against Audit and DImessages, logging a pass/fail summary.

    Args:
        spark: Active SparkSession with all DW tables and the ``Audit`` table loaded.
        audit_sql_path: Directory containing ``tpcdi_audit.sql``.

    Returns:
        DataFrame with columns ``(Test, Batch, Result, Description)``.
    """
    audit_file = Path(audit_sql_path) / "tpcdi_audit.sql"
    if not audit_file.is_file():
        raise FileNotFoundError(f"Audit SQL script not found: {audit_file}")

    statements = _split_sql_statements(audit_file.read_text(encoding="utf-8"))
    if len(statements) != 1:
        raise ValueError(
            f"Expected 1 query statement in {audit_file}, found {len(statements)}"
        )

    result_df = spark.sql(statements[0])
    rows = result_df.collect()

    ok_rows = [r for r in rows if r["Result"] == "OK"]
    failed_rows = [r for r in rows if r["Result"] != "OK"]

    logger.info(
        "========== TPC-DI Audit Summary: %d/%d checks OK, %d non-OK ==========",
        len(ok_rows),
        len(rows),
        len(failed_rows),
    )
    for r in failed_rows:
        logger.warning(
            "AUDIT NON-OK | Test=%s | Batch=%s | Result=%s | %s",
            r["Test"],
            r["Batch"],
            r["Result"],
            r["Description"],
        )

    return result_df
