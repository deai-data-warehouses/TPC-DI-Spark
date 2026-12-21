import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.historical_load.utils import _split_sql_statements, execute_sql_file

logger = logging.getLogger(__name__)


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


class AuditFailedError(RuntimeError):
    """tpcdi_audit.sql returned at least one check whose Result is not 'OK'."""


# Checks that can only pass after Batch 2 and 3: they count the batches in DImessages.
# A run without the Incremental Update (historical load only) expects them to fail.
CHECKS_REQUIRING_ALL_BATCHES = (
    "DImessages batches",
    "DImessages Phase complete records",
)


def run_audit(
    spark: SparkSession,
    audit_sql_path: str | Path,
    allowed_non_ok: tuple[str, ...] = (),
) -> DataFrame:
    """Execute tpcdi_audit.sql against Audit and DImessages, logging a pass/fail summary.

    Args:
        spark: Active SparkSession with all DW tables and the ``Audit`` table loaded.
        audit_sql_path: Directory containing ``tpcdi_audit.sql``.
        allowed_non_ok: Test names whose non-OK result is expected (logged, not raised),
            e.g. ``CHECKS_REQUIRING_ALL_BATCHES`` for a historical-only run.

    Returns:
        DataFrame with columns ``(Test, Batch, Result, Description)``.

    Raises:
        AuditFailedError: if any check other than ``allowed_non_ok`` is not 'OK'.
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
    expected_rows = [r for r in rows if r["Result"] != "OK" and r["Test"] in allowed_non_ok]
    failed_rows = [r for r in rows if r["Result"] != "OK" and r["Test"] not in allowed_non_ok]

    logger.info(
        "========== TPC-DI Audit Summary: %d checks run, %d OK, %d non-OK "
        "(%d expected for this run) ==========",
        len(rows),
        len(ok_rows),
        len(failed_rows) + len(expected_rows),
        len(expected_rows),
    )
    for r in expected_rows:
        logger.info(
            "AUDIT NON-OK (expected) | Test=%s | Batch=%s | Result=%s | %s",
            r["Test"], r["Batch"], r["Result"], r["Description"],
        )
    for r in failed_rows:
        logger.error(
            "AUDIT NON-OK | Test=%s | Batch=%s | Result=%s | %s",
            r["Test"], r["Batch"], r["Result"], r["Description"],
        )

    if failed_rows:
        failed = "; ".join(f"{r['Test']} (Batch {r['Batch']}): {r['Result']}" for r in failed_rows)
        raise AuditFailedError(
            f"TPC-DI audit failed: {len(failed_rows)} of {len(rows)} checks non-OK: {failed}"
        )

    return result_df
