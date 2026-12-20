import logging
from pathlib import Path

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def _split_sql_statements(sql_query: str) -> list[str]:
    """Split a SQL script on semicolons, ignoring semicolons in comments and strings."""
    statements: list[str] = []
    current: list[str] = []
    in_single_quote = False
    in_line_comment = False
    i = 0
    length = len(sql_query)

    while i < length:
        ch = sql_query[i]
        nxt = sql_query[i + 1] if i + 1 < length else ""

        if in_line_comment:
            if ch == "\n":
                in_line_comment = False
            current.append(ch)
        elif in_single_quote:
            current.append(ch)
            if ch == "'":
                if nxt == "'":
                    current.append(nxt)
                    i += 1
                else:
                    in_single_quote = False
        else:
            if ch == "-" and nxt == "-":
                in_line_comment = True
                current.append(ch)
                current.append(nxt)
                i += 1
            elif ch == "'":
                in_single_quote = True
                current.append(ch)
            elif ch == ";":
                stmt = "".join(current).strip()
                if any(
                    line.strip() and not line.strip().startswith("--")
                    for line in stmt.splitlines()
                ):
                    statements.append(stmt)
                current = []
            else:
                current.append(ch)
        i += 1

    trailing = "".join(current).strip()
    if any(
        line.strip() and not line.strip().startswith("--")
        for line in trailing.splitlines()
    ):
        statements.append(trailing)

    return statements


def execute_sql_file(spark: SparkSession, sql_path: Path) -> None:
    """Read and execute one or more semicolon-separated SQL statements from a file."""

    if not sql_path.is_file():
        raise FileNotFoundError(f"SQL script not found: {sql_path}")

    sql_query = sql_path.read_text(encoding="utf-8")
    for statement in _split_sql_statements(sql_query):
        spark.sql(statement)


def validate_table(
    spark: SparkSession,
    table_name: str,
    expected_columns: list[str],
    expected_row_count: int | None = None,
    not_null_columns: list[str] | None = None,
) -> int:
    """Validate a loaded warehouse table's existence, schema, row count, and nulls."""

    logger.info("Starting %s post-load validation", table_name)

    if not spark.catalog.tableExists(table_name):
        raise ValueError(f"Table {table_name} does not exist")

    df = spark.table(table_name)
    actual_columns = df.columns

    if actual_columns != expected_columns:
        raise ValueError(
            f"Invalid {table_name} schema. "
            f"Expected {expected_columns}, got {actual_columns}"
        )

    actual_row_count = df.count()
    if expected_row_count is not None:
        if actual_row_count != expected_row_count:
            raise ValueError(
                f"Invalid {table_name} row count. "
                f"Expected {expected_row_count}, got {actual_row_count}"
            )
    elif actual_row_count <= 0:
        raise ValueError(f"Table {table_name} is empty after insert")

    cols_to_check = expected_columns if not_null_columns is None else not_null_columns
    if cols_to_check:
        null_counts = (
            df.selectExpr(
                *[
                    f"SUM(CASE WHEN `{col}` IS NULL THEN 1 ELSE 0 END) AS `{col}`"
                    for col in cols_to_check
                ]
            )
            .first()
            .asDict()
        )
        for col, null_count in null_counts.items():
            if null_count > 0:
                raise ValueError(
                    f"Column {col} in {table_name} contains {null_count} NULL values"
                )

    logger.info(
        "%s validation successful: %d rows, %d columns",
        table_name,
        actual_row_count,
        len(actual_columns),
    )
    return actual_row_count


def validate_scd2_dimension(
    spark: SparkSession,
    table_name: str,
    sk_column: str,
    nk_column: str,
    expected_distinct_keys: int | None = None,
    expected_batch_id: int | None = 1,
) -> int:
    """Validate SCD Type 2 invariants (keys, BatchID, IsCurrent, continuity, no overlaps)."""
    batch_expr = (
        f"SUM(CASE WHEN BatchID <> {int(expected_batch_id)} THEN 1 ELSE 0 END)"
        if expected_batch_id is not None
        else "0"
    )
    metrics = spark.sql(
        f"""
        SELECT
            COUNT(*) AS row_count,
            COUNT(DISTINCT `{nk_column}`) AS distinct_nk_count,
            COUNT(*) - COUNT(DISTINCT `{sk_column}`) AS duplicate_sk_count,
            SUM(CASE WHEN EffectiveDate >= EndDate THEN 1 ELSE 0 END) AS invalid_date_range_count,
            SUM(CASE WHEN (EndDate = DATE('9999-12-31')) <> IsCurrent THEN 1 ELSE 0 END) AS iscurrent_mismatch_count,
            {batch_expr} AS bad_batch_count
        FROM `{table_name}`
        """
    ).first()

    row_count = metrics["row_count"]
    if row_count <= 0:
        raise ValueError(f"Table {table_name} is empty after insert")
    if (
        expected_distinct_keys is not None
        and metrics["distinct_nk_count"] != expected_distinct_keys
    ):
        raise ValueError(
            f"{table_name} distinct {nk_column} count mismatch: "
            f"expected {expected_distinct_keys}, got {metrics['distinct_nk_count']}"
        )
    if metrics["duplicate_sk_count"] > 0:
        raise ValueError(
            f"{table_name} has {metrics['duplicate_sk_count']} duplicate {sk_column} values"
        )
    if metrics["invalid_date_range_count"] > 0:
        raise ValueError(
            f"{table_name} has {metrics['invalid_date_range_count']} rows with EffectiveDate >= EndDate"
        )
    if metrics["iscurrent_mismatch_count"] > 0:
        raise ValueError(
            f"{table_name} has {metrics['iscurrent_mismatch_count']} rows where IsCurrent disagrees with EndDate"
        )
    if metrics["bad_batch_count"] > 0:
        raise ValueError(
            f"{table_name} has {metrics['bad_batch_count']} rows with BatchID <> {expected_batch_id}"
        )

    scd2_issues = spark.sql(
        f"""
        SELECT
            (
                SELECT COUNT(*)
                FROM (
                    SELECT `{nk_column}`, EffectiveDate
                    FROM `{table_name}`
                    GROUP BY `{nk_column}`, EffectiveDate
                    HAVING COUNT(*) > 1
                )
            ) AS duplicate_nk_day,
            (
                SELECT COUNT(*)
                FROM (
                    SELECT `{nk_column}`
                    FROM `{table_name}`
                    GROUP BY `{nk_column}`
                    HAVING SUM(CASE WHEN IsCurrent THEN 1 ELSE 0 END) <> 1
                )
            ) AS bad_current_per_nk,
            (
                SELECT (SELECT COUNT(*) FROM `{table_name}`) - (
                    (
                        SELECT COUNT(*)
                        FROM `{table_name}` a
                        JOIN `{table_name}` b
                            ON a.`{nk_column}` = b.`{nk_column}`
                           AND a.EndDate = b.EffectiveDate
                    )
                    + (SELECT COUNT(*) FROM `{table_name}` WHERE EndDate = DATE('9999-12-31'))
                )
            ) AS unaligned_enddate_count,
            (
                SELECT COUNT(*)
                FROM `{table_name}` a
                JOIN `{table_name}` b
                    ON a.`{nk_column}` = b.`{nk_column}`
                   AND a.`{sk_column}` <> b.`{sk_column}`
                   AND a.EffectiveDate >= b.EffectiveDate
                   AND a.EffectiveDate < b.EndDate
            ) AS overlap_count
        """
    ).first()

    if scd2_issues["duplicate_nk_day"] > 0:
        raise ValueError(
            f"{table_name} has {scd2_issues['duplicate_nk_day']} duplicate ({nk_column}, EffectiveDate) pairs"
        )
    if scd2_issues["bad_current_per_nk"] > 0:
        raise ValueError(
            f"{table_name} has {scd2_issues['bad_current_per_nk']} entities without exactly one IsCurrent=TRUE row"
        )
    if scd2_issues["unaligned_enddate_count"] != 0:
        raise ValueError(
            f"{table_name} EndDate alignment check failed (diff={scd2_issues['unaligned_enddate_count']})"
        )
    if scd2_issues["overlap_count"] > 0:
        raise ValueError(
            f"{table_name} has {scd2_issues['overlap_count']} overlapping SCD2 date ranges"
        )

    return row_count


def load_table_from_sql(
    spark: SparkSession,
    settings,
    schema_path: str,
    insert_path: str,
    table_name: str,
    source_view: str,
    expected_columns: list[str],
    not_null_columns: list[str] | None = None,
) -> None:
    """Execute create/insert SQL scripts for a 1:1 table and validate when debugging."""

    if settings.run.debugging:
        expected_row_count = spark.table(source_view).count()

    logger.info("Starting %s load", table_name)

    script_stem = table_name.lower()
    execute_sql_file(spark=spark, sql_path=Path(schema_path) / f"create_{script_stem}.sql")
    logger.info("%s table created successfully", table_name)

    execute_sql_file(spark=spark, sql_path=Path(insert_path) / f"insert_{script_stem}.sql")
    logger.info("%s data inserted successfully", table_name)

    if settings.run.debugging:
        validate_table(
            spark=spark,
            table_name=table_name,
            expected_columns=expected_columns,
            expected_row_count=expected_row_count,
            not_null_columns=not_null_columns,
        )
