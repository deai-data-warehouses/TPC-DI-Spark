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
    expected_row_count: int,
    not_null_columns: list[str] | None = None,
) -> None:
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
    if actual_row_count != expected_row_count:
        raise ValueError(
            f"Invalid {table_name} row count. "
            f"Expected {expected_row_count}, got {actual_row_count}"
        )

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


def load_table_from_sql(
    spark: SparkSession,
    settings,
    schema_path: str,
    insert_path: str,
    table_name: str,
    source_view: str,
    expected_columns: list[str],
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
        )
