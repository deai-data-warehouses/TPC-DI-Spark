from pathlib import Path

from pyspark.sql import SparkSession


def execute_sql_file(spark: SparkSession, sql_path: Path) -> None:
    """Read and execute a SQL script."""

    if not sql_path.is_file():
        raise FileNotFoundError(f"SQL script not found: {sql_path}")

    sql_query = sql_path.read_text(encoding="utf-8")
    spark.sql(sql_query)
