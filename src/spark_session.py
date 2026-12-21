import os
import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def create_spark_session(
    app_name: str,
    options,
    warehouse_path: Path,
) -> SparkSession:

    # Workers must run the same Python as the driver.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    master_val = "local[*]" if options.spark.use_all_cores else "local[4]"

    project_root = Path(__file__).resolve().parents[1]

    # Absolute paths are used as-is; relative paths resolve against the project root.
    warehouse_path = (project_root / warehouse_path).resolve()

    warehouse_path.mkdir(parents=True, exist_ok=True)


    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master_val)
        .config("spark.ui.port", "4040")
        .config("spark.port.maxRetries", "0")
        .config("spark.driver.memory", "6g")
        .config(
            "spark.driver.extraJavaOptions",
            "-XX:MinHeapFreeRatio=10 -XX:MaxHeapFreeRatio=30"
        )
        .config("spark.sql.ansi.enable", "true")
        .config("spark.sql.ansi.doubleQuotedIdentifiers", "true")

        # Persistent warehouse location.
        .config(
            "spark.sql.warehouse.dir",
            warehouse_path.as_uri()
        )
        # Delta Lake SQL extensions and catalog.
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )

    if options.spark.tune_memory_allocation:
        builder = (
            builder.config("spark.memory.fraction", "0.8")
                   .config("spark.memory.storageFraction", "0.3")
        )

    return configure_spark_with_delta_pip(builder).getOrCreate()


def create_spark_connect_session(url: str, session_id: str) -> SparkSession:
    """Attach to a session of the Spark Connect server (docker-compose.yaml).

    The server keeps one session per ``session_id``: every client that passes the same
    id sees the same temp views (``stg_*``), even from separate processes.
    The Spark settings live in docker/spark-connect/entrypoint.sh, not here.
    """
    return SparkSession.builder.remote(f"{url.rstrip('/')}/;session_id={session_id}").create()
