import os
from pathlib import Path

from dotenv import load_dotenv

from config.load_config import settings
from src.historical_load.audit_runner import run_audit
from src.historical_load.historical_loader import run_historical_loader
from src.historical_load.loaders.load_audit import load_audit
from src.incremental_update.incremental_update import (
    run_incremental_update,
)
from src.load_source.source_loader import source_loader
from src.logging_config import setup_logging
from src.runner.utils import reset_warehouse
from src.spark_session import create_spark_session


def run():

    setup_logging()
    load_dotenv()

    warehouse_path = os.getenv("SPARK_WAREHOUSE_LOCATION")

    if not warehouse_path:
        raise ValueError("SPARK_WAREHOUSE_LOCATION is not set")

    project_root = Path(__file__).resolve().parents[2]
    warehouse_path = (project_root / warehouse_path).resolve()

    spark = None

    try:
        # 1. Reset previous benchmark state.
        reset_warehouse(warehouse_path=warehouse_path)

        # 2. Initialize Spark.
        spark = create_spark_session(
            app_name=settings.spark.app_name,
            options=settings,
            warehouse_path=warehouse_path,
        )

        # 3. Load source data.
        source_loader(spark=spark, settings=settings)

        # 4. Execute Historical Load.
        run_historical_loader(spark=spark, settings=settings)

        # 5. Execute Incremental Update.
        historical_batch_dir = os.getenv("HISTORICAL_LOAD_SOURCE_FILES_PATH")
        if not historical_batch_dir:
            raise ValueError("HISTORICAL_LOAD_SOURCE_FILES_PATH is not set")

        schema_path = os.getenv("HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH")
        insert_path = os.getenv("HISTORICAL_LOAD_INSERT_SCRIPTS_PATH")
        audit_sql_path = Path(schema_path).parent / "audit"
        incremental_batch_dirs = run_incremental_update(
            spark=spark,
            settings=settings,
            historical_batch_dir=historical_batch_dir,
            audit_sql_path=audit_sql_path,
        )

        # 6. Load DIGen ground-truth *_audit.csv files and run the TPC-DI audit suite.
        load_audit(
            spark=spark,
            settings=settings,
            schema_path=schema_path,
            insert_path=insert_path,
            batch_dirs=[Path(historical_batch_dir), *incremental_batch_dirs],
        )
        run_audit(spark=spark, audit_sql_path=audit_sql_path)

    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    run()
