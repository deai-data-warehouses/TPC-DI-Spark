from config.load_config import settings
from src.constant import (
    AUDIT_SCRIPTS_PATH,
    HISTORICAL_LOAD_INSERT_SCRIPTS_PATH,
    HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH,
    INCREMENTAL_BATCH_IDS,
    SPARK_WAREHOUSE_LOCATION,
    batch_path,
)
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
    spark = None

    try:
        # 1. Reset previous benchmark state.
        reset_warehouse(warehouse_path=SPARK_WAREHOUSE_LOCATION)

        # 2. Initialize Spark.
        spark = create_spark_session(
            options=settings,
            warehouse_path=SPARK_WAREHOUSE_LOCATION,
        )

        # 3. Load source data.
        source_loader(spark=spark, settings=settings)

        # 4. Execute Historical Load.
        run_historical_loader(spark=spark, settings=settings)

        # 5. Execute Incremental Update.
        run_incremental_update(
            spark=spark,
            settings=settings,
            audit_sql_path=AUDIT_SCRIPTS_PATH,
        )

        # 6. Load DIGen ground-truth *_audit.csv files and run the TPC-DI audit suite.
        load_audit(
            spark=spark,
            settings=settings,
            schema_path=HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH,
            insert_path=HISTORICAL_LOAD_INSERT_SCRIPTS_PATH,
            batch_dirs=[
                batch_path(settings.run.scale_factor, batch_id)
                for batch_id in (1, *INCREMENTAL_BATCH_IDS)
            ],
        )
        run_audit(spark=spark, audit_sql_path=AUDIT_SCRIPTS_PATH)

    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    run()
