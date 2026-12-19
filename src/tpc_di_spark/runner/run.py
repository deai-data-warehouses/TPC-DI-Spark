import os
from pathlib import Path

from dotenv import load_dotenv

from config.load_config import settings
from src.tpc_di_spark.historical_load.historical_loader import run_historical_loader
from src.tpc_di_spark.incremental_update.incremental_update import (
    run_incremental_update,
)
from src.tpc_di_spark.load_source.source_loader import source_loader
from src.tpc_di_spark.logging_config import setup_logging
from src.tpc_di_spark.runner.utils import reset_warehouse
from src.tpc_di_spark.spark_session import create_spark_session


def run():

    setup_logging()
    load_dotenv()

    warehouse_path = os.getenv("SPARK_WAREHOUSE_LOCATION")

    if not warehouse_path:
        raise ValueError("SPARK_WAREHOUSE_LOCATION is not set")

    warehouse_path = Path(warehouse_path)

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
        # TODO: actually implement the incremental update logic in run_incremental_update()
        run_incremental_update()

    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    run()
