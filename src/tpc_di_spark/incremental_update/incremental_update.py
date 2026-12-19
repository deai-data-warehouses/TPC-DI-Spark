import logging
import os

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

def run_incremental_update() -> None:
    """
    Run the incremental update process for the TPC-DI Spark Data Warehouse.
    """
    logger.info("Incremenetal update not implemented")