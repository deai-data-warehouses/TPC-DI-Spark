import logging
import shutil
from pathlib import Path

logger = logging.getLogger(__name__)


def reset_warehouse(warehouse_path: Path) -> None:
    """
    Remove the previous Data Warehouse data.

    This function must be called before creating the Spark session.
    """

    if warehouse_path.exists():
        logger.info("Removing previous storage directory: %s", warehouse_path)
        shutil.rmtree(warehouse_path)

    warehouse_path.mkdir(parents=True, exist_ok=True)

    logger.info("Warehouse successfully reset")
