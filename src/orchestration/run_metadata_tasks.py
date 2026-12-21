"""Record the Spark Connect server's resources in the DAG run's note (Airflow UI).

The server is started by docker compose (.env: SPARK_MASTER, SPARK_DRIVER_MEMORY,
SPARK_CONTAINER_MEMORY), so these values are read from the server itself: each run's
note shows what that run actually ran with.

The note also links the run to its Spark event log: spark_server_up starts a new server
(a new Spark application) per run, and Spark writes each application's events to
spark-events/eventlog_v2_<app id>/.
"""

import logging

from airflow.sdk import get_current_context

from config.load_config import settings
from src.orchestration.spark_task import spark_task

logger = logging.getLogger(__name__)

# Note label -> the server conf it is read from. spark.tpcdi.containerMemory is set by
# docker/spark-connect/entrypoint.sh from SPARK_CONTAINER_MEMORY (the container's mem_limit).
SPARK_RESOURCES = {
    "Spark master": "spark.master",
    "Driver memory": "spark.driver.memory",
    "Container memory": "spark.tpcdi.containerMemory",
    "Spark app id": "spark.app.id",
}


def _record_run_metadata(spark, settings):
    metadata = {"Scale factor": settings.run.scale_factor}
    for label, key in SPARK_RESOURCES.items():
        metadata[label] = spark.conf.get(key, None) or "unknown"
    # Folder name set by Spark's rolling event log writer (docker/spark-connect/entrypoint.sh).
    metadata["Event log"] = f"spark-events/eventlog_v2_{metadata['Spark app id']}"
    for label, value in metadata.items():
        logger.info("%s: %s", label, value)

    note = "\n".join(f"- **{label}:** `{value}`" for label, value in metadata.items())
    get_current_context()["ti"].update_dagrun_note(note)


# First task of each DAG: replaces the run's note.
record_run_metadata = spark_task(
    _record_run_metadata, task_id="record_run_metadata", settings=settings
)
