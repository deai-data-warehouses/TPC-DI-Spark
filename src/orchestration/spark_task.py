import uuid
from contextlib import contextmanager

from airflow.sdk import get_current_context, task

from src.constant import SPARK_CONNECT_URL
from src.spark_session import create_spark_connect_session


@contextmanager
def spark_session(release: bool = False):
    """Attach to this DAG run's Spark Connect session.

    The session stays open on the server when the task ends, unless ``release``.
    """
    session_id = str(uuid.uuid5(uuid.NAMESPACE_URL, get_current_context()["run_id"]))
    spark = create_spark_connect_session(SPARK_CONNECT_URL, session_id)
    try:
        yield spark
    finally:
        # stop() closes the gRPC channel; it releases the server session only if asked.
        spark.release_session_on_close = release
        spark.stop()


def spark_task(fn, task_id=None, release=False, **kwargs):
    """An Airflow task (not yet added to a DAG) that runs ``fn(spark=..., **kwargs)``.

    Call the result inside a DAG to add it: ``load_dimdate()``.
    """

    @task(task_id=task_id or fn.__name__)
    def run():
        with spark_session(release=release) as spark:
            fn(spark=spark, **kwargs)

    return run
