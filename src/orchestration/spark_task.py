import uuid
from contextlib import contextmanager

from airflow.sdk import Param, get_current_context, task, teardown

from config.load_config import Config, settings

from src.constant import SPARK_CONNECT_URL
from src.spark_session import create_spark_connect_session


@contextmanager
def spark_session(release: bool = False):
    """Attach to this DAG run's Spark Connect session.

    The session stays open on the server when the task ends, unless ``release``.
    """
    context = get_current_context()
    session_id = str(uuid.uuid5(uuid.NAMESPACE_URL, context["run_id"]))
    spark = create_spark_connect_session(SPARK_CONNECT_URL, session_id)
    # Every Spark job this task runs carries its task_id in jobTags (Spark UI / REST API),
    # next to the session tag that identifies the DAG run.
    spark.addTag(context["ti"].task_id)
    try:
        yield spark
    finally:
        # stop() closes the gRPC channel; it releases the server session only if asked.
        spark.release_session_on_close = release
        spark.stop()


# DAG params: stored with each DAG run (Airflow UI: the run's "Conf"/"Params") and
# editable in the "Trigger" form. Defaults come from config/config.toml.
DAG_PARAMS = {
    "scale_factor": Param(
        settings.run.scale_factor,
        type="integer",
        minimum=3,
        description="DIGen scale factor: the run reads data/sf<scale_factor>/.",
    ),
}


def run_settings() -> Config:
    """config.toml's settings with this DAG run's params applied."""
    params = get_current_context()["params"]
    run = settings.run.model_copy(update={"scale_factor": int(params["scale_factor"])})
    return settings.model_copy(update={"run": run})


def spark_task(fn, task_id=None, release=False, **kwargs):
    """An Airflow task (not yet added to a DAG) that runs ``fn(spark=..., **kwargs)``.

    A ``settings`` kwarg is replaced, at run time, by ``run_settings()``.
    Call the result inside a DAG to add it: ``load_dimdate()``.
    """

    @task(task_id=task_id or fn.__name__)
    def run():
        call_kwargs = dict(kwargs)
        if "settings" in call_kwargs:
            call_kwargs["settings"] = run_settings()
        with spark_session(release=release) as spark:
            fn(spark=spark, **call_kwargs)

    return run


def force_gc():
    """Add a teardown task that runs a full GC on the Spark Connect server, so it
    returns its free heap to the OS. Call it inside a DAG, after its last task.

    As a teardown it runs even if an upstream task failed, and its own state does
    not count for the DAG run's (which still fails when a load fails). A new
    teardown is built per call: Airflow's decorator sets the trigger rule on its
    own kwargs when called, so calling one twice (one per DAG) raises.
    """

    @teardown
    def force_gc():
        # A throwaway session, not the DAG run's one: run_audit releases that
        # session, and a released session id cannot be reopened.
        # System.gc() is invoked through reflect(), which runs inside a Spark task:
        # with a local[*] master that is the server's own JVM (on a cluster it would
        # be an executor's).
        spark = create_spark_connect_session(SPARK_CONNECT_URL, str(uuid.uuid4()))
        try:
            spark.sql("SELECT reflect('java.lang.System', 'gc')").collect()
        finally:
            spark.release_session_on_close = True
            spark.stop()

    return force_gc()
