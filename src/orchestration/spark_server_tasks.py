"""Start and stop the Spark Connect server (docker-compose.yaml) around each DAG run.

Every run gets a fresh server: a new JVM (no cache, JIT or sessions left by earlier
runs) and a new Spark application, so its event log (spark-events/eventlog_v2_<app id>/)
holds that run only. record_run_metadata writes the app id in the run's note.

Use them as a setup/teardown pair, so the server is stopped even if a task failed:

    up = spark_server_up().as_setup()
    down = spark_server_down().as_teardown(setups=up)
    up >> record_run_metadata() >> ... >> down

They are plain @task functions, made setup/teardown per DAG with as_setup() and
as_teardown(). The @setup/@teardown decorators are not used: @teardown keeps the
trigger rule it sets in its own kwargs, so its second call (the second DAG that
uses it) raises "Trigger rule not configurable for teardown tasks".

Neither task is ETL work: leave them out of the run's measured time.
Never run two DAGs at once: one run's teardown would stop the other's server.
"""

import logging
import os
import subprocess

from airflow.sdk import task

from src.constant import ROOT

logger = logging.getLogger(__name__)

SERVICE = "spark-connect"
# Longest wait for the server's healthcheck (docker-compose.yaml) to pass.
WAIT_TIMEOUT_S = 300


def _compose(*args: str) -> None:
    """Run ``docker compose <args>`` from the repo root, logging its output."""
    # docker-compose.yaml reads ${PWD}, ${UID} and ${GID}: set them here, so they do not
    # depend on the folder or the shell Airflow was started from.
    env = {
        **os.environ,
        "PWD": str(ROOT),
        "UID": str(os.getuid()),
        "GID": str(os.getgid()),
    }
    cmd = ["docker", "compose", *args]
    logger.info("Running: %s", " ".join(cmd))
    result = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True)
    # docker compose writes its progress to stderr.
    for line in (result.stdout + result.stderr).splitlines():
        logger.info("%s", line)
    if result.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} failed with exit code {result.returncode}")


@task
def spark_server_up():
    """Start a fresh Spark Connect server and wait until it is up (use with as_setup())."""
    # --force-recreate: a new container (new JVM, new event log) even if one is
    # already running, e.g. started by hand.
    # --wait: return once the healthcheck passes (the server accepts connections).
    # The image is not rebuilt here: after changing docker/spark-connect/, run
    # `docker compose build spark-connect` once.
    _compose(
        "up", "-d", "--force-recreate",
        "--wait", "--wait-timeout", str(WAIT_TIMEOUT_S),
        SERVICE,
    )


@task
def spark_server_down():
    """Stop and remove the Spark Connect server's container (use with as_teardown()).

    As a teardown it runs even if an upstream task failed (once spark_server_up
    succeeded), and its own state does not count for the DAG run's.
    """
    _compose("down")
