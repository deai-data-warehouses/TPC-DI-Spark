"""Start and stop the Spark Connect server (docker-compose.yaml) around each DAG run.

Every run gets a fresh server: a new JVM (no cache, JIT or sessions left by earlier
runs) and a new Spark application, so its event log (spark-events/eventlog_v2_<app id>/)
holds that run only. record_run_metadata writes the app id in the run's note.

Use them as a setup/teardown pair, so the server is stopped even if a task failed:

    up, down = spark_server_up(), spark_server_down()
    up >> record_run_metadata() >> ... >> down
    up >> down

Neither task is ETL work: leave them out of the run's measured time.
Never run two DAGs at once: one run's teardown would stop the other's server.
"""

import logging
import os
import subprocess

from airflow.sdk import setup, teardown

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


# Built per call, like force_gc: Airflow's decorators set the trigger rule on their own
# kwargs when called, so calling one twice (one per DAG) raises.
def spark_server_up():
    """Add a setup task that starts a fresh Spark Connect server and waits until it is up."""

    @setup
    def spark_server_up():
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

    return spark_server_up()


def spark_server_down():
    """Add a teardown task that stops and removes the Spark Connect server's container.

    As a teardown it runs even if an upstream task failed (once spark_server_up
    succeeded), and its own state does not count for the DAG run's.
    """

    @teardown
    def spark_server_down():
        _compose("down")

    return spark_server_down()
