"""TPC-DI Historical Load (Batch 1) as an Airflow DAG.

Same steps and order as src/runner/run.py, one task per step:
reset -> staging (stg_* views) -> Phase 0 validation -> one task per table
-> Batch 1 validation -> Audit.

Every task attaches to the Spark Connect server (`docker compose up -d spark-connect`)
with the same session id, derived from the DAG run. The stg_* temp views live in
that server-side session, so they survive from one task to the next.
"""

import os
import sys
import uuid
from contextlib import contextmanager
from pathlib import Path

from airflow.sdk import chain, dag, get_current_context, task
from dotenv import load_dotenv

# The repo root holds the src.* and config.* packages and the .env file.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))
load_dotenv(PROJECT_ROOT / ".env")

from config.load_config import settings  # noqa: E402
from src.historical_load.audit_runner import (  # noqa: E402
    initialize_warehouse_schemas,
    run_audit,
    run_validation,
)
from src.historical_load.loaders.load_audit import load_audit  # noqa: E402
from src.historical_load.loaders.load_dimaccount import load_dimaccount  # noqa: E402
from src.historical_load.loaders.load_dimbroker import load_dimbroker  # noqa: E402
from src.historical_load.loaders.load_dimcompany import load_dimcompany  # noqa: E402
from src.historical_load.loaders.load_dimcustomer import load_dimcustomer  # noqa: E402
from src.historical_load.loaders.load_dimdate import load_dimdate  # noqa: E402
from src.historical_load.loaders.load_dimessages import load_dimessages  # noqa: E402
from src.historical_load.loaders.load_dimsecurity import load_dimsecurity  # noqa: E402
from src.historical_load.loaders.load_dimtime import load_dimtime  # noqa: E402
from src.historical_load.loaders.load_dimtrade import load_dimtrade  # noqa: E402
from src.historical_load.loaders.load_factcashbalances import load_factcashbalances  # noqa: E402
from src.historical_load.loaders.load_factholdings import load_factholdings  # noqa: E402
from src.historical_load.loaders.load_factmarkethistory import load_factmarkethistory  # noqa: E402
from src.historical_load.loaders.load_factwatches import load_factwatches  # noqa: E402
from src.historical_load.loaders.load_financial import load_financial  # noqa: E402
from src.historical_load.loaders.load_industry import load_industry  # noqa: E402
from src.historical_load.loaders.load_prospect import load_prospect  # noqa: E402
from src.historical_load.loaders.load_statustype import load_statustype  # noqa: E402
from src.historical_load.loaders.load_taxrate import load_taxrate  # noqa: E402
from src.historical_load.loaders.load_tradetype import load_tradetype  # noqa: E402
from src.load_source.finwire_loader import load_finwire_files  # noqa: E402
from src.load_source.simple_files_loader import load_simple_files  # noqa: E402
from src.load_source.xml_loader import load_xml_files  # noqa: E402
from src.runner.utils import reset_warehouse  # noqa: E402
from src.spark_session import create_spark_connect_session  # noqa: E402

SPARK_CONNECT_URL = os.getenv("SPARK_CONNECT_URL", "sc://localhost:15002")
SCHEMA_PATH = os.environ["HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH"]
INSERT_PATH = os.environ["HISTORICAL_LOAD_INSERT_SCRIPTS_PATH"]
AUDIT_SQL_PATH = Path(SCHEMA_PATH).parent / "audit"

# Dimension lookups by surrogate key: the order matters (see run_historical_loader).
TABLE_LOADERS = [
    load_dimessages,
    load_industry,
    load_statustype,
    load_taxrate,
    load_tradetype,
    load_dimdate,
    load_dimtime,
    load_dimbroker,
    load_dimcompany,
    load_dimsecurity,
    load_financial,
    load_dimcustomer,
    load_prospect,
    load_factmarkethistory,
    load_factwatches,
    load_dimaccount,
    load_dimtrade,  # looks up DimAccount
    load_factholdings,
    load_factcashbalances,  # looks up DimAccount
]


@contextmanager
def spark_session(release: bool = False):
    """Attach to this DAG run's Spark Connect session.

    The session stays open on the server when the task ends, unless ``release``.
    """
    # Relative paths in .env (data/..., sql/...) resolve against the repo root.
    os.chdir(PROJECT_ROOT)
    session_id = str(uuid.uuid5(uuid.NAMESPACE_URL, get_current_context()["run_id"]))
    spark = create_spark_connect_session(SPARK_CONNECT_URL, session_id)
    try:
        yield spark
    finally:
        # stop() closes the gRPC channel; it releases the server session only if asked.
        spark.release_session_on_close = release
        spark.stop()


def spark_task(fn, task_id=None, release=False, **kwargs):
    """An Airflow task that runs ``fn(spark=..., **kwargs)`` on the shared session."""

    @task(task_id=task_id or fn.__name__)
    def run():
        with spark_session(release=release) as spark:
            fn(spark=spark, **kwargs)

    return run()


def drop_and_reset_warehouse(spark):
    # The server's catalog is in memory and outlives the tables' folders: drop the
    # tables first, or the next CREATE TABLE finds a stale entry.
    for table in spark.catalog.listTables():
        if not table.isTemporary:
            spark.sql(f'DROP TABLE IF EXISTS "{table.name}"')
    reset_warehouse(
        warehouse_path=(PROJECT_ROOT / os.environ["SPARK_WAREHOUSE_LOCATION"]).resolve()
    )


@dag(dag_id="tpcdi_historical_load", schedule=None, catchup=False, tags=["tpc-di"])
def tpcdi_historical_load():
    table_args = dict(settings=settings, schema_path=SCHEMA_PATH, insert_path=INSERT_PATH)

    chain(
        spark_task(drop_and_reset_warehouse, task_id="reset_warehouse"),
        # Staging: stg_* temp views.
        spark_task(load_simple_files, settings=settings),
        spark_task(load_xml_files, settings=settings),
        spark_task(load_finwire_files, settings=settings),
        # Phase 0: empty tables and the BatchID = 0 baseline.
        spark_task(
            initialize_warehouse_schemas, schema_path=SCHEMA_PATH
        ),
        spark_task(
            run_validation, task_id="run_validation_batch0", audit_sql_path=AUDIT_SQL_PATH
        ),
        # Transformations: one task per warehouse table.
        *[spark_task(loader, **table_args) for loader in TABLE_LOADERS],
        spark_task(
            run_validation, task_id="run_validation_batch1", audit_sql_path=AUDIT_SQL_PATH
        ),
        # Audit.
        spark_task(load_audit, **table_args),
        spark_task(run_audit, release=True, audit_sql_path=AUDIT_SQL_PATH),
    )


tpcdi_historical_load()
