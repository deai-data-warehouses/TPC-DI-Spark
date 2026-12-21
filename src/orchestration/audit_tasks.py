from airflow.sdk import TaskGroup

from config.load_config import settings

from src.audit import audit_runner
from src.constant import AUDIT_SCRIPTS_PATH, INCREMENTAL_BATCH_IDS, batch_path
from src.orchestration.spark_task import spark_task
from src.audit.load_audit import load_audit as _load_audit

# Batch 0 validation: only checks that the warehouse is empty
run_validation_batch0 = spark_task(
    audit_runner.run_validation,
    task_id="run_validation_batch0",
    audit_sql_path=AUDIT_SCRIPTS_PATH,
)

# Batch 1 validation
run_validation_batch1 = spark_task(
    audit_runner.run_validation,
    task_id="run_validation_batch1",
    audit_sql_path=AUDIT_SCRIPTS_PATH,
)

# Batch 2 and Batch 3 validation (Incremental Update). tpcdi_validation.sql writes under
# max(BatchID) in DImessages: run each one after its batch's Prospect task, which always
# logs Batch N 'Status' rows.
run_validation_batch2 = spark_task(
    audit_runner.run_validation,
    task_id="run_validation_batch2",
    audit_sql_path=AUDIT_SCRIPTS_PATH,
)
run_validation_batch3 = spark_task(
    audit_runner.run_validation,
    task_id="run_validation_batch3",
    audit_sql_path=AUDIT_SCRIPTS_PATH,
)

def _reload_audit_all_batches(spark, settings):
    """Audit with the *_audit.csv of Batch 1, 2 and 3, replacing the historical run's rows."""
    if spark.catalog.tableExists("Audit"):
        spark.sql("DELETE FROM Audit")
    _load_audit(
        spark=spark,
        settings=settings,
        batch_dirs=[
            batch_path(settings.run.scale_factor, batch_id)
            for batch_id in (1, *INCREMENTAL_BATCH_IDS)
        ],
    )


# Audit. run_audit is the last task of the run: it releases the Spark Connect session.
load_audit = spark_task(_load_audit, settings=settings)
# Incremental update DAG: the Audit table must also hold Batch 2 and 3's expected values.
load_audit_all_batches = spark_task(
    _reload_audit_all_batches, task_id="load_audit_all_batches", settings=settings
)
run_audit  = spark_task(audit_runner.run_audit, release=True, audit_sql_path=AUDIT_SCRIPTS_PATH)
# Historical-only DAGs: DImessages holds Batch 0 and 1 only, so the checks that count
# three batches are expected to fail there. Same task_id: one or the other per DAG.
run_audit_historical_only = spark_task(
    audit_runner.run_audit,
    task_id="run_audit",
    release=True,
    audit_sql_path=AUDIT_SCRIPTS_PATH,
    allowed_non_ok=audit_runner.CHECKS_REQUIRING_ALL_BATCHES,
)


# Task group: the last stage of every DAG run (run_audit releases the session).

def audit(all_batches: bool = False) -> TaskGroup:
    """Load the Audit table and run tpcdi_audit.sql.

    all_batches: load the *_audit.csv of Batch 1, 2 and 3 (a run that applied the
    Incremental Update), not only Batch 1's.
    """
    with TaskGroup(group_id="audit") as group:
        if all_batches:
            load_audit_all_batches() >> run_audit()
        else:
            load_audit() >> run_audit_historical_only()
    return group
