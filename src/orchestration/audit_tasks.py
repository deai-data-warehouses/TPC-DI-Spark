from config.load_config import settings

from src.audit import audit_runner
from src.constant import AUDIT_SCRIPTS_PATH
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

# Audit. run_audit is the last task of the run: it releases the Spark Connect session.
load_audit = spark_task(_load_audit, settings=settings)
run_audit  = spark_task(audit_runner.run_audit, release=True, audit_sql_path=AUDIT_SCRIPTS_PATH)