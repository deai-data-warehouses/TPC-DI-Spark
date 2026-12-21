#!/usr/bin/env bash
# Start the Spark Connect server in the foreground.
# Static settings that src/spark_session.py sets on a local SparkSession live here now.
set -euo pipefail

# The container runs as the host UID, which has no /etc/passwd entry; Hadoop's login
# fails with "Invalid UID" without one.
if ! whoami &>/dev/null; then
  echo "spark:x:$(id -u):$(id -g):spark:/tmp:/usr/sbin/nologin" >> /etc/passwd
fi
export HOME=/tmp

# Runtime settings come from compose.yaml (environment:); fail fast if one is missing.
: "${SPARK_MASTER:?SPARK_MASTER must be set (compose.yaml)}"
: "${SPARK_DRIVER_MEMORY:?SPARK_DRIVER_MEMORY must be set (compose.yaml)}"
: "${SPARK_WAREHOUSE_DIR:?SPARK_WAREHOUSE_DIR must be set (compose.yaml)}"
: "${SPARK_CONTAINER_MEMORY:?SPARK_CONTAINER_MEMORY must be set (compose.yaml)}"
: "${SPARK_EVENTLOG_DIR:?SPARK_EVENTLOG_DIR must be set (compose.yaml)}"

# Spark fails at startup if the event log directory does not exist.
mkdir -p "$SPARK_EVENTLOG_DIR"

# G1PeriodicGCInterval: the server outlives each DAG run and an idle JVM never runs a
# GC, so its heap would stay at its peak. Every 60 s idle, G1 runs a GC and returns
# the free heap (beyond MaxHeapFreeRatio) to the OS.
# -G1PeriodicGCInvokesConcurrent: make that a full GC. The default concurrent cycle only
# frees fully empty regions; Spark's dead memory pages (long[]) sit in old regions next
# to live objects, and only a full GC (or allocation-driven mixed GCs) reclaims them.

# spark.tpcdi.containerMemory is not a Spark setting: it exposes the container's
# mem_limit to clients, which record it in each Airflow DAG run's note.

# eventLog.*: every job, stage, task (start/end, CPU, GC, shuffle metrics, job tags with
# the Airflow task_id) and SQL execution (physical plans, AQE's final plan) is written as
# JSON lines to SPARK_EVENTLOG_DIR, one file per server start. Unlike the Spark UI, it
# survives restarts: read it with a script or with the Spark History Server.
# Uncompressed so the file can be read directly.

# retained*: the Spark UI (in memory, lost on restart) keeps only the last 1000 jobs by
# default, ~1-2 DAG runs. 10000 keeps about the last 15 runs, at the cost of driver heap.
exec "$SPARK_HOME/sbin/start-connect-server.sh" \
  --master "$SPARK_MASTER" \
  --driver-memory "$SPARK_DRIVER_MEMORY" \
  --packages "$DELTA_PACKAGE" \
  --conf spark.jars.ivy="$SPARK_IVY_DIR" \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.sql.warehouse.dir="$SPARK_WAREHOUSE_DIR" \
  --conf spark.sql.ansi.enabled=true \
  --conf spark.sql.ansi.doubleQuotedIdentifiers=true \
  --conf "spark.driver.extraJavaOptions=-XX:MinHeapFreeRatio=10 -XX:MaxHeapFreeRatio=30 -XX:G1PeriodicGCInterval=60000 -XX:-G1PeriodicGCInvokesConcurrent" \
  --conf spark.memory.fraction=0.8 \
  --conf spark.memory.storageFraction=0.3 \
  --conf spark.scheduler.mode=FAIR \
  --conf spark.scheduler.allocation.file=file:///opt/fairscheduler.xml \
  --conf spark.tpcdi.containerMemory="$SPARK_CONTAINER_MEMORY" \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir="file://$SPARK_EVENTLOG_DIR" \
  --conf spark.eventLog.compress=false \
  --conf spark.ui.retainedJobs=10000 \
  --conf spark.ui.retainedStages=20000 \
  --conf spark.sql.ui.retainedExecutions=10000 \
  "$@"
