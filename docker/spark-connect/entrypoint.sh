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
  --conf "spark.driver.extraJavaOptions=-XX:MinHeapFreeRatio=10 -XX:MaxHeapFreeRatio=30" \
  --conf spark.memory.fraction=0.8 \
  --conf spark.memory.storageFraction=0.3 \
  "$@"
