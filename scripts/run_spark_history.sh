#!/bin/bash
# Spark History Server over spark-events/, UI on http://localhost:18080
# Stop it with: docker stop tpcdi-history
set -euo pipefail

# Repo root, so the script works from any directory.
REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Remove a previous container with the same name, if any.
docker rm -f tpcdi-history &>/dev/null || true

# The image already sets SPARK_NO_DAEMONIZE, so the server runs in the foreground.
# The spark.ui.retained* (and spark.sql.connect.ui.retained*) limits are raised so the UI keeps every job, stage, task,
# SQL query and Spark Connect request of a run (the defaults drop the oldest ones after 1000 jobs/stages/queries, 200 Connect requests);
# keeping all of them needs more heap than the default 1g (SPARK_DAEMON_MEMORY).
# Running as the host user (to read spark-events/) needs a passwd entry for Hadoop.
docker run -d --rm \
    --name tpcdi-history \
    -u "$(id -u):$(id -g)" \
    -p 18080:18080 \
    -v "$REPO_DIR:$REPO_DIR" \
    -e SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://$REPO_DIR/spark-events \
        -Dspark.ui.retainedJobs=1000000 \
        -Dspark.ui.retainedStages=1000000 \
        -Dspark.ui.retainedTasks=10000000 \
        -Dspark.sql.ui.retainedExecutions=1000000 \
        -Dspark.ui.retainedDeadExecutors=1000000 \
        -Dspark.sql.connect.ui.retainedStatements=1000000 \
        -Dspark.sql.connect.ui.retainedSessions=1000000" \
    -e SPARK_DAEMON_MEMORY=4g \
    --entrypoint bash tpc-di-spark-connect:4.3.0 \
    -c 'whoami &>/dev/null || echo "spark:x:$(id -u):$(id -g)::/tmp:/sbin/nologin" >> /etc/passwd; export HOME=/tmp; exec /opt/spark/sbin/start-history-server.sh'

# The benchmark runs show up as "incomplete": the Spark server is killed at the end
# of each DAG run, so it never writes the end-of-application event.
echo "Spark History Server: http://localhost:18080/?showIncomplete=true"
