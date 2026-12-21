# syntax=docker/dockerfile:1
# Spark Connect server with Delta Lake for the TPC-DI pipeline.
# Docker Official Image: Spark + Java only. No Python code is meant to run on the
# server (no Python UDFs / mapInPandas): the client's Python (3.13) does not match
# whatever Python the base OS ships. Keep the Spark version in sync with uv.lock.
FROM spark:4.3.0-java17

ARG DELTA_PACKAGE=io.delta:delta-spark_4.3_2.13:4.5.0

ENV DELTA_PACKAGE=${DELTA_PACKAGE} \
    SPARK_IVY_DIR=/opt/ivy \
    # Run in the foreground (logs to stdout) and keep logs/pids out of SPARK_HOME,
    # which is not writable by the runtime user (the host UID, see compose.yaml).
    SPARK_NO_DAEMONIZE=1 \
    SPARK_LOG_DIR=/tmp/spark-logs \
    SPARK_PID_DIR=/tmp

USER root

# Pre-download Delta and its dependencies into the Ivy cache at build time, so the
# server starts without network access. World-writable: the runtime user still
# writes Ivy resolution files there.
# Ivy: the tool that downloads the jars (similar to pip in Python)
RUN cd /tmp \
    && $SPARK_HOME/bin/spark-sql \
        --master "local[1]" \
        --packages "$DELTA_PACKAGE" \
        --conf spark.jars.ivy=$SPARK_IVY_DIR \
        -e "SELECT 1" \
    && rm -rf /tmp/metastore_db /tmp/derby.log /tmp/spark-warehouse \
    && chmod -R a+rwX $SPARK_IVY_DIR \
    # Lets the entrypoint register the runtime UID (Hadoop needs a user name)
    && chmod a+w /etc/passwd

COPY entrypoint.sh /opt/tpcdi-entrypoint.sh
COPY fairscheduler.xml /opt/fairscheduler.xml

USER spark
EXPOSE 15002 4040
ENTRYPOINT ["/opt/tpcdi-entrypoint.sh"]
