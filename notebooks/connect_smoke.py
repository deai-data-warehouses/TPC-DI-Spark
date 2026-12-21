"""Smoke test for the Spark Connect server (docker compose up -d spark-connect).

Run from the repo root: uv run python notebooks/connect_smoke.py
"""

import os

from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv()
URL = os.getenv("SPARK_CONNECT_URL", "sc://localhost:15002")


def session() -> SparkSession:
    # Each .create() is a separate server-side session (as separate Dagster processes would be).
    return SparkSession.builder.remote(URL).create()


a, b = session(), session()
try:
    print("Spark version:", a.version, "| sessions:", a.session_id, b.session_id)

    # 1. Delta works and double-quoted identifiers are on.
    a.sql('CREATE OR REPLACE TABLE smoke_delta ("id" INT, name STRING) USING DELTA')
    a.sql("INSERT INTO smoke_delta VALUES (1, 'x'), (2, 'y')")
    print("Delta rows (expect 2):", a.sql("SELECT COUNT(*) c FROM smoke_delta").first()["c"])
    a.sql("DESCRIBE DETAIL smoke_delta").select("format", "location").show(truncate=False)

    # 2. Catalog tables are shared across sessions.
    print("Table visible from b (expect True):", b.catalog.tableExists("smoke_delta"))

    # 3. Temp views are per session; global temp views are shared.
    a.range(3).createOrReplaceTempView("stg_smoke")
    a.range(3).createOrReplaceGlobalTempView("stg_smoke_g")
    print("Temp view visible from b (expect False):", b.catalog.tableExists("stg_smoke"))
    print(
        "Global temp view rows from b (expect 3):",
        b.sql("SELECT COUNT(*) c FROM global_temp.stg_smoke_g").first()["c"],
    )

    # 4. Relative source paths resolve on the server (repo mounted at the same path).
    src = os.getenv("HISTORICAL_LOAD_SOURCE_FILES_PATH")
    if src:
        path = os.path.join(src, "StatusType.txt")
        print(f"Rows in {path}:", a.read.csv(path, sep="|").count())

    print("OK")
finally:
    # Drop even if a check failed: otherwise the folder outlives the server's
    # in-memory catalog and the next CREATE fails with
    # DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION.
    a.sql("DROP TABLE IF EXISTS smoke_delta")
    # Without stop(), the client's gRPC threads keep the process alive.
    a.stop()
    b.stop()
