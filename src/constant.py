"""Project-wide constants: fixed paths relative to the repo root, and SPARK_CONNECT_URL (.env)."""

import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]

load_dotenv(ROOT / ".env")

SPARK_WAREHOUSE_LOCATION = ROOT / "spark-warehouse"
# DIGen output root: one sf<N>/ folder per scale factor (docker/digen/generate.sh).
DATA_PATH = ROOT / "data"

HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH = ROOT / "src/historical_load/sql/schema"
HISTORICAL_LOAD_INSERT_SCRIPTS_PATH = ROOT / "src/historical_load/sql/insert"
INCREMENTAL_UPDATE_SCRIPTS_PATH = ROOT / "src/incremental_update/sql"

# Audit table DDL/insert, tpcdi_validation.sql, tpcdi_audit.sql and the visibility queries.
AUDIT_SCRIPTS_PATH = ROOT / "src/audit/sql"

SPARK_CONNECT_URL = os.getenv("SPARK_CONNECT_URL", "sc://localhost:15002")

# DIGen always writes Batch1 (historical load) and Batch2, Batch3 (incremental updates).
INCREMENTAL_BATCH_IDS = (2, 3)


def batch_path(scale_factor: int, batch_id: int) -> Path:
    """The source files of one batch: ``data/sf<scale_factor>/Batch<batch_id>``."""
    path = DATA_PATH / f"sf{scale_factor}" / f"Batch{batch_id}"
    if not path.is_dir():
        available = sorted(p.name for p in DATA_PATH.glob("sf*") if p.is_dir())
        raise FileNotFoundError(
            f"No source data for scale factor {scale_factor}: {path} does not exist "
            f"(available: {available or 'none'}). Generate it with "
            f"docker/digen/generate.sh {scale_factor}"
        )
    return path
