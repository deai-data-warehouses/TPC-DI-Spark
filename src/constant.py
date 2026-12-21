"""Project-wide constants: the repo root and the settings read from .env.

Every environment variable is read and checked here, once, at import time.
Relative paths in .env resolve against the repo root, not the working directory.
"""

import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]

load_dotenv(ROOT / ".env")


def _required_path(name: str) -> Path:
    value = os.getenv(name)
    if not value:
        raise ValueError(f"{name} is not set")
    # Absolute paths are used as-is; relative paths resolve against the repo root.
    return (ROOT / value).resolve()


SPARK_WAREHOUSE_LOCATION = _required_path("SPARK_WAREHOUSE_LOCATION")
HISTORICAL_LOAD_SOURCE_FILES_PATH = _required_path("HISTORICAL_LOAD_SOURCE_FILES_PATH")
HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH = _required_path("HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH")
HISTORICAL_LOAD_INSERT_SCRIPTS_PATH = _required_path("HISTORICAL_LOAD_INSERT_SCRIPTS_PATH")
# tpcdi_validation.sql and tpcdi_audit.sql live next to the schema scripts.
AUDIT_SCRIPTS_PATH = HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH.parent / "audit"

SPARK_CONNECT_URL = os.getenv("SPARK_CONNECT_URL", "sc://localhost:15002")
