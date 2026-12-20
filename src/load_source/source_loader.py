import logging
import re
from pathlib import Path

from src.load_source.simple_files_loader import (
    load_incremental_files,
    load_simple_files,
)
from src.load_source.xml_loader import load_xml_files
from src.load_source.finwire_loader import load_finwire_files

logger = logging.getLogger(__name__)

_BATCH_DIR_RE = re.compile(r"^Batch(\d+)$")


def discover_incremental_batch_dirs(
    historical_batch_dir: str | Path,
) -> list[tuple[int, Path]]:
    """Discover ``BatchN`` (N >= 2) directories next to the Batch 1 directory."""
    data_root = Path(historical_batch_dir).parent
    if not data_root.is_dir():
        return []

    batches: list[tuple[int, Path]] = []
    for entry in data_root.iterdir():
        if not entry.is_dir():
            continue
        match = _BATCH_DIR_RE.match(entry.name)
        if match:
            batch_num = int(match.group(1))
            if batch_num >= 2:
                batches.append((batch_num, entry))

    return sorted(batches, key=lambda item: item[0])


def source_loader(spark, settings):

    load_simple_files(spark=spark, settings=settings)

    load_xml_files(spark=spark, settings=settings)

    load_finwire_files(spark=spark, settings=settings)

    logger.info("========== Source loading finished ==========")

    return spark


def incremental_source_loader(
    spark,
    batch_dir: str | Path,
    batch_id: int,
    settings,
):
    """Load incremental source files for ``batch_id`` into ``stg_`` temporary views."""
    load_incremental_files(
        spark=spark,
        batch_dir=batch_dir,
        batch_id=batch_id,
        settings=settings,
    )

    logger.info(
        "========== Incremental source loading finished (Batch %d) ==========",
        batch_id,
    )

    return spark
