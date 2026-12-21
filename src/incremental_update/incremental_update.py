import logging
import os
from pathlib import Path

from pyspark.sql import SparkSession

from src.historical_load.audit_runner import run_validation
from src.incremental_update.loaders.load_dimaccount import load_dimaccount
from src.incremental_update.loaders.load_dimcustomer import load_dimcustomer
from src.incremental_update.loaders.load_dimtrade import load_dimtrade
from src.incremental_update.loaders.load_factcashbalances import load_factcashbalances
from src.incremental_update.loaders.load_factholdings import load_factholdings
from src.incremental_update.loaders.load_factmarkethistory import load_factmarkethistory
from src.incremental_update.loaders.load_factwatches import load_factwatches
from src.incremental_update.loaders.load_prospect import load_prospect
from src.incremental_update.loaders.load_prospect_latest_view import (
    load_prospect_latest_view,
)
from src.load_source.source_loader import (
    discover_incremental_batch_dirs,
    incremental_source_loader,
)

logger = logging.getLogger(__name__)


def _drop_incremental_temp_views(spark: SparkSession, settings) -> None:
    """Drop incremental staging views so a batch cannot read stale views from earlier batches."""
    spark.catalog.dropTempView("stg_batch_meta")
    spark.catalog.dropTempView("stg_prospect_latest")
    spark.catalog.dropTempView("stg_prospect_merge_counts")
    for source_file_name in settings.incremental_source_files:
        view_name = "stg_" + source_file_name.rsplit(".", 1)[0]
        spark.catalog.dropTempView(view_name)


def _run_incremental_batch(
    spark: SparkSession,
    batch_id: int,
    batch_dir: Path,
    settings,
    sql_path: Path,
) -> None:
    """Execute the incremental update transforms for a single Batch N (N >= 2)."""
    meta_row = spark.sql("SELECT BatchID, BatchDate FROM stg_batch_meta LIMIT 1").first()
    if meta_row is None or meta_row["BatchDate"] is None:
        raise ValueError(
            f"Invalid stg_batch_meta for Batch {batch_id} in {batch_dir}: {meta_row}"
        )

    logger.info(
        "Processing incremental Batch %d (BatchDate=%s, dir=%s)",
        batch_id,
        meta_row["BatchDate"],
        batch_dir,
    )

    # Order | Step / Table                       | Depends On
    # 0     | Load batch staging views           | none
    # 1     | stg_prospect_latest (temp view)    | Step 0
    # 2     | DimCustomer                        | Step 1
    # 3     | DimAccount                         | Step 2
    # 4     | Prospect (MERGE)                   | Step 2
    # 5     | DimTrade                           | Step 3
    # 6     | FactCashBalances                   | Step 3
    # 7     | FactHoldings                       | Step 5
    # 8     | FactWatches                        | Step 2
    # 9     | FactMarketHistory                  | Step 0
    # 10    | Batch validation + PCR             | Steps 2–9

    # Step 1: Effective latest Prospect state (stg_Prospect overlaid onto Prospect).
    load_prospect_latest_view(spark=spark, settings=settings, sql_path=sql_path)

    # Step 2: DimCustomer (Customer.txt + stg_prospect_latest).
    load_dimcustomer(spark=spark, settings=settings, sql_path=sql_path)

    # Step 3: DimAccount (Account.txt + DimCustomer updates/inactivations).
    load_dimaccount(spark=spark, settings=settings, sql_path=sql_path)

    # Step 4: Prospect (Prospect.csv + updated DimCustomer).
    load_prospect(spark=spark, settings=settings, sql_path=sql_path)

    # Step 5: DimTrade (Trade.txt).
    load_dimtrade(spark=spark, settings=settings, sql_path=sql_path)

    # Step 6: FactCashBalances (CashTransaction.txt).
    load_factcashbalances(spark=spark, settings=settings, sql_path=sql_path)

    # Step 7: FactHoldings (HoldingHistory.txt).
    load_factholdings(spark=spark, settings=settings, sql_path=sql_path)

    # Step 8: FactWatches (WatchHistory.txt).
    load_factwatches(spark=spark, settings=settings, sql_path=sql_path)

    # Step 9: FactMarketHistory (DailyMarket.txt).
    load_factmarkethistory(spark=spark, settings=settings, sql_path=sql_path)

    logger.info(
        "Batch %d Steps 1-9 (stg_prospect_latest, DimCustomer, DimAccount, Prospect, DimTrade, FactCashBalances, FactHoldings, FactWatches, FactMarketHistory) complete",
        batch_id,
    )


def _maybe_run_batch_validation(
    spark: SparkSession,
    batch_id: int,
    audit_sql_path: str | Path | None,
) -> None:
    """Run tpcdi_validation.sql only once Batch N records have been written to DImessages."""
    if audit_sql_path is None or not spark.catalog.tableExists("DImessages"):
        return

    has_batch_rows = (
        spark.sql(f"SELECT 1 FROM DImessages WHERE BatchID = {batch_id} LIMIT 1").count()
        > 0
    )
    if has_batch_rows:
        run_validation(spark=spark, audit_sql_path=audit_sql_path)
    else:
        logger.info(
            "Skipping validation for Batch %d: no Batch %d rows exist in DImessages yet",
            batch_id,
            batch_id,
        )


def run_incremental_update(
    spark: SparkSession,
    settings,
    historical_batch_dir: str | Path | None = None,
    audit_sql_path: str | Path | None = None,
) -> list[Path]:
    """Discover and process all Batch N (N >= 2) incremental directories in order.

    Returns:
        Ordered list of processed incremental batch directories.
    """
    if historical_batch_dir is None:
        historical_batch_dir = os.getenv("HISTORICAL_LOAD_SOURCE_FILES_PATH")
        if not historical_batch_dir:
            raise ValueError("HISTORICAL_LOAD_SOURCE_FILES_PATH is not set")

    batches = discover_incremental_batch_dirs(historical_batch_dir)
    if not batches:
        logger.warning(
            "No incremental batch directories (Batch2+) found alongside %s",
            historical_batch_dir,
        )
        return []

    batch_ids = [batch_id for batch_id, _ in batches]
    logger.info("Discovered incremental batches: %s", batch_ids)

    sql_path = Path(__file__).parent / "sql"

    for batch_id, batch_dir in batches:
        _drop_incremental_temp_views(spark=spark, settings=settings)
        incremental_source_loader(
            spark=spark,
            batch_dir=batch_dir,
            batch_id=batch_id,
            settings=settings,
        )
        _run_incremental_batch(
            spark=spark,
            batch_id=batch_id,
            batch_dir=batch_dir,
            settings=settings,
            sql_path=sql_path,
        )
        _maybe_run_batch_validation(
            spark=spark,
            batch_id=batch_id,
            audit_sql_path=audit_sql_path,
        )

    logger.info("========== Completed Incremental update for batches %s ==========", batch_ids)
    return [batch_dir for _, batch_dir in batches]
