import sys
from pathlib import Path

from airflow.sdk import dag

# The src.* and config.* packages are imported from the repo root.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.orchestration import historical_load_tasks as t
from src.orchestration import audit_tasks as a
from src.orchestration.run_metadata_tasks import record_run_metadata
from src.orchestration.spark_task import DAG_PARAMS


@dag(
    dag_id="tpcdi_historical_load_parallel",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["tpc-di"],
    params=DAG_PARAMS,
)
def tpcdi_historical_load_parallel():
    reset = t.reset_warehouse()
    record_run_metadata() >> reset

    # Staging (independent of each other) and Phase 0.
    simple  = t.load_simple_files()
    xml     = t.load_xml_files()      # stg_customermgmt
    finwire = t.load_finwire_files()  # stg_finwire_cmp|sec|fin
    init    = t.initialize_warehouse_schemas()
    validation0 = a.run_validation_batch0()
    reset >> [simple, xml, finwire, init]
    init  >> validation0

    # Transformations
    dimessages        = t.load_dimessages()
    industry          = t.load_industry()
    statustype        = t.load_statustype()
    taxrate           = t.load_taxrate()
    tradetype         = t.load_tradetype()
    dimdate           = t.load_dimdate()
    dimtime           = t.load_dimtime()
    dimbroker         = t.load_dimbroker()
    dimcompany        = t.load_dimcompany()
    dimsecurity       = t.load_dimsecurity()
    financial         = t.load_financial()
    dimcustomer       = t.load_dimcustomer()
    prospect          = t.load_prospect()
    factmarkethistory = t.load_factmarkethistory()
    factwatches       = t.load_factwatches()
    dimaccount        = t.load_dimaccount()
    dimtrade          = t.load_dimtrade()
    factholdings      = t.load_factholdings()
    factcashbalances  = t.load_factcashbalances()

    tables = [
        dimessages, industry, statustype, taxrate, tradetype, dimdate, dimtime,
        dimbroker, dimcompany, dimsecurity, financial, dimcustomer, prospect,
        factmarkethistory, factwatches, dimaccount, dimtrade, factholdings,
        factcashbalances,
    ]

    # Each table: validation0 (the BatchID = 0 baseline must count empty tables),
    # then the staging tasks and the tables its insert_*.sql reads.
    validation0 >> dimessages

    # The most simple tables
    [validation0, simple] >> industry         # stg_Industry
    [validation0, simple] >> statustype       # stg_StatusType
    [validation0, simple] >> taxrate          # stg_TaxRate
    [validation0, simple] >> tradetype        # stg_TradeType
    [validation0, simple] >> dimdate          # stg_Date
    [validation0, simple] >> dimtime          # stg_Time

    # A little bit more complex (more dependencies)
    [validation0, simple, dimdate] >> dimbroker        # stg_HR

    # FINWIRE tables
    [validation0, simple, xml, statustype, taxrate] >> dimcustomer         # stg_customermgmt, stg_Prospect, stg_BatchDate
    [validation0, xml, dimbroker, dimcustomer] >> dimaccount               # stg_customermgmt
    [validation0, finwire, industry, statustype] >> dimcompany             # stg_finwire_cmp
    [validation0, finwire, dimcompany, statustype] >> dimsecurity          # stg_finwire_sec
    [validation0, finwire, dimcompany] >> financial                        # stg_finwire_fin
    [validation0, simple, dimcustomer, dimdate] >> prospect                # stg_Prospect, stg_BatchDate

    # Fact tables
    [validation0, simple, dimaccount, dimsecurity, dimdate, dimtime, statustype, tradetype] >> dimtrade  # stg_Trade, stg_TradeHistory
    [validation0, simple, dimcompany, dimsecurity, financial, dimdate] >> factmarkethistory  # stg_DailyMarket
    [validation0, simple, dimtrade] >> factholdings                        # stg_HoldingHistory
    [validation0, simple, dimaccount, dimdate] >> factcashbalances         # stg_CashTransaction
    [validation0, simple, dimcustomer, dimsecurity, dimdate] >> factwatches                  # stg_WatchHistory

    # Batch 1 validation and audit, once every table is loaded.
    validation1 = a.run_validation_batch1()
    tables >> validation1
    validation1 >> a.load_audit() >> a.run_audit()


tpcdi_historical_load_parallel()
