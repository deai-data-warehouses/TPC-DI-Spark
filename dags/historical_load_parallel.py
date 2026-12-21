import sys
from pathlib import Path

from airflow.sdk import cross_downstream, dag

# The src.* and config.* packages are imported from the repo root.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.orchestration import historical_load_tasks as t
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

    # Staging (independent of each other) and Phase 0.
    simple  = t.load_simple_files()
    xml     = t.load_xml_files()  # stg_customermgmt
    finwire = t.load_finwire_files()  # stg_finwire_cmp|sec|fin
    init    = t.initialize_warehouse_schemas()
    validation0 = t.run_validation_batch0()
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

    # Every table loads after the BatchID = 0 baseline, and most read stg_* simple files.
    cross_downstream([simple, validation0], tables)

    # Table -> table: what each insert_*.sql reads.
    dimdate >> dimbroker
    [industry, statustype, finwire] >> dimcompany
    [dimcompany, statustype] >> dimsecurity
    [dimcompany, finwire] >> financial
    [statustype, taxrate, xml] >> dimcustomer
    [dimcustomer, dimdate] >> prospect
    [dimcompany, dimsecurity, financial, dimdate] >> factmarkethistory
    [dimcustomer, dimsecurity, dimdate] >> factwatches
    [dimbroker, dimcustomer, xml] >> dimaccount
    [dimaccount, dimsecurity, dimdate, dimtime, statustype, tradetype] >> dimtrade
    dimtrade >> factholdings
    [dimaccount, dimdate] >> factcashbalances

    # Batch 1 validation and audit, once every table is loaded.
    validation1 = t.run_validation_batch1()
    tables >> validation1
    validation1 >> t.load_audit() >> t.run_audit()


tpcdi_historical_load_parallel()
