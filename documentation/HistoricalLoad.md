# Historical Load — Implementing a New Table

The historical load populates the Data Warehouse tables from the `stg_` temporary views created during source loading (see `documentation/SimpleSourceFiles.md`, `CustomerMgmtXML.md`, `Finwire.md`).

## Code structure

```
src/tpc_di_spark/historical_load/
├── historical_loader.py      # Orchestrator: calls one loader function per table
├── utils.py                  # execute_sql_file(spark, sql_path) helper
├── loaders/                  # One loader function per warehouse table
│   └── load_industry.py      # Reference example (the only one so far)
└── sql/
    ├── schema/               # DDL: create_<table>.sql  (CREATE TABLE ...)
    │   └── create_industry.sql
    └── insert/               # Transform + load: insert_<table>.sql (INSERT INTO ... SELECT ...)
        └── insert_industry.sql
```

`run_historical_loader(spark, settings)` (`historical_loader.py`) reads the two script directories from the environment (`HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH`, `HISTORICAL_LOAD_INSERT_SCRIPTS_PATH`) and calls each table's loader function. **Right now only `load_industry` is implemented** — it is the example to copy.

## Loader contract

Each loader function executes **two SQL scripts**: first the schema script (creates the table), then the insert script (transforms and loads the data). Follow `load_industry.py`. The `settings` argument is the project configuration object, passed down from the runner (`run.py`) through `run_historical_loader` — do not import it globally in the loader:

```python
def load_<table>(spark: SparkSession, settings: dict, schema_path: str, insert_path: str) -> None:
    # 1. Create the table
    schema_file = Path(schema_path) / "create_<table>.sql"
    if not schema_file.is_file():
        raise FileNotFoundError(f"Schema script not found: {schema_file}")
    execute_sql_file(spark=spark, sql_path=schema_file)

    # 2. Transform and insert the data
    insert_file = Path(insert_path) / "insert_<table>.sql"
    if not insert_file.is_file():
        raise FileNotFoundError(f"Insert script not found: {insert_file}")
    execute_sql_file(spark=spark, sql_path=insert_file)
```

Naming conventions: `load_<table>()` in `loaders/load_<table>.py`, `create_<table>.sql` in `sql/schema/`, `insert_<table>.sql` in `sql/insert/`.

## Checklist for a new table

1. **Write `sql/schema/create_<table>.sql`** — the `CREATE TABLE` DDL (see `create_industry.sql`; tables are Parquet-backed).
2. **Write `sql/insert/insert_<table>.sql`** — the `INSERT INTO <table> ... SELECT ... FROM stg_...` statement. This is where the transformations belong: the `stg_` views expose every column as `STRING`, so cast types, rename columns and apply business rules here (see `insert_industry.sql` for the minimal case).
3. **Implement `loaders/load_<table>.py`** — copy the contract above.
4. **Register it** — add the call to `run_historical_loader()` in `historical_loader.py`, next to `load_industry`, passing `settings=settings` like the existing call.

## Notes

- If your table needs a source file that is not loaded yet, register it in `config/config.toml` first (columns, separator, header) — see [../docs/3.SourceFilesConfiguration.md](../docs/3.SourceFilesConfiguration.md).
- The warehouse is **reset before every run** (`runner/utils.py`), so tables are rebuilt from scratch each time — no incremental or merge logic is needed in the insert scripts.
- `execute_sql_file()` (`historical_load/utils.py`) reads the script and runs it with `spark.sql()`; it raises `FileNotFoundError` if the script is missing.
- `load_industry.py` shows an optional post-load validation pattern (row count, columns, nulls) gated by `settings.run.debugging` in `config.toml` — reuse it if your table needs validation.
