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
- `execute_sql_file()` (`historical_load/utils.py`) reads the script and runs each semicolon-separated SQL statement in order (ignoring semicolons inside `--` comments and single-quoted strings); it raises `FileNotFoundError` if the script is missing.
- `load_industry.py` shows an optional post-load validation pattern (row count, columns, nulls) gated by `settings.run.debugging` in `config.toml` — reuse it if your table needs validation.

## Logging alerts and status messages to `DImessages`

`DImessages` is a shared Parquet-backed audit/event table (TPC-DI Clause 3.2.8) used across the benchmark to record data-quality alerts, row-count status messages, phase completion records (`PCR`), and validation results.

1. **Creation order:** `load_dimessages()` runs first in `historical_loader.py` and executes `sql/schema/create_dimessages.sql` to create an empty table before any dimension or fact loader runs.
2. **Writing messages from a table loader:** Because `execute_sql_file()` supports multiple semicolon-separated statements, append your `INSERT INTO DImessages ...` statement directly at the end of `sql/insert/insert_<table>.sql` (see `insert_dimcompany.sql` for the reference pattern). Remember:
   - Invalid records are **still loaded** into the target table with the spec-mandated fallback value (e.g. `NULL`), **and** an `'Alert'` row is appended to `DImessages` (Clause 4.4.3.5).
   - Set `BatchID = 1` for the Historical Load (and `0` Init, `2`/`3` Incremental Updates per Clause 4.4.2.1).
   - Use `CURRENT_TIMESTAMP()` for `MessageDateAndTime` (required `NOT NULL` by Table 3.2.11).

Tables that write to `DImessages` according to the TPC-DI v1.1.0 specification:

| Source / Table | Phase | `MessageType` | `MessageText` | Spec Clause |
|---|---|---|---|---|
| `DimCompany` | Historical | `Alert` | `Invalid SPRating` | 4.5.3.3 *(implemented)* |
| `DimCustomer` | Historical & Incremental | `Alert` | `Invalid customer tier`, `DOB out of range` | 4.5.4.4–4.5.4.5, 4.6.4.4–4.6.4.5 |
| `DimTrade` | Historical & Incremental | `Alert` | `Invalid trade commission`, `Invalid trade fee` | 4.5.8.3–4.5.8.4, 4.6.7.3–4.6.7.4 |
| `FactMarketHistory` | Historical & Incremental | `Alert` | `No earnings for company` | 4.5.11.3, 4.6.10.2 |
| `Prospect` | Historical & Incremental | `Status` | `Inserted rows` (plus `Source rows`, `Updated rows` in incremental) | 4.5.15.2, 4.6.14.2 |

Clause 7 also writes `PCR`, `Validation`, and `Visibility_1`/`Visibility_2` messages to `DImessages`.

## Reference notes: `DimCompany`

`DimCompany` (`loaders/load_dimcompany.py`, `sql/schema/create_dimcompany.sql`, `sql/insert/insert_dimcompany.sql`) is a good reference for SCD Type 2 dimensions with `DImessages` alerts:

- **Source & dependencies:** Reads from `stg_finwire_cmp` and joins `StatusType` (`ST_ID` → `ST_NAME`) and `Industry` (`IN_ID` → `IN_NAME`). Run `load_dimessages`, `load_statustype`, and `load_industry` before `load_dimcompany`.
- **Blank handling & dates:** Empty/whitespace fixed-width fields are converted to `NULL` with `NULLIF(TRIM(...), '')`; `EffectiveDate` and `FoundingDate` are parsed with `TO_DATE(..., 'yyyyMMdd')`.
- **SCD Type 2 & deduplication:**
  - Keeps the latest record per `(CompanyID, EffectiveDate)` (daily granularity, Clause 4.4.1.5).
  - Filters out consecutive records where all non-`PTS` attributes are unchanged (Clause 4.5.3.1).
  - Assigns contiguous `SK_CompanyID` values, sets `IsCurrent`, and chains `EndDate` to the next `EffectiveDate` (or `DATE '9999-12-31'` for current rows).
- **`SPrating` validation:** Valid ratings (`AAA`..`D`) map `isLowGrade` to `FALSE` (`AAA`/`AA`/`A`/`BBB`) or `TRUE` (`BB`..`D`). Invalid ratings are stored as `NULL` for both `SPrating` and `isLowGrade`, and logged as `'Alert'` rows in `DImessages` by the second statement in `insert_dimcompany.sql`.
