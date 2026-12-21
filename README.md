# TPC-DI-Spark

Spark implementation of the TPC-DI benchmark.

## First-time setup

Prerequisites: Python 3.13 (see `.python-version`), [uv](https://docs.astral.sh/uv/), and Docker (only needed to generate source data).

```bash
uv sync                       # create the virtual environment and install dependencies
source .venv/bin/activate
cp .env.template .env         # then adjust the paths in .env for your machine
```

The source data is **not included in the repo** (`data/` is gitignored). To generate it with the TPC-DI DIGen tool:

```bash
docker/digen/generate.sh 3    # scale factor >= 3; output goes to data/sf3/
```

This requires Docker and the `Tools/` directory (DIGen + PDGF), which is **not tracked in git** — obtain it separately and place it at the repository root. After generating, set `scale_factor` under `[run]` in `config/config.toml` to choose which data to read: the pipeline reads `data/sf<scale_factor>/Batch1`. In Airflow, `scale_factor` is also a DAG param (default from `config.toml`): it can be changed in the Trigger form and is stored with each DAG run.

See [docs/usage/1.SetUp.md](docs/usage/1.SetUp.md) for more setup details.

## Running the pipeline

From the repository root, run with `uv` (or with the virtual environment active):

```bash
uv run python -m src.runner.run
```

Run it as a module (`-m`) from the repo root — the imports (`src...`, `config...`) are resolved from there, so executing the file directly by path fails with `ModuleNotFoundError`.

Paths are fixed, relative to the repo root (`src/constant.py`):

| Constant | Path |
|---|---|
| `SPARK_WAREHOUSE_LOCATION` | `spark-warehouse/`: deleted and recreated at the start of every run |
| `DATA_PATH` | `data/`: DIGen output, one `sf<N>/` folder per scale factor |
| `HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH` | `src/historical_load/sql/schema/`: table-creation SQL scripts |
| `HISTORICAL_LOAD_INSERT_SCRIPTS_PATH` | `src/historical_load/sql/insert/`: insert/transformation SQL scripts |

## Pipeline steps

`run()` (`src/runner/run.py`) executes six steps, in order:

1. **Reset warehouse** — deletes and recreates `SPARK_WAREHOUSE_LOCATION` *before* anything else so every run starts from an empty warehouse.
2. **Create Spark session** — local Spark session configured with Delta Lake (`DeltaSparkSessionExtension` / `DeltaCatalog`), warehouse directory, memory, and ANSI SQL settings (`src/spark_session.py`).
3. **Source loading** — reads the TPC-DI Batch 1 source files and registers them as `stg_` temporary views (`src/load_source/`).
4. **Historical load** — initializes all 20 Delta warehouse table schemas, records the empty `BatchID = 0` validation baseline in `DImessages`, loads the Batch 1 warehouse tables via SQL scripts (`src/historical_load/`), and runs Batch 1 validation (`tpcdi_validation.sql`). See [docs/initial_load/HistoricalLoad.md](docs/initial_load/HistoricalLoad.md) for the code structure and how to add a new table.
5. **Incremental update** — processes `data/sf<scale_factor>/Batch2` then `Batch3` and loads their incremental staging views (`src/incremental_update/`); per-table incremental SQL loaders are not implemented yet.
6. **Audit** — loads DIGen `*_audit.csv` ground-truth files into the `Audit` table (`load_audit`) and runs `tpcdi_audit.sql` (`run_audit`) to log pass/fail checks.

The Spark session is always stopped at the end, even if a step fails.

## Project structure

```
TPC-DI-Spark/
├── config/                   # config.toml (source schemas) + Pydantic loader
├── docker/digen/             # TPC-DI data generator (Docker)
├── docs/
│   ├── usage/                # Setup, config usage, source file schemas
│   ├── initial_load/         # Per-source docs + historical load guide
│   └── report-notes/         # Implementation notes
├── notebooks/                # Jupyter notebooks
├── src/
│   ├── runner/               # Entry point (run.py) + warehouse reset
│   ├── load_source/          # Source files -> stg_ temporary views
│   ├── historical_load/      # Warehouse tables: loaders/, sql/{schema,insert}
│   ├── incremental_update/   # Batch 2/3 staging views and incremental loaders
│   ├── audit/                # Audit table, validation and audit queries: audit_runner.py, load_audit.py, sql/
│   ├── spark_session.py      # Spark + Delta Lake session configuration
│   └── logging_config.py     # Logging setup (called from the entry point)
├── data/                     # Generated source data (gitignored)
└── spark-warehouse/          # Delta Lake warehouse output (gitignored, reset on every run)
```

## Source loading

`src/load_source/` reads the TPC-DI source files and registers them as Spark temporary views. All view names use the **`stg_` prefix**:

| Loader | Source | Temporary views |
|---|---|---|
| `simple_files_loader.py` | `.txt` / `.csv` files (Batch 1 & Batch 2+) | `stg_<filename without extension>` (e.g. `stg_Trade`, `stg_HR`), plus `stg_batch_meta` for Batch 2+ |
| `xml_loader.py` (`load_xml_files`) | `CustomerMgmt.xml` | `stg_<filename stem, lowercased>` (e.g. `stg_customermgmt`) |
| `finwire_loader.py` | FINWIRE files | `stg_finwire_<record type>` (`stg_finwire_cmp`, `stg_finwire_sec`, `stg_finwire_fin`) |

Simple file and FINWIRE `stg_` columns are `STRING` (`xml_loader.py` uses nested `STRING` structs/arrays plus `ActionSeq` as `LONG`); type conversions happen later, in the historical-load insert scripts. The file schemas (columns, separators, FINWIRE field widths) are defined in `config/config.toml` — see [docs/usage/3.SourceFilesConfiguration.md](docs/usage/3.SourceFilesConfiguration.md) when adding a new source file.

## Documentation

- [docs/usage/README.md](docs/usage/README.md) — guides: [setup](docs/usage/1.SetUp.md), [configuration usage](docs/usage/2.ConfigUsage.md), [source file schemas](docs/usage/3.SourceFilesConfiguration.md)
- [docs/initial_load/HistoricalLoad.md](docs/initial_load/HistoricalLoad.md) — how the historical load works and how to add a new warehouse table
- Per-source details of the `stg_` views: [SimpleSourceFiles.md](docs/initial_load/SimpleSourceFiles.md), [CustomerMgmtXML.md](docs/initial_load/CustomerMgmtXML.md), [Finwire.md](docs/initial_load/Finwire.md)
