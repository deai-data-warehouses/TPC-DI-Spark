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
docker/digen/generate.sh 3    # scale factor >= 3; output goes to data/sf_3/
```

This requires Docker and the `Tools/` directory (DIGen + PDGF), which is **not tracked in git** — obtain it separately and place it at the repository root. After generating, point `HISTORICAL_LOAD_SOURCE_FILES_PATH` in `.env` at the batch directory you want to load (the historical load uses Batch 1; the template example uses `data/generated/sf3/Batch1`).

See [docs/1.SetUp.md](docs/1.SetUp.md) for more setup details.

## Running the pipeline

From the repository root, with the virtual environment active:

```bash
python -m src.tpc_di_spark.runner.run
```

Run it as a module (`-m`) from the repo root — the imports (`src.tpc_di_spark...`, `config...`) are resolved from there, so executing the file directly by path fails with `ModuleNotFoundError`.

Configuration comes from `.env` (created from `.env.template` during setup):

| Variable | Purpose |
|---|---|
| `SPARK_WAREHOUSE_LOCATION` | Warehouse directory (required); deleted and recreated at the start of every run |
| `HISTORICAL_LOAD_SOURCE_FILES_PATH` | Directory with the TPC-DI source files |
| `HISTORICAL_LOAD_SCHEMA_SCRIPTS_PATH` | Directory with the table-creation SQL scripts |
| `HISTORICAL_LOAD_INSERT_SCRIPTS_PATH` | Directory with the insert/transformation SQL scripts |

## Pipeline steps

`run()` (`src/tpc_di_spark/runner/run.py`) executes five steps, in order:

1. **Reset warehouse** — deletes and recreates `SPARK_WAREHOUSE_LOCATION` *before* anything else. Every run starts from an empty warehouse, so what you find in `spark-warehouse/` afterwards is exactly the output of the last run — you can inspect it directly (e.g. with `notebooks/read_warehouse_industry.ipynb`).
2. **Create Spark session** — local Spark session with the warehouse directory, memory and ANSI SQL settings (`spark_session.py`).
3. **Source loading** — reads the TPC-DI source files and registers them as temporary views (see below).
4. **Historical load** — creates the warehouse tables from the `stg_` views by executing SQL scripts (`historical_load/`). See [documentation/HistoricalLoad.md](documentation/HistoricalLoad.md) for the code structure and how to add a new table.
5. **Incremental update** — **not implemented yet**: the call is a stub that only logs a message and does nothing.

The Spark session is always stopped at the end, even if a step fails.

## Project structure

```
TPC-DI-Spark/
├── config/                   # config.toml (source schemas) + Pydantic loader
├── docker/digen/             # TPC-DI data generator (Docker)
├── docs/                     # Guides: setup, config usage, source file schemas
├── documentation/            # Per-source docs + historical load guide
├── notebooks/                # Jupyter notebooks (e.g. inspect the warehouse with pandas)
├── src/tpc_di_spark/
│   ├── runner/               # Entry point (run.py) + warehouse reset
│   ├── load_source/          # Source files -> stg_ temporary views
│   ├── historical_load/      # Warehouse tables: loaders/ + sql/ scripts
│   ├── incremental_update/   # Stub — not implemented yet
│   ├── spark_session.py      # Spark session configuration
│   └── logging_config.py     # Logging setup (called from the entry point)
├── data/                     # Generated source data (gitignored)
└── spark-warehouse/          # Warehouse output (gitignored, reset on every run)
```

## Source loading

`src/tpc_di_spark/load_source/` reads the TPC-DI source files and registers them as Spark temporary views. All view names use the **`stg_` prefix**:

| Loader | Source | Temporary views |
|---|---|---|
| `simple_files_loader.py` | `.txt` / `.csv` files | `stg_<filename without extension>` (e.g. `stg_Trade`, `stg_HR`) |
| `source_loader.py` (`load_xml_files`) | `CustomerMgmt.xml` | `stg_<filename stem, lowercased>` (e.g. `stg_customermgmt`) |
| `finwire_loader.py` | FINWIRE files | `stg_finwire_<record type>` (`stg_finwire_cmp`, `stg_finwire_sec`, `stg_finwire_fin`) |

All `stg_` columns are `STRING`; type conversions happen later, in the historical-load insert scripts. The file schemas (columns, separators, FINWIRE field widths) are defined in `config/config.toml` — see [docs/3.SourceFilesConfiguration.md](docs/3.SourceFilesConfiguration.md) when adding a new source file.

## Documentation

- [docs/README.md](docs/README.md) — guides: [setup](docs/1.SetUp.md), [configuration usage](docs/2.ConfigUsage.md), [source file schemas](docs/3.SourceFilesConfiguration.md)
- [documentation/HistoricalLoad.md](documentation/HistoricalLoad.md) — how the historical load works and how to add a new warehouse table
- Per-source details of the `stg_` views: [SimpleSourceFiles.md](documentation/SimpleSourceFiles.md), [CustomerMgmtXML.md](documentation/CustomerMgmtXML.md), [Finwire.md](documentation/Finwire.md)
