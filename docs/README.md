# Documentation

This directory contains the centralized documentation for the TPC-DI-Spark project.

## Documentation Files

| # | File | Description |
|---|------|-------------|
| 1 | [1.SetUp.md](./1.SetUp.md) | Project setup guide - UV, dependencies, Python version, virtual environment |
| 2 | [2.ConfigUsage.md](./2.ConfigUsage.md) | Configuration usage - How to use the config system, Pydantic models, examples |
| 3 | [3.SourceFilesConfiguration.md](./3.SourceFilesConfiguration.md) | Source files configuration - Details about all TPC-DI source files, their schemas, and relationships |

## Quick Navigation

1. **[Start Here → 1.SetUp.md](./1.SetUp.md)** - If you're new to the project
2. **[Configuration Guide → 2.ConfigUsage.md](./2.ConfigUsage.md)** - If you need to use or modify the configuration
3. **[Schema Reference → 3.SourceFilesConfiguration.md](./3.SourceFilesConfiguration.md)** - If you need details about the TPC-DI source files

## Project Structure

```
TPC-DI-Spark/
├── config/                  # Configuration files
│   ├── __init__.py         # Package initialization
│   ├── config.toml         # Schema definitions
│   └── load_config.py      # Pydantic models and loader
├── docs/                   # Documentation (this directory)
│   ├── README.md           # This file
│   ├── 1.SetUp.md          # Setup guide
│   ├── 2.ConfigUsage.md    # Configuration usage
│   └── 3.SourceFilesConfiguration.md  # Schema details
├── notebooks/              # Jupyter notebooks
├── src/                    # Source code
├── data/                   # Data files
├── pyproject.toml          # Project configuration
└── .python-version         # Python version requirement
```

## How to Use the Configuration

The simplest way to use the configuration in your code:

```python
from config import settings

# Access any source file
account = settings.source_files["Account.txt"]
print(account.columns)

# Access audit schema
audit_columns = settings.audit_schema.columns

# Access Finwire schemas
cmp = settings.finwire_schemas["CMP"]
```

See [2.ConfigUsage.md](./2.ConfigUsage.md) for detailed usage information.

## Documentation Conventions

- **1.SetUp.md**: Installation and environment setup
- **2.ConfigUsage.md**: API and usage patterns
- **3.SourceFilesConfiguration.md**: Data schema reference

Each file is numbered for easy navigation and follows a consistent structure.
