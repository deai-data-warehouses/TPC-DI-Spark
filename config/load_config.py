"""
Load and validate TPC-DI schema configurations from TOML file.

Usage:
    from config import settings
    
    # Access source files
    account_config = settings.source_files["Account.txt"]
    print(account_config.columns)  # ["CDC_FLAG", "CDC_DSN", ...]
    
    # Access audit schema
    print(settings.audit_schema.columns)  # ["DataSet", "BatchID", ...]
    
    # Access Finwire schemas
    cmp_schema = settings.finwire_schemas["CMP"]
    print(cmp_schema.fields[0].name)  # "PTS"
    print(cmp_schema.fields[0].width)  # 15

    # Access XML source structure config
    xml_cfg = settings.xml_sources["CustomerMgmt.xml"]
    print(xml_cfg.record_element)  # "Action"
"""

import tomllib
from pathlib import Path
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field

class RunConfig(BaseModel):
    debugging: bool = Field(default=False, description="Enable debugging mode")

class SparkConfig(BaseModel):
    use_all_cores: bool = False
    tune_memory_allocation: bool = True
    app_name: str = "TPCDI"
    scale_factor: int = 3


# ============================================================
# Source File Configuration Models
# ============================================================

class SourceFileConfig(BaseModel):
    """Configuration for a single source data file."""
    
    separator: str  # "|" or ","
    columns: list[str]
    header: bool = False  # Source files do NOT have headers


# ============================================================
# Audit Schema Configuration
# ============================================================

class AuditSchemaConfig(BaseModel):
    """Configuration for audit schema columns."""
    
    columns: list[str]


# ============================================================
# Finwire Fixed-Width Schema Configuration
# ============================================================

class FieldWidthConfig(BaseModel):
    """Configuration for a single fixed-width field."""
    
    name: str
    width: Optional[int] = None  # None for variable-width fields (omitted in TOML)


class FinwireSchemaConfig(BaseModel):
    """Configuration for a Finwire fixed-width schema."""
    
    fields: list[FieldWidthConfig]


# ============================================================
# XML Source Configuration
# ============================================================

class XmlSourceConfig(BaseModel):
    """Configuration for a single XML source file.

    Nested element descriptors (e.g. [xml_sources."CustomerMgmt.xml".customer.name])
    are kept as extra attributes, accessible by element name; each holds
    optional "attributes" / "fields" / "elements" lists.
    """
    model_config = ConfigDict(extra="allow")

    root_element: str
    record_element: str


# ============================================================
# Main Configuration Model
# ============================================================

class Config(BaseModel):
    """
    Main configuration model that validates the entire TOML structure.
    
    This model corresponds to the structure in config.toml with:
    - source_files: Dict of file configurations
    - audit_schema: Audit schema column list
    - finwire_schemas: Dict of Finwire schema configurations
    - xml_sources: Dict of XML source configurations
    """
    run: RunConfig
    spark: SparkConfig

    source_files: dict[str, SourceFileConfig]
    incremental_source_files: dict[str, SourceFileConfig]
    audit_schema: AuditSchemaConfig
    finwire_schemas: dict[str, FinwireSchemaConfig]
    xml_sources: dict[str, XmlSourceConfig]

    @classmethod
    def load(cls, path: str | None = None) -> "Config":
        """
        Load configuration from a TOML file.
        
        Args:
            path: Path to the TOML configuration file.
                   If None, defaults to the config.toml in the same directory
                   as this module.
        
        Returns:
            Validated Config instance.
        
        Raises:
            FileNotFoundError: If the config file doesn't exist.
            pydantic.ValidationError: If the config structure is invalid.
        """
        if path is None:
            # Default to config.toml in the same directory as this module
            module_dir = Path(__file__).parent
            path_obj = module_dir / "config.toml"
        else:
            path_obj = Path(path)
            
        if not path_obj.exists():
            raise FileNotFoundError(
                f"Configuration file not found: {path_obj.resolve()}"
            )
        
        # IMPORTANT: tomllib requires opening in binary mode ("rb")
        with open(path_obj, "rb") as f:
            raw_data = tomllib.load(f)
        
        return cls.model_validate(raw_data)


# ============================================================
# Load and Export Settings
# ============================================================

# Load configuration once at module level
settings = Config.load()


# Convenience function to reload (useful for testing or dynamic config)
def reload_config(path: str | None = None) -> Config:
    """Reload the configuration from disk."""
    return Config.load(path)
