"""
Configuration package for TPC-DI schema definitions.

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
"""

from config.load_config import Config, settings, reload_config

__all__ = ["Config", "settings", "reload_config"]
