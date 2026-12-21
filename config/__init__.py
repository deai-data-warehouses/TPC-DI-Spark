"""
Configuration package: run-time settings from config/config.toml.

Usage:
    from config import settings

    print(settings.run.debugging)
    print(settings.spark.scale_factor)
"""

from config.load_config import Config, settings, reload_config

__all__ = ["Config", "settings", "reload_config"]
