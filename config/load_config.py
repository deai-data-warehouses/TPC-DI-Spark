import tomllib
from pathlib import Path

from pydantic import BaseModel, Field

class RunConfig(BaseModel):
    debugging: bool = Field(default=False, description="Enable debugging mode")
    scale_factor: int = Field(default=3, ge=3, description="DIGen scale factor: reads data/sf<N>/")

class SparkConfig(BaseModel):
    use_all_cores: bool = False
    tune_memory_allocation: bool = True

class Config(BaseModel):
    """Main configuration model: the [run] and [spark] tables of config.toml."""
    run: RunConfig
    spark: SparkConfig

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
