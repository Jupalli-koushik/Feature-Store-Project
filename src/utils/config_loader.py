"""
Configuration loader for the Feature Store pipeline.
Loads YAML configuration files and provides environment-based overrides.
"""

import yaml
from pathlib import Path
from typing import Any, Dict


class ConfigLoader:
    """Load and manage pipeline configuration."""

    def __init__(self, config_path: str = "config/config.yaml"):
        """
        Initialize config loader.

        Args:
            config_path: Path to YAML configuration file
        """
        self.config_path = Path(config_path)
        self.config = self._load_config()

    def _load_config(self) -> Dict[str, Any]:
        """Load YAML configuration file."""
        if not self.config_path.exists():
            raise FileNotFoundError(
                f"Configuration file not found: {self.config_path}"
            )

        with open(self.config_path, "r") as f:
            config = yaml.safe_load(f)

        return config if config is not None else {}

    def get(self, key: str, default: Any = None) -> Any:
        """
        Get configuration value using dot notation.

        Args:
            key: Configuration key (e.g., 'data.raw_path' or 'spark.log_level')
            default: Default value if key not found

        Returns:
            Configuration value or default
        """
        keys = key.split(".")
        value = self.config

        for k in keys:
            if isinstance(value, dict):
                value = value.get(k)
                if value is None:
                    return default
            else:
                return default

        return value

    def get_spark_configs(self) -> Dict[str, str]:
        """
        Get Spark configuration dictionary.

        Returns:
            Dictionary of Spark configs
        """
        spark_configs = self.config.get("spark", {}).get("configs", {})
        return {str(k): str(v) for k, v in spark_configs.items()}

    def get_data_paths(self) -> Dict[str, str]:
        """
        Get all configured data paths.

        Returns:
            Dictionary of data paths
        """
        data_config = self.config.get("data", {})
        return {k: str(Path(v).as_posix()) for k, v in data_config.items()}

    def to_dict(self) -> Dict[str, Any]:
        """Get entire configuration as dictionary."""
        return self.config.copy()

    def __repr__(self) -> str:
        return f"ConfigLoader({self.config_path})"


def load_config(config_path: str = "config/config.yaml") -> ConfigLoader:
    """Convenience function to load configuration."""
    return ConfigLoader(config_path)
