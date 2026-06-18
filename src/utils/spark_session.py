"""
Centralized Spark session management for the Feature Store.
Handles session creation with Delta Lake configuration.
"""

import os
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from typing import Optional


class SparkSessionManager:
    """Manage Spark session creation and configuration."""

    _session: Optional[SparkSession] = None

    @staticmethod
    def create_session(
        app_name: str = "FeatureStore",
        python_version: str = "3.10",
        spark_configs: Optional[dict] = None,
        log_level: str = "ERROR",
    ) -> SparkSession:
        """
        Create and configure a Spark session with Delta Lake support.

        Args:
            app_name: Spark application name
            python_version: Python version to use
            spark_configs: Additional Spark configurations
            log_level: Spark log level

        Returns:
            Configured SparkSession
        """
        # Set Python environment for Windows compatibility
        python_path = (
            f"C:\\Users\\{os.getenv('USERNAME')}\\AppData\\Local\\Programs\\"
            f"Python\\Python{python_version.replace('.', '')}\\python.exe"
        )

        if os.path.exists(python_path):
            os.environ["PYSPARK_PYTHON"] = python_path
            os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

        # Build Spark session
        builder = (
            SparkSession.builder.appName(app_name)
            .config(
                "spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension",
            )
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )

        # Add custom configurations
        if spark_configs:
            for key, value in spark_configs.items():
                builder = builder.config(key, str(value))

        # Create session with Delta Lake support
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
        spark.sparkContext.setLogLevel(log_level)

        SparkSessionManager._session = spark
        return spark

    @staticmethod
    def get_session() -> SparkSession:
        """Get existing Spark session or create a new one."""
        if SparkSessionManager._session is None:
            return SparkSessionManager.create_session()
        return SparkSessionManager._session

    @staticmethod
    def stop_session():
        """Stop the Spark session."""
        if SparkSessionManager._session is not None:
            SparkSessionManager._session.stop()
            SparkSessionManager._session = None
