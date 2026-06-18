"""
Time Travel Demo - Delta Lake Version History
Demonstrates Delta Lake's time travel capabilities for reproducibility.
"""

import sys
from pathlib import Path

# Add src to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from delta.tables import DeltaTable

from utils import (
    setup_logger,
    PipelineLogger,
    ConfigLoader,
    SparkSessionManager,
    DataLoader,
)

# Setup logger
logger = setup_logger(__name__, log_level="INFO", log_file="logs/time_travel.log")


def demonstrate_time_travel(config: ConfigLoader):
    """
    Demonstrate Delta Lake time travel capabilities.

    Args:
        config: Configuration loader

    Returns:
        Boolean indicating success
    """
    with PipelineLogger(logger, "Time Travel Demo") as _:
        try:
            # Get paths from config
            data_paths = config.get_data_paths()
            silver_path = data_paths.get("silver_path")

            # Create Spark session
            spark_configs = config.get_spark_configs()
            spark = SparkSessionManager.create_session(
                app_name=f"{config.get('project_name')}_TimeTravel",
                spark_configs=spark_configs,
                log_level=config.get("spark.log_level", "ERROR"),
            )

            logger.info("✅ Spark session created")

            # Load latest version
            logger.info(f"📂 Reading current version from: {silver_path}")
            loader = DataLoader(spark)
            current_df = loader.load_delta(silver_path)

            logger.info("🕐 Current Version (Latest):")
            logger.info(f"   - Row count: {current_df.count()}")
            current_df.show(5)

            # Get table history
            logger.info("\n📜 Viewing Delta Table History:")
            try:
                delta_table = DeltaTable.forPath(spark, silver_path)
                history_df = delta_table.history()

                logger.info(f"   - Total versions: {history_df.count()}")
                history_df.select(
                    "version",
                    "timestamp",
                    "operation",
                    "operationParameters",
                ).show(10, truncate=False)

            except Exception:
                logger.warning("⚠️ Could not retrieve history")

            # Try to load previous version (if available)
            logger.info("\n🔮 Attempting to load previous version...")
            try:
                previous_df = loader.load_delta(silver_path, version=0)
                logger.info(
                    f"   ✅ Successfully loaded version 0: "
                    f"{previous_df.count()} rows"
                )
            except Exception:
                logger.info(
                    "   ℹ️ Version 0 not available or table is "
                    "at first version"
                )

            logger.info("\n✅ Time travel demo completed!")
            logger.info(
                "   Delta Lake allows querying any historical "
                "version of data"
            )
            logger.info(
                "   This enables reproducible ML pipelines and "
                "data recovery"
            )

            # Stop Spark session
            SparkSessionManager.stop_session()

            return True

        except Exception as e:
            logger.error(f"❌ Time travel demo failed: {str(e)}", exc_info=True)
            return False


def main():
    """Main entry point."""
    try:
        logger.info("🔧 Loading configuration...")
        config = ConfigLoader("config/config.yaml")

        success = demonstrate_time_travel(config)

        if success:
            logger.info("✅ Time travel demo completed successfully!")
            sys.exit(0)
        else:
            logger.error("❌ Time travel demo failed")
            sys.exit(1)

    except Exception as e:
        logger.error(f"❌ Fatal error: {str(e)}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
