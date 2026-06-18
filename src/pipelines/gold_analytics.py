"""
Gold Layer - Business-Ready Analytics Layer
Aggregations and KPIs for consumption by BI/Analytics teams.
"""

import sys
from pathlib import Path

# Add src to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from pyspark.sql.functions import col, when

from utils import (
    setup_logger,
    PipelineLogger,
    ConfigLoader,
    SparkSessionManager,
    DataLoader,
    DataWriter,
    DataValidator,
    PipelineMetrics,
)

# Setup logger
logger = setup_logger(__name__, log_level="INFO", log_file="logs/gold_analytics.log")


def create_gold_layer(config: ConfigLoader):
    """
    Create Gold layer with business analytics tables.

    Args:
        config: Configuration loader

    Returns:
        Boolean indicating success
    """
    with PipelineLogger(logger, "Gold Layer Creation") as _:
        try:
            # Get paths from config
            data_paths = config.get_data_paths()
            silver_path = data_paths.get("silver_path")
            gold_path = data_paths.get("gold_path")
            metadata_path = data_paths.get("metadata_path", "data/metadata")

            # Create Spark session
            spark_configs = config.get_spark_configs()
            spark = SparkSessionManager.create_session(
                app_name=f"{config.get('project_name')}_Gold",
                spark_configs=spark_configs,
                log_level=config.get("spark.log_level", "ERROR"),
            )

            logger.info("✅ Spark session created")

            # Load silver data
            logger.info(f"📂 Reading Silver data from: {silver_path}")
            loader = DataLoader(spark)
            silver_df = loader.load_delta(silver_path)

            # Validation
            validator = DataValidator()
            validator.validate_schema(
                silver_df, ["user_id", "total_spend", "transaction_count"]
            )

            # Create business metrics table
            logger.info("📊 Creating business metrics table...")
            gold_df = silver_df.select(
                "user_id",
                "total_spend",
                "transaction_count",
                when(col("total_spend") > 100, "High")
                .when(col("total_spend") > 50, "Medium")
                .otherwise("Low")
                .alias("spending_category"),
                (col("total_spend") / col("transaction_count")).alias(
                    "avg_transaction_value"
                ),
            )

            # Validate before writing
            profile = validator.get_data_profile(gold_df)

            # Write to Gold layer
            logger.info(f"💾 Writing to Gold layer: {gold_path}")
            writer = DataWriter(spark)
            writer.write_delta(gold_df, gold_path, mode="overwrite")

            # Record metrics
            metrics = PipelineMetrics(metadata_path)
            metrics.record_operation(
                operation_name="gold_layer_creation",
                source_table="silver_user_features",
                target_table="gold_user_analytics",
                row_count=profile["row_count"],
                duration_seconds=0,
                status="SUCCESS",
            )
            metrics.save_metrics()

            # Display results
            logger.info("✅ Gold layer created successfully!")
            logger.info(f"   - Analytics records: {profile['row_count']}")
            logger.info(f"   - Location: {gold_path}")
            logger.info("\n📊 Sample Gold Layer Data:")
            gold_df.show(5, truncate=False)

            # Stop Spark session
            SparkSessionManager.stop_session()

            return True

        except Exception as e:
            logger.error(f"❌ Gold layer creation failed: {str(e)}", exc_info=True)
            return False


def main():
    """Main entry point."""
    try:
        logger.info("🔧 Loading configuration...")
        config = ConfigLoader("config/config.yaml")

        success = create_gold_layer(config)

        if success:
            logger.info("✅ Gold layer pipeline completed successfully!")
            sys.exit(0)
        else:
            logger.error("❌ Gold layer pipeline failed")
            sys.exit(1)

    except Exception as e:
        logger.error(f"❌ Fatal error: {str(e)}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
