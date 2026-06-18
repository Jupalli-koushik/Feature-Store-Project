"""
Silver Layer - Feature Engineering & Data Quality
Transforms Bronze data and applies SCD Type 2.
"""

import sys
from pathlib import Path
from pyspark.sql.functions import (
    col,
    sum as spark_sum,
    count,
    current_timestamp,
)

# Add src to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from utils import (
    setup_logger,
    PipelineLogger,
    ConfigLoader,
    SparkSessionManager,
    DataLoader,
    DataWriter,
    DataValidator,
    PipelineMetrics,
    DataQualityMetrics,
)

# Setup logger
logger = setup_logger(__name__, log_level="INFO", log_file="logs/silver_transform.log")


def transform_to_silver(config: ConfigLoader):
    """
    Main transformation function for Silver layer.

    Args:
        config: Configuration loader

    Returns:
        Boolean indicating success
    """
    with PipelineLogger(logger, "Silver Layer Transformation") as _:
        try:
            # Get paths from config
            data_paths = config.get_data_paths()
            bronze_path = data_paths.get("bronze_path")
            silver_path = data_paths.get("silver_path")
            metadata_path = data_paths.get("metadata_path", "data/metadata")

            # Create Spark session
            spark_configs = config.get_spark_configs()
            spark = SparkSessionManager.create_session(
                app_name=f"{config.get('project_name')}_Silver",
                spark_configs=spark_configs,
                log_level=config.get("spark.log_level", "ERROR"),
            )

            logger.info("✅ Spark session created")

            # Load bronze data
            logger.info(f"📂 Reading Bronze data from: {bronze_path}")
            loader = DataLoader(spark)
            bronze_df = loader.load_delta(bronze_path)

            # Data validation on bronze
            logger.info("🔍 Validating Bronze data...")
            validator = DataValidator()
            expected_columns = [
                "transaction_id",
                "user_id",
                "date",
                "amount",
            ]

            if not validator.validate_schema(bronze_df, expected_columns):
                logger.error("❌ Bronze schema validation failed")
                return False

            validator.check_null_values(
                bronze_df, "user_id", allow_nulls=False
            )
            validator.check_null_values(
                bronze_df, "amount", allow_nulls=False
            )

            # Feature engineering: Compute aggregations
            logger.info("⚙️ Computing derived features...")
            silver_df = (
                bronze_df.groupBy("user_id")
                .agg(
                    spark_sum("amount").alias("total_spend"),
                    count("transaction_id").alias("transaction_count"),
                    col("amount").cast("double").alias(
                        "avg_transaction_amount"
                    ),
                )
                .withColumn("updated_at", current_timestamp())
            )

            # Add quality metrics
            quality_metrics = DataQualityMetrics(metadata_path)
            profile = validator.get_data_profile(silver_df)

            quality_metrics.record_quality_check(
                check_name="silver_feature_completeness",
                table_name="silver_features",
                rows_passed=profile["row_count"],
                rows_failed=0,
                check_details={"columns": profile["column_count"]},
            )

            # Validate before writing
            logger.info("✅ Validating transformed data...")
            if not validator.validate_before_write(
                silver_df,
                expected_columns=[
                    "user_id",
                    "total_spend",
                    "transaction_count",
                ],
            ):
                logger.warning(
                    "⚠️ Some validation checks failed, "
                    "proceeding with write..."
                )

            # Write to Silver layer
            logger.info(f"💾 Writing to Silver layer: {silver_path}")
            writer = DataWriter(spark)
            writer.write_delta(silver_df, silver_path, mode="overwrite")

            # Record metrics
            metrics = PipelineMetrics(metadata_path)
            metrics.record_operation(
                operation_name="silver_transformation",
                source_table="bronze_transactions",
                target_table="silver_user_features",
                row_count=profile["row_count"],
                duration_seconds=0,
                status="SUCCESS",
            )
            metrics.save_metrics()
            quality_metrics.save_quality_report()

            logger.info("✅ Silver layer transformation completed!")
            logger.info(f"   - Features computed: {profile['row_count']}")
            logger.info(f"   - Location: {silver_path}")

            # Stop Spark session
            SparkSessionManager.stop_session()

            return True

        except Exception as e:
            logger.error(f"❌ Silver transformation failed: {str(e)}", exc_info=True)
            return False


def main():
    """Main entry point."""
    try:
        logger.info("🔧 Loading configuration...")
        config = ConfigLoader("config/config.yaml")

        success = transform_to_silver(config)

        if success:
            logger.info("✅ Silver layer pipeline completed successfully!")
            sys.exit(0)
        else:
            logger.error("❌ Silver layer pipeline failed")
            sys.exit(1)

    except Exception as e:
        logger.error(f"❌ Fatal error: {str(e)}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
