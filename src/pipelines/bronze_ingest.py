"""
Bronze Layer - Data Ingestion Pipeline
Reads raw data and ingests into Delta Lake with validation.
"""

import sys
from pathlib import Path

# Add src to path for imports
sys.path.insert(0, str(Path(__file__).parent))

import csv
import os
import shutil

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
logger = setup_logger(__name__, log_level="INFO", log_file="logs/bronze_ingest.log")


def create_dummy_data(raw_csv_path: str):
    """
    Create dummy transaction data for demonstration.

    Args:
        raw_csv_path: Path to save CSV data
    """
    os.makedirs(raw_csv_path, exist_ok=True)

    data = [
        {
            "transaction_id": "1",
            "user_id": "Alice",
            "date": "2025-01-01",
            "amount": "50.0",
        },
        {
            "transaction_id": "2",
            "user_id": "Bob",
            "date": "2025-01-01",
            "amount": "20.0",
        },
        {
            "transaction_id": "3",
            "user_id": "Alice",
            "date": "2025-01-02",
            "amount": "30.0",
        },
        {
            "transaction_id": "4",
            "user_id": "Charlie",
            "date": "2025-01-03",
            "amount": "100.0",
        },
    ]

    csv_file = os.path.join(raw_csv_path, "transactions.csv")

    with open(csv_file, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=data[0].keys())
        writer.writeheader()
        writer.writerows(data)

    logger.info(f"✅ Created dummy data with {len(data)} records")


def ingest_bronze_layer(config: ConfigLoader):
    """
    Main ingestion function for Bronze layer.

    Args:
        config: Configuration loader

    Returns:
        Boolean indicating success
    """
    with PipelineLogger(logger, "Bronze Layer Ingestion") as _:
        try:
            # Get data paths from config
            data_paths = config.get_data_paths()
            raw_path = data_paths.get("raw_path")
            bronze_path = data_paths.get("bronze_path")

            # Create Spark session
            spark_configs = config.get_spark_configs()
            spark = SparkSessionManager.create_session(
                app_name=config.get("project_name"),
                spark_configs=spark_configs,
                log_level=config.get("spark.log_level", "ERROR"),
            )

            logger.info("✅ Spark session created")

            # Clean up previous runs
            logger.info("🧹 Cleaning up previous runs...")
            if os.path.exists(raw_path):
                shutil.rmtree(raw_path)
            if os.path.exists(bronze_path):
                shutil.rmtree(bronze_path)

            # Create dummy data
            create_dummy_data(raw_path)

            # Load data
            loader = DataLoader(spark)
            logger.info(f"📂 Reading CSV from: {raw_path}")
            csv_file = os.path.join(raw_path, "transactions.csv")
            raw_df = loader.load_csv(csv_file)

            # Data validation
            logger.info("🔍 Validating data...")
            expected_columns = [
                "transaction_id",
                "user_id",
                "date",
                "amount",
            ]

            validator = DataValidator()
            if not validator.validate_schema(raw_df, expected_columns):
                logger.error("❌ Schema validation failed")
                return False

            # Check for nulls and duplicates
            validator.check_null_values(
                raw_df, "transaction_id", allow_nulls=False
            )
            validator.check_duplicates(raw_df, ["transaction_id"])

            # Get data profile
            profile = validator.get_data_profile(raw_df)

            # Add metadata columns
            logger.info("📝 Adding metadata columns...")
            raw_df_with_meta = (
                raw_df.withColumn(
                    "ingested_at", spark.sql("CURRENT_TIMESTAMP()")
                )
                .withColumn("source_file", spark.lit(csv_file))
                .withColumn("data_quality_score", spark.lit(100.0))
            )
            logger.info(f"💾 Writing to Bronze layer: {bronze_path}")
            writer = DataWriter(spark)
            writer.write_delta(raw_df_with_meta, bronze_path, mode="overwrite")

            # Record metrics
            metrics = PipelineMetrics(
                config.get_data_paths().get("metadata_path", "data/metadata")
            )
            metrics.record_operation(
                operation_name="bronze_ingestion",
                source_table="raw_csv",
                target_table="bronze_transactions",
                row_count=profile["row_count"],
                duration_seconds=0,
                status="SUCCESS",
            )
            metrics.save_metrics()

            # Verification
            logger.info("✅ Bronze layer ingestion completed successfully!")
            logger.info(f"   - Rows ingested: {profile['row_count']}")
            logger.info(f"   - Columns: {profile['column_count']}")
            logger.info(f"   - Location: {bronze_path}")

            # Stop Spark session
            SparkSessionManager.stop_session()

            return True

        except Exception as e:
            logger.error(f"❌ Ingestion failed: {str(e)}", exc_info=True)
            return False


def main():
    """Main entry point."""
    try:
        # Load configuration
        logger.info("🔧 Loading configuration...")
        config = ConfigLoader("config/config.yaml")

        # Run ingestion
        success = ingest_bronze_layer(config)

        if success:
            logger.info("✅ Pipeline completed successfully!")
            sys.exit(0)
        else:
            logger.error("❌ Pipeline failed")
            sys.exit(1)

    except Exception as e:
        logger.error(f"❌ Fatal error: {str(e)}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
