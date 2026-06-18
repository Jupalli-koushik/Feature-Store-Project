"""
Integration tests for Feature Store pipelines.
"""

import pytest

from src.utils import (
    ConfigLoader,
    SparkSessionManager,
    DataValidator,
)


@pytest.fixture(scope="session")
def spark():
    """Create a test SparkSession."""
    spark = SparkSessionManager.create_session(
        app_name="FeatureStore_Integration_Tests",
        spark_configs={"spark.sql.shuffle.partitions": "1"},
        log_level="ERROR",
    )
    yield spark
    SparkSessionManager.stop_session()


@pytest.fixture
def config():
    """Load test configuration."""
    return ConfigLoader("config/config.yaml")


class TestBronzeLayer:
    """Integration tests for Bronze layer ingestion."""

    def test_bronze_data_schema(self, spark):
        """Test that Bronze layer data has correct schema."""
        # Create sample Bronze data
        data = [
            (1, "Alice", "2025-01-01", 50.0),
            (2, "Bob", "2025-01-01", 100.0),
            (3, "Charlie", "2025-01-02", 75.0),
        ]
        df = spark.createDataFrame(
            data, ["transaction_id", "user_id", "date", "amount"]
        )

        validator = DataValidator()
        expected_cols = ["transaction_id", "user_id", "date", "amount"]

        assert validator.validate_schema(df, expected_cols) is True

    def test_bronze_data_validation(self, spark):
        """Test data validation for Bronze layer."""
        data = [
            (1, "Alice", "2025-01-01", 50.0),
            (2, "Bob", "2025-01-01", 100.0),
        ]
        df = spark.createDataFrame(
            data, ["transaction_id", "user_id", "date", "amount"]
        )

        validator = DataValidator()

        # Check no nulls in key columns
        is_valid, null_count = validator.check_null_values(
            df, "transaction_id", allow_nulls=False
        )
        assert is_valid is True

        # Check no duplicates on transaction_id
        has_dups, dup_count = validator.check_duplicates(
            df, ["transaction_id"]
        )
        assert has_dups is False


class TestSilverLayer:
    """Integration tests for Silver layer transformation."""

    def test_silver_aggregation(self, spark):
        """Test feature aggregation in Silver layer."""
        # Bronze data
        bronze_data = [
            (1, "Alice", "2025-01-01", 50.0),
            (2, "Alice", "2025-01-02", 30.0),
            (3, "Bob", "2025-01-01", 100.0),
        ]
        bronze_df = spark.createDataFrame(
            bronze_data, ["transaction_id", "user_id", "date", "amount"]
        )

        # Simulate Silver aggregation
        from pyspark.sql.functions import sum as spark_sum, count

        silver_df = bronze_df.groupBy("user_id").agg(
            spark_sum("amount").alias("total_spend"),
            count("transaction_id").alias("transaction_count"),
        )

        assert silver_df.count() == 2  # 2 unique users

        # Check Alice's aggregation
        alice_data = silver_df.filter("user_id = 'Alice'").collect()
        assert len(alice_data) == 1
        assert alice_data[0]["total_spend"] == 80.0
        assert alice_data[0]["transaction_count"] == 2

    def test_silver_schema(self, spark):
        """Test that Silver layer has correct schema."""
        data = [("Alice", 80.0, 2), ("Bob", 100.0, 1)]
        silver_df = spark.createDataFrame(
            data, ["user_id", "total_spend", "transaction_count"]
        )

        validator = DataValidator()
        expected_cols = ["user_id", "total_spend", "transaction_count"]

        assert validator.validate_schema(silver_df, expected_cols) is True


class TestGoldLayer:
    """Integration tests for Gold layer analytics."""

    def test_gold_layer_transformations(self, spark):
        """Test Gold layer business metric calculations."""
        from pyspark.sql.functions import when, col

        # Silver data
        silver_data = [("Alice", 80.0, 2), ("Bob", 120.0, 3), ("Charlie", 40.0, 1)]
        silver_df = spark.createDataFrame(
            silver_data, ["user_id", "total_spend", "transaction_count"]
        )

        # Simulate Gold layer transformations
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

        assert gold_df.count() == 3

        # Verify spending categories
        high_spenders = gold_df.filter("spending_category = 'High'").count()
        medium_spenders = gold_df.filter("spending_category = 'Medium'").count()
        low_spenders = gold_df.filter("spending_category = 'Low'").count()

        assert high_spenders == 1  # Bob
        assert medium_spenders == 1  # Alice
        assert low_spenders == 1  # Charlie


class TestDataQuality:
    """Tests for data quality checks across layers."""

    def test_null_value_detection(self, spark):
        """Test null value detection."""
        data = [(1, "Alice", 50), (2, None, 100), (3, "Charlie", 75)]
        df = spark.createDataFrame(data, ["id", "user_id", "amount"])

        validator = DataValidator()
        is_valid, null_count = validator.check_null_values(
            df, "user_id", allow_nulls=True
        )

        assert null_count == 1

    def test_data_profile_generation(self, spark):
        """Test data profiling functionality."""
        data = [(1, "Alice", 50), (2, "Bob", 100), (3, "Charlie", 75)]
        df = spark.createDataFrame(data, ["id", "user_id", "amount"])

        validator = DataValidator()
        profile = validator.get_data_profile(df)

        assert profile["row_count"] == 3
        assert profile["column_count"] == 3
        assert all(
            count == 0 for count in profile["null_counts"].values()
        )


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
