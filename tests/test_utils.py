"""
Test suite for Feature Store utilities.
"""

import csv
import os
import tempfile

import pytest

from src.utils import (
    ConfigLoader,
    DataLoader,
    DataValidator,
    SparkSessionManager,
)


@pytest.fixture(scope="session")
def spark():
    """Create a test SparkSession."""
    spark = SparkSessionManager.create_session(
        app_name="FeatureStore_Tests",
        spark_configs={"spark.sql.shuffle.partitions": "1"},
        log_level="ERROR",
    )
    yield spark
    SparkSessionManager.stop_session()


@pytest.fixture
def config():
    """Load test configuration."""
    return ConfigLoader("config/config.yaml")


class TestConfigLoader:
    """Tests for ConfigLoader utility."""

    def test_config_file_exists(self, config):
        """Test that config file is loaded."""
        assert config is not None

    def test_get_project_name(self, config):
        """Test retrieving project name from config."""
        project_name = config.get("project_name")
        assert project_name is not None
        assert len(project_name) > 0

    def test_get_data_paths(self, config):
        """Test retrieving data paths from config."""
        paths = config.get_data_paths()
        assert "raw_path" in paths
        assert "bronze_path" in paths
        assert "silver_path" in paths
        assert "gold_path" in paths

    def test_get_spark_configs(self, config):
        """Test retrieving Spark configurations."""
        spark_configs = config.get_spark_configs()
        assert isinstance(spark_configs, dict)
        assert len(spark_configs) > 0

    def test_config_to_dict(self, config):
        """Test converting config to dictionary."""
        config_dict = config.to_dict()
        assert isinstance(config_dict, dict)
        assert "project_name" in config_dict
        assert "data" in config_dict


class TestDataValidator:
    """Tests for DataValidator utility."""

    def test_validate_schema_valid(self, spark):
        """Test schema validation with valid schema."""
        data = [("Alice", 50), ("Bob", 100)]
        df = spark.createDataFrame(data, ["user_id", "amount"])

        validator = DataValidator()
        result = validator.validate_schema(df, ["user_id", "amount"])

        assert result is True

    def test_validate_schema_invalid(self, spark):
        """Test schema validation with missing columns."""
        data = [("Alice", 50), ("Bob", 100)]
        df = spark.createDataFrame(data, ["user_id", "amount"])

        validator = DataValidator()
        result = validator.validate_schema(
            df, ["user_id", "amount", "missing_col"]
        )

        assert result is False

    def test_check_null_values_no_nulls(self, spark):
        """Test null value detection with no nulls."""
        data = [("Alice", 50), ("Bob", 100)]
        df = spark.createDataFrame(data, ["user_id", "amount"])

        validator = DataValidator()
        is_valid, null_count = validator.check_null_values(
            df, "user_id", allow_nulls=False
        )

        assert is_valid is True
        assert null_count == 0

    def test_check_duplicates_no_duplicates(self, spark):
        """Test duplicate detection with no duplicates."""
        data = [(1, "Alice"), (2, "Bob"), (3, "Charlie")]
        df = spark.createDataFrame(data, ["id", "user_id"])

        validator = DataValidator()
        has_duplicates, dup_count = validator.check_duplicates(df, ["id"])

        assert has_duplicates is False
        assert dup_count == 0

    def test_check_duplicates_with_duplicates(self, spark):
        """Test duplicate detection with duplicates."""
        data = [(1, "Alice"), (1, "Alice"), (2, "Bob")]
        df = spark.createDataFrame(data, ["id", "user_id"])

        validator = DataValidator()
        has_duplicates, dup_count = validator.check_duplicates(
            df, ["id", "user_id"]
        )

        assert has_duplicates is True
        assert dup_count > 0

    def test_get_data_profile(self, spark):
        """Test data profiling."""
        data = [("Alice", 50), ("Bob", 100), ("Charlie", 75)]
        df = spark.createDataFrame(data, ["user_id", "amount"])

        validator = DataValidator()
        profile = validator.get_data_profile(df)

        assert profile["row_count"] == 3
        assert profile["column_count"] == 2
        assert "user_id" in profile["columns"]
        assert "amount" in profile["columns"]


class TestSparkSessionManager:
    """Tests for SparkSessionManager utility."""

    def test_create_session(self):
        """Test creating a Spark session."""
        session_obj = SparkSessionManager.create_session(
            app_name="Test_App",
            spark_configs={"spark.sql.shuffle.partitions": "1"},
        )

        assert session_obj is not None
        assert session_obj.sparkContext is not None

        SparkSessionManager.stop_session()

        SparkSessionManager.stop_session()

    def test_get_session_returns_same_instance(self):
        """Test that get_session returns the same instance."""
        session1 = SparkSessionManager.create_session(app_name="Test1")
        session2 = SparkSessionManager.get_session()

        assert session1 is session2

        SparkSessionManager.stop_session()

    def test_session_stopped_properly(self):
        """Test that session is properly stopped."""
        session = SparkSessionManager.create_session(app_name="Test2")
        SparkSessionManager.stop_session()

        # After stop, next get_session should create a new one
        new_session = SparkSessionManager.get_session()
        assert new_session is not None

        SparkSessionManager.stop_session()


class TestDataLoaderWriter:
    """Tests for DataLoader and DataWriter utilities."""

    def test_load_csv(self, spark):
        """Test loading CSV data."""

        # Create temporary CSV file
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".csv", delete=False
        ) as f:
            writer = csv.writer(f)
            writer.writerow(["id", "name", "value"])
            writer.writerow([1, "Alice", 100])
            writer.writerow([2, "Bob", 200])
            temp_file = f.name

        try:
            loader = DataLoader(spark)
            df = loader.load_csv(temp_file)

            assert df.count() == 2
            assert len(df.columns) == 3
        finally:
            os.unlink(temp_file)

    def test_write_delta(self, spark):
        """Test writing Delta table."""
        from src.utils import DataWriter
        import tempfile

        # Create DataFrame
        data = [(1, "Alice", 100), (2, "Bob", 200)]
        df = spark.createDataFrame(data, ["id", "user_id", "amount"])

        # Write to temporary location
        with tempfile.TemporaryDirectory() as tmpdir:
            delta_path = os.path.join(tmpdir, "test_delta")

            writer = DataWriter(spark)
            writer.write_delta(df, delta_path)

            # Verify by reading back
            loader = DataLoader(spark)
            read_df = loader.load_delta(delta_path)

            assert read_df.count() == 2


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
