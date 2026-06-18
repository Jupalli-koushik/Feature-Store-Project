"""
Data validation and quality checks for the Feature Store.
Ensures data integrity throughout the pipeline.
"""

import logging
from typing import Dict, List, Tuple, Optional

from pyspark.sql import DataFrame
from pyspark.sql.functions import col


logger = logging.getLogger(__name__)


class DataValidator:
    """Validate data quality and schema integrity."""

    @staticmethod
    def validate_schema(df: DataFrame, expected_columns: List[str]) -> bool:
        """
        Validate that DataFrame has all expected columns.

        Args:
            df: DataFrame to validate
            expected_columns: List of expected column names

        Returns:
            True if valid, False otherwise
        """
        actual_columns = set(df.columns)
        expected_set = set(expected_columns)

        if not expected_set.issubset(actual_columns):
            missing = expected_set - actual_columns
            logger.error(
                f"Schema validation failed. Missing columns: {missing}"
            )
            return False

        logger.info(
            f"✅ Schema validation passed. All "
            f"{len(expected_columns)} columns present."
        )
        return True

    @staticmethod
    def check_null_values(
        df: DataFrame, column: str, allow_nulls: bool = False
    ) -> Tuple[bool, int]:
        """
        Check for null values in a column.

        Args:
            df: DataFrame to check
            column: Column name to check
            allow_nulls: Whether null values are acceptable

        Returns:
            Tuple of (is_valid, null_count)
        """
        null_count = df.filter(col(column).isNull()).count()

        if null_count > 0 and not allow_nulls:
            logger.warning(
                f"⚠️ Found {null_count} NULL values in column "
                f"'{column}'"
            )
            return False, null_count

        logger.info(
            f"✅ Null check passed for '{column}': {null_count} nulls"
        )
        return True, null_count

    @staticmethod
    def check_duplicates(df: DataFrame, key_columns: List[str]) -> Tuple[bool, int]:
        """
        Check for duplicate records based on key columns.

        Args:
            df: DataFrame to check
            key_columns: Columns to check for duplicates

        Returns:
            Tuple of (has_duplicates, duplicate_count)
        """
        total_rows = df.count()
        unique_rows = df.dropDuplicates(key_columns).count()
        duplicate_count = total_rows - unique_rows

        if duplicate_count > 0:
            logger.warning(
                f"⚠️ Found {duplicate_count} duplicate records on "
                f"{key_columns}"
            )
            return True, duplicate_count

        logger.info(
            f"✅ No duplicates found. Total rows: {total_rows}"
        )
        return False, 0

    @staticmethod
    def get_data_profile(df: DataFrame) -> Dict:
        """
        Generate data quality profile for a DataFrame.

        Args:
            df: DataFrame to profile

        Returns:
            Dictionary containing data profile
        """
        profile = {
            "row_count": df.count(),
            "column_count": len(df.columns),
            "columns": df.columns,
            "null_counts": {},
        }

        # Calculate null counts per column
        for column in df.columns:
            null_count = df.filter(col(column).isNull()).count()
            profile["null_counts"][column] = null_count

        logger.info(
            f"Data Profile: {profile['row_count']} rows, "
            f"{profile['column_count']} columns"
        )
        return profile

    @staticmethod
    def validate_before_write(
        df: DataFrame,
        expected_columns: Optional[List[str]] = None,
        check_duplicates_on: Optional[List[str]] = None,
    ) -> bool:
        """
        Perform comprehensive validation before writing data.

        Args:
            df: DataFrame to validate
            expected_columns: Expected columns to validate
            check_duplicates_on: Columns to check for duplicates

        Returns:
            True if all validations pass
        """
        logger.info("🔍 Running comprehensive data validation...")

        # Schema validation
        if expected_columns:
            if not DataValidator.validate_schema(df, expected_columns):
                return False

        # Duplicate check
        if check_duplicates_on:
            has_dups, _ = DataValidator.check_duplicates(df, check_duplicates_on)
            if has_dups:
                logger.warning("⚠️ Duplicates found but proceeding with write.")

        # Data profile
        profile = DataValidator.get_data_profile(df)

        logger.info(
            f"✅ Data validation complete. Ready to write {profile['row_count']} rows"
        )
        return True
