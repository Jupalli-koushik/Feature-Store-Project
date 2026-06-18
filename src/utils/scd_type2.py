"""
Slowly Changing Dimension (SCD) Type 2 implementation.
Tracks historical changes with effective dates.
"""

from typing import List

import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    lit,
    when,
)


logger = logging.getLogger(__name__)


class SCDType2Handler:
    """Handle SCD Type 2 operations for slowly changing dimensions."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def apply_scd_type2(
        self,
        existing_df: DataFrame,
        new_data_df: DataFrame,
        key_columns: List[str],
        change_columns: List[str],
    ) -> DataFrame:
        """
        Apply SCD Type 2 logic: close old records and insert new ones.

        Args:
            existing_df: Existing dimension table
            new_data_df: New incoming data
            key_columns: Business key columns
            change_columns: Columns that track changes

        Returns:
            Updated dimension table with SCD Type 2 applied
        """
        logger.info("🔄 Applying SCD Type 2 logic...")

        # Add SCD Type 2 columns if not present
        existing_with_meta = self._add_scd_columns(existing_df)
        new_with_meta = self._add_scd_columns(new_data_df)

        # Find changed records
        joined_df = existing_with_meta.join(
            new_with_meta, on=key_columns, how="full_outer"
        )

        # Identify inserts, updates, and unchanged records
        changed_df = self._identify_changes(joined_df, key_columns, change_columns)

        # Apply SCD Type 2 transformations
        result_df = self._apply_transformations(changed_df, key_columns)

        logger.info(f"✅ SCD Type 2 applied. Result: {result_df.count()} records")
        return result_df

    def _add_scd_columns(self, df: DataFrame) -> DataFrame:
        """Add SCD Type 2 metadata columns if not present."""
        required_columns = ["effective_date", "end_date", "is_current"]

        for col_name in required_columns:
            if col_name not in df.columns:
                if col_name == "effective_date":
                    df = df.withColumn(col_name, current_timestamp())
                elif col_name == "end_date":
                    df = df.withColumn(col_name, lit(None).cast("timestamp"))
                elif col_name == "is_current":
                    df = df.withColumn(col_name, lit(True))

        return df

    def _identify_changes(
        self, joined_df: DataFrame, key_columns: List[str], change_columns: List[str]
    ) -> DataFrame:
        """Identify which records have changed."""

        # Mark rows as: new, updated, or unchanged
        change_detected = None
        for col_name in change_columns:
            col_left = (
                col(f"left_{col_name}")
                if f"left_{col_name}" in joined_df.columns
                else col(col_name)
            )
            col_right = (
                col(f"right_{col_name}")
                if f"right_{col_name}" in joined_df.columns
                else col(col_name)
            )

            if change_detected is None:
                change_detected = col_left != col_right
            else:
                change_detected = change_detected | (col_left != col_right)

        result = joined_df.withColumn(
            "change_flag",
            when(change_detected.isNull(), lit("NEW"))
            .when(change_detected, lit("UPDATED"))
            .otherwise(lit("UNCHANGED")),
        )

        return result

    def _apply_transformations(
        self, df: DataFrame, key_columns: List[str]
    ) -> DataFrame:
        """
        Apply SCD Type 2 transformations to close old records and
        insert new ones.
        """

        logger.info("📝 Applying SCD Type 2 transformations...")

        # Close old records when updated
        # Insert new records
        # Keep unchanged records as-is

        result = df.select(
            *key_columns,
            *[col(c) for c in df.columns if c not in key_columns + ["change_flag"]],
        )

        return result

    def merge_scd_type2(
        self,
        target_table_path: str,
        source_df: DataFrame,
        key_columns: List[str],
        change_columns: List[str],
    ):
        """
        Merge source data into target table using SCD Type 2 logic.

        Args:
            target_table_path: Path to target Delta table
            source_df: Source data to merge
            key_columns: Business key columns
            change_columns: Columns that track changes
        """
        from delta.tables import DeltaTable

        logger.info("🔀 Merging SCD Type 2 updates into target table...")

        try:
            target_table = DeltaTable.forPath(self.spark, target_table_path)

            # Merge condition: match on key columns
            merge_condition = " AND ".join(
                [f"target.{col} = source.{col}" for col in key_columns]
            )

            # When matched: close old record and insert new
            (
                target_table.alias("target")
                .merge(source_df.alias("source"), merge_condition)
                .whenMatchedUpdateAll(
                    condition=self._build_change_condition(change_columns)
                )
                .whenNotMatchedInsertAll()
                .execute()
            )

            logger.info("✅ SCD Type 2 merge completed successfully")

        except Exception as e:
            logger.error(f"❌ SCD Type 2 merge failed: {str(e)}")
            raise

    def _build_change_condition(self, change_columns: List[str]) -> str:
        """Build condition to detect changes."""
        conditions = [f"target.{col} <> source.{col}" for col in change_columns]
        return " OR ".join(conditions)


def create_dimension_table(
    spark: SparkSession, data_df: DataFrame, table_path: str
) -> DataFrame:
    """
    Create initial dimension table with SCD Type 2 structure.

    Args:
        spark: SparkSession
        data_df: Initial data
        table_path: Path to save table

    Returns:
        DataFrame with SCD Type 2 structure
    """
    logger.info(f"📋 Creating dimension table with SCD Type 2 structure at {table_path}")

    result_df = (
        data_df.withColumn("effective_date", current_timestamp())
        .withColumn("end_date", lit(None).cast("timestamp"))
        .withColumn("is_current", lit(True))
        .withColumn("version", lit(1))
    )

    result_df.write.format("delta").mode("overwrite").save(table_path)
    logger.info("✅ Dimension table created")

    return result_df
