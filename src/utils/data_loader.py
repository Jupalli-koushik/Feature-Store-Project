"""
Data loading utilities for various source formats.
Supports CSV, Parquet, JSON, and API sources.
"""

import logging
from typing import Optional

import pandas as pd
from pyspark.sql import DataFrame, SparkSession


logger = logging.getLogger(__name__)


class DataLoader:
    """Load data from various sources."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def load_csv(
        self,
        path: str,
        header: bool = True,
        infer_schema: bool = True,
        **options
    ) -> DataFrame:
        """
        Load CSV file into DataFrame.

        Args:
            path: Path to CSV file
            header: Whether CSV has header
            infer_schema: Whether to infer schema
            **options: Additional Spark read options

        Returns:
            Loaded DataFrame
        """
        logger.info(f"📂 Loading CSV from: {path}")

        try:
            df = self.spark.read.csv(
                path,
                header=header,
                inferSchema=infer_schema,
                **options
            )
            logger.info(f"✅ Loaded {df.count()} rows from CSV")
            return df
            return df
        except Exception as e:
            logger.error(f"❌ Failed to load CSV: {str(e)}")
            raise

    def load_parquet(self, path: str, **options) -> DataFrame:
        """
        Load Parquet file into DataFrame.

        Args:
            path: Path to Parquet file
            **options: Additional Spark read options

        Returns:
            Loaded DataFrame
        """
        logger.info(f"📂 Loading Parquet from: {path}")

        try:
            df = self.spark.read.parquet(path, **options)
            logger.info(f"✅ Loaded {df.count()} rows from Parquet")
            return df
        except Exception as e:
            logger.error(f"❌ Failed to load Parquet: {str(e)}")
            raise

    def load_json(self, path: str, **options) -> DataFrame:
        """
        Load JSON file into DataFrame.

        Args:
            path: Path to JSON file
            **options: Additional Spark read options

        Returns:
            Loaded DataFrame
        """
        logger.info(f"📂 Loading JSON from: {path}")

        try:
            df = self.spark.read.json(path, **options)
            logger.info(f"✅ Loaded {df.count()} rows from JSON")
            return df
        except Exception as e:
            logger.error(f"❌ Failed to load JSON: {str(e)}")
            raise

    def load_delta(self, path: str, version: Optional[int] = None) -> DataFrame:
        """
        Load Delta Lake table.

        Args:
            path: Path to Delta table
            version: Optional specific version to load (time travel)

        Returns:
            Loaded DataFrame
        """
        logger.info(f"📂 Loading Delta table from: {path}")

        try:
            if version is not None:
                df = (
                    self.spark.read.format("delta")
                    .option("versionAsOf", version)
                    .load(path)
                )
                logger.info(
                    f"✅ Loaded version {version} from Delta table "
                    f"({df.count()} rows)"
                )
            else:
                df = self.spark.read.format("delta").load(path)
                logger.info(
                    f"✅ Loaded latest version from Delta table "
                    f"({df.count()} rows)"
                )

            return df
        except Exception as e:
            logger.error(f"❌ Failed to load Delta table: {str(e)}")
            raise

    def load_from_pandas(self, df: pd.DataFrame) -> DataFrame:
        """
        Convert Pandas DataFrame to Spark DataFrame.

        Args:
            df: Pandas DataFrame

        Returns:
            Spark DataFrame
        """
        logger.info(
            f"📊 Converting Pandas DataFrame ({len(df)} rows) to Spark DataFrame"
        )

        try:
            spark_df = self.spark.createDataFrame(df)
            logger.info("✅ Successfully converted to Spark DataFrame")
            return spark_df
        except Exception as e:
            logger.error(f"❌ Failed to convert Pandas DataFrame: {str(e)}")
            raise


class DataWriter:
    """Write data to various formats."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def write_csv(self, df: DataFrame, path: str, mode: str = "overwrite", **options):
        """
        Write DataFrame to CSV.

        Args:
            df: DataFrame to write
            path: Output path
            mode: Write mode (overwrite, append, ignore, error)
            **options: Additional options
        """
        logger.info(f"💾 Writing {df.count()} rows to CSV: {path}")

        try:
            df.write.csv(path, mode=mode, header=True, **options)
            logger.info(f"✅ Successfully wrote CSV to {path}")
        except Exception as e:
            logger.error(f"❌ Failed to write CSV: {str(e)}")
            raise

    def write_parquet(
        self, df: DataFrame, path: str, mode: str = "overwrite", **options
    ):
        """
        Write DataFrame to Parquet.

        Args:
            df: DataFrame to write
            path: Output path
            mode: Write mode
            **options: Additional options
        """
        logger.info(f"💾 Writing {df.count()} rows to Parquet: {path}")

        try:
            df.write.parquet(path, mode=mode, **options)
            logger.info(f"✅ Successfully wrote Parquet to {path}")
        except Exception as e:
            logger.error(f"❌ Failed to write Parquet: {str(e)}")
            raise

    def write_delta(
        self,
        df: DataFrame,
        path: str,
        mode: str = "overwrite",
        partition_cols: Optional[list] = None,
        **options,
    ):
        """
        Write DataFrame to Delta Lake.

        Args:
            df: DataFrame to write
            path: Output path
            mode: Write mode
            partition_cols: Columns to partition by
            **options: Additional options
        """
        logger.info(f"💾 Writing {df.count()} rows to Delta Lake: {path}")

        try:
            writer = df.write.format("delta").mode(mode)

            if partition_cols:
                writer = writer.partitionBy(partition_cols)

            writer.save(path, **options)
            logger.info(f"✅ Successfully wrote Delta table to {path}")
        except Exception as e:
            logger.error(f"❌ Failed to write Delta table: {str(e)}")
            raise
