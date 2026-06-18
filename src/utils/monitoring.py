"""
Monitoring and metrics tracking for the Feature Store pipeline.
Records execution metrics and data lineage.
"""

from datetime import datetime
from typing import Dict, Any, List, Optional
from pyspark.sql import SparkSession
import json
import os
import logging


logger = logging.getLogger(__name__)


class PipelineMetrics:
    """Track and store pipeline execution metrics."""

    def __init__(self, metadata_path: str = "data/metadata"):
        self.metadata_path = metadata_path
        os.makedirs(metadata_path, exist_ok=True)
        self.metrics: Dict[str, Any] = {}

    def record_operation(
        self,
        operation_name: str,
        source_table: str,
        target_table: str,
        row_count: int,
        duration_seconds: float,
        status: str = "SUCCESS",
    ):
        """
        Record a pipeline operation for lineage tracking.

        Args:
            operation_name: Name of the operation
            source_table: Source data table
            target_table: Target data table
            row_count: Number of rows processed
            duration_seconds: Duration of operation in seconds
            status: Operation status (SUCCESS, FAILED, PARTIAL)
        """
        operation_record = {
            "timestamp": datetime.now().isoformat(),
            "operation": operation_name,
            "source": source_table,
            "target": target_table,
            "rows_processed": row_count,
            "duration_seconds": round(duration_seconds, 2),
            "status": status,
        }

        self.metrics[
            f"{operation_name}_{datetime.now().timestamp()}"
        ] = operation_record
        logger.info(
            f"📊 Recorded operation: {operation_name} ({row_count} rows in {duration_seconds:.2f}s)"
        )

    def get_lineage(self) -> List[Dict[str, Any]]:
        """Get complete data lineage."""
        return list(self.metrics.values())

    def save_metrics(self, filename: str = "pipeline_metrics.json"):
        """
        Save metrics to JSON file.

        Args:
            filename: Output filename
        """
        filepath = os.path.join(self.metadata_path, filename)
        with open(filepath, "w") as f:
            json.dump(self.metrics, f, indent=2, default=str)
        logger.info(f"✅ Metrics saved to {filepath}")


class DataQualityMetrics:
    """Track data quality metrics across transformations."""

    def __init__(self, metadata_path: str = "data/metadata"):
        self.metadata_path = metadata_path
        os.makedirs(metadata_path, exist_ok=True)
        self.quality_checks: List[Dict[str, Any]] = []

    def record_quality_check(
        self,
        check_name: str,
        table_name: str,
        rows_passed: int,
        rows_failed: int,
        check_details: Optional[Dict[str, Any]] = None,
    ):
        """
        Record a data quality check result.

        Args:
            check_name: Name of the quality check
            table_name: Table being checked
            rows_passed: Number of rows passing the check
            rows_failed: Number of rows failing the check
            check_details: Additional check details
        """
        check_record = {
            "timestamp": datetime.now().isoformat(),
            "check_name": check_name,
            "table": table_name,
            "rows_passed": rows_passed,
            "rows_failed": rows_failed,
            "pass_rate": round(rows_passed / (rows_passed + rows_failed) * 100, 2)
            if (rows_passed + rows_failed) > 0
            else 0,
            "details": check_details or {},
        }

        self.quality_checks.append(check_record)
        logger.info(
            f"📈 Quality check '{check_name}': {rows_passed} passed, "
            f"{rows_failed} failed (Pass Rate: {check_record['pass_rate']}%)"
        )

    def get_quality_report(self) -> List[Dict[str, Any]]:
        """Get all quality check results."""
        return self.quality_checks

    def save_quality_report(self, filename: str = "data_quality_report.json"):
        """
        Save quality report to JSON file.

        Args:
            filename: Output filename
        """
        filepath = os.path.join(self.metadata_path, filename)
        with open(filepath, "w") as f:
            json.dump(self.quality_checks, f, indent=2, default=str)
        logger.info(f"✅ Quality report saved to {filepath}")


def create_metadata_table(spark: SparkSession, metadata_path: str) -> None:
    """
    Create metadata tracking table in Delta Lake.

    Args:
        spark: SparkSession
        metadata_path: Path to store metadata
    """
    from pyspark.sql.types import (
        StructType,
        StructField,
        StringType,
        LongType,
        DoubleType,
    )

    schema = StructType(
        [
            StructField("timestamp", StringType(), False),
            StructField("operation", StringType(), False),
            StructField("source_table", StringType(), True),
            StructField("target_table", StringType(), False),
            StructField("rows_processed", LongType(), False),
            StructField("duration_seconds", DoubleType(), False),
            StructField("status", StringType(), False),
        ]
    )

    empty_df = spark.createDataFrame([], schema)
    empty_df.write.format("delta").mode("overwrite").save(
        f"{metadata_path}/pipeline_execution_log"
    )
    logger.info(f"✅ Metadata table created at {metadata_path}/pipeline_execution_log")
