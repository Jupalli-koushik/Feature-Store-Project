"""
Main Orchestrator - Coordinates all Feature Store pipelines.
Manages dependencies, error recovery, and end-to-end execution.
"""

import sys
from pathlib import Path

# Add src to path for imports
sys.path.insert(0, str(Path(__file__).parent))

import time
from datetime import datetime

from utils import setup_logger, ConfigLoader, PipelineMetrics

# Import pipeline modules
from pipelines import (
    bronze_ingest,
    silver_features,
    gold_analytics,
    time_travel_demo,
)

# Setup logger
logger = setup_logger(__name__, log_level="INFO", log_file="logs/orchestrator.log")


class PipelineOrchestrator:
    """Orchestrate Feature Store pipeline execution."""

    def __init__(self, config: ConfigLoader):
        """
        Initialize orchestrator.

        Args:
            config: Configuration loader
        """
        self.config = config
        self.metadata_path = config.get_data_paths().get(
            "metadata_path", "data/metadata"
        )
        self.metrics = PipelineMetrics(self.metadata_path)
        self.execution_log: list = []

    def run_full_pipeline(
        self, include_time_travel: bool = False, include_gold: bool = True
    ):
        """
        Execute the full Feature Store pipeline.

        Args:
            include_time_travel: Whether to run time travel demo
            include_gold: Whether to create gold layer

        Returns:
            Boolean indicating overall success
        """
        logger.info("=" * 80)
        logger.info(
            "🚀 FEATURE STORE ORCHESTRATOR - FULL PIPELINE EXECUTION"
        )
        logger.info(
            f"   Start Time: "
            f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        )
        logger.info(f"   Include Time Travel: {include_time_travel}")
        logger.info(f"   Include Gold Layer: {include_gold}")
        logger.info("=" * 80)

        try:
            # Pipeline sequence
            pipelines = [
                ("Bronze Layer Ingestion", bronze_ingest.ingest_bronze_layer),
                ("Silver Layer Transformation", silver_features.transform_to_silver),
            ]

            if include_gold:
                pipelines.append(
                    (
                        "Gold Layer Creation",
                        gold_analytics.create_gold_layer,
                    )
                )

            if include_time_travel:
                pipelines.append(
                    (
                        "Time Travel Demo",
                        time_travel_demo.demonstrate_time_travel,
                    )
                )

            # Execute pipelines in sequence
            overall_success = True
            for idx, (pipeline_name, pipeline_func) in enumerate(pipelines, 1):
                logger.info(f"\n{'=' * 80}")
                logger.info(f"Step {idx}/{len(pipelines)}: {pipeline_name}")
                logger.info("=" * 80)

                start_time = time.time()

                try:
                    success = pipeline_func(self.config)
                    elapsed = time.time() - start_time

                    status = "✅ SUCCESS" if success else "❌ FAILED"
                    self.execution_log.append(
                        {
                            "pipeline": pipeline_name,
                            "status": "SUCCESS" if success else "FAILED",
                            "duration_seconds": elapsed,
                        }
                    )

                    logger.info(f"{status} ({elapsed:.2f}s)")

                    if not success:
                        overall_success = False
                        logger.warning(
                            f"⚠️ Pipeline '{pipeline_name}' "
                            f"failed. Continuing..."
                        )

                except Exception as e:
                    elapsed = time.time() - start_time
                    logger.error(
                        f"❌ FAILED ({elapsed:.2f}s): {str(e)}",
                        exc_info=True,
                    )
                    overall_success = False
                    self.execution_log.append(
                        {
                            "pipeline": pipeline_name,
                            "status": "FAILED",
                            "duration_seconds": elapsed,
                            "error": str(e),
                        }
                    )

            # Print summary
            self._print_execution_summary(overall_success)

            return overall_success

        except Exception as e:
            logger.error(f"❌ Orchestrator failed: {str(e)}", exc_info=True)
            return False

    def _print_execution_summary(self, overall_success: bool):
        """Print execution summary report."""
        logger.info("\n" + "=" * 80)
        logger.info("📊 EXECUTION SUMMARY")
        logger.info("=" * 80)

        for log_entry in self.execution_log:
            status_icon = "✅" if log_entry["status"] == "SUCCESS" else "❌"
            duration = log_entry.get("duration_seconds", 0)
            logger.info(
                f"{status_icon} {log_entry['pipeline']}: "
                f"{log_entry['status']} ({duration:.2f}s)"
            )

        total_duration = sum(
            entry.get("duration_seconds", 0) for entry in self.execution_log
        )
        success_count = sum(
            1 for entry in self.execution_log if entry["status"] == "SUCCESS"
        )
        total_count = len(self.execution_log)

        logger.info(f"\nTotal Duration: {total_duration:.2f}s")
        logger.info(f"Successful Pipelines: {success_count}/{total_count}")

        if overall_success:
            logger.info("\n🎉 ALL PIPELINES COMPLETED SUCCESSFULLY!")
        else:
            logger.warning("\n⚠️ SOME PIPELINES FAILED. REVIEW LOGS ABOVE.")

        logger.info("=" * 80)


def main():
    """Main entry point."""
    try:
        # Load configuration
        logger.info("🔧 Loading configuration...")
        config = ConfigLoader("config/config.yaml")
        logger.info(f"   Project: {config.get('project_name')}")
        logger.info(f"   Version: {config.get('version')}")

        # Create orchestrator
        orchestrator = PipelineOrchestrator(config)

        # Run full pipeline
        success = orchestrator.run_full_pipeline(
            include_time_travel=True, include_gold=True
        )

        if success:
            logger.info("✅ Orchestrator completed successfully!")
            sys.exit(0)
        else:
            logger.warning("⚠️ Orchestrator completed with errors")
            sys.exit(1)

    except Exception as e:
        logger.error(f"❌ Fatal error: {str(e)}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
