"""
Real Data Loader - Downloads and prepares Kaggle datasets.
Currently uses Online Retail II dataset for demo.
"""

import os
import csv
from pathlib import Path
from typing import Optional
import logging

logger = logging.getLogger(__name__)


class RealDatasetLoader:
    """Load real-world datasets for the Feature Store."""

    @staticmethod
    def create_sample_ecommerce_data(output_path: str, num_records: int = 1000):
        """
        Create a realistic e-commerce dataset similar to Online Retail dataset.

        This simulates real transaction data with:
        - Multiple customers with varying purchase patterns
        - Different product categories
        - Time-series transactions
        - Real-world patterns (repeat customers, seasonal variation)

        Args:
            output_path: Path to save CSV file
            num_records: Number of transaction records to generate
        """
        import random
        from datetime import datetime, timedelta

        os.makedirs(os.path.dirname(output_path), exist_ok=True)

        # Generate realistic data
        customers = [f"CUST_{i:05d}" for i in range(100)]
        products = {
            "PROD_001": ("Electronics", 45.99),
            "PROD_002": ("Electronics", 89.99),
            "PROD_003": ("Clothing", 25.50),
            "PROD_004": ("Clothing", 35.99),
            "PROD_005": ("Home", 15.99),
            "PROD_006": ("Home", 55.00),
            "PROD_007": ("Books", 12.99),
            "PROD_008": ("Electronics", 120.00),
            "PROD_009": ("Sports", 45.00),
            "PROD_010": ("Sports", 75.00),
        }

        base_date = datetime(2025, 1, 1)
        transactions = []

        for i in range(num_records):
            customer = random.choice(customers)
            product_id = random.choice(list(products.keys()))
            category, base_price = products[product_id]

            # Add some price variation
            price = base_price * random.uniform(0.8, 1.2)
            quantity = random.randint(1, 10)

            # Add time dimension
            days_offset = random.randint(0, 365)
            transaction_date = base_date + timedelta(days=days_offset)

            transactions.append(
                {
                    "transaction_id": f"TXN_{i:06d}",
                    "customer_id": customer,
                    "product_id": product_id,
                    "category": category,
                    "quantity": quantity,
                    "unit_price": round(price, 2),
                    "total_amount": round(price * quantity, 2),
                    "transaction_date": transaction_date.strftime("%Y-%m-%d"),
                    "day_of_week": transaction_date.strftime("%A"),
                    "month": transaction_date.strftime("%Y-%m"),
                }
            )

        # Write to CSV
        with open(output_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=transactions[0].keys())
            writer.writeheader()
            writer.writerows(transactions)

        logger.info(f"✅ Created {num_records} transaction records at {output_path}")
        return output_path

    @staticmethod
    def load_kaggle_online_retail(
        output_path: str, api_key_path: Optional[str] = None
    ) -> str:
        """
        Download Online Retail II dataset from Kaggle.

        Requires:
        - kaggle library: pip install kaggle
        - Kaggle API key configured at ~/.kaggle/kaggle.json

        Args:
            output_path: Path to save dataset
            api_key_path: Optional path to Kaggle API key

        Returns:
            Path to downloaded dataset
        """
        try:
            import kaggle

            logger.info("📥 Downloading Online Retail II dataset from Kaggle...")

            # Set API key if provided
            if api_key_path:
                os.environ["KAGGLE_CONFIG_DIR"] = api_key_path

            # Download dataset
            output_dir = os.path.dirname(output_path)
            os.makedirs(output_dir, exist_ok=True)

            kaggle.api.dataset_download_files(
                "mathchi/online-retail-ii-uci", path=output_dir, unzip=True
            )

            logger.info(f"✅ Dataset downloaded to {output_dir}")
            return output_dir

        except ImportError:
            logger.error("⚠️ kaggle library not installed. Using sample data instead.")
            logger.info("   Install with: pip install kaggle")
            return None
        except Exception as e:
            logger.error(f"⚠️ Could not download Kaggle dataset: {str(e)}")
            logger.info("   Using sample data instead.")
            return None

    @staticmethod
    def ensure_real_data(config_path: str = "config/config.yaml") -> str:
        """
        Ensure real data is available. Create sample if Kaggle download fails.

        Args:
            config_path: Path to configuration file

        Returns:
            Path to data directory
        """
        from src.utils import ConfigLoader

        config = ConfigLoader(config_path)
        data_paths = config.get_data_paths()
        raw_path = data_paths.get("raw_path")

        os.makedirs(raw_path, exist_ok=True)

        # Try to load from Kaggle first
        kaggle_path = RealDatasetLoader.load_kaggle_online_retail(
            os.path.join(raw_path, "online_retail.csv")
        )

        if kaggle_path:
            logger.info(f"✅ Using real Kaggle data from {kaggle_path}")
            return kaggle_path

        # Fall back to sample data
        logger.info("📊 Creating sample e-commerce data...")
        sample_path = os.path.join(raw_path, "sample_transactions.csv")
        RealDatasetLoader.create_sample_ecommerce_data(sample_path, num_records=5000)

        return sample_path


if __name__ == "__main__":
    # Setup logging
    import sys

    sys.path.insert(0, str(Path(__file__).parent))
    from utils import setup_logger

    logger = setup_logger(__name__, log_level="INFO", log_file="logs/data_loader.log")

    # Create sample data
    output_path = "data/raw/transactions.csv"
    RealDatasetLoader.create_sample_ecommerce_data(output_path, num_records=5000)

    logger.info("✅ Sample data created successfully!")
