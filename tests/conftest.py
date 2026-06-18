"""Test configuration and fixtures"""

import pytest
import os
from pathlib import Path


@pytest.fixture(scope="session", autouse=True)
def setup_test_environment():
    """Setup test environment."""
    # Ensure logs directory exists
    log_dir = Path("logs")
    log_dir.mkdir(exist_ok=True)

    # Set test mode environment variable
    os.environ["FEATURE_STORE_TEST_MODE"] = "true"

    yield

    # Cleanup
    os.environ.pop("FEATURE_STORE_TEST_MODE", None)


def pytest_configure(config):
    """Configure pytest."""
    config.addinivalue_line(
        "markers", "slow: marks tests as slow (deselect with '-m \"not slow\"')"
    )
