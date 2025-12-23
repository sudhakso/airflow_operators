"""
Pytest configuration and fixtures.
"""

import pytest
import sys
from pathlib import Path

# Add project root to path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))


@pytest.fixture(scope="session")
def test_data_dir():
    """Return path to test data directory."""
    return Path(__file__).parent / 'fixtures'


@pytest.fixture(autouse=True)
def reset_imports():
    """Reset imports before each test."""
    # This can be used to clear any module-level state
    yield
    # Cleanup if needed

