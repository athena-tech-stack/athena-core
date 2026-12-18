"""Test configuration for buildathena-sdk."""

import pytest


@pytest.fixture
def mock_server_url() -> str:
    """Mock server URL for testing."""
    return "http://test-server:8000"


@pytest.fixture
def mock_auth_token() -> str:
    """Mock auth token for testing."""
    return "test-token-12345"
