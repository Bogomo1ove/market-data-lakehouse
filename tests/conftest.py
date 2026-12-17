import os

import pytest

# Unit tests mock HTTP calls and do not require a real Twelve Data key.
os.environ.setdefault("API_KEY", "unit-test-key")


def pytest_addoption(parser):
    parser.addoption(
        "--run-integration",
        action="store_true",
        default=False,
        help="Run integration tests against the configured SeaweedFS instance",
    )
    parser.addoption(
        "--run-kafka",
        action="store_true",
        default=False,
        help="Include the Kafka integration test when the broker is running",
    )


def pytest_collection_modifyitems(config, items):
    for item in items:
        if "integration" in item.keywords and not config.getoption("--run-integration"):
            item.add_marker(pytest.mark.skip(reason="Requires --run-integration"))
        elif "kafka" in item.keywords and not config.getoption("--run-kafka"):
            item.add_marker(pytest.mark.skip(reason="Requires --run-kafka"))
