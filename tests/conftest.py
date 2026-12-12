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


def pytest_collection_modifyitems(config, items):
    if config.getoption("--run-integration"):
        return

    skip = pytest.mark.skip(reason="Requires --run-integration")
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip)
