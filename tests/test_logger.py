import logging

from app.common.logger import setup_logging


def test_logging_message(caplog):

    setup_logging()

    logger = logging.getLogger("test_logger")

    with caplog.at_level(logging.INFO):
        logger.info("Тестовое сообщение")

    assert "Тестовое сообщение" in caplog.text


def test_json_logging_outputs_one_object_per_line():
    import json
    import subprocess
    import sys

    code = r"""
import logging
from app.common.logger import log_event, setup_logging
setup_logging(json_logs=True)
logger = logging.getLogger("cli")
logger.info("first\nsecond")
log_event(logger, "pipeline_started", symbols=["AAPL"])
"""
    stdout = subprocess.check_output([sys.executable, "-c", code], text=True)
    ordinary, structured = map(json.loads, stdout.splitlines())
    assert ordinary["message"] == "first\nsecond"
    assert structured["event"] == "pipeline_started"
    assert structured["symbols"] == ["AAPL"]
