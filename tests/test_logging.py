from __future__ import annotations

import json
import logging

import pytest
import structlog

from app.core.logging import configure_logging, get_logger


@pytest.fixture(autouse=True)
def restore_logging(monkeypatch):
    # fileConfig из alembic в этом же процессе отключает уже созданные логгеры
    for logger in logging.Logger.manager.loggerDict.values():
        if isinstance(logger, logging.Logger):
            monkeypatch.setattr(logger, "disabled", False)
    root = logging.getLogger()
    handlers, level, config = root.handlers[:], root.level, structlog.get_config()
    yield
    root.handlers[:] = handlers
    root.setLevel(level)
    structlog.configure(**config)


def test_json_record_carries_event_fields_and_context(capsys):
    configure_logging("INFO", json_output=True)
    with structlog.contextvars.bound_contextvars(payment_id="p-1"):
        get_logger("app.test").info("payment.done", outcome="succeeded")

    record = json.loads(capsys.readouterr().out)
    assert record["event"] == "payment.done"
    assert record["level"] == "info"
    assert record["payment_id"] == "p-1"
    assert record["outcome"] == "succeeded"
    assert "timestamp" in record


def test_library_records_keep_extra_fields_and_traceback(capsys):
    configure_logging("INFO", json_output=True)
    try:
        raise RuntimeError("соединение потеряно")
    except RuntimeError:
        logging.getLogger("app.broker").exception("сбой", extra={"queue": "payments.new"})

    record = json.loads(capsys.readouterr().out)
    assert record["event"] == "сбой"
    assert record["queue"] == "payments.new"
    assert "RuntimeError: соединение потеряно" in record["exception"]


@pytest.mark.parametrize("name", ["uvicorn.error", "uvicorn.access", "faststream"])
def test_server_loggers_lose_their_own_format(capsys, name):
    logging.getLogger("uvicorn").addHandler(logging.StreamHandler())
    logging.getLogger(name).addHandler(logging.NullHandler())
    configure_logging("INFO", json_output=True)
    logging.getLogger(name).warning("started")

    captured = capsys.readouterr()
    assert json.loads(captured.out)["event"] == "started"
    assert captured.err == ""


def test_level_filters_both_own_and_library_records(capsys):
    configure_logging("WARNING", json_output=True)
    get_logger("app.test").info("own")
    logging.getLogger("library").info("foreign")
    assert capsys.readouterr().out == ""


def test_console_output_is_plain_text(capsys):
    configure_logging("INFO", json_output=False)
    get_logger("app.test").info("api.started")
    out = capsys.readouterr().out
    assert "api.started" in out
    with pytest.raises(json.JSONDecodeError):
        json.loads(out)
