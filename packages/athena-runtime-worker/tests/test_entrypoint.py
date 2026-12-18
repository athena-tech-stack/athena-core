"""Tests for the process entrypoint wiring."""

from __future__ import annotations

import asyncio
import io
import json
import logging
import signal

from athena_runtime_worker import __main__ as entrypoint


async def test_run_builds_worker_registers_signals_and_serves(monkeypatch) -> None:
    observed: dict[str, object] = {}

    class FakeConfig:
        control_api_url = "127.0.0.1:50061"
        worker_id = "worker-test"

        @classmethod
        def from_env(cls):
            observed["configured"] = True
            return cls()

    class FakeWorker:
        def __init__(self, received_config):
            assert isinstance(received_config, FakeConfig)

        async def run(self, *, stop_event: asyncio.Event):
            observed["stop_event"] = stop_event

    class FakeLoop:
        def add_signal_handler(self, sig, callback):
            observed.setdefault("signals", []).append(sig)
            assert callable(callback)

    monkeypatch.setattr(entrypoint, "WorkerConfig", FakeConfig)
    monkeypatch.setattr(entrypoint, "RuntimeWorker", FakeWorker)
    monkeypatch.setattr(entrypoint.asyncio, "get_running_loop", lambda: FakeLoop())
    logger = logging.getLogger("athena_runtime_worker")
    monkeypatch.setattr(logger, "info", lambda *args: observed.setdefault("logged", True))

    await entrypoint._run()

    assert observed["configured"] is True
    assert observed["signals"] == [signal.SIGINT, signal.SIGTERM]
    assert observed["logged"] is True
    assert isinstance(observed["stop_event"], asyncio.Event)


def test_main_configures_logging_and_runs_worker(monkeypatch) -> None:
    observed: dict[str, object] = {}

    async def fake_run() -> None:
        observed["ran"] = True

    def fake_configure_logging() -> None:
        observed["configured_logging"] = True

    monkeypatch.setattr(entrypoint, "_run", fake_run)
    monkeypatch.setattr(entrypoint, "configure_logging", fake_configure_logging)

    entrypoint.main()

    assert observed["ran"] is True
    assert observed["configured_logging"] is True


def test_configure_logging_emits_structured_json_with_severity_and_exception() -> None:
    stream = io.StringIO()
    entrypoint.configure_logging(stream=stream, environment="production")
    logger = logging.getLogger("athena_runtime_worker.test")

    logger.info("worker started %s", "w-1")
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        logger.exception("turn failed")

    lines = [json.loads(line) for line in stream.getvalue().splitlines()]
    assert len(lines) == 2

    info_record, error_record = lines
    assert info_record["severity"] == "INFO"
    assert info_record["logger"] == "athena_runtime_worker.test"
    assert info_record["message"] == "worker started w-1"
    assert "timestamp" in info_record
    assert "exception" not in info_record

    assert error_record["severity"] == "ERROR"
    assert error_record["message"] == "turn failed"
    assert "RuntimeError: boom" in error_record["exception"]


def test_configure_logging_uses_console_format_in_development() -> None:
    stream = io.StringIO()
    entrypoint.configure_logging(stream=stream, environment="development")
    logging.getLogger("athena_runtime_worker.dev").info("hello dev")

    output = stream.getvalue().strip()
    assert "INFO" in output
    assert "hello dev" in output
    assert not output.startswith("{")
