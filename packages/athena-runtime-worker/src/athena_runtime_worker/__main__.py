"""Entrypoint: ``python -m athena_runtime_worker``."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import signal
import sys
from datetime import UTC, datetime
from typing import TextIO

from .worker import RuntimeWorker, WorkerConfig

_SEVERITY_BY_LEVEL: dict[int, str] = {
    logging.DEBUG: "DEBUG",
    logging.INFO: "INFO",
    logging.WARNING: "WARNING",
    logging.ERROR: "ERROR",
    logging.CRITICAL: "CRITICAL",
}


class StructuredJsonFormatter(logging.Formatter):
    """Emit one GCP-compatible JSON log object per record."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, object] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "severity": _SEVERITY_BY_LEVEL.get(record.levelno, record.levelname.upper()),
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        if record.stack_info:
            payload["stack_info"] = self.formatStack(record.stack_info)
        return json.dumps(payload, default=str)


def configure_logging(
    *,
    stream: TextIO | None = None,
    environment: str | None = None,
) -> None:
    """Configure root logging with explicit structured severity outside development."""
    resolved_env = (
        (environment if environment is not None else os.environ.get("ENVIRONMENT", ""))
        .strip()
        .lower()
    )
    handler = logging.StreamHandler(stream if stream is not None else sys.stdout)
    if resolved_env == "development":
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    else:
        handler.setFormatter(StructuredJsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)


async def _run() -> None:
    config = WorkerConfig.from_env()
    worker = RuntimeWorker(config)
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        # Not all platforms (notably Windows) support signal handlers.
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)

    logging.getLogger("athena_runtime_worker").info(
        "starting runtime worker; gateway=%s worker_id=%s",
        config.control_api_url,
        config.worker_id,
    )
    await worker.run(stop_event=stop_event)


def main() -> None:
    configure_logging()
    asyncio.run(_run())


if __name__ == "__main__":
    main()
