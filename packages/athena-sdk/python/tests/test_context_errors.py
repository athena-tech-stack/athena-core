from __future__ import annotations

import logging
from typing import Any

import pytest

from athena._failure import FailureError, failure_value
from athena.context import BlockContext


class _FailingWorker:
    reconnect_grace_seconds = 0

    async def publish_event(self, **_kwargs: Any) -> None:
        raise RuntimeError("event transport failed")


@pytest.mark.parametrize("event", ["metric", "progress", "log"])
@pytest.mark.asyncio
async def test_server_validation_errors_are_never_best_effort(event: str) -> None:
    rejection = FailureError(
        failure_value(
            kind="invalid_argument",
            code="invalid_event",
            message="invalid telemetry",
            retryable=False,
            certainty="known",
        )
    )

    class RejectingWorker:
        async def publish_event(self, **_kwargs: Any) -> None:
            raise rejection

    context = BlockContext(worker=RejectingWorker(), task_id="task-a")  # type: ignore[arg-type]
    try:
        with pytest.raises(ValueError, match="invalid telemetry") as caught:
            if event == "metric":
                await context.emit_metric("loss", float("nan"))
            elif event == "progress":
                await context.emit_progress(2, 1)
            else:
                await context.emit_log(" ")
        assert caught.value.__cause__ is rejection
        assert context._consecutive_event_failures == 0
    finally:
        await context.close()


@pytest.mark.asyncio
async def test_event_failure_is_best_effort_by_default(
    caplog: pytest.LogCaptureFixture,
) -> None:
    context = BlockContext(
        worker=_FailingWorker(),  # type: ignore[arg-type]
        task_id="task-a",
    )
    try:
        with caplog.at_level(logging.ERROR, logger="athena.context"):
            for _ in range(3):
                await context.emit_log("best effort")
        errors = [record.message for record in caplog.records if record.levelno == logging.ERROR]
        assert len(errors) == 2
        assert "1 consecutive events" in errors[0]
        assert "2 consecutive events" in errors[1]
        assert all("task-a" in message for message in errors)
    finally:
        await context.close()


@pytest.mark.asyncio
async def test_event_failure_can_be_strict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ATHENA_FAIL_ON_EVENT_ERROR", "true")
    context = BlockContext(
        worker=_FailingWorker(),  # type: ignore[arg-type]
        task_id="task-a",
    )
    try:
        with pytest.raises(RuntimeError, match="event transport failed"):
            await context.emit_log("strict")
    finally:
        await context.close()


@pytest.mark.parametrize("value", ["1", True])
@pytest.mark.asyncio
async def test_metric_rejects_values_that_would_lose_their_type(value: Any) -> None:
    context = BlockContext(
        worker=_FailingWorker(),  # type: ignore[arg-type]
        task_id="task-a",
    )
    try:
        with pytest.raises((TypeError, ValueError)):
            await context.emit_metric("loss", value)
    finally:
        await context.close()
