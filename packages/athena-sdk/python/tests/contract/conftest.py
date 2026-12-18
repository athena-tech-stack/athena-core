"""Contract test fixtures for SDK blocks.

Provides fixtures that record block outputs (events, artifacts) for verification
without making actual HTTP calls to the server.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

import pytest
import pytest_asyncio

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from athena import BlockContext


@dataclass
class EmittedEvent:
    """Record of an emitted event."""

    event_type: str
    event_name: str | None
    payload: dict[str, Any]


@dataclass
class RegisteredArtifact:
    """Record of a registered artifact."""

    artifact_id: UUID
    name: str
    content_hash: str
    size_bytes: int
    tags: list[str]
    metadata: dict[str, Any]
    local_path: Path | None


@dataclass
class ContractTestRecorder:
    """Records all observable outputs from block execution.

    Use this to verify that blocks comply with their contracts:
    - Emitting required metrics/progress events
    - Registering expected artifacts
    - Returning expected outputs
    """

    events: list[EmittedEvent] = field(default_factory=list)
    artifacts: list[RegisteredArtifact] = field(default_factory=list)

    def record_event(
        self, event_type: str, event_name: str | None, payload: dict[str, Any]
    ) -> None:
        """Record an event emission."""
        self.events.append(EmittedEvent(event_type, event_name, payload))

    def record_artifact(
        self,
        artifact_id: UUID,
        name: str,
        content_hash: str,
        size_bytes: int,
        tags: list[str],
        metadata: dict[str, Any],
        local_path: Path | None = None,
    ) -> None:
        """Record an artifact registration."""
        self.artifacts.append(
            RegisteredArtifact(
                artifact_id,
                name,
                content_hash,
                size_bytes,
                tags,
                metadata,
                local_path,
            )
        )

    # ==========================================================================
    # Assertion helpers
    # ==========================================================================

    def assert_event_emitted(
        self, event_type: str, event_name: str | None = None, **payload_match: Any
    ) -> EmittedEvent:
        """Assert an event was emitted and return it.

        Args:
            event_type: Type of event (e.g., "metric", "progress")
            event_name: Optional name to match (e.g., metric name)
            **payload_match: Key-value pairs that must be in the payload

        Returns:
            The matching event

        Raises:
            AssertionError: If no matching event found
        """
        for event in self.events:
            if event.event_type != event_type:
                continue
            if event_name is not None and event.event_name != event_name:
                continue
            if all(event.payload.get(k) == v for k, v in payload_match.items()):
                return event

        raise AssertionError(
            f"No event found matching type={event_type!r}, name={event_name!r}, "
            f"payload={payload_match}.\nEmitted events: {self.events}"
        )

    def assert_artifact_registered(
        self, name: str | None = None, **metadata_match: Any
    ) -> RegisteredArtifact:
        """Assert an artifact was registered and return it.

        Args:
            name: Optional name to match
            **metadata_match: Key-value pairs that must be in metadata

        Returns:
            The matching artifact

        Raises:
            AssertionError: If no matching artifact found
        """
        for artifact in self.artifacts:
            if name is not None and artifact.name != name:
                continue
            if all(artifact.metadata.get(k) == v for k, v in metadata_match.items()):
                return artifact

        raise AssertionError(
            f"No artifact found matching name={name!r}, "
            f"metadata={metadata_match}.\nRegistered artifacts: {self.artifacts}"
        )

    def assert_metric_emitted(self, name: str, value: float | None = None) -> EmittedEvent:
        """Assert a metric was emitted.

        Args:
            name: Metric name to find
            value: Optional value to verify

        Returns:
            The matching metric event
        """
        event = self.assert_event_emitted("metric", name)
        if value is not None:
            actual = event.payload.get("value")
            assert actual == value, f"Metric {name!r} has value {actual}, expected {value}"
        return event

    def assert_progress_emitted(self, current: int, total: int) -> EmittedEvent:
        """Assert progress was emitted with specific values."""
        return self.assert_event_emitted("progress", None, current=current, total=total)

    def get_metrics(self, name: str) -> list[EmittedEvent]:
        """Get all metric events with the given name."""
        return [e for e in self.events if e.event_type == "metric" and e.event_name == name]


@pytest.fixture
def contract_recorder() -> ContractTestRecorder:
    """Create a fresh contract test recorder."""
    return ContractTestRecorder()


@pytest_asyncio.fixture(loop_scope="function")
async def contract_context(
    contract_recorder: ContractTestRecorder,
    tmp_path: Path,  # noqa: ARG001
) -> AsyncGenerator[BlockContext, None]:
    """Create a BlockContext backed by a typed event-recording worker."""
    from athena import BlockContext

    class RecorderWorker:
        async def publish_event(self, **event: Any) -> None:
            metric = event.get("metric")
            if metric is not None:
                payload: dict[str, Any] = {"value": metric.value}
                if metric.HasField("step"):
                    payload["step"] = metric.step
                contract_recorder.record_event("metric", metric.name, payload)
                return

            progress = event.get("progress")
            if progress is not None:
                payload = {
                    "current": progress.completed,
                    "total": progress.total,
                }
                if progress.HasField("message"):
                    payload["message"] = progress.message
                contract_recorder.record_event("progress", None, payload)
                return

            log = event.get("log")
            if log is not None:
                contract_recorder.record_event(
                    "log",
                    log.target if log.HasField("target") else None,
                    {"level": log.level, "message": log.message},
                )
                return
            raise AssertionError("typed event omitted its payload")

    ctx = BlockContext(
        run_id=uuid4(),
        node_id="test_step",
        lab_id=uuid4(),
        config={"test": True},
        worker=RecorderWorker(),  # type: ignore[arg-type]
        task_id="contract-task",
    )

    yield ctx

    await ctx.close()
