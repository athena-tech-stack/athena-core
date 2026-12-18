"""Transport-independent workflow Run resources for block orchestration.

The concrete Protobuf adapter is intentionally outside this module.
Runtime bindings inject one private transport protocol; author code sees only
``Workflow.run()``, :class:`Run`, and :class:`RunManager`.
"""

from __future__ import annotations

import asyncio
import json
import math
import numbers
from collections.abc import AsyncIterator, Awaitable, Generator, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from types import MappingProxyType
from typing import Any, TypeAlias
from uuid import UUID, uuid4

from pydantic import BaseModel

from athena._failure import FailureError, failure_value
from athena._proto.run.v1 import profile_pb2 as profile_pb
from athena._replay_identity import mutation_key
from athena._run_protocol import _RunTransport
from athena._run_validation import (
    _normalize_node_ids,
    _prepare_standalone_inputs,
    _require_canonical_text,
    _require_nonempty,
    _require_review_ids,
    _uuid,
)
from athena._value_tree import OutputReference
from athena.gate_types import GateDefinition, GateSpec, serialize_review_input
from athena.policy_types import message_argument
from athena.run_events import (
    Gate,
    GateFiringList,
    GateList,
    RunEventOrder,
    RunEventPage,
    RunEventType,
    RunEventUpdate,
    RunEventWatchStart,
)
from athena.run_profiles import (
    DEFAULT_RUN_PROFILE,
    DefaultRunProfile,
    RunProfile,
    RunProfileArgument,
    RunProfileSelection,
    RunProfileSelectionKind,
    RunProfileSpec,
    _profile_selection,
)


class RunError(RuntimeError):
    """Base error for independent workflow Run operations."""


class RunContextUnavailable(RunError):
    """Independent launch was attempted without an injected Run manager."""


class RunProtocolError(RunError):
    """The Run transport returned a response that violates the SDK contract."""


@dataclass(frozen=True, slots=True)
class RunFieldViolation:
    """One structured invalid-field detail returned by the Run service."""

    field: str
    description: str


class RunTransportError(RunError, FailureError):
    """A service or transport failure with retry and structured error details."""

    def __init__(
        self,
        message: str,
        *,
        retryable: bool,
        kind: str = "internal",
        certainty: str = "unknown",
        transport_status: str | None = None,
        error_code: str | None = None,
        field_violations: tuple[RunFieldViolation, ...] = (),
    ) -> None:
        FailureError.__init__(
            self,
            failure_value(
                kind=kind,
                certainty=certainty,
                message=message,
                retryable=retryable,
                code=error_code or transport_status or "athena_transport_error",
            ),
        )
        self.transport_status = transport_status
        self.error_code = error_code
        self.field_violations = field_violations


class RunIdempotencyConflict(RunTransportError):
    """An idempotency key was replayed with different launch content."""

    def __init__(
        self,
        message: str,
        *,
        transport_status: str | None = None,
        error_code: str | None = None,
        kind: str = "conflict",
        certainty: str = "known",
        field_violations: tuple[RunFieldViolation, ...] = (),
    ) -> None:
        super().__init__(
            message,
            retryable=False,
            kind=kind,
            certainty=certainty,
            transport_status=transport_status,
            error_code=error_code,
            field_violations=field_violations,
        )


class RunWaitTimeout(RunError):
    """A local wait timed out without changing the durable Run."""

    def __init__(self, run_id: UUID, timeout: float) -> None:
        super().__init__(f"Run '{run_id}' did not become terminal within {timeout:g} seconds")
        self.run_id: UUID = run_id
        self.timeout: float = timeout


class RunDeleted(RunError):
    """A Run disappeared while it was being observed."""

    def __init__(self, run_id: UUID) -> None:
        super().__init__(f"Run '{run_id}' was deleted while it was being observed")
        self.run_id: UUID = run_id


class RunStatus(StrEnum):
    """Canonical durable Run lifecycle states."""

    PREPARING = "preparing"
    CREATED = "created"
    RUNNING = "running"
    PAUSED = "paused"
    KILLING = "killing"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    KILLED = "killed"


@dataclass(frozen=True, slots=True)
class RunOutputRef(OutputReference):
    """Symbolic named Run output, usable in Run or dynamic block inputs.

    Forwarding the reference waits for success without downloading the value.
    Awaiting the reference loads only this named output into Python.
    """

    _run: Run
    output_name: str

    def __post_init__(self) -> None:
        _require_nonempty("Run output name", self.output_name)

    @property
    def run_id(self) -> UUID:
        """Return the producing Run's durable identity."""

        return self._run.id

    def _replay_identity(self) -> tuple[str, ...]:
        return ("run", str(self.run_id), self.output_name)

    async def _resolve_id(self) -> UUID:
        await self._run._wait_for_success(None)
        output_id = await self._run._manager._transport.get_run_output_id(
            self.run_id, self.output_name
        )
        if not isinstance(output_id, UUID):
            raise RunProtocolError("Run transport returned an invalid output ID")
        return output_id

    async def _load(self) -> Any:
        await self._run._wait_for_success(None)
        return await self._run._manager._transport.get_run_output_value(
            self.run_id, self.output_name
        )


@dataclass(frozen=True, slots=True)
class AttachmentWorkflowSource:
    """Requested launch through one exact attachment selection."""

    source_id: str
    selection_version: int

    def __post_init__(self) -> None:
        _require_nonempty("attachment source_id", self.source_id)
        prefix = "attachment:"
        if not self.source_id.startswith(prefix):
            raise ValueError("attachment source_id must have the shape 'attachment:<uuid>'")
        attachment_id = _uuid(
            self.source_id.removeprefix(prefix),
            field_name="attachment source_id",
        )
        if self.source_id != f"{prefix}{attachment_id}":
            raise ValueError("attachment source_id must use the canonical UUID representation")
        if (
            isinstance(self.selection_version, bool)
            or not isinstance(self.selection_version, int)
            or not 1 <= self.selection_version <= 2_147_483_647
        ):
            raise ValueError("attachment selection_version must be a positive i32")


@dataclass(frozen=True, slots=True)
class PublishedBranchWorkflowSource:
    """Requested launch from the lab's published head of a branch."""

    repo_url: str
    branch_name: str

    def __post_init__(self) -> None:
        _require_nonempty("repo_url", self.repo_url)
        _require_nonempty("branch_name", self.branch_name)


@dataclass(frozen=True, slots=True)
class PublishedCommitWorkflowSource:
    """Requested launch from one exact published commit."""

    repo_url: str
    commit_sha: str

    def __post_init__(self) -> None:
        _require_nonempty("repo_url", self.repo_url)
        _require_nonempty("commit_sha", self.commit_sha)


RequestedRunSource: TypeAlias = (
    AttachmentWorkflowSource | PublishedBranchWorkflowSource | PublishedCommitWorkflowSource
)


@dataclass(frozen=True, slots=True)
class PublishedRunLaunchSource:
    """Immutable published-reference provenance stored on a Run."""

    repo_id: str
    repo_url: str
    resolved_commit_sha: str
    requested_branch_name: str | None = None
    requested_commit_sha: str | None = None

    def __post_init__(self) -> None:
        _require_canonical_text("repo_id", self.repo_id)
        _require_nonempty("repo_url", self.repo_url)
        _require_nonempty("resolved_commit_sha", self.resolved_commit_sha)
        if (self.requested_branch_name is None) == (self.requested_commit_sha is None):
            raise ValueError(
                "published Run source must retain exactly one requested branch or commit"
            )
        if self.requested_branch_name is not None:
            _require_nonempty("requested_branch_name", self.requested_branch_name)
        if self.requested_commit_sha is not None:
            _require_nonempty("requested_commit_sha", self.requested_commit_sha)


@dataclass(frozen=True, slots=True)
class AttachmentPreparingRevision:
    """Temporary attachment revision while Publish-and-Run finalizes."""

    observed_head_sha: str
    is_dirty: bool

    def __post_init__(self) -> None:
        _require_nonempty("observed_head_sha", self.observed_head_sha)
        if not isinstance(self.is_dirty, bool):
            raise TypeError("is_dirty must be a boolean")


@dataclass(frozen=True, slots=True)
class AttachmentPublishedRevision:
    """Immutable published attachment revision."""

    commit_sha: str

    def __post_init__(self) -> None:
        _require_nonempty("commit_sha", self.commit_sha)


AttachmentSourceRevision: TypeAlias = AttachmentPreparingRevision | AttachmentPublishedRevision


@dataclass(frozen=True, slots=True)
class AttachmentRunLaunchSource:
    """Durable preparing or published attachment provenance."""

    attachment_id: UUID
    workspace_id: UUID
    authoring_context_id: UUID
    repo_id: str
    repo_url: str
    branch_name: str
    revision: AttachmentSourceRevision

    def __post_init__(self) -> None:
        _require_canonical_text("repo_id", self.repo_id)
        _require_nonempty("repo_url", self.repo_url)
        _require_nonempty("branch_name", self.branch_name)


RunLaunchSource: TypeAlias = PublishedRunLaunchSource | AttachmentRunLaunchSource


@dataclass(frozen=True, slots=True)
class RunSource:
    """Repository revision visible to an executing Run."""

    repo_url: str
    branch_name: str | None
    commit_sha: str | None

    def __post_init__(self) -> None:
        _require_nonempty("repo_url", self.repo_url)
        if self.branch_name is not None:
            _require_nonempty("branch_name", self.branch_name)
        if self.commit_sha is not None:
            _require_nonempty("commit_sha", self.commit_sha)


@dataclass(frozen=True, slots=True)
class _LaunchRunRequest:
    """Canonical SDK launch command consumed by a transport adapter."""

    # Attempt-scoped transports leave this unset. The server derives the lab
    # from the fenced parent attempt and returns it in the authoritative
    # snapshot. User-bound transports provide an explicit lab.
    lab_id: UUID | None
    workflow_key: str
    source: RequestedRunSource
    inputs: Mapping[str, Any]
    profile: RunProfileSelection
    idempotency_key: str

    def __post_init__(self) -> None:
        _require_nonempty("workflow_key", self.workflow_key)
        _require_nonempty("idempotency_key", self.idempotency_key)
        object.__setattr__(self, "inputs", MappingProxyType(dict(self.inputs)))


@dataclass(frozen=True, slots=True)
class RunFailure:
    """Structured terminal failure reported for a failed or killed Run."""

    kind: str
    code: str
    message: str
    retryable: bool
    certainty: str

    def __post_init__(self) -> None:
        if self.kind not in {
            "invalid_argument",
            "unauthenticated",
            "permission_denied",
            "not_found",
            "conflict",
            "failed_precondition",
            "resource_exhausted",
            "unavailable",
            "internal",
        }:
            raise ValueError("Run failure kind is invalid")
        _require_nonempty("Run failure code", self.code)
        _require_nonempty("Run failure message", self.message)
        if self.certainty not in {"known", "unknown"}:
            raise ValueError("Run failure certainty is invalid")


@dataclass(frozen=True, slots=True)
class RunSnapshot:
    """Authoritative compact lifecycle projection for one Run."""

    id: UUID
    lab_id: UUID
    workflow_key: str
    _launch_source: RunLaunchSource = field(repr=False)
    _resource_version: int = field(repr=False)
    status: RunStatus
    is_terminal: bool
    failure: RunFailure | None
    held_node_ids: tuple[str, ...]
    created_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
    pause_input_schema: Mapping[str, Any] | None = None
    pause_review_id: str | None = None
    held_review_ids: Mapping[str, str] = field(default_factory=dict)
    held_input_schemas: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _require_nonempty("workflow_key", self.workflow_key)
        if self.pause_input_schema is not None and not isinstance(self.pause_input_schema, Mapping):
            raise ValueError("Run pause_input_schema must be an object")
        if self._resource_version < 0:
            raise ValueError("Run resource_version must be non-negative")
        terminal_from_status = self.status in {
            RunStatus.SUCCEEDED,
            RunStatus.FAILED,
            RunStatus.KILLED,
        }
        if self.is_terminal is not terminal_from_status:
            raise ValueError(
                f"Run status '{self.status.value}' and is_terminal={self.is_terminal} disagree"
            )
        failed_statuses = {RunStatus.FAILED, RunStatus.KILLED}
        if self.status not in failed_statuses and self.failure is not None:
            raise ValueError(f"A {self.status.value} Run cannot carry a terminal failure")
        if self.status in failed_statuses and self.failure is None:
            raise ValueError(f"A {self.status.value} Run must carry a terminal failure")
        if len(set(self.held_node_ids)) != len(self.held_node_ids):
            raise ValueError("Run held_node_ids must be unique")
        for node_id in self.held_node_ids:
            _require_nonempty("held node ID", node_id)

    @property
    def source(self) -> RunSource:
        """Return the repository revision visible to the Run."""

        return _run_source(self._launch_source)


@dataclass(frozen=True, slots=True)
class RunSummary:
    """Compact summary for one Run returned by ``runs.list()``."""

    id: UUID
    lab_id: UUID
    run_number: int
    name: str | None
    workflow_key: str
    status: RunStatus
    is_terminal: bool
    session_id: UUID | None
    created_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class RunListPage:
    """Paginated list of workflow Run summaries."""

    runs: list[RunSummary]
    total: int
    has_more: bool


class RunOutputs(Mapping[str, Any]):
    """Immutable mapping of loaded workflow outputs in declared interface order.

    Read loaded values by key, for example ``outputs["result"]``.
    """

    __slots__ = ("_values",)

    def __init__(
        self,
        values: Mapping[str, Any] | Sequence[tuple[str, Any]],
    ) -> None:
        entries = list(values.items()) if isinstance(values, Mapping) else list(values)
        names = [name for name, _value in entries]
        if len(set(names)) != len(names):
            raise ValueError("Run output names must be unique")
        outputs = dict(entries)
        for name in outputs:
            _require_nonempty("Run output name", name)
        self._values = MappingProxyType(outputs)

    def __getitem__(self, name: str) -> Any:
        return self._values[name]

    def __iter__(self) -> Iterator[str]:
        return iter(self._values)

    def __len__(self) -> int:
        return len(self._values)

    def __repr__(self) -> str:
        return f"RunOutputs({dict(self._values)!r})"


@dataclass(frozen=True, slots=True)
class RunWatchSnapshot:
    snapshot: RunSnapshot


@dataclass(frozen=True, slots=True)
class RunWatchSnapshotComplete:
    pass


@dataclass(frozen=True, slots=True)
class RunWatchDeleted:
    run_id: UUID


RunWatchUpdate: TypeAlias = RunWatchSnapshot | RunWatchSnapshotComplete | RunWatchDeleted


class RunFailed(RunError):
    """A result was requested from a failed Run."""

    def __init__(self, snapshot: RunSnapshot) -> None:
        failure = snapshot.failure
        detail = "unknown failure" if failure is None else f"{failure.code}: {failure.message}"
        super().__init__(f"Run '{snapshot.id}' failed ({detail})")
        self.snapshot: RunSnapshot = snapshot


class RunKilled(RunError):
    """A result was requested from a killed Run."""

    def __init__(self, snapshot: RunSnapshot) -> None:
        failure = snapshot.failure
        detail = "killed" if failure is None else f"{failure.code}: {failure.message}"
        super().__init__(f"Run '{snapshot.id}' was killed ({detail})")
        self.snapshot: RunSnapshot = snapshot


@dataclass(frozen=True, slots=True)
class RunNode:
    """One root execution node in a Run's compiled graph, created by ``run.node``."""

    run: Run
    node_id: str

    def __post_init__(self) -> None:
        if not isinstance(self.run, Run):
            raise TypeError("run must be a Run resource")
        if not isinstance(self.node_id, str):
            raise TypeError("node_id must be a string")
        if not self.node_id or self.node_id != self.node_id.strip():
            raise ValueError("node_id must be nonempty without surrounding whitespace")


class Run(Awaitable[RunOutputs]):
    """Stable handle to an independent durable workflow Run.

    ``await run.wait()`` observes terminal status without hydration. ``await run``
    waits for success and loads all named outputs into Python.
    """

    __slots__ = (
        "_created_at",
        "_id",
        "_lab_id",
        "_launch_source",
        "_manager",
        "_workflow_key",
    )

    def __init__(self, manager: RunManager, snapshot: RunSnapshot) -> None:
        self._manager = manager
        self._id = snapshot.id
        self._lab_id = snapshot.lab_id
        self._workflow_key = snapshot.workflow_key
        self._launch_source = snapshot._launch_source
        self._created_at = snapshot.created_at

    @property
    def id(self) -> UUID:
        """Return the durable Run identifier."""

        return self._id

    @property
    def lab_id(self) -> UUID:
        """Return the lab that owns this Run."""

        return self._lab_id

    @property
    def workflow_key(self) -> str:
        """Return the discovered workflow key launched by this Run."""

        return self._workflow_key

    @property
    def source(self) -> RunSource:
        """Return the repository revision visible to this Run."""

        return _run_source(self._launch_source)

    @property
    def created_at(self) -> datetime:
        """Return the server-recorded Run creation time."""

        return self._created_at

    def node(self, node_id: str) -> RunNode:
        """Reference a root execution node for ``Agent.send(attachments=[...])``."""

        return RunNode(self, node_id)

    async def status(self) -> RunSnapshot:
        """Read the current authoritative Run snapshot."""

        snapshot = self._validated_snapshot(await self._manager._transport.get_run(self._id))
        self._manager._waiter.seed(snapshot)
        return snapshot

    async def wait(
        self,
        timeout: float | timedelta | None = None,
    ) -> RunSnapshot:
        """Wait for terminal status without hydrating outputs.

        Failed and killed Runs return their status and failure details. Cancelling
        or timing out this waiter does not terminate the durable Run.
        Recoverable watch interruptions reconnect automatically. Non-retryable
        service failures and protocol errors still raise.
        """

        seconds = _timeout_seconds(timeout)
        try:
            if seconds is None:
                snapshot = await self._manager._waiter.wait(self._id)
            else:
                async with asyncio.timeout(seconds):
                    snapshot = await self._manager._waiter.wait(self._id)
        except TimeoutError as exc:
            if seconds is None:  # pragma: no cover - guarded by the branch above
                raise
            raise RunWaitTimeout(self._id, seconds) from exc
        return self._validated_snapshot(snapshot)

    async def _load(self) -> RunOutputs:
        await self._wait_for_success(None)
        outputs = await self._manager._transport.get_run_result(self._id)
        if not isinstance(outputs, RunOutputs):
            raise RunProtocolError("Run transport returned a non-RunOutputs result")
        return outputs

    def __await__(self) -> Generator[Any, None, RunOutputs]:
        return self._load().__await__()

    def output(self, name: str) -> RunOutputRef:
        """Select a named output for forwarding, or await it to load that value."""

        _require_nonempty("Run output name", name)
        return RunOutputRef(self, name)

    async def _wait_for_success(self, timeout: float | timedelta | None) -> None:
        snapshot = await self.wait(timeout=timeout)
        if snapshot.status is RunStatus.FAILED:
            raise RunFailed(snapshot)
        if snapshot.status is RunStatus.KILLED:
            raise RunKilled(snapshot)
        if snapshot.status is not RunStatus.SUCCEEDED:
            raise RunProtocolError(
                f"Run '{self._id}' was terminal with unexpected status '{snapshot.status.value}'"
            )

    async def metric(self, name: str) -> float | None:
        """Return the latest finite numeric metric value, if one exists."""

        _require_nonempty("metric name", name)
        value = await self._manager._transport.get_run_metric(self._id, name)
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, numbers.Real):
            raise RunProtocolError(f"Metric '{name}' returned a non-numeric value")
        numeric = float(value)
        if not math.isfinite(numeric):
            raise RunProtocolError(f"Metric '{name}' returned a non-finite value")
        return numeric

    def _command_key(
        self, operation: str, explicit_key: str | None, request: Mapping[str, Any]
    ) -> str:
        if explicit_key is not None:
            return _require_nonempty("idempotency_key", explicit_key)
        return mutation_key(operation, {"run_id": self._id, **request})

    async def pause(
        self,
        idempotency_key: str | None = None,
        *,
        reason: str | None = None,
    ) -> RunSnapshot:
        """Pause dispatch of new attempts for this Run."""

        key = self._command_key("run.pause", idempotency_key, {"reason": reason})
        snapshot = await self._manager._transport.pause_run(
            self._id,
            idempotency_key=key,
            reason=reason,
        )
        validated = self._validated_snapshot(snapshot)
        self._manager._waiter.seed(validated)
        return validated

    async def resume(
        self,
        input: Mapping[str, Any] | BaseModel | None = None,
        *,
        expected_review_id: str,
        idempotency_key: str | None = None,
    ) -> RunSnapshot:
        """Resume the pause identified by the observed snapshot’s pause_review_id."""

        input_json = serialize_review_input(input)
        review_id = _require_nonempty("expected_review_id", expected_review_id)
        key = self._command_key(
            "run.resume",
            idempotency_key,
            {
                "expected_review_id": review_id,
                "input": json.loads(input_json, parse_float=Decimal) if input_json else None,
            },
        )
        snapshot = await self._manager._transport.resume_run(
            self._id,
            idempotency_key=key,
            expected_review_id=review_id,
            input_json=input_json,
        )
        validated = self._validated_snapshot(snapshot)
        self._manager._waiter.seed(validated)
        return validated

    async def kill(self) -> RunSnapshot:
        """Request whole-Run termination."""

        idempotency_key = self._command_key("run.kill", None, {})
        snapshot = await self._manager._transport.kill_run(
            self._id,
            idempotency_key=idempotency_key,
        )
        validated = self._validated_snapshot(snapshot)
        self._manager._waiter.seed(validated)
        return validated

    async def kill_nodes(
        self,
        node_ids: Sequence[str],
        *,
        idempotency_key: str | None = None,
    ) -> RunSnapshot:
        """Terminate one or more active nodes in this Run."""

        normalized = _normalize_node_ids(node_ids, action_name="kill_nodes")
        key = self._command_key("run.kill_nodes", idempotency_key, {"node_ids": normalized})
        snapshot = await self._manager._transport.kill_nodes(
            self._id,
            node_ids=normalized,
            idempotency_key=key,
        )
        validated = self._validated_snapshot(snapshot)
        self._manager._waiter.seed(validated)
        return validated

    async def release_held_nodes(
        self,
        node_ids: Sequence[str],
        *,
        expected_review_ids: Mapping[str, str],
        input: Mapping[str, Any] | BaseModel | None = None,
        idempotency_key: str | None = None,
    ) -> RunSnapshot:
        """Release the named nodes using their observed held_review_ids."""

        normalized = _normalize_node_ids(node_ids, action_name="release_held_nodes")
        input_json = serialize_review_input(input)
        review_ids = _require_review_ids(normalized, expected_review_ids)
        request: dict[str, Any] = {"node_ids": normalized, "expected_review_ids": review_ids}
        if input_json is not None:
            request["input"] = json.loads(input_json, parse_float=Decimal)
        key = self._command_key("run.release_held_nodes", idempotency_key, request)
        snapshot = await self._manager._transport.release_held_nodes(
            self._id,
            node_ids=normalized,
            expected_review_ids=review_ids,
            idempotency_key=key,
            input_json=input_json,
        )
        validated = self._validated_snapshot(snapshot)
        self._manager._waiter.seed(validated)
        return validated

    async def create_gate(
        self,
        gate: GateSpec | Mapping[str, Any],
        *,
        idempotency_key: str | None = None,
    ) -> Gate:
        """Attach a runtime gate to this Run."""

        gate_def = message_argument(gate, profile_pb.GateDefinition, GateDefinition)
        key = self._command_key(
            "run.create_gate",
            idempotency_key,
            {"definition": gate_def},
        )
        return await self._manager._transport.create_gate(
            self._id,
            idempotency_key=key,
            definition=gate_def,
        )

    async def list_gates(
        self,
        *,
        include_retired: bool = False,
        limit: int = 50,
        offset: int = 0,
    ) -> GateList:
        """List gates attached to this Run."""

        return await self._manager._transport.list_gates(
            self._id,
            include_retired=include_retired,
            limit=limit,
            offset=offset,
        )

    async def get_gate(self, gate_id: UUID | str) -> Gate:
        """Retrieve a single gate attached to this Run."""

        normalized_gate = _uuid(gate_id, field_name="gate_id")
        return await self._manager._transport.get_gate(self._id, normalized_gate)

    async def set_gate_budget(
        self,
        gate_id: UUID | str,
        budget: int | None,
        *,
        idempotency_key: str | None = None,
    ) -> Gate:
        """Update the remaining firing budget on an active gate (``None`` for unlimited)."""

        normalized_gate = _uuid(gate_id, field_name="gate_id")
        if budget is None:
            budget_pb = profile_pb.GateBudget(unlimited=profile_pb.UnlimitedGateBudget())
        else:
            if isinstance(budget, bool) or not isinstance(budget, int) or budget < 0:
                raise ValueError("budget must be a non-negative integer or None")
            budget_pb = profile_pb.GateBudget(remaining=budget)
        key = self._command_key(
            "run.set_gate_budget",
            idempotency_key,
            {"gate_id": str(normalized_gate), "budget": budget},
        )
        return await self._manager._transport.set_gate_budget(
            self._id,
            normalized_gate,
            idempotency_key=key,
            budget=budget_pb,
        )

    async def retire_gate(
        self,
        gate_id: UUID | str,
        *,
        idempotency_key: str | None = None,
    ) -> Gate:
        """Retire an active gate on this Run."""

        normalized_gate = _uuid(gate_id, field_name="gate_id")
        key = self._command_key(
            "run.retire_gate",
            idempotency_key,
            {"gate_id": str(normalized_gate)},
        )
        return await self._manager._transport.retire_gate(
            self._id,
            normalized_gate,
            idempotency_key=key,
        )

    async def list_gate_firings(
        self,
        gate_id: UUID | str,
        *,
        before_sequence: int | None = None,
        limit: int = 50,
    ) -> GateFiringList:
        """List firing records for a gate on this Run."""

        normalized_gate = _uuid(gate_id, field_name="gate_id")
        return await self._manager._transport.list_gate_firings(
            self._id,
            normalized_gate,
            limit=limit,
            before_sequence=before_sequence,
        )

    async def fail(
        self,
        error_message: str | None = None,
        *,
        idempotency_key: str | None = None,
    ) -> RunSnapshot:
        """Abort an active Run and mark it failed."""

        key = self._command_key(
            "run.fail",
            idempotency_key,
            {"error_message": error_message},
        )
        snapshot = await self._manager._transport.fail_run(
            self._id,
            idempotency_key=key,
            error_message=error_message,
        )
        validated = self._validated_snapshot(snapshot)
        self._manager._waiter.seed(validated)
        return validated

    async def delete(self, *, idempotency_key: str | None = None) -> UUID:
        """Delete a terminal Run and its owned metadata.

        Automatic retries reuse one key. To recover a lost response in a separate
        call, pass the same explicit key on both calls using this Run handle.
        """

        key = self._command_key("run.delete", idempotency_key, {"lab_id": self._lab_id})
        deleted = await self._manager._transport.delete_run(
            self._id, lab_id=self._lab_id, idempotency_key=key
        )
        if deleted != self._id:
            raise RunProtocolError("DeleteRun returned a different Run identity")
        return deleted

    async def events(
        self,
        *,
        event_types: Sequence[RunEventType | int] = (),
        event_name: str | None = None,
        node_id: str | None = None,
        order: RunEventOrder | int = RunEventOrder.ASCENDING,
        page_size: int = 100,
        page_token: str | None = None,
    ) -> RunEventPage:
        """Query durable journal events for this Run."""

        return await self._manager._transport.query_run_events(
            run_ids=(self._id,),
            event_types=event_types,
            event_name=event_name,
            node_id=node_id,
            order=order,
            page_size=page_size,
            page_token=page_token,
        )

    def watch_events(
        self,
        *,
        event_types: Sequence[RunEventType | int] = (),
        event_name: str | None = None,
        node_id: str | None = None,
        resume_token: str | None = None,
        start: RunEventWatchStart | int | None = None,
    ) -> AsyncIterator[RunEventUpdate]:
        """Stream from the latest event by default. Supply either a start mode or a resume token."""

        return self._manager._transport.watch_run_events(
            run_ids=(self._id,),
            event_types=event_types,
            event_name=event_name,
            node_id=node_id,
            resume_token=resume_token,
            start=start,
        )

    def _validated_snapshot(self, snapshot: RunSnapshot) -> RunSnapshot:
        if snapshot.id != self._id:
            raise RunProtocolError(
                f"Run transport returned '{snapshot.id}' while reading '{self._id}'"
            )
        immutable = (
            snapshot.lab_id,
            snapshot.workflow_key,
            snapshot.created_at,
        )
        expected = (
            self._lab_id,
            self._workflow_key,
            self._created_at,
        )
        if immutable != expected:
            raise RunProtocolError(f"Immutable identity changed for Run '{self._id}'")
        if snapshot._launch_source != self._launch_source:
            if not _is_attachment_publication(
                previous=self._launch_source,
                current=snapshot._launch_source,
            ):
                raise RunProtocolError(f"Immutable launch source changed for Run '{self._id}'")
            self._launch_source = snapshot._launch_source
        return snapshot

    def __repr__(self) -> str:
        return f"Run(id={self._id!r}, workflow_key={self._workflow_key!r})"


class RunManager:
    """Read, recover, and control durable Runs within the bound lab.

    Reads and control require the caller's current lab permissions. Authorized
    callers can manage Runs throughout their lab, independently of which
    controller launched them.
    """

    __slots__ = (
        "_bound_lab_id",
        "_default_source",
        "_explicit_lab_id",
        "_transport",
        "_waiter",
    )

    def __init__(
        self,
        *,
        transport: _RunTransport,
        lab_id: UUID | None,
        default_source: PublishedCommitWorkflowSource | None = None,
        watch_max_runs: int = 1_000,
    ) -> None:
        if isinstance(watch_max_runs, bool) or not isinstance(watch_max_runs, int):
            raise TypeError("watch_max_runs must be an integer")
        if watch_max_runs <= 0:
            raise ValueError("watch_max_runs must be positive")
        self._transport = transport
        # Request authority is immutable. In particular, an attempt-scoped
        # manager must omit lab_id on every launch so the server continues to
        # derive it from the fenced parent attempt capability.
        self._explicit_lab_id = lab_id
        # Responses still bind an attempt-scoped manager to one authoritative
        # server-observed lab for subsequent validation and local profile
        # checks. Never feed this derived fact back into launch authority.
        self._bound_lab_id = lab_id
        self._default_source = default_source
        self._waiter = _RunWaitCoordinator(
            transport,
            max_runs_per_stream=watch_max_runs,
        )

    async def list(
        self,
        *,
        lab_id: UUID | str | None = None,
        session_id: UUID | str | None = None,
        status: str | RunStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> RunListPage:
        """List workflow Runs in a lab."""

        resolved_lab = (
            _uuid(lab_id, field_name="lab_id") if lab_id is not None else self._explicit_lab_id
        )
        resolved_session = (
            _uuid(session_id, field_name="session_id") if session_id is not None else None
        )
        resolved_status = status.value if isinstance(status, RunStatus) else status
        return await self._transport.list_runs(
            lab_id=resolved_lab,
            session_id=resolved_session,
            status=resolved_status,
            limit=limit,
            offset=offset,
        )

    async def get(self, run_id: UUID | str) -> Run:
        """Recover a Run handle by durable identity within the current lab.

        An authorized caller can inspect, wait for, and control Runs throughout
        its lab, including Runs launched by other controllers. Commands require
        the caller's current lab permissions. Recovery does not change a Run's
        creation provenance.

        Same-lab artifacts and execution-output references can be downloaded,
        passed as inputs, or returned using the caller's current read
        permissions. Reuse records dependencies without transferring source
        ownership. Returning an artifact from another Run preserves its ID and
        original producing attempt. The receiving Run exposes it through its
        execution output without creating another artifact record or copying bytes.
        Reference admission also checks availability and completion;
        external artifact downloads still require supported storage access.
        """

        normalized_id = _uuid(run_id, field_name="run_id")
        snapshot = await self._transport.get_run(normalized_id)
        self._validate_snapshot(snapshot, expected_run_id=normalized_id)
        self._waiter.seed(snapshot)
        return Run(self, snapshot)

    async def _launch_workflow(
        self,
        *,
        workflow_key: str,
        source: RequestedRunSource | None,
        inputs: Mapping[str, Any],
        profile: RunProfileArgument,
    ) -> Run:
        launch_source = source or self._default_source
        if launch_source is None:
            raise RunContextUnavailable(
                "This block runtime has no exact default workflow source. "
                "Use an explicit Workflow(...) reference."
            )
        from athena.runtime import active_block_runtime_context

        context = active_block_runtime_context()
        selected_profile = _profile_selection(profile, lab_id=self._bound_lab_id)
        if context is not None:
            prepared_inputs = context._prepare_inputs(inputs)
            idempotency_key = context._allocate_logical_mutation_key(
                "workflow.run",
                {
                    "lab_id": self._explicit_lab_id,
                    "workflow_key": workflow_key,
                    "source": launch_source,
                    "inputs": prepared_inputs,
                    "profile": selected_profile,
                },
            )
        else:
            prepared_inputs = _prepare_standalone_inputs(inputs)
            idempotency_key = f"workflow.run:{uuid4()}"
        request = _LaunchRunRequest(
            lab_id=self._explicit_lab_id,
            workflow_key=workflow_key,
            source=launch_source,
            inputs=prepared_inputs,
            profile=selected_profile,
            idempotency_key=idempotency_key,
        )
        snapshot = await self._transport.launch_run(request)
        self._validate_snapshot(
            snapshot,
            expected_workflow_key=workflow_key,
            expected_source=launch_source,
        )
        self._waiter.seed(snapshot)
        return Run(self, snapshot)

    async def _aclose(self) -> None:
        """Stop runtime-owned local watch tasks."""

        await self._waiter.aclose()

    def _validate_snapshot(
        self,
        snapshot: RunSnapshot,
        *,
        expected_run_id: UUID | None = None,
        expected_workflow_key: str | None = None,
        expected_source: RequestedRunSource | None = None,
    ) -> None:
        if not isinstance(snapshot, RunSnapshot):
            raise RunProtocolError("Run transport returned a non-RunSnapshot response")
        if expected_run_id is not None and snapshot.id != expected_run_id:
            raise RunProtocolError(
                f"Run transport returned '{snapshot.id}' while reading '{expected_run_id}'"
            )
        bound_lab_id = self._bound_lab_id
        if bound_lab_id is not None and snapshot.lab_id != bound_lab_id:
            raise RunProtocolError(
                f"Run '{snapshot.id}' belongs to lab '{snapshot.lab_id}', "
                f"not manager lab '{bound_lab_id}'"
            )
        if expected_workflow_key is not None and snapshot.workflow_key != expected_workflow_key:
            raise RunProtocolError(
                f"Launch for workflow '{expected_workflow_key}' returned "
                f"workflow '{snapshot.workflow_key}'"
            )
        if expected_source is not None:
            _validate_launch_source(expected_source, snapshot._launch_source)
        # Bind only after the complete response passes validation. This method
        # contains no await, so concurrent async launches cannot interleave the
        # first-check/first-write transition.
        if self._bound_lab_id is None:
            self._bound_lab_id = snapshot.lab_id


class _RunWaitCoordinator:
    """Multiplex terminal waits onto versioned multi-Run streams."""

    def __init__(
        self,
        transport: _RunTransport,
        *,
        max_runs_per_stream: int,
    ) -> None:
        self._transport = transport
        self._max_runs_per_stream = max_runs_per_stream
        self._waiters: dict[UUID, set[asyncio.Future[RunSnapshot]]] = {}
        self._latest: dict[UUID, RunSnapshot] = {}
        self._wake = asyncio.Event()
        self._pump: asyncio.Task[None] | None = None

    async def wait(self, run_id: UUID) -> RunSnapshot:
        latest = self._latest.get(run_id)
        if latest is not None and latest.is_terminal:
            return latest

        loop = asyncio.get_running_loop()
        future: asyncio.Future[RunSnapshot] = loop.create_future()
        is_membership_addition = run_id not in self._waiters
        self._waiters.setdefault(run_id, set()).add(future)
        if is_membership_addition:
            self._wake.set()
        if self._pump is None or self._pump.done():
            self._pump = asyncio.create_task(self._run(), name="athena-run-watch")
        try:
            return await asyncio.shield(future)
        finally:
            waiters = self._waiters.get(run_id)
            if waiters is not None:
                waiters.discard(future)
                if not waiters:
                    self._waiters.pop(run_id, None)
                    if not self._waiters:
                        self._wake.set()
            if not future.done():
                future.cancel()

    def seed(self, snapshot: RunSnapshot) -> None:
        """Remember an authoritative unary/launch snapshot for later waits."""

        self._accept_snapshot(snapshot)

    async def aclose(self) -> None:
        task = self._pump
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        for waiters in self._waiters.values():
            for waiter in waiters:
                if not waiter.done():
                    waiter.cancel()
        self._waiters.clear()

    async def _run(self) -> None:
        try:
            # Let a burst such as asyncio.gather(run.wait() for run in runs)
            # register before opening the first bounded set of streams.
            await asyncio.sleep(0)
            while self._waiters:
                run_ids = tuple(sorted(self._waiters, key=str))
                self._wake.clear()
                stream_tasks = [
                    asyncio.create_task(
                        self._consume(run_ids[index : index + self._max_runs_per_stream]),
                        name="athena-run-watch-shard",
                    )
                    for index in range(0, len(run_ids), self._max_runs_per_stream)
                ]
                wake_task = asyncio.create_task(self._wake.wait())
                tasks = [*stream_tasks, wake_task]
                try:
                    done, _pending = await asyncio.wait(
                        tasks,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    for task in tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
                stream_ended = any(task in done for task in stream_tasks)
                stream_errors = [
                    error
                    for task in stream_tasks
                    if not task.cancelled() and (error := task.exception()) is not None
                ]
                # Transport recovery has one bounded owner. In particular an
                # exhausted SDK budget cannot be renewed by this multiplexing loop.
                if stream_errors:
                    self._fail_all(stream_errors[0])
                    return
                if stream_ended and self._waiters:
                    self._fail_all(RunProtocolError("Run watch ended before completion"))
                    return
        finally:
            self._pump = None

    async def _consume(self, run_ids: tuple[UUID, ...]) -> None:
        async for update in self._transport.watch_runs(run_ids):
            if isinstance(update, RunWatchSnapshot):
                self._accept_snapshot(update.snapshot)
            elif isinstance(update, RunWatchDeleted):
                self._accept_deleted(update.run_id)
            elif not isinstance(update, RunWatchSnapshotComplete):
                raise RunProtocolError("Run watch returned an unknown update")

    def _accept_snapshot(self, snapshot: RunSnapshot) -> None:
        previous = self._latest.get(snapshot.id)
        if previous is not None and snapshot._resource_version <= previous._resource_version:
            return
        if (
            previous is not None
            and snapshot._launch_source != previous._launch_source
            and not _is_attachment_publication(
                previous=previous._launch_source,
                current=snapshot._launch_source,
            )
        ):
            self._fail_run(
                snapshot.id,
                RunProtocolError(f"Immutable launch source changed for Run '{snapshot.id}'"),
            )
            return
        self._latest[snapshot.id] = snapshot
        if not snapshot.is_terminal:
            return
        waiters = self._waiters.pop(snapshot.id, ())
        for waiter in waiters:
            if not waiter.done():
                waiter.set_result(snapshot)
        if not self._waiters:
            self._wake.set()

    def _accept_deleted(self, run_id: UUID) -> None:
        self._fail_run(run_id, RunDeleted(run_id))

    def _fail_run(self, run_id: UUID, error: BaseException) -> None:
        waiters = self._waiters.pop(run_id, ())
        for waiter in waiters:
            if not waiter.done():
                waiter.set_exception(error)
        if not self._waiters:
            self._wake.set()

    def _fail_all(self, error: BaseException) -> None:
        for waiters in self._waiters.values():
            for waiter in waiters:
                if not waiter.done():
                    waiter.set_exception(error)
        self._waiters.clear()
        self._wake.set()


def _run_source(source: RunLaunchSource) -> RunSource:
    if isinstance(source, PublishedRunLaunchSource):
        return RunSource(
            repo_url=source.repo_url,
            branch_name=source.requested_branch_name,
            commit_sha=source.resolved_commit_sha,
        )
    commit_sha = (
        source.revision.commit_sha
        if isinstance(source.revision, AttachmentPublishedRevision)
        else None
    )
    return RunSource(
        repo_url=source.repo_url,
        branch_name=source.branch_name,
        commit_sha=commit_sha,
    )


def _validate_launch_source(
    requested: RequestedRunSource,
    durable: RunLaunchSource,
) -> None:
    if isinstance(requested, PublishedBranchWorkflowSource):
        valid = (
            isinstance(durable, PublishedRunLaunchSource)
            and durable.repo_url == requested.repo_url
            and durable.requested_branch_name == requested.branch_name
            and durable.requested_commit_sha is None
        )
    elif isinstance(requested, PublishedCommitWorkflowSource):
        valid = (
            isinstance(durable, PublishedRunLaunchSource)
            and durable.repo_url == requested.repo_url
            and durable.requested_branch_name is None
            and durable.requested_commit_sha == requested.commit_sha
            and durable.resolved_commit_sha == requested.commit_sha
        )
    else:
        attachment_id = UUID(requested.source_id.removeprefix("attachment:"))
        valid = (
            isinstance(durable, AttachmentRunLaunchSource)
            and durable.attachment_id == attachment_id
        )
    if not valid:
        raise RunProtocolError(
            "Launch returned durable source provenance that does not match "
            "the requested workflow source"
        )


def _is_attachment_publication(
    *,
    previous: RunLaunchSource,
    current: RunLaunchSource,
) -> bool:
    if not (
        isinstance(previous, AttachmentRunLaunchSource)
        and isinstance(current, AttachmentRunLaunchSource)
        and isinstance(previous.revision, AttachmentPreparingRevision)
        and isinstance(current.revision, AttachmentPublishedRevision)
    ):
        return False
    return (
        previous.attachment_id,
        previous.workspace_id,
        previous.authoring_context_id,
        previous.repo_id,
        previous.repo_url,
        previous.branch_name,
    ) == (
        current.attachment_id,
        current.workspace_id,
        current.authoring_context_id,
        current.repo_id,
        current.repo_url,
        current.branch_name,
    )


def _timeout_seconds(timeout: float | timedelta | None) -> float | None:
    if timeout is None:
        return None
    value = timeout.total_seconds() if isinstance(timeout, timedelta) else timeout
    if isinstance(value, bool) or not isinstance(value, numbers.Real):
        raise TypeError("Run wait timeout must be a number of seconds or timedelta")
    seconds = float(value)
    if not math.isfinite(seconds) or seconds < 0:
        raise ValueError("Run wait timeout must be finite and non-negative")
    return seconds


__all__ = [
    "DEFAULT_RUN_PROFILE",
    "DefaultRunProfile",
    "RunProfileArgument",
    "RunProfileSelectionKind",
    "Run",
    "RunContextUnavailable",
    "RunDeleted",
    "RunError",
    "RunFieldViolation",
    "RunFailed",
    "RunFailure",
    "RunIdempotencyConflict",
    "RunKilled",
    "RunListPage",
    "RunOutputRef",
    "RunOutputs",
    "RunProfile",
    "RunProfileSelection",
    "RunProfileSpec",
    "RunProtocolError",
    "RunSnapshot",
    "RunSource",
    "RunStatus",
    "RunSummary",
    "RunTransportError",
    "RunWaitTimeout",
]
