"""Focused unit tests for HITL pause, WebhookGateAction, memory_namespaces, live Run control,
live Gates, Notes, Artifacts, Metrics, and in-block authority boundaries."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import grpc
import httpx
import pytest
from google.protobuf import empty_pb2
from google.protobuf.timestamp_pb2 import Timestamp
from pydantic import BaseModel, Field, ValidationError

import athena
from athena import (
    ArtifactLineage,
    ArtifactListPage,
    AthenaClient,
    BlockContext,
    GateDefinition,
    LabArtifact,
    MetricPointsPage,
    MetricSeries,
    NodeProgress,
    NoteGraph,
    NoteHistoryPage,
    NoteListPage,
    NoteRecord,
    PauseGateAction,
    RunListPage,
    RunProfile,
    RunProfileSpec,
    RunProfileSummary,
    RunStatus,
    RunStatusPredicate,
    SessionListItem,
    WakeGateAction,
    WakeGateActionParams,
    WebhookGateAction,
)
from athena._proto.common.v1 import pagination_pb2 as pagination_pb
from athena._proto.run.v1 import event_pb2 as event_pb
from athena._proto.run.v1 import gate_pb2 as gate_pb
from athena._proto.run.v1 import profile_pb2 as profile_pb
from athena._proto.run.v1 import run_pb2 as run_pb
from athena._proto.run.v1 import run_service_pb2 as run_service_pb
from athena._proto.runtime.block.v1 import block_worker_pb2 as block_pb
from athena._proto.session.v1 import repo_pb2 as repo_pb
from athena._proto.session.v1 import session_service_pb2 as session_service_pb
from athena._proto.value.v1 import artifact_pb2 as artifact_pb
from athena.block_worker_client import BlockWorkerClient, BlockWorkerLaunch
from athena.gate_types import serialize_input_schema, serialize_review_input
from athena.run_transport import GrpcRunTransport
from athena.runs import (
    PublishedRunLaunchSource,
    RunManager,
    RunSnapshot,
    RunTransportError,
)
from athena.runtime import BlockRuntimeContext, activate_block_runtime_context
from athena.session_transport import GrpcSessionTransport

LAB_ID = UUID("11111111-1111-4111-8111-111111111111")
RUN_ID = UUID("22222222-2222-4222-8222-222222222222")
GATE_ID = UUID("33333333-3333-4333-8333-333333333333")
NOTE_ID = UUID("44444444-4444-4444-8444-444444444444")
ARTIFACT_ID = UUID("55555555-5555-4555-8555-555555555555")
CREATED_AT = datetime(2026, 1, 1, tzinfo=UTC)


class ApprovalDecision(BaseModel):
    approved: bool
    note: str = ""


def _wire_run(status: int = run_pb.RUN_STATUS_RUNNING, version: int = 1) -> run_pb.RunSnapshot:
    now = Timestamp()
    now.FromDatetime(CREATED_AT)
    return run_pb.RunSnapshot(
        run_id=str(RUN_ID),
        lab_id=str(LAB_ID),
        workflow_key="workflows/train.py:train",
        launch_source=run_pb.RunLaunchSource(
            published=run_pb.PublishedRunLaunchSource(
                repo_id="repo-1",
                repo_url="https://github.com/acme/repo.git",
                branch_name="main",
                resolved_commit_sha="a" * 40,
            )
        ),
        resource_version=version,
        status=status,
        is_terminal=status
        in {
            run_pb.RUN_STATUS_SUCCEEDED,
            run_pb.RUN_STATUS_FAILED,
            run_pb.RUN_STATUS_KILLED,
        },
        created_at=now,
    )


def _snapshot(status: RunStatus = RunStatus.RUNNING, version: int = 1) -> RunSnapshot:
    return RunSnapshot(
        id=RUN_ID,
        lab_id=LAB_ID,
        workflow_key="workflows/train.py:train",
        _launch_source=PublishedRunLaunchSource(
            repo_id="repo-1",
            repo_url="https://github.com/acme/repo.git",
            requested_branch_name="main",
            resolved_commit_sha="a" * 40,
        ),
        _resource_version=version,
        status=status,
        is_terminal=status in {RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.KILLED},
        failure=None,
        held_node_ids=(),
        created_at=datetime.now(UTC),
    )


class _FakeRunStub:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.version = 1

    async def GetRun(self, request: Any, **_kwargs: Any) -> run_pb.RunSnapshot:
        self.calls.append(("GetRun", request))
        return _wire_run(run_pb.RUN_STATUS_RUNNING, self.version)

    async def PauseRun(self, request: Any, **_kwargs: Any) -> run_pb.RunSnapshot:
        self.calls.append(("PauseRun", request))
        self.version += 1
        snapshot = _wire_run(run_pb.RUN_STATUS_PAUSED, self.version)
        snapshot.pause_review_id = "pause-1"
        snapshot.held_review_ids["review"] = "hold-1"
        snapshot.pause_input_schema_json = '{"type":"object","required":["approved"]}'
        return snapshot

    async def ResumeRun(self, request: Any, **_kwargs: Any) -> run_pb.RunSnapshot:
        self.calls.append(("ResumeRun", request))
        self.version += 1
        return _wire_run(run_pb.RUN_STATUS_RUNNING, self.version)

    async def KillNodes(self, request: Any, **_kwargs: Any) -> run_pb.RunSnapshot:
        self.calls.append(("KillNodes", request))
        self.version += 1
        return _wire_run(run_pb.RUN_STATUS_RUNNING, self.version)

    async def ReleaseHeldNodes(self, request: Any, **_kwargs: Any) -> run_pb.RunSnapshot:
        self.calls.append(("ReleaseHeldNodes", request))
        self.version += 1
        return _wire_run(run_pb.RUN_STATUS_RUNNING, self.version)

    async def ListRuns(self, request: Any, **_kwargs: Any) -> run_service_pb.ListRunsResponse:
        self.calls.append(("ListRuns", request))
        now = Timestamp()
        now.FromDatetime(CREATED_AT)
        return run_service_pb.ListRunsResponse(
            runs=[
                run_service_pb.RunSummary(
                    run_id=str(RUN_ID),
                    lab_id=str(LAB_ID),
                    run_number=7,
                    name="baseline-train",
                    workflow_key="workflows/train.py:train",
                    status=run_pb.RUN_STATUS_RUNNING,
                    is_terminal=False,
                    created_at=now,
                )
            ],
            total=1,
            has_more=False,
        )

    async def FailRun(self, request: Any, **_kwargs: Any) -> run_pb.RunSnapshot:
        self.calls.append(("FailRun", request))
        self.version += 1
        snap = _wire_run(run_pb.RUN_STATUS_FAILED, self.version)
        snap.failure.kind = 9  # FAILURE_KIND_INTERNAL
        snap.failure.code = "manual_abort"
        snap.failure.message = request.error_message or "failed"
        snap.failure.certainty = 1  # FAILURE_CERTAINTY_KNOWN
        return snap

    async def DeleteRun(self, request: Any, **_kwargs: Any) -> run_service_pb.DeleteRunResponse:
        self.calls.append(("DeleteRun", request))
        return run_service_pb.DeleteRunResponse(run_id=request.run_id)

    @staticmethod
    def _gate(**kwargs: Any) -> gate_pb.Gate:
        kwargs.setdefault("definition", profile_pb.GateDefinition(name="test"))
        return gate_pb.Gate(
            created_at=Timestamp(seconds=1),
            updated_at=Timestamp(seconds=2),
            source=profile_pb.GATE_SOURCE_RUNTIME,
            **kwargs,
        )

    async def CreateGate(self, request: Any, **_kwargs: Any) -> gate_pb.Gate:
        self.calls.append(("CreateGate", request))
        return self._gate(id=str(GATE_ID), run_id=request.run_id, definition=request.definition)

    async def ListGates(self, request: Any, **_kwargs: Any) -> gate_pb.GateList:
        self.calls.append(("ListGates", request))
        return gate_pb.GateList(
            gates=[self._gate(id=str(GATE_ID), run_id=request.run_id)],
            total=1,
            has_more=False,
        )

    async def GetGate(self, request: Any, **_kwargs: Any) -> gate_pb.Gate:
        self.calls.append(("GetGate", request))
        return self._gate(
            id=request.gate_id,
            run_id=request.run_id,
            predicate_summary="run_status == failed",
        )

    async def SetGateBudget(self, request: Any, **_kwargs: Any) -> gate_pb.Gate:
        self.calls.append(("SetGateBudget", request))
        return self._gate(id=request.gate_id, run_id=request.run_id)

    async def RetireGate(self, request: Any, **_kwargs: Any) -> gate_pb.Gate:
        self.calls.append(("RetireGate", request))
        return self._gate(id=request.gate_id, run_id=request.run_id, retired_from_sequence=10)

    async def ListGateFirings(self, request: Any, **_kwargs: Any) -> gate_pb.GateFiringList:
        self.calls.append(("ListGateFirings", request))
        return gate_pb.GateFiringList(firings=[], has_more=False)

    async def ListMetricSeries(
        self, request: Any, **_kwargs: Any
    ) -> run_service_pb.ListMetricSeriesResponse:
        self.calls.append(("ListMetricSeries", request))
        now = Timestamp()
        now.FromDatetime(CREATED_AT)
        return run_service_pb.ListMetricSeriesResponse(
            series=[
                run_service_pb.MetricSeriesItem(
                    run_id=str(RUN_ID),
                    name="loss",
                    point_count=3,
                    latest_value=0.12,
                    latest_step=2.0,
                    latest_at=now,
                )
            ]
        )

    async def QueryMetricPoints(
        self, request: Any, **_kwargs: Any
    ) -> run_service_pb.QueryMetricPointsResponse:
        self.calls.append(("QueryMetricPoints", request))
        now = Timestamp()
        now.FromDatetime(CREATED_AT)
        return run_service_pb.QueryMetricPointsResponse(
            points=[
                run_service_pb.MetricPointItem(
                    run_id=str(RUN_ID),
                    name=request.name,
                    value=0.25,
                    step=1.0,
                    created_at=now,
                )
            ],
            truncated=not request.HasField("page_token"),
            next_page_token=None if request.HasField("page_token") else "cursor-2",
        )

    async def GetLatestProgress(
        self, request: Any, **_kwargs: Any
    ) -> run_service_pb.GetLatestProgressResponse:
        self.calls.append(("GetLatestProgress", request))
        now = Timestamp()
        now.FromDatetime(CREATED_AT)
        return run_service_pb.GetLatestProgressResponse(
            progress=[
                run_service_pb.NodeProgressItem(
                    run_id=request.run_id,
                    node_id="train",
                    current=5,
                    total=10,
                    message="epoch 5",
                    updated_at=now,
                )
            ]
        )

    async def ListArtifacts(
        self, request: Any, **_kwargs: Any
    ) -> run_service_pb.ListArtifactsResponse:
        self.calls.append(("ListArtifacts", request))
        return run_service_pb.ListArtifactsResponse(
            artifacts=[self._wire_artifact()],
            total=1,
            has_more=False,
        )

    async def GetArtifactMetadata(self, request: Any, **_kwargs: Any) -> run_service_pb.LabArtifact:
        self.calls.append(("GetArtifactMetadata", request))
        return self._wire_artifact()

    async def GetArtifactLineage(
        self, request: Any, **_kwargs: Any
    ) -> run_service_pb.GetArtifactLineageResponse:
        self.calls.append(("GetArtifactLineage", request))
        return run_service_pb.GetArtifactLineageResponse(
            artifact=self._wire_artifact(),
            upstream=[],
            downstream=[],
            edges=[
                run_service_pb.ArtifactLineageEdge(
                    source_artifact_id=str(ARTIFACT_ID),
                    target_artifact_id=str(ARTIFACT_ID),
                    run_id=str(RUN_ID),
                    node_id="train",
                    relation="produced_by",
                )
            ],
        )

    async def AcquireArtifactDownload(
        self, request: Any, **_kwargs: Any
    ) -> artifact_pb.TransferCapability:
        self.calls.append(("AcquireArtifactDownload", request))
        return artifact_pb.TransferCapability(
            url=f"https://data.test/artifacts/{request.artifact_id}",
            headers=[artifact_pb.TransferHeader(name="X-Signed", value="ok")],
        )

    async def ListNotes(self, request: Any, **_kwargs: Any) -> run_service_pb.ListNotesResponse:
        self.calls.append(("ListNotes", request))
        return run_service_pb.ListNotesResponse(
            notes=[
                run_service_pb.NotePreview(
                    note_id=str(NOTE_ID),
                    lab_id=str(LAB_ID),
                    title="Run 1",
                    namespace="alpha",
                    body="partial",
                    body_truncated=True,
                    updated_at=self._wire_note().updated_at,
                )
            ]
        )

    async def GetNote(self, request: Any, **_kwargs: Any) -> run_service_pb.NoteRecord:
        self.calls.append(("GetNote", request))
        return self._wire_note()

    async def SaveNote(self, request: Any, **_kwargs: Any) -> run_service_pb.NoteRecord:
        self.calls.append(("SaveNote", request))
        return self._wire_note(
            title=request.title,
            body=request.body,
            namespace=request.namespace if request.HasField("namespace") else "default",
        )

    async def DeleteNote(self, request: Any, **_kwargs: Any) -> run_service_pb.DeleteNoteResponse:
        self.calls.append(("DeleteNote", request))
        return run_service_pb.DeleteNoteResponse(note_id=request.note_id)

    async def ListNoteHistory(
        self, request: Any, **_kwargs: Any
    ) -> run_service_pb.ListNoteHistoryResponse:
        self.calls.append(("ListNoteHistory", request))
        now = Timestamp()
        now.FromDatetime(CREATED_AT)
        return run_service_pb.ListNoteHistoryResponse(
            revisions=[
                run_service_pb.NoteRevisionSummary(
                    note_id=request.note_id,
                    revision=1,
                    title="Run 1",
                    namespace="alpha",
                    created_at=now,
                )
            ]
        )

    async def GetNoteGraph(
        self, request: Any, **_kwargs: Any
    ) -> run_service_pb.GetNoteGraphResponse:
        self.calls.append(("GetNoteGraph", request))
        return run_service_pb.GetNoteGraphResponse(
            nodes=[
                run_service_pb.NoteGraphNode(
                    note_id=str(NOTE_ID),
                    lab_id=str(LAB_ID),
                    title="Run 1",
                    namespace="alpha",
                )
            ],
            partial=True,
            edges=[
                run_service_pb.NoteGraphEdge(
                    source_note_id=str(NOTE_ID),
                    target_kind="run",
                    target_id=str(RUN_ID),
                )
            ],
        )

    async def ListNoteNamespaces(
        self, request: Any, **_kwargs: Any
    ) -> run_service_pb.ListNoteNamespacesResponse:
        self.calls.append(("ListNoteNamespaces", request))
        return run_service_pb.ListNoteNamespacesResponse(namespaces=["alpha", "beta"])

    @staticmethod
    def _wire_artifact() -> run_service_pb.LabArtifact:
        now = Timestamp()
        now.FromDatetime(CREATED_AT)
        return run_service_pb.LabArtifact(
            artifact_id=str(ARTIFACT_ID),
            lab_id=str(LAB_ID),
            kind="checkpoint",
            name="model.pt",
            media_type="application/octet-stream",
            size_bytes=12,
            content_hash="deadbeef",
            producer_run_id=str(RUN_ID),
            producer_node_id="train",
            metadata_json='{"epoch":5}',
            created_at=now,
        )

    @staticmethod
    def _wire_note(
        *,
        title: str = "Run 1",
        body: str = "# Notes",
        namespace: str = "alpha",
    ) -> run_service_pb.NoteRecord:
        now = Timestamp()
        now.FromDatetime(CREATED_AT)
        record = run_service_pb.NoteRecord(
            note_id=str(NOTE_ID),
            lab_id=str(LAB_ID),
            title=title,
            body=body,
            revision=2,
            created_at=now,
            updated_at=now,
            targets=[f"run:{RUN_ID}"],
        )
        record.namespace = namespace
        return record


class _FakeRunEventStub:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    async def QueryRunEvents(self, request: Any, **_kwargs: Any) -> event_pb.RunEventPage:
        self.calls.append(("QueryRunEvents", request))
        return event_pb.RunEventPage(
            events=[
                event_pb.RunEvent(
                    created_at=Timestamp(seconds=1),
                    metric=event_pb.MetricEvent(value=1),
                    event_id=1,
                    run_id=str(RUN_ID),
                    run_sequence=1,
                )
            ],
            page=pagination_pb.PageResponse(),
        )

    def WatchRunEvents(self, request: Any, **_kwargs: Any) -> Any:
        self.calls.append(("WatchRunEvents", request))

        async def _stream() -> Any:
            yield event_pb.WatchRunEventsResponse(
                event=event_pb.RunEvent(
                    created_at=Timestamp(seconds=1),
                    metric=event_pb.MetricEvent(value=1),
                    event_id=2,
                    run_id=str(RUN_ID),
                    run_sequence=2,
                ),
                resume_token="re1-tok",
            )

        return _stream()


class _FakeRunProfileStub:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.profile_id = UUID("66666666-6666-4666-8666-666666666666")

    def _wire_profile(self, name: str = "fast") -> profile_pb.RunProfile:
        now = Timestamp()
        now.FromDatetime(CREATED_AT)
        return profile_pb.RunProfile(
            profile_id=str(self.profile_id),
            lab_id=str(LAB_ID),
            name=name,
            spec=RunProfileSpec({}).message,
            created_at=now,
        )

    async def ListRunProfiles(
        self, request: Any, **_kwargs: Any
    ) -> run_service_pb.ListRunProfilesResponse:
        self.calls.append(("ListRunProfiles", request))
        now = Timestamp()
        now.FromDatetime(CREATED_AT)
        return run_service_pb.ListRunProfilesResponse(
            profiles=[
                profile_pb.RunProfileSummary(
                    profile_id=str(self.profile_id),
                    name="fast",
                    created_at=now,
                )
            ]
        )

    async def GetRunProfile(self, request: Any, **_kwargs: Any) -> profile_pb.RunProfile:
        self.calls.append(("GetRunProfile", request))
        return self._wire_profile()

    async def CreateRunProfile(self, request: Any, **_kwargs: Any) -> profile_pb.RunProfile:
        self.calls.append(("CreateRunProfile", request))
        return self._wire_profile(name=request.name)

    async def CreateRunProfileFromRun(self, request: Any, **_kwargs: Any) -> profile_pb.RunProfile:
        self.calls.append(("CreateRunProfileFromRun", request))
        return self._wire_profile(name=request.name)

    async def DeleteRunProfile(
        self, request: Any, **_kwargs: Any
    ) -> run_service_pb.DeleteRunProfileResponse:
        self.calls.append(("DeleteRunProfile", request))
        return run_service_pb.DeleteRunProfileResponse(profile_id=request.profile_id)

    async def ImportRunProfiles(
        self, request: Any, **_kwargs: Any
    ) -> run_service_pb.ImportRunProfilesResponse:
        self.calls.append(("ImportRunProfiles", request))
        return run_service_pb.ImportRunProfilesResponse(
            profiles=[self._wire_profile(name=item.name) for item in request.profiles]
        )


class _FakeRepoStub:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    async def ListRepos(self, request: Any, **_kwargs: Any) -> session_service_pb.ListReposResponse:
        self.calls.append(("ListRepos", request))
        return session_service_pb.ListReposResponse(
            repos=[
                repo_pb.Repo(
                    canonical_ref="https://github.com/acme/repo.git",
                    name="repo",
                )
            ]
        )


class _FakeSessionStub:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    async def ListSessions(
        self, request: Any, **_kwargs: Any
    ) -> session_service_pb.ListSessionsResponse:
        self.calls.append(("ListSessions", request))
        created_ts = Timestamp()
        created_ts.FromDatetime(CREATED_AT)
        updated_ts = Timestamp()
        updated_ts.FromDatetime(CREATED_AT)
        return session_service_pb.ListSessionsResponse(
            sessions=[
                session_service_pb.SessionListItem(
                    session_id=str(UUID("77777777-7777-4777-8777-777777777777")),
                    lab_id=str(LAB_ID),
                    title="Exploration",
                    archived=False,
                    unlisted=False,
                    run_count=3,
                    created_at=created_ts,
                    updated_at=updated_ts,
                )
            ]
        )


class _FakeWorker:
    def __init__(self, resolution_payload_json: str | None = None) -> None:
        self.pause_calls: list[dict[str, Any]] = []
        self.wait_calls: list[tuple[str, str | None]] = []
        self.resolution_payload_json = resolution_payload_json

    async def request_pause(
        self,
        *,
        task_id: str,
        reason: str | None = None,
        input_schema_json: str | None = None,
        request_id: str,
    ) -> block_pb.RequestPauseResponse:
        self.pause_calls.append(
            {
                "task_id": task_id,
                "reason": reason,
                "input_schema_json": input_schema_json,
                "request_id": request_id,
            }
        )
        return block_pb.RequestPauseResponse(run_id=str(RUN_ID))

    async def wait_until_runnable(
        self, *, task_id: str, pause_request_id: str | None = None
    ) -> block_pb.GetTaskReadinessResponse:
        self.wait_calls.append((task_id, pause_request_id))
        response = block_pb.GetTaskReadinessResponse(
            run_id=str(RUN_ID),
            node_id="review",
            runnable=empty_pb2.Empty(),
        )
        if self.resolution_payload_json is not None:
            response.resolution_payload_json = self.resolution_payload_json
        return response


# ---------------------------------------------------------------------------
# Gate types: WebhookGateAction, WakeGateAction.memory_namespaces, input_schema
# ---------------------------------------------------------------------------


def test_webhook_gate_action_and_export() -> None:
    assert "WebhookGateAction" in athena.__all__

    action = WebhookGateAction("https://hooks.example.com/notify", secret_ref="slack_secret")
    assert action.HasField("webhook")
    assert action.webhook.url == "https://hooks.example.com/notify"
    assert action.webhook.secret_ref == "slack_secret"

    action_no_secret = WebhookGateAction(url="https://hooks.example.com/plain")
    assert action_no_secret.webhook.url == "https://hooks.example.com/plain"
    assert not action_no_secret.webhook.HasField("secret_ref")

    # Reject unknown / removed metadata bag
    with pytest.raises(TypeError):
        WebhookGateAction(
            action_params={"url": "https://hooks.example.com/x", "metadata": {"a": 1}}
        )


def test_wake_gate_action_memory_namespaces_and_gate_definition_input_schema() -> None:
    wake = WakeGateAction(
        action_params=WakeGateActionParams(
            context="Inspect loss spike",
            agent_mode="new_once",
            memory_namespaces=["experiments", "metrics"],
        )
    )
    assert list(wake.wake.memory_namespaces.names) == ["experiments", "metrics"]
    inherited = WakeGateAction(
        action_params=WakeGateActionParams(context="Check", agent_mode="new_once")
    )
    empty = WakeGateAction(
        action_params=WakeGateActionParams(
            context="Check", agent_mode="new_once", memory_namespaces=[]
        )
    )
    assert not inherited.wake.HasField("memory_namespaces")
    assert empty.wake.HasField("memory_namespaces")
    assert list(empty.wake.memory_namespaces.names) == []

    gate_pydantic = GateDefinition(
        name="approval",
        predicate=RunStatusPredicate(status="paused"),
        actions=[PauseGateAction()],
        input_schema=ApprovalDecision,
    )
    parsed_schema = json.loads(gate_pydantic.input_schema_json)
    assert parsed_schema["properties"]["approved"]["type"] == "boolean"

    raw_schema = {"type": "object", "properties": {"score": {"type": "number"}}}
    gate_dict = GateDefinition(
        name="dict-schema",
        predicate=RunStatusPredicate(status="paused"),
        actions=[WebhookGateAction("https://hooks.example.com/gate")],
        input_schema=raw_schema,
    )
    assert json.loads(gate_dict.input_schema_json) == raw_schema


# ---------------------------------------------------------------------------
# ctx.pause() and BlockWorkerClient.request_pause()
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ctx_pause_with_pydantic_dict_and_none_schemas() -> None:
    with activate_block_runtime_context(_pause_runtime()):
        await _check_pause_shapes()


def _pause_runtime() -> BlockRuntimeContext:
    from pathlib import Path
    from unittest.mock import AsyncMock

    return BlockRuntimeContext(
        worker=AsyncMock(),
        task_id="test",
        publish_input=AsyncMock(),
        hydrate_output=AsyncMock(),
        workspace_path=Path.cwd(),
        athena=None,
    )


@pytest.mark.asyncio
async def test_pause_replays_by_authored_occurrence() -> None:
    async def execute() -> list[str]:
        worker = _FakeWorker()
        with activate_block_runtime_context(_pause_runtime()):
            async with BlockContext(worker=worker, task_id="task") as ctx:  # type: ignore[arg-type]
                for _ in range(2):
                    await ctx.pause("approve")
        return [call["request_id"] for call in worker.pause_calls]

    first = await execute()
    assert len(set(first)) == 2
    assert await execute() == first


@pytest.mark.asyncio
async def test_review_model_alias_round_trip() -> None:
    class Decision(BaseModel):
        approved: bool = Field(alias="accept")

    schema = serialize_input_schema(Decision)
    payload = serialize_review_input(Decision(accept=True))
    assert schema and payload
    assert json.loads(schema)["required"] == list(json.loads(payload)) == ["accept"]
    worker = _FakeWorker(resolution_payload_json=payload)
    with activate_block_runtime_context(_pause_runtime()):
        async with BlockContext(worker=worker, task_id="task") as ctx:  # type: ignore[arg-type]
            decision = await ctx.pause(input_schema=Decision)
    assert decision.approved


def test_review_schema_and_input_preserve_exact_decimals() -> None:
    from decimal import Decimal

    from google.protobuf.timestamp_pb2 import Timestamp

    from athena._proto.run.v1 import run_pb2 as run_pb
    from athena._replay_identity import request_identity
    from athena._run_wire import _decode_snapshot

    exact = Decimal("9007199254740992.25")
    schema_json = '{"type":"object","properties":{"limit":{"const":9007199254740992.25}}}'
    snapshot = _decode_snapshot(
        run_pb.RunSnapshot(
            run_id=str(RUN_ID),
            lab_id=str(LAB_ID),
            workflow_key="wf",
            launch_source=run_pb.RunLaunchSource(
                published=run_pb.PublishedRunLaunchSource(
                    repo_id="repo",
                    repo_url="https://example.com/repo.git",
                    branch_name="main",
                    resolved_commit_sha="a" * 40,
                )
            ),
            resource_version=1,
            status=run_pb.RUN_STATUS_PAUSED,
            is_terminal=False,
            pause_input_schema_json=schema_json,
            held_input_schemas_json={"node-a": schema_json},
            created_at=Timestamp(seconds=1_700_000_000),
        )
    )
    assert snapshot.pause_input_schema is not None
    assert snapshot.pause_input_schema["properties"]["limit"]["const"] == exact
    assert snapshot.held_input_schemas["node-a"]["properties"]["limit"]["const"] == exact

    serialized = serialize_review_input({"limit": exact, "nested": [{"v": exact}]})
    assert serialized == '{"limit":9007199254740992.25,"nested":[{"v":9007199254740992.25}]}'
    assert request_identity(json.loads(serialized, parse_float=Decimal)) != request_identity(
        json.loads(
            serialize_review_input(
                {"limit": Decimal("9007199254740992.0"), "nested": [{"v": exact}]}
            )
            or "",
            parse_float=Decimal,
        )
    )
    with pytest.raises(ValueError, match="Out of range Decimal"):
        serialize_review_input({"limit": Decimal("NaN")})

    class ReviewFloat(BaseModel):
        value: float | None = None
        nested: list[float] = []

    with pytest.raises(ValueError, match="Out of range float"):
        serialize_review_input(ReviewFloat(value=float("nan")))
    with pytest.raises(ValueError, match="Out of range float"):
        serialize_review_input(ReviewFloat(nested=[float("inf")]))
    assert serialize_input_schema(
        {"type": "object", "properties": {"b": {"type": "number"}, "a": {"const": exact}}}
    ) == serialize_input_schema(
        {"properties": {"a": {"const": exact}, "b": {"type": "number"}}, "type": "object"}
    )


@pytest.mark.asyncio
async def test_pause_mapping_preserves_exact_decimals_and_schema_identity() -> None:
    from decimal import Decimal

    exact = Decimal("9007199254740992.25")
    worker = _FakeWorker(resolution_payload_json='{"limit":9007199254740992.25}')
    with activate_block_runtime_context(_pause_runtime()):
        async with BlockContext(worker=worker, task_id="task") as ctx:  # type: ignore[arg-type]
            first = await ctx.pause(
                "review",
                input_schema={"type": "object", "properties": {"limit": {"const": exact}}},
            )
            second = await ctx.pause(
                "review",
                input_schema={
                    "type": "object",
                    "properties": {"limit": {"const": Decimal("9007199254740992.0")}},
                },
            )
    assert first == {"limit": exact}
    assert isinstance(first["limit"], Decimal)
    assert second == {"limit": exact}
    assert worker.pause_calls[0]["request_id"] != worker.pause_calls[1]["request_id"]


@pytest.mark.asyncio
async def test_pause_rejects_asymmetric_aliases_before_dispatch() -> None:
    class Decision(BaseModel):
        approved: bool = Field(serialization_alias="accept")

    class Nested(BaseModel):
        decision: Decision

    worker = _FakeWorker()
    with activate_block_runtime_context(_pause_runtime()):
        async with BlockContext(worker=worker, task_id="task") as ctx:  # type: ignore[arg-type]
            for model in (Decision, Nested):
                with pytest.raises(
                    ValueError, match="matching validation and serialization aliases"
                ):
                    await ctx.pause(input_schema=model)
    assert worker.pause_calls == []


async def _check_pause_shapes() -> None:
    worker = _FakeWorker(resolution_payload_json='{"approved":true,"note":"looks good"}')
    ctx = BlockContext(run_id=RUN_ID, node_id="review", worker=worker, task_id="task-1")  # type: ignore[arg-type]

    decision = await ctx.pause("Need human signoff", input_schema=ApprovalDecision)
    assert isinstance(decision, ApprovalDecision)
    assert decision.approved is True
    assert decision.note == "looks good"
    assert worker.pause_calls[0]["reason"] == "Need human signoff"
    assert json.loads(worker.pause_calls[0]["input_schema_json"])["title"] == "ApprovalDecision"
    assert worker.pause_calls[0]["request_id"]
    assert worker.wait_calls == [("task-1", worker.pause_calls[0]["request_id"])]

    dict_result = await ctx.pause(
        "Need dict",
        input_schema={"type": "object", "properties": {"approved": {"type": "boolean"}}},
    )
    assert dict_result == {"approved": True, "note": "looks good"}

    bad_worker = _FakeWorker(resolution_payload_json='{"approved":"not-a-bool"}')
    bad_ctx = BlockContext(run_id=RUN_ID, node_id="review", worker=bad_worker, task_id="task-2")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        await bad_ctx.pause(input_schema=ApprovalDecision)

    empty_worker = _FakeWorker(resolution_payload_json=None)
    empty_ctx = BlockContext(run_id=RUN_ID, node_id="review", worker=empty_worker, task_id="task-3")  # type: ignore[arg-type]
    assert await empty_ctx.pause("simple pause") is None
    assert await empty_ctx.check_pause() is False
    await ctx.close()
    await bad_ctx.close()
    await empty_ctx.close()


@pytest.mark.asyncio
async def test_block_worker_client_request_pause_and_readiness_payload() -> None:
    class _FakeStub:
        def __init__(self) -> None:
            self.calls: list[tuple[str, Any]] = []

        async def RequestPause(self, request: Any, **_kwargs: Any) -> block_pb.RequestPauseResponse:
            self.calls.append(("RequestPause", request))
            return block_pb.RequestPauseResponse(run_id=str(RUN_ID))

        async def GetTaskReadiness(
            self, request: Any, **_kwargs: Any
        ) -> block_pb.GetTaskReadinessResponse:
            self.calls.append(("GetTaskReadiness", request))
            return block_pb.GetTaskReadinessResponse(
                run_id=str(RUN_ID),
                node_id="n1",
                runnable=empty_pb2.Empty(),
                resolution_payload_json='{"ok":true}',
            )

    class _DummyChannel:
        async def close(self) -> None:
            pass

    class _DummySyncChannel:
        def close(self) -> None:
            pass

    launch = BlockWorkerLaunch(
        endpoint="https://worker.local:443",
        channel_target="worker.local:443",
        worker_id="w-1",
        worker_version="1.0",
        protocol_revision=block_pb.BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V18,
        admission_token="tok",
        dispatch_id="d-1",
        execution_attempt_id="a-1",
        compute_endpoint_id="ce-1",
        compute_endpoint_backend_id="ceb-1",
    )
    stub = _FakeStub()
    client = BlockWorkerClient(
        launch,
        channel=_DummyChannel(),  # type: ignore[arg-type]
        stub=stub,  # type: ignore[arg-type]
        control_channel=_DummySyncChannel(),  # type: ignore[arg-type]
        control_stub=stub,  # type: ignore[arg-type]
    )
    client._fence = block_pb.WorkerFence(worker_id="w-1", worker_session_id="ws-1")
    client._task = block_pb.BlockTaskDescriptor(
        task_id="t-1",
        run_id=str(RUN_ID),
        node_id="n1",
    )

    pause_resp = await client.request_pause(
        task_id="t-1",
        request_id="review-a",
        reason="check metrics",
        input_schema_json='{"type":"object"}',
    )
    assert pause_resp.run_id == str(RUN_ID)
    assert stub.calls[0][0] == "RequestPause"
    assert stub.calls[0][1].reason == "check metrics"
    assert stub.calls[0][1].input_schema_json == '{"type":"object"}'

    request_id = stub.calls[0][1].request_id
    readiness = await client.wait_until_runnable(task_id="t-1", pause_request_id=request_id)
    assert stub.calls[-1][1].pause_request_id == request_id
    assert readiness.HasField("resolution_payload_json")
    assert readiness.resolution_payload_json == '{"ok":true}'


# ---------------------------------------------------------------------------
# Live Run control gRPC RPCs
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_live_run_control_grpc_methods() -> None:
    stub = _FakeRunStub()
    async with httpx.AsyncClient() as data_client:
        transport = GrpcRunTransport._from_stubs(run_stub=stub, data_client=data_client)
        manager = RunManager(transport=transport, lab_id=LAB_ID)
        run = await manager.get(RUN_ID)

        paused = await run.pause(idempotency_key="pause-1", reason="operator check")
        assert paused.status is RunStatus.PAUSED
        assert paused.pause_input_schema == {"type": "object", "required": ["approved"]}

        resumed_dict = await run.resume(
            {"approved": True}, expected_review_id="pause-1", idempotency_key="resume-1"
        )
        assert resumed_dict.status is RunStatus.RUNNING

        resumed_model = await run.resume(
            ApprovalDecision(approved=True, note="ship it"),
            expected_review_id="pause-2",
            idempotency_key="resume-2",
        )
        assert resumed_model.status is RunStatus.RUNNING

        killed = await run.kill_nodes(["node_b", "node_a"], idempotency_key="kill-nodes-1")
        assert killed.status is RunStatus.RUNNING

        released = await run.release_held_nodes(
            ["review"],
            input=ApprovalDecision(approved=True, note="go"),
            expected_review_ids=paused.held_review_ids,
            idempotency_key="release-1",
        )
        assert released.status is RunStatus.RUNNING
        await manager._aclose()

    by_name = {name: [] for name, _ in stub.calls}
    for name, req in stub.calls:
        by_name[name].append(req)

    assert by_name["PauseRun"][0].idempotency_key == "pause-1"
    assert by_name["PauseRun"][0].reason == "operator check"
    assert json.loads(by_name["ResumeRun"][0].input_json) == {"approved": True}
    assert json.loads(by_name["ResumeRun"][1].input_json) == {
        "approved": True,
        "note": "ship it",
    }
    assert list(by_name["KillNodes"][0].node_ids) == ["node_a", "node_b"]
    assert by_name["KillNodes"][0].idempotency_key == "kill-nodes-1"
    assert json.loads(by_name["ReleaseHeldNodes"][0].input_json) == {
        "approved": True,
        "note": "go",
    }


# ---------------------------------------------------------------------------
# Unified gRPC SDK Surfaces: Runs, Gates, Events, Notes, Artifacts, Metrics,
# Run Profiles, Repos, Sessions (identical on external & in-block clients)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_unified_grpc_sdk_managers_and_in_block_parity(tmp_path: Path) -> None:
    def data_handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["X-Signed"] == "ok"
        return httpx.Response(200, content=b"checkpoint-bytes")

    run_stub = _FakeRunStub()
    event_stub = _FakeRunEventStub()
    profile_stub = _FakeRunProfileStub()
    repo_stub = _FakeRepoStub()
    session_stub = _FakeSessionStub()

    async with httpx.AsyncClient(transport=httpx.MockTransport(data_handler)) as data_client:
        run_transport = GrpcRunTransport._from_stubs(
            run_stub=run_stub,
            event_stub=event_stub,
            profile_stub=profile_stub,
            data_client=data_client,
        )
        session_transport = GrpcSessionTransport._from_stubs(
            repo_stub=repo_stub,
            session_stub=session_stub,
            agent_stub=object(),
        )
        # No HTTP control-plane client injected — mirrors in-block ctx.athena!
        client = AthenaClient(
            _runs=RunManager(transport=run_transport, lab_id=LAB_ID),
            _session_transport=session_transport,
            _lab_id=LAB_ID,
        )

        with pytest.raises(RuntimeError, match="external"):
            client.lab(LAB_ID)

        # Runs & Events
        runs_page = await client.runs.list(status=RunStatus.RUNNING, limit=10, offset=0)
        assert isinstance(runs_page, RunListPage)
        assert runs_page.total == 1
        assert runs_page.runs[0].id == RUN_ID
        assert runs_page.runs[0].run_number == 7
        assert runs_page.runs[0].name == "baseline-train"

        run = await client.runs.get(RUN_ID)
        failed = await run.fail("manual abort", idempotency_key="fail-1")
        assert failed.status is RunStatus.FAILED
        deleted_id = await run.delete()
        assert deleted_id == RUN_ID
        deletion = run_stub.calls[-1][1]
        assert deletion.idempotency_key
        assert deletion.lab_id == str(LAB_ID)
        await run.delete(idempotency_key="delete-1")
        assert run_stub.calls[-1][1].idempotency_key == "delete-1"

        event_page = await run.events(page_size=25)
        assert len(event_page.events) == 1
        assert event_page.events[0].payload == {"value": 1.0}
        watched = [item async for item in run.watch_events()]
        assert len(watched) == 1
        assert watched[0].resume_token == "re1-tok"
        assert event_stub.calls[-1][1].start == event_pb.RUN_EVENT_WATCH_START_LATEST
        resumed = [item async for item in run.watch_events(resume_token=watched[0].resume_token)]
        assert resumed == watched
        assert event_stub.calls[-1][1].start == event_pb.RUN_EVENT_WATCH_START_UNSPECIFIED
        assert event_stub.calls[-1][1].resume_token == "re1-tok"
        with pytest.raises(ValueError, match="mutually exclusive"):
            run.watch_events(resume_token="re1-tok", start=event_pb.RUN_EVENT_WATCH_START_LATEST)

        # Live Gates on Run
        created_gate = await run.create_gate(
            GateDefinition(
                name="stop-on-fail",
                predicate=RunStatusPredicate(status="failed"),
                actions=[PauseGateAction()],
                input_schema=ApprovalDecision,
            ),
            idempotency_key="gate-create-1",
        )
        assert created_gate.id == GATE_ID
        gate_list = await run.list_gates(include_retired=True)
        assert gate_list.total == 1
        fetched_gate = await run.get_gate(GATE_ID)
        assert fetched_gate.predicate_summary == "run_status == failed"
        assert fetched_gate.id == GATE_ID
        await run.set_gate_budget(GATE_ID, 3, idempotency_key="budget-1")
        await run.set_gate_budget(GATE_ID, None, idempotency_key="budget-2")
        firings = await run.list_gate_firings(GATE_ID, before_sequence=42, limit=10)
        assert firings.has_more is False
        retired = await run.retire_gate(GATE_ID, idempotency_key="retire-1")
        assert retired.retired_from_sequence == 10

        # Notes
        notes_page = await client.notes.list(query="loss", namespaces=["alpha", "beta"], limit=5)
        assert isinstance(notes_page, NoteListPage)
        assert isinstance(notes_page.notes[0], athena.NotePreview)
        assert notes_page.notes[0].body_truncated
        assert notes_page.notes[0].namespace == "alpha"
        with pytest.raises(ValueError, match="namespace"):
            await client.notes.save(title="Invalid", body="", namespace=" ")
        assert notes_page.notes[0].id == NOTE_ID
        note = await client.notes.get(NOTE_ID, revision=2)
        assert isinstance(note, NoteRecord)
        saved = await client.notes.save(title="Run 1", body="# Notes", namespace="alpha")
        assert saved.namespace == "alpha"
        deleted_note_id = await client.notes.delete(NOTE_ID)
        assert deleted_note_id == NOTE_ID
        history = await client.notes.history(NOTE_ID, limit=10)
        assert isinstance(history, NoteHistoryPage)
        assert history.revisions[0].revision == 1
        graph = await client.notes.graph(namespaces=["alpha", "beta"])
        assert isinstance(graph, NoteGraph)
        assert graph.partial
        assert graph.nodes == [
            athena.NoteGraphNode(id=NOTE_ID, lab_id=LAB_ID, title="Run 1", namespace="alpha")
        ]
        assert graph.edges[0].target_kind == "run"
        assert await client.notes.namespaces() == ["alpha", "beta"]

        # Artifacts (metadata, lineage, and TransferCapability data-plane downloads)
        artifacts_page = await client.artifacts.list(run_id=RUN_ID, limit=25)
        assert isinstance(artifacts_page, ArtifactListPage)
        assert artifacts_page.artifacts[0].id == ARTIFACT_ID
        artifact = await client.artifacts.get(ARTIFACT_ID)
        assert isinstance(artifact, LabArtifact)
        assert artifact.metadata == {"epoch": 5}
        by_hash = await client.artifacts.by_hash("deadbeef")
        assert by_hash.content_hash == "deadbeef"
        lineage = await client.artifacts.lineage(ARTIFACT_ID)
        assert isinstance(lineage, ArtifactLineage)
        assert lineage.edges[0].relation == "produced_by"
        raw_bytes = await client.artifacts.read_bytes(ARTIFACT_ID)
        assert raw_bytes == b"checkpoint-bytes"
        dest_file = tmp_path / "downloaded" / "model.pt"
        saved_path = await client.artifacts.download(ARTIFACT_ID, dest_file)
        assert saved_path == dest_file
        assert dest_file.read_bytes() == b"checkpoint-bytes"

        # Metrics
        series = await client.metrics.series(run_ids=[RUN_ID], name="loss")
        assert len(series) == 1 and isinstance(series[0], MetricSeries)
        assert series[0].latest_step == 2.0
        points_page = await client.metrics.points(run_id=RUN_ID, name="loss", limit=50)
        assert isinstance(points_page, MetricPointsPage)
        assert points_page.points[0].value == 0.25
        assert points_page.truncated is True
        assert points_page.next_page_token == "cursor-2"
        second_page = await client.metrics.points(
            run_id=RUN_ID, name="loss", limit=50, page_token=points_page.next_page_token
        )
        assert second_page.truncated is False
        assert second_page.next_page_token is None
        progress = await client.metrics.latest_progress(RUN_ID)
        assert len(progress) == 1 and isinstance(progress[0], NodeProgress)
        assert progress[0].current == 5 and progress[0].total == 10

        # Run Profiles
        profile_summaries = await client.run_profiles.list()
        assert len(profile_summaries) == 1
        assert isinstance(profile_summaries[0], RunProfileSummary)
        fetched_profile = await client.run_profiles.get(profile_stub.profile_id)
        assert isinstance(fetched_profile, RunProfile)
        created_profile = await client.run_profiles.create("fast-v2", RunProfileSpec({}))
        assert created_profile.name == "fast-v2"
        from_run = await client.run_profiles.create_from_run(RUN_ID, "from-run")
        assert from_run.name == "from-run"
        imported = await client.run_profiles.import_profiles([("imp-1", RunProfileSpec({}))])
        assert imported[0].name == "imp-1"
        deleted_profile_id = await client.run_profiles.delete(profile_stub.profile_id)
        assert deleted_profile_id == profile_stub.profile_id

        # Repos & Sessions listing
        repos = await client.repos.list()
        assert len(repos) == 1 and repos[0].name == "repo"
        sessions = await client.sessions.list(include_archived=True, include_unlisted=False)
        assert len(sessions) == 1 and isinstance(sessions[0], SessionListItem)
        assert sessions[0].title == "Exploration" and sessions[0].run_count == 3

        await client.aclose()

    # Verify gRPC requests were sent (zero REST control-plane calls)
    rpc_names = [name for name, _ in run_stub.calls]
    for method in ("ListNotes", "GetNoteGraph"):
        request = next(value for name, value in run_stub.calls if name == method)
        assert list(request.namespaces) == ["alpha", "beta"]
    for expected in (
        "ListRuns",
        "FailRun",
        "DeleteRun",
        "CreateGate",
        "ListGates",
        "GetGate",
        "SetGateBudget",
        "ListGateFirings",
        "RetireGate",
        "ListNotes",
        "GetNote",
        "SaveNote",
        "DeleteNote",
        "ListNoteHistory",
        "GetNoteGraph",
        "ListNoteNamespaces",
        "ListArtifacts",
        "GetArtifactMetadata",
        "GetArtifactLineage",
        "AcquireArtifactDownload",
        "ListMetricSeries",
        "QueryMetricPoints",
        "GetLatestProgress",
    ):
        assert expected in rpc_names
    assert [name for name, _ in event_stub.calls] == [
        "QueryRunEvents",
        "WatchRunEvents",
        "WatchRunEvents",
    ]
    assert [name for name, _ in profile_stub.calls] == [
        "ListRunProfiles",
        "GetRunProfile",
        "CreateRunProfile",
        "CreateRunProfileFromRun",
        "ImportRunProfiles",
        "DeleteRunProfile",
    ]
    assert [name for name, _ in repo_stub.calls] == ["ListRepos"]
    assert [name for name, _ in session_stub.calls] == ["ListSessions"]


def test_out_of_scope_helpers_not_present() -> None:
    from athena import Session

    assert not hasattr(Session, "repo")


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", [False, True])
async def test_incomplete_download_preserves_destination(tmp_path: Path, cancel: bool) -> None:
    dest = tmp_path / "model.pt"
    dest.write_bytes(b"original")

    class BrokenStream(httpx.AsyncByteStream):
        async def __aiter__(self) -> Any:
            yield b"partial"
            assert dest.read_bytes() == b"original"
            if cancel:
                raise asyncio.CancelledError
            raise httpx.ReadError("interrupted")

    data = httpx.MockTransport(lambda _: httpx.Response(200, stream=BrokenStream()))
    async with httpx.AsyncClient(transport=data) as client:
        transport = GrpcRunTransport._from_stubs(
            run_stub=_FakeRunStub(),
            data_client=client,
            reconnect_grace_seconds=0,
        )
        with pytest.raises(asyncio.CancelledError if cancel else RunTransportError):
            await transport.download_artifact(ARTIFACT_ID, dest)
    assert list(tmp_path.iterdir()) == [dest]
    assert dest.read_bytes() == b"original"


@pytest.mark.asyncio
async def test_only_keyed_run_deletion_replays_a_lost_response() -> None:
    class LostResponse(_FakeRunStub):
        async def DeleteRun(self, request: Any, **_kwargs: Any) -> run_service_pb.DeleteRunResponse:
            response = await super().DeleteRun(request)
            if len(self.calls) == 1:
                raise grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE, details="lost receipt")
            return response

        async def DeleteNote(
            self, request: Any, **_kwargs: Any
        ) -> run_service_pb.DeleteNoteResponse:
            response = await super().DeleteNote(request)
            note_calls = [name for name, _ in self.calls if name == "DeleteNote"]
            if len(note_calls) == 1:
                raise grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE, details="lost receipt")
            return response

        async def DeleteRunProfile(
            self, request: Any, **_kwargs: Any
        ) -> run_service_pb.DeleteRunProfileResponse:
            self.calls.append(("DeleteRunProfile", request))
            raise grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE, details="lost receipt")

    stub = LostResponse()
    async with httpx.AsyncClient() as client:
        transport = GrpcRunTransport._from_stubs(
            run_stub=stub, profile_stub=stub, data_client=client
        )
        assert (
            await transport.delete_run(RUN_ID, lab_id=LAB_ID, idempotency_key="delete-123")
            == RUN_ID
        )
        assert stub.calls[0] == stub.calls[1]
        assert await transport.delete_note(NOTE_ID) == NOTE_ID
        assert stub.calls[2] == stub.calls[3]
        with pytest.raises(RunTransportError):
            await transport.delete_run_profile(_FakeRunProfileStub().profile_id)
        assert [name for name, _ in stub.calls] == [
            "DeleteRun",
            "DeleteRun",
            "DeleteNote",
            "DeleteNote",
            "DeleteRunProfile",
        ]


def test_event_and_firing_projections_preserve_zero_values_and_decimal_inputs() -> None:
    from decimal import Decimal

    from google.protobuf.timestamp_pb2 import Timestamp

    from athena._gate_event_transport import _event, _firing
    from athena._proto.run.v1 import gate_pb2 as gate_pb

    ts = Timestamp(seconds=1_767_225_600)
    zero_metric = _event(
        event_pb.RunEvent(
            event_id=1,
            run_id=str(RUN_ID),
            run_sequence=1,
            created_at=ts,
            metric=event_pb.MetricEvent(value=0.0),
        )
    )
    assert zero_metric.payload["value"] == 0.0

    zero_progress = _event(
        event_pb.RunEvent(
            event_id=2,
            run_id=str(RUN_ID),
            run_sequence=2,
            created_at=ts,
            progress=event_pb.ProgressEvent(current=0, total=10),
        )
    )
    assert zero_progress.payload["current"] == "0"
    assert zero_progress.payload["total"] == "10"

    firing = _firing(
        gate_pb.GateFiring(
            firing_id=str(GATE_ID),
            gate_id=str(GATE_ID),
            trigger_event=event_pb.RunEvent(
                event_id=3,
                run_id=str(RUN_ID),
                run_sequence=3,
                created_at=ts,
                metric=event_pb.MetricEvent(value=0.0),
            ),
            budget_before=profile_pb.GateBudget(remaining=1),
            budget_after=profile_pb.GateBudget(remaining=0),
            fired_at=ts,
            actions=[
                gate_pb.GateFiringAction(
                    action_index=0,
                    result=event_pb.GateActionResult(
                        action=profile_pb.GATE_ACTION_KIND_PAUSE,
                        status=event_pb.GATE_ACTION_STATUS_SUCCEEDED,
                    ),
                )
            ],
            decisions=[
                gate_pb.GateFiringDecision(
                    run_id=str(RUN_ID),
                    node_ids=["node-a"],
                    input_json='{"threshold": 0.12345678901234567890, "count": 0}',
                    resolved_at=ts,
                )
            ],
            has_open_reviews=True,
        )
    )
    assert firing.has_open_reviews is True
    assert firing.trigger_event.payload["value"] == 0.0
    assert firing.actions[0]["action_index"] == 0
    assert firing.decisions[0].input == {
        "threshold": Decimal("0.12345678901234567890"),
        "count": 0,
    }
    assert isinstance(firing.decisions[0].input["threshold"], Decimal)
