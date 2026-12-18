"""Unit tests for the unified external AthenaClient (Lab API keys & Team API keys)."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

import httpx
import pytest

from athena import AthenaClient, CallerIdentity, LabSummary


class _DummyChannel:
    def __init__(self) -> None:
        self.closed = False

    def unary_unary(self, *_args: object, **_kwargs: object) -> object:
        return object()

    def unary_stream(self, *_args: object, **_kwargs: object) -> object:
        return object()

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_lab_api_key_connect_infers_lab_id_and_blocks_cross_lab_switch() -> None:
    team_id = uuid4()
    lab_id = uuid4()
    cred_id = uuid4()

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer ath_lab_testsecret"
        if request.url.path == "/api/v1/whoami":
            return httpx.Response(
                200,
                json={
                    "kind": "lab_api_key",
                    "credential_id": str(cred_id),
                    "name": "CI Key",
                    "team_id": str(team_id),
                    "lab_id": str(lab_id),
                    "lab_role_name": "editor",
                },
            )
        return httpx.Response(404)

    http_client = httpx.AsyncClient(
        base_url="http://localhost:8000",
        headers={"Authorization": "Bearer ath_lab_testsecret"},
        transport=httpx.MockTransport(handler),
    )
    data_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    channel = _DummyChannel()

    with pytest.raises(ValueError, match="bound to lab"):
        await AthenaClient.connect(
            api_key="ath_lab_testsecret",
            lab_id=uuid4(),
            _http_client=http_client,
            _channel=channel,  # type: ignore[arg-type]
            _data_client=data_client,
        )

    async with await AthenaClient.connect(
        api_key="ath_lab_testsecret",
        base_url="http://localhost:8000",
        _http_client=http_client,
        _channel=channel,  # type: ignore[arg-type]
        _data_client=data_client,
    ) as client:
        assert client.lab_id == lab_id
        assert isinstance(client.identity, CallerIdentity)
        assert client.identity.kind == "lab_api_key"
        with pytest.raises(ValueError, match="bound to lab"):
            client.lab(uuid4())

    await http_client.aclose()
    await data_client.aclose()


@pytest.mark.asyncio
async def test_team_api_key_lists_creates_and_scopes_into_lab() -> None:
    team_id = uuid4()
    lab_id = uuid4()
    creator_id = uuid4()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/whoami":
            return httpx.Response(
                200,
                json={
                    "kind": "team_api_key",
                    "credential_id": str(uuid4()),
                    "name": "Platform Integration",
                    "team_id": str(team_id),
                    "lab_id": None,
                    "team_role_name": "admin",
                },
            )
        if request.url.path == f"/api/v1/teams/{team_id}/labs" and request.method == "POST":
            return httpx.Response(
                201,
                json={
                    "id": str(lab_id),
                    "team_id": str(team_id),
                    "creator_id": str(creator_id),
                    "name": "sweep-v3",
                    "slug": "sweep-v3",
                    "description": "Automated sweep",
                    "default_branch": "main",
                    "daemon_status": "disconnected",
                    "created_at": "2026-11-23T00:00:00Z",
                    "updated_at": None,
                },
            )
        if request.url.path == f"/api/v1/teams/{team_id}/labs" and request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "total": 1,
                    "labs": [
                        {
                            "id": str(lab_id),
                            "team_id": str(team_id),
                            "creator_id": str(creator_id),
                            "name": "sweep-v3",
                            "slug": "sweep-v3",
                            "description": "Automated sweep",
                            "default_branch": "main",
                            "daemon_status": "disconnected",
                            "created_at": "2026-11-23T00:00:00Z",
                            "updated_at": None,
                        }
                    ],
                },
            )
        return httpx.Response(404)

    http_client = httpx.AsyncClient(
        base_url="http://localhost:8000",
        headers={"Authorization": "Bearer ath_team_testsecret"},
        transport=httpx.MockTransport(handler),
    )
    data_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    channel = _DummyChannel()

    client = await AthenaClient.connect(
        api_key="ath_team_testsecret",
        base_url="http://localhost:8000",
        _http_client=http_client,
        _channel=channel,  # type: ignore[arg-type]
        _data_client=data_client,
    )
    assert client.lab_id is None
    assert client.labs is not None
    created = await client.labs.create(name="sweep-v3", description="Automated sweep")
    assert isinstance(created, LabSummary)
    assert created.id == lab_id

    listed = await client.labs.list()
    assert len(listed) == 1
    assert listed[0].slug == "sweep-v3"

    lab_client = client.lab(created.id)
    assert lab_client.lab_id == lab_id
    await lab_client.aclose()
    assert not channel.closed

    await client.aclose()
    await http_client.aclose()
    await data_client.aclose()


@pytest.mark.asyncio
async def test_repl_connect_with_pinned_lab_skips_http_whoami() -> None:
    lab_id = uuid4()
    http_calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        http_calls.append(f"{request.method} {request.url.path}")
        return httpx.Response(500)

    http_client = httpx.AsyncClient(
        base_url="http://localhost:8000",
        headers={"Authorization": "Bearer eyJ-agent-jwt"},
        transport=httpx.MockTransport(handler),
    )
    data_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    channel = _DummyChannel()

    async with await AthenaClient.connect(
        api_key="eyJ-agent-jwt",
        _repl=True,
        base_url="http://localhost:8000",
        lab_id=lab_id,
        _channel=channel,  # type: ignore[arg-type]
        _data_client=data_client,
    ) as client:
        assert client.lab_id == lab_id
        assert client.identity is None
        assert client.labs is None
        assert client._http_client is None
        assert http_calls == []
        with pytest.raises(RuntimeError):
            client.lab(uuid4())

    await http_client.aclose()
    await data_client.aclose()


@pytest.mark.asyncio
async def test_connect_rejects_mcp_token_and_blank_key() -> None:
    with pytest.raises(ValueError, match="Lab MCP tokens"):
        await AthenaClient.connect(api_key="ath_mcp_secret")
    with pytest.raises(ValueError, match="api_key is required"):
        await AthenaClient.connect(api_key="   ")


@pytest.mark.asyncio
async def test_external_client_can_launch_workflow_without_block_runtime() -> None:
    from datetime import UTC, datetime

    from athena._session_transport_types import _RepoSnapshot
    from athena.runs import (
        PublishedBranchWorkflowSource,
        PublishedRunLaunchSource,
        RunManager,
        RunSnapshot,
        RunStatus,
    )

    lab_id = uuid4()
    run_id = uuid4()
    launched_requests: list[Any] = []

    class _FakeRunTransport:
        async def launch_run(self, request: Any) -> RunSnapshot:
            launched_requests.append(request)
            now = datetime.now(UTC)
            return RunSnapshot(
                id=run_id,
                lab_id=lab_id,
                workflow_key=request.workflow_key,
                _launch_source=PublishedRunLaunchSource(
                    repo_id="repo-1",
                    repo_url=request.source.repo_url,
                    resolved_commit_sha="a" * 40,
                    requested_branch_name=request.source.branch_name,
                ),
                _resource_version=1,
                status=RunStatus.RUNNING,
                is_terminal=False,
                failure=None,
                held_node_ids=(),
                created_at=now,
            )

        async def get_run(self, target_run_id: Any) -> RunSnapshot:
            raise AssertionError("unexpected get_run")

        async def watch_runs(self, *args: Any, **kwargs: Any) -> Any:
            raise AssertionError("unexpected watch_runs")

    class _FakeSessionTransport:
        async def get_repo(self, *, lab_id: Any, canonical_ref: str) -> _RepoSnapshot:
            return _RepoSnapshot(canonical_ref=canonical_ref, name="demo")

    runs = RunManager(
        transport=_FakeRunTransport(),  # type: ignore[arg-type]
        lab_id=lab_id,
    )
    client = AthenaClient(
        _runs=runs,
        _session_transport=_FakeSessionTransport(),  # type: ignore[arg-type]
        _lab_id=lab_id,
        _mode="external",
    )
    repo = await client.repos.get("github.com/org/demo")
    run = await repo.workflow("workflows/train.py:train", branch="main").run(lr=0.001)
    assert run.id == run_id
    assert len(launched_requests) == 1
    assert launched_requests[0].lab_id == lab_id
    assert launched_requests[0].workflow_key == "workflows/train.py:train"
    assert launched_requests[0].source == PublishedBranchWorkflowSource(
        repo_url="github.com/org/demo",
        branch_name="main",
    )
    assert launched_requests[0].inputs == {"lr": 0.001}
    assert launched_requests[0].idempotency_key.startswith("workflow.run:")


@pytest.mark.asyncio
async def test_labs_manager_maps_http_errors_to_sdk_errors() -> None:
    from athena.labs import LabsManager
    from athena.session_resources import AthenaClientError

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            403,
            json={"failure": {"code": "forbidden", "message": "Team key required"}},
        )

    async with httpx.AsyncClient(
        base_url="http://localhost:8000",
        transport=httpx.MockTransport(handler),
    ) as http_client:
        manager = LabsManager(http_client)
        with pytest.raises(AthenaClientError, match="Team key required"):
            await manager.create(name="blocked")
