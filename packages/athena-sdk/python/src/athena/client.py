"""Unified Athena client for both in-block execution (`ctx.athena`) and external SDK use."""

from __future__ import annotations

import os
from typing import Literal
from uuid import UUID

import grpc
import httpx

from athena._session_transport_types import SessionTransport
from athena.artifacts import ArtifactsReadManager
from athena.grpc_channel import grpc_channel_for_http_url
from athena.inference import InferenceConnections
from athena.labs import CallerIdentity, LabsManager
from athena.metrics import MetricsManager
from athena.notes import NotesManager
from athena.run_profiles import RunProfileManager
from athena.run_transport import GrpcRunTransport
from athena.runs import RunManager
from athena.session_resources import (
    AgentManager,
    RepoManager,
    SessionManager,
    SessionOrigin,
    _SessionCoordinator,
)
from athena.session_transport import GrpcSessionTransport

DEFAULT_API_URL = "https://buildathena.dev"


class AthenaClient:
    """Unified async Athena control-plane client.

    Inside executing blocks, the runtime injects this object via ``ctx.athena``.
    Outside blocks (scripts, CI, notebooks, services), connect with a Lab API
    key (``ath_lab_...``) or Team API key (``ath_team_...``) using
    :meth:`AthenaClient.connect`.
    """

    inference: InferenceConnections
    """Lab inference connection operations."""

    repos: RepoManager
    """Repository lookup operations for the active lab."""

    runs: RunManager
    """Independent workflow Run operations."""

    agents: AgentManager
    """Current managed Agent and exact cross-Session lookups."""

    sessions: SessionManager
    """Session creation and recovery operations."""

    labs: LabsManager | None
    """Lab metadata & Team-scoped lab CRUD (available on external clients)."""

    notes: NotesManager
    """Lab-scoped Notes operations."""

    artifacts: ArtifactsReadManager
    """Read-only lab artifact metadata, lineage, and byte download operations."""

    metrics: MetricsManager
    """Read-only Run metric series, points & latest progress."""

    run_profiles: RunProfileManager
    """Immutable lab-scoped Run Profile operations."""

    __slots__ = (
        "_channel",
        "_coordinator",
        "_data_client",
        "_http_client",
        "_identity",
        "_lab_id",
        "_mode",
        "_owns_transports",
        "_run_transport",
        "_session_transport",
        "agents",
        "artifacts",
        "inference",
        "labs",
        "metrics",
        "notes",
        "repos",
        "run_profiles",
        "runs",
        "sessions",
    )

    def __init__(
        self,
        *,
        _runs: RunManager,
        _session_transport: SessionTransport,
        _lab_id: UUID | None,
        _mode: Literal["external", "attempt", "repl"] = "attempt",
        _labs: LabsManager | None = None,
        _identity: CallerIdentity | None = None,
        _channel: grpc.aio.Channel | None = None,
        _http_client: httpx.AsyncClient | None = None,
        _data_client: httpx.AsyncClient | None = None,
        _owns_transports: bool = False,
    ) -> None:
        coordinator = _SessionCoordinator(
            transport=_session_transport,
            lab_id=None if _mode == "attempt" else _lab_id,
            runs=_runs,
        )
        self._mode = _mode
        run_transport = _runs._transport
        self._coordinator = coordinator
        self._lab_id = _lab_id
        self._run_transport = run_transport
        self._session_transport = _session_transport
        self._identity = _identity
        self._channel = _channel
        self._http_client = _http_client
        self._data_client = _data_client
        self._owns_transports = _owns_transports
        self.inference = InferenceConnections(_session_transport, _lab_id)
        self.runs = _runs
        self.repos = RepoManager(coordinator)
        self.sessions = SessionManager(coordinator)
        self.agents = AgentManager(coordinator)
        self.labs = _labs
        self.notes = NotesManager(run_transport, lab_id=_lab_id)
        self.artifacts = ArtifactsReadManager(run_transport, lab_id=_lab_id)
        self.metrics = MetricsManager(run_transport)
        self.run_profiles = RunProfileManager(run_transport, lab_id=_lab_id)

    @classmethod
    async def connect(
        cls,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        lab_id: UUID | str | None = None,
        timeout_s: float | None = None,
        _repl: bool = False,
        _http_client: httpx.AsyncClient | None = None,
        _channel: grpc.aio.Channel | None = None,
        _data_client: httpx.AsyncClient | None = None,
    ) -> AthenaClient:
        """Connect to Athena using a Lab API key (`ath_lab_...`) or Team API key (`ath_team_...`).

        Falls back to ``ATHENA_API_KEY`` and ``ATHENA_API_URL`` environment variables.
        """

        resolved_key = (
            api_key if api_key is not None else os.environ.get("ATHENA_API_KEY", "")
        ).strip()
        if not resolved_key:
            raise ValueError("api_key is required (or set ATHENA_API_KEY)")
        if resolved_key.startswith("ath_mcp_"):
            raise ValueError(
                "Lab MCP tokens (ath_mcp_...) cannot be used with AthenaClient; use a Lab or Team API key"
            )

        resolved_url = (
            (
                base_url
                if base_url is not None
                else os.environ.get("ATHENA_API_URL", DEFAULT_API_URL)
            )
            .strip()
            .rstrip("/")
        )
        if not resolved_url:
            raise ValueError("base_url must not be empty")

        owns_http = (not _repl) and _http_client is None
        owns_data = _data_client is None
        owns_channel = _channel is None
        http_client: httpx.AsyncClient | None = None if _repl else _http_client
        data_client: httpx.AsyncClient | None = _data_client
        channel: grpc.aio.Channel | None = _channel

        try:
            if not _repl and http_client is None:
                http_client = httpx.AsyncClient(
                    base_url=resolved_url,
                    headers={"Authorization": f"Bearer {resolved_key}"},
                    timeout=timeout_s if timeout_s is not None else 30.0,
                )
            if data_client is None:
                data_client = httpx.AsyncClient(
                    timeout=timeout_s if timeout_s is not None else 60.0,
                )
            if channel is None:
                channel = grpc_channel_for_http_url(resolved_url)

            labs_manager: LabsManager | None = None
            explicit_lab = UUID(str(lab_id)) if lab_id is not None else None
            identity: CallerIdentity | None = None
            if _repl:
                if explicit_lab is None:
                    raise ValueError("REPL requires a pinned lab_id")
                resolved_lab_id = explicit_lab
            else:
                assert http_client is not None
                labs_manager = LabsManager(http_client)
                identity = await labs_manager.whoami()
                if identity.team_id is not None:
                    labs_manager = LabsManager(http_client, team_id=identity.team_id)
                if explicit_lab is not None and identity.lab_id not in (None, explicit_lab):
                    raise ValueError(
                        f"Lab API key is bound to lab {identity.lab_id}, cannot switch to {explicit_lab}"
                    )
                resolved_lab_id = explicit_lab or identity.lab_id

            metadata = (("authorization", f"Bearer {resolved_key}"),)
            run_transport = GrpcRunTransport(
                channel,
                data_client=data_client,
                metadata=metadata,
                timeout_s=timeout_s,
            )
            session_transport = GrpcSessionTransport(
                channel,
                metadata=metadata,
                timeout_s=timeout_s,
            )
            runs = RunManager(
                transport=run_transport,
                lab_id=resolved_lab_id,
            )
            return cls(
                _runs=runs,
                _mode="repl" if _repl else "external",
                _session_transport=session_transport,
                _lab_id=resolved_lab_id,
                _labs=labs_manager,
                _identity=identity,
                _channel=channel if owns_channel else None,
                _http_client=http_client if owns_http else None,
                _data_client=data_client if owns_data else None,
                _owns_transports=owns_http or owns_data or owns_channel,
            )
        except BaseException:
            try:
                if owns_http and http_client is not None:
                    await http_client.aclose()
            finally:
                try:
                    if owns_data and data_client is not None:
                        await data_client.aclose()
                finally:
                    if owns_channel and channel is not None:
                        await channel.close()
            raise

    @property
    def lab_id(self) -> UUID | None:
        """The active lab ID bound to this client, if any."""

        return self._lab_id

    @property
    def identity(self) -> CallerIdentity | None:
        """Caller identity resolved at connection time for external clients."""

        return self._identity

    def lab(self, lab_id: UUID | str) -> AthenaClient:
        """Return a lab-scoped ``AthenaClient`` sharing this client's underlying connections."""

        target_lab = UUID(str(lab_id))
        if (
            self._identity is not None
            and self._identity.lab_id is not None
            and self._identity.lab_id != target_lab
        ):
            raise ValueError(
                f"Lab API key is bound to lab {self._identity.lab_id}, cannot switch to {target_lab}"
            )
        if self._mode != "external":
            raise RuntimeError(
                "lab() requires an external AthenaClient created via AthenaClient.connect()"
            )
        return AthenaClient(
            _mode="external",
            _runs=RunManager(
                transport=self._run_transport,
                lab_id=target_lab,
            ),
            _session_transport=self._session_transport,
            _lab_id=target_lab,
            _labs=self.labs,
            _identity=self._identity,
            _channel=self._channel,
            _http_client=self._http_client,
            _data_client=self._data_client,
            _owns_transports=False,
        )

    def set_token(self, token: str) -> None:
        """Update the bearer token across this client's transports in-place."""

        if not token or not token.strip():
            raise ValueError("token must be a non-empty string")
        metadata = (("authorization", f"Bearer {token}"),)
        self._run_transport.set_metadata(metadata)
        self._session_transport.set_metadata(metadata)
        if self._http_client is not None:
            self._http_client.headers["Authorization"] = f"Bearer {token}"

    async def origin(self) -> SessionOrigin:
        """Return the exact Session/Agent proven by parent Run provenance."""

        return await self._coordinator.origin()

    async def aclose(self) -> None:
        """Close local tasks and owned network transports."""

        await self._aclose()

    async def _aclose(self) -> None:
        """Stop runtime-owned local tasks and close owned external transports."""

        try:
            await self.runs._aclose()
        finally:
            if self._owns_transports:
                try:
                    if self._http_client is not None:
                        await self._http_client.aclose()
                finally:
                    try:
                        if self._data_client is not None:
                            await self._data_client.aclose()
                    finally:
                        if self._channel is not None:
                            await self._channel.close()

    async def __aenter__(self) -> AthenaClient:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.aclose()


__all__ = ["AthenaClient", "DEFAULT_API_URL"]
