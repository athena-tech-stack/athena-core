"""External HTTP resource manager for Team/Lab metadata and credential introspection."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import httpx

from athena.session_resources import AthenaClientError, AthenaClientUnavailable


@dataclass(frozen=True, slots=True)
class CallerIdentity:
    """Identity resolved from ``GET /api/v1/whoami``."""

    kind: str
    team_id: UUID | None = None
    lab_id: UUID | None = None
    credential_id: UUID | None = None
    user_id: UUID | None = None
    name: str | None = None
    team_role_name: str | None = None
    lab_role_name: str | None = None


@dataclass(frozen=True, slots=True)
class LabSummary:
    """Lab metadata returned by the control API."""

    id: UUID
    team_id: UUID
    creator_id: UUID
    name: str
    slug: str
    description: str | None
    default_branch: str
    daemon_status: str
    created_at: str
    updated_at: str | None


def _parse_uuid_opt(value: Any) -> UUID | None:
    if value is None:
        return None
    return UUID(str(value))


def _parse_lab(payload: dict[str, Any]) -> LabSummary:
    return LabSummary(
        id=UUID(str(payload["id"])),
        team_id=UUID(str(payload["team_id"])),
        creator_id=UUID(str(payload["creator_id"])),
        name=str(payload["name"]),
        slug=str(payload["slug"]),
        description=payload.get("description"),
        default_branch=str(payload.get("default_branch", "main")),
        daemon_status=str(payload.get("daemon_status", "disconnected")),
        created_at=str(payload["created_at"]),
        updated_at=payload.get("updated_at"),
    )


class LabsManager:
    """Async HTTP manager for listing, inspecting, creating, and updating Labs."""

    __slots__ = ("_http", "_team_id")

    def __init__(self, http_client: httpx.AsyncClient, *, team_id: UUID | None = None) -> None:
        self._http = http_client
        self._team_id = team_id

    async def _request_json(
        self,
        method: str,
        path: str,
        *,
        json: dict[str, Any] | None = None,
        retryable: bool = False,
    ) -> Any:
        attempts = 3 if retryable else 1
        for attempt in range(attempts):
            try:
                response = await self._http.request(method, path, json=json)
            except httpx.TransportError as exc:
                if retryable and attempt + 1 < attempts:
                    await asyncio.sleep(0.1 * (2**attempt))
                    continue
                raise AthenaClientUnavailable(f"Lab API request failed: {exc}") from exc
            if response.status_code >= 400:
                if (
                    retryable
                    and response.status_code in {429, 502, 503, 504}
                    and attempt + 1 < attempts
                ):
                    await asyncio.sleep(0.1 * (2**attempt))
                    continue
                message = f"Lab API request failed with HTTP {response.status_code}"
                try:
                    body = response.json()
                except ValueError:
                    body = None
                if isinstance(body, dict):
                    failure = body.get("failure")
                    if isinstance(failure, dict) and isinstance(failure.get("message"), str):
                        message = failure["message"]
                    elif isinstance(body.get("detail"), str):
                        message = body["detail"]
                if response.status_code in {429, 502, 503, 504}:
                    raise AthenaClientUnavailable(message)
                raise AthenaClientError(message)
            return response.json()
        raise AthenaClientUnavailable("Lab API request failed")

    async def whoami(self) -> CallerIdentity:
        """Return the authenticated caller's scope and role metadata."""

        data = await self._request_json("GET", "/api/v1/whoami", retryable=True)
        return CallerIdentity(
            kind=str(data["kind"]),
            team_id=_parse_uuid_opt(data.get("team_id")),
            lab_id=_parse_uuid_opt(data.get("lab_id")),
            credential_id=_parse_uuid_opt(data.get("credential_id")),
            user_id=_parse_uuid_opt(data.get("user_id")),
            name=data.get("name"),
            team_role_name=data.get("team_role_name"),
            lab_role_name=data.get("lab_role_name"),
        )

    async def list(self, *, team_id: UUID | str | None = None) -> list[LabSummary]:
        """List visible labs for the bound or specified team."""

        resolved_team = UUID(str(team_id)) if team_id is not None else self._team_id
        path = (
            f"/api/v1/teams/{resolved_team}/labs" if resolved_team is not None else "/api/v1/labs"
        )
        payload = await self._request_json("GET", path, retryable=True)
        return [_parse_lab(item) for item in payload.get("labs", [])]

    async def get(self, lab_id: UUID | str) -> LabSummary:
        """Fetch one lab by ID."""

        payload = await self._request_json(
            "GET", f"/api/v1/labs/{UUID(str(lab_id))}", retryable=True
        )
        return _parse_lab(payload)

    async def create(
        self,
        *,
        name: str,
        description: str | None = None,
        team_id: UUID | str | None = None,
    ) -> LabSummary:
        """Create a new lab in the bound or specified team (requires Team API key or user auth)."""

        resolved_team = UUID(str(team_id)) if team_id is not None else self._team_id
        path = (
            f"/api/v1/teams/{resolved_team}/labs" if resolved_team is not None else "/api/v1/labs"
        )
        body: dict[str, Any] = {"name": name}
        if description is not None:
            body["description"] = description
        payload = await self._request_json("POST", path, json=body)
        return _parse_lab(payload)

    async def update(
        self,
        lab_id: UUID | str,
        *,
        name: str | None = None,
        description: str | None = None,
    ) -> LabSummary:
        """Update a lab's name or description."""

        body: dict[str, Any] = {}
        if name is not None:
            body["name"] = name
        if description is not None:
            body["description"] = description
        payload = await self._request_json("PATCH", f"/api/v1/labs/{UUID(str(lab_id))}", json=body)
        return _parse_lab(payload)


__all__ = ["CallerIdentity", "LabSummary", "LabsManager"]
