"""Typed Run Profile service adapter."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import grpc

from athena._proto.run.v1 import profile_pb2 as profile_pb
from athena._proto.run.v1 import run_service_pb2 as service_pb
from athena._proto.run.v1 import run_service_pb2_grpc as run_grpc
from athena._run_rpc import GrpcMetadata, _RunRpc
from athena._run_wire import (
    _decode_timestamp,
    _wire_uuid,
)
from athena.run_profiles import (
    RunProfile,
    RunProfileSpec,
    RunProfileSummary,
)
from athena.runs import (
    RunProtocolError,
)


@dataclass(frozen=True, slots=True)
class RunProfileManifestEntry:
    """One named Profile in an atomic import manifest."""

    name: str
    spec: RunProfileSpec

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise ValueError("Run Profile import name must be non-empty")
        if self.name != self.name.strip():
            raise ValueError("Run Profile import name must be trimmed")
        if not isinstance(self.spec, RunProfileSpec):
            raise TypeError("Run Profile import spec must be RunProfileSpec")


class GrpcRunProfileTransport(_RunRpc):
    """Caller-owned channel for immutable Run Profile resources."""

    def __init__(
        self,
        channel: grpc.aio.Channel,
        *,
        metadata: GrpcMetadata = (),
        timeout_s: float | None = None,
        reconnect_grace_seconds: int | None = None,
    ) -> None:
        super().__init__(metadata, timeout_s, reconnect_grace_seconds)
        self._profile_stub: Any = run_grpc.RunProfileServiceStub(channel)

    @classmethod
    def _from_stub(
        cls, stub: Any, *, metadata: GrpcMetadata = (), timeout_s: float | None = None
    ) -> GrpcRunProfileTransport:
        instance = object.__new__(cls)
        _RunRpc.__init__(instance, metadata, timeout_s)
        instance._profile_stub = stub
        return instance

    async def import_profiles(
        self,
        lab_id: UUID,
        profiles: Sequence[RunProfileManifestEntry],
    ) -> tuple[RunProfile, ...]:
        """Atomically import one named manifest on a caller-owned channel."""
        return tuple(
            await self.import_run_profiles(
                lab_id=lab_id, profiles=[(p.name, p.spec) for p in profiles]
            )
        )

    async def list_run_profiles(self, lab_id: UUID) -> list[RunProfileSummary]:
        response = await self._unary(
            self._profile_stub.ListRunProfiles,
            service_pb.ListRunProfilesRequest(lab_id=str(lab_id)),
            operation="list Run profiles",
            replay=True,
        )
        if not isinstance(response, service_pb.ListRunProfilesResponse):
            raise RunProtocolError("ListRunProfiles returned an unexpected response")
        return [_decode_run_profile_summary(item) for item in response.profiles]

    async def get_run_profile(self, profile_id: UUID) -> RunProfile:
        response = await self._unary(
            self._profile_stub.GetRunProfile,
            service_pb.GetRunProfileRequest(profile_id=str(profile_id)),
            operation="get Run profile",
            replay=True,
        )
        if not isinstance(response, profile_pb.RunProfile):
            raise RunProtocolError("GetRunProfile returned an unexpected response")
        return _decode_run_profile(response)

    async def create_run_profile(
        self,
        *,
        lab_id: UUID,
        name: str,
        spec: RunProfileSpec,
    ) -> RunProfile:
        response = await self._unary(
            self._profile_stub.CreateRunProfile,
            service_pb.CreateRunProfileRequest(
                lab_id=str(lab_id),
                name=name,
                spec=spec.message,
            ),
            operation="create Run profile",
            replay=False,
        )
        if not isinstance(response, profile_pb.RunProfile):
            raise RunProtocolError("CreateRunProfile returned an unexpected response")
        return _decode_run_profile(response)

    async def create_run_profile_from_run(
        self,
        *,
        lab_id: UUID,
        run_id: UUID,
        name: str,
    ) -> RunProfile:
        response = await self._unary(
            self._profile_stub.CreateRunProfileFromRun,
            service_pb.CreateRunProfileFromRunRequest(
                lab_id=str(lab_id),
                run_id=str(run_id),
                name=name,
            ),
            operation="create Run profile from Run",
            replay=False,
        )
        if not isinstance(response, profile_pb.RunProfile):
            raise RunProtocolError("CreateRunProfileFromRun returned an unexpected response")
        return _decode_run_profile(response)

    async def delete_run_profile(self, profile_id: UUID) -> UUID:
        response = await self._unary(
            self._profile_stub.DeleteRunProfile,
            service_pb.DeleteRunProfileRequest(profile_id=str(profile_id)),
            operation="delete Run profile",
            replay=False,
        )
        if not isinstance(response, service_pb.DeleteRunProfileResponse):
            raise RunProtocolError("DeleteRunProfile returned an unexpected response")
        return _wire_uuid(response.profile_id, field_name="DeleteRunProfileResponse.profile_id")

    async def import_run_profiles(
        self,
        *,
        lab_id: UUID,
        profiles: Sequence[tuple[str, RunProfileSpec]],
    ) -> list[RunProfile]:
        if not isinstance(lab_id, UUID) or lab_id.int == 0:
            raise ValueError("Run Profile import lab_id must be a non-nil UUID")
        if not profiles:
            raise ValueError("Run Profile import requires at least one profile")
        response = await self._unary(
            self._profile_stub.ImportRunProfiles,
            service_pb.ImportRunProfilesRequest(
                lab_id=str(lab_id),
                profiles=[
                    service_pb.RunProfileImport(name=name, spec=spec.message)
                    for name, spec in profiles
                ],
            ),
            operation="import Run profiles",
            replay=False,
        )
        return _decode_imported_run_profiles(
            response,
            expected_names=[name for name, _ in profiles],
            expected_lab_id=lab_id,
        )


def _decode_run_profile_summary(value: profile_pb.RunProfileSummary) -> RunProfileSummary:
    if not value.HasField("created_at"):
        raise RunProtocolError("RunProfileSummary omitted created_at")
    return RunProfileSummary(
        id=_wire_uuid(value.profile_id, field_name="RunProfileSummary.profile_id"),
        name=value.name,
        created_at=_decode_timestamp(value.created_at, field_name="RunProfileSummary.created_at"),
    )


def _decode_run_profile(value: profile_pb.RunProfile) -> RunProfile:
    if not value.HasField("spec"):
        raise RunProtocolError("RunProfile omitted spec")
    if not value.HasField("created_at"):
        raise RunProtocolError("RunProfile omitted created_at")
    return RunProfile(
        id=_wire_uuid(value.profile_id, field_name="RunProfile.profile_id"),
        lab_id=_wire_uuid(value.lab_id, field_name="RunProfile.lab_id"),
        name=value.name,
        spec=RunProfileSpec._from_message(value.spec),
        created_at=_decode_timestamp(value.created_at, field_name="RunProfile.created_at"),
    )


def _decode_imported_run_profiles(
    response: Any,
    *,
    expected_names: Sequence[str],
    expected_lab_id: UUID,
) -> list[RunProfile]:
    if not isinstance(response, service_pb.ImportRunProfilesResponse):
        raise RunProtocolError("Run Profile service returned an unexpected response")
    if len(response.profiles) != len(expected_names):
        raise RunProtocolError("Run Profile import response did not preserve manifest cardinality")
    decoded: list[RunProfile] = []
    for index, (expected_name, value) in enumerate(
        zip(expected_names, response.profiles, strict=True)
    ):
        field = f"ImportRunProfilesResponse.profiles[{index}]"
        if value.name != expected_name:
            raise RunProtocolError(f"{field}.name did not preserve manifest order")
        if not value.HasField("spec"):
            raise RunProtocolError(f"{field} omitted spec")
        if not value.HasField("created_at"):
            raise RunProtocolError(f"{field} omitted created_at")
        profile_id = _wire_uuid(value.profile_id, field_name=f"{field}.profile_id")
        returned_lab_id = _wire_uuid(value.lab_id, field_name=f"{field}.lab_id")
        if profile_id.int == 0 or returned_lab_id != expected_lab_id:
            raise RunProtocolError(f"{field} returned invalid resource identity")
        decoded.append(_decode_run_profile(value))
    return decoded
