"""Canonical Run Profile import transport coverage."""

from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import grpc
import pytest
from google.protobuf.timestamp_pb2 import Timestamp

from athena._proto.run.v1 import profile_pb2 as profile_pb
from athena._proto.run.v1 import run_service_pb2 as service_pb
from athena.run_profile_transport import GrpcRunProfileTransport, RunProfileManifestEntry
from athena.runs import RunProfileSpec, RunProtocolError, RunTransportError

LAB_ID = UUID("11111111-2222-4333-8444-555555555555")
PROFILE_ID = UUID("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")


@pytest.mark.asyncio
async def test_import_profiles_uses_one_typed_atomic_rpc() -> None:
    created_at = Timestamp()
    created_at.FromDatetime(datetime(2026, 7, 29, 12, 30, 45, 123456, tzinfo=UTC))
    stub = type("ProfileStub", (), {})()
    stub.ImportRunProfiles = AsyncMock(
        return_value=service_pb.ImportRunProfilesResponse(
            profiles=[
                profile_pb.RunProfile(
                    profile_id=str(PROFILE_ID),
                    lab_id=str(LAB_ID),
                    name="gpu-training",
                    spec=profile_pb.RunProfileSpec(),
                    created_at=created_at,
                )
            ]
        )
    )
    transport = GrpcRunProfileTransport._from_stub(
        stub,
        metadata=(("authorization", "Bearer token"),),
        timeout_s=12.0,
    )

    imported = await transport.import_profiles(
        LAB_ID,
        (
            RunProfileManifestEntry(
                name="gpu-training",
                spec=RunProfileSpec(
                    {
                        "config": {"overrides": [{"node": "train", "values": {"epochs": 200}}]},
                        "gate_policy": {
                            "gates": [
                                {
                                    "name": "wake-with-route",
                                    "predicate": {"type": "run_status", "status": "failed"},
                                    "actions": [
                                        {
                                            "action": "wake",
                                            "action_params": {
                                                "context": "Inspect the failure.",
                                                "agent_mode": "new_once",
                                                "model_selector": {
                                                    "model_key": "gemini-3.6-flash",
                                                    "connection": None,
                                                },
                                            },
                                        }
                                    ],
                                },
                                {
                                    "name": "wake-with-default",
                                    "predicate": {"type": "run_status", "status": "failed"},
                                    "actions": [
                                        {
                                            "action": "wake",
                                            "action_params": {
                                                "context": "Inspect with the default.",
                                                "agent_mode": "new_each",
                                                "model_selector": None,
                                            },
                                        }
                                    ],
                                },
                            ]
                        },
                    }
                ),
            ),
        ),
    )

    request = stub.ImportRunProfiles.await_args.args[0]
    assert isinstance(request, service_pb.ImportRunProfilesRequest)
    assert request.lab_id == str(LAB_ID)
    assert request.profiles[0].name == "gpu-training"
    assert request.profiles[0].spec.config_overrides[0].node == "train"
    selected_wake = request.profiles[0].spec.gate_policy.gates[0].actions[0].wake
    assert selected_wake.model_selector.model_key == "gemini-3.6-flash"
    assert not selected_wake.model_selector.HasField("connection_name")
    default_wake = request.profiles[0].spec.gate_policy.gates[1].actions[0].wake
    assert not default_wake.HasField("model_selector")
    assert stub.ImportRunProfiles.await_args.kwargs == {
        "metadata": (("authorization", "Bearer token"),),
        "timeout": 12.0,
    }
    assert imported[0].id == PROFILE_ID
    assert imported[0].lab_id == LAB_ID
    assert imported[0].created_at.microsecond == 123456


@pytest.mark.asyncio
async def test_import_rejects_unknown_profile_keys_before_rpc() -> None:
    stub = type("ProfileStub", (), {"ImportRunProfiles": AsyncMock()})()
    transport = GrpcRunProfileTransport._from_stub(stub)

    with pytest.raises(TypeError, match="gate_polciy"):
        await transport.import_profiles(
            LAB_ID,
            (
                RunProfileManifestEntry(
                    name="typo",
                    spec=RunProfileSpec({"gate_polciy": {"gates": []}}),
                ),
            ),
        )

    stub.ImportRunProfiles.assert_not_awaited()


@pytest.mark.parametrize(
    ("name", "spec", "error", "message"),
    [
        ("", RunProfileSpec({}), ValueError, "non-empty"),
        (" profile ", RunProfileSpec({}), ValueError, "trimmed"),
        ("profile", {}, TypeError, "must be RunProfileSpec"),
    ],
)
def test_manifest_entries_reject_ambiguous_names_and_untyped_specs(
    name: object,
    spec: object,
    error: type[Exception],
    message: str,
) -> None:
    with pytest.raises(error, match=message):
        RunProfileManifestEntry(name=name, spec=spec)  # type: ignore[arg-type]


@pytest.mark.parametrize("timeout", [True, 0, -1, float("nan"), "10"])
def test_profile_transport_rejects_ambiguous_rpc_deadlines(timeout: object) -> None:
    with pytest.raises(ValueError, match="finite positive number"):
        GrpcRunProfileTransport(object(), timeout_s=timeout)  # type: ignore[arg-type]


def test_profile_transport_constructs_generated_stub_with_normalized_options(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    channel = object()
    stub = object()
    factory = MagicMock(return_value=stub)
    monkeypatch.setattr("athena.run_profile_transport.run_grpc.RunProfileServiceStub", factory)

    transport = GrpcRunProfileTransport(
        channel,  # type: ignore[arg-type]
        metadata=(("authorization", "Bearer token"),),
        timeout_s=3,
    )

    factory.assert_called_once_with(channel)
    assert transport._profile_stub is stub
    assert transport._metadata == (("authorization", "Bearer token"),)
    assert transport._timeout_s == 3.0


@pytest.mark.asyncio
async def test_import_requires_non_nil_lab_and_non_empty_manifest() -> None:
    stub = type("ProfileStub", (), {"ImportRunProfiles": AsyncMock()})()
    transport = GrpcRunProfileTransport._from_stub(stub)

    with pytest.raises(ValueError, match="non-nil UUID"):
        await transport.import_profiles(UUID(int=0), ())
    with pytest.raises(ValueError, match="at least one profile"):
        await transport.import_profiles(LAB_ID, ())
    stub.ImportRunProfiles.assert_not_awaited()


def _returned_profile(
    *,
    name: str = "profile",
    profile_id: UUID = PROFILE_ID,
    lab_id: UUID = LAB_ID,
    include_spec: bool = True,
    include_created_at: bool = True,
) -> profile_pb.RunProfile:
    value = profile_pb.RunProfile(
        profile_id=str(profile_id),
        lab_id=str(lab_id),
        name=name,
    )
    if include_spec:
        value.spec.CopyFrom(profile_pb.RunProfileSpec())
    if include_created_at:
        value.created_at.FromDatetime(datetime(2026, 7, 29, tzinfo=UTC))
    return value


@pytest.mark.parametrize(
    ("response", "message"),
    [
        (object(), "unexpected response"),
        (service_pb.ImportRunProfilesResponse(), "cardinality"),
        (
            service_pb.ImportRunProfilesResponse(profiles=[_returned_profile(name="different")]),
            "preserve manifest order",
        ),
        (
            service_pb.ImportRunProfilesResponse(profiles=[_returned_profile(include_spec=False)]),
            "omitted spec",
        ),
        (
            service_pb.ImportRunProfilesResponse(
                profiles=[_returned_profile(include_created_at=False)]
            ),
            "omitted created_at",
        ),
        (
            service_pb.ImportRunProfilesResponse(
                profiles=[_returned_profile(profile_id=UUID(int=0))]
            ),
            "invalid resource identity",
        ),
        (
            service_pb.ImportRunProfilesResponse(
                profiles=[_returned_profile(lab_id=UUID("99999999-9999-4999-8999-999999999999"))]
            ),
            "invalid resource identity",
        ),
    ],
)
@pytest.mark.asyncio
async def test_import_fails_closed_on_non_atomic_or_corrupt_service_responses(
    response: object,
    message: str,
) -> None:
    stub = type(
        "ProfileStub",
        (),
        {"ImportRunProfiles": AsyncMock(return_value=response)},
    )()
    transport = GrpcRunProfileTransport._from_stub(stub)
    manifest = (RunProfileManifestEntry("profile", RunProfileSpec({})),)

    with pytest.raises(RunProtocolError, match=message):
        await transport.import_profiles(LAB_ID, manifest)


@pytest.mark.asyncio
async def test_import_maps_grpc_failure_to_typed_transport_error() -> None:
    stub = type(
        "ProfileStub",
        (),
        {
            "ImportRunProfiles": AsyncMock(
                side_effect=grpc.aio.AioRpcError(
                    grpc.StatusCode.UNAVAILABLE,
                    details="profile service offline",
                )
            )
        },
    )()
    transport = GrpcRunProfileTransport._from_stub(stub)

    with pytest.raises(RunTransportError) as captured:
        await transport.import_profiles(
            LAB_ID,
            (RunProfileManifestEntry("profile", RunProfileSpec({})),),
        )
    assert captured.value.retryable
    assert captured.value.transport_status == "unavailable"
    assert stub.ImportRunProfiles.await_count == 1
