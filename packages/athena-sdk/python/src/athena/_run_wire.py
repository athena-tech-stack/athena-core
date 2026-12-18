"""Protobuf encoding, response validation and error mapping for Run services."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, cast
from uuid import UUID

import grpc
from google.protobuf.timestamp_pb2 import Timestamp

from athena._grpc_errors import (
    GrpcServiceFailure,
    failure_certainty_name,
    failure_kind_name,
    grpc_service_failure,
)
from athena._proto.common.v1 import errors_pb2 as errors_pb
from athena._proto.run.v1 import profile_pb2 as profile_pb
from athena._proto.run.v1 import run_pb2 as run_pb
from athena._proto.run.v1 import run_service_pb2 as service_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena._value_codec import (
    ProtoValueError,
)
from athena._value_codec import (
    decode_value as _decode_canonical_value,
)
from athena.runs import (
    AttachmentPreparingRevision,
    AttachmentPublishedRevision,
    AttachmentRunLaunchSource,
    AttachmentSourceRevision,
    AttachmentWorkflowSource,
    PublishedBranchWorkflowSource,
    PublishedCommitWorkflowSource,
    PublishedRunLaunchSource,
    RunFailure,
    RunFieldViolation,
    RunProfileSelection,
    RunProfileSelectionKind,
    RunProtocolError,
    RunSnapshot,
    RunStatus,
    RunSummary,
    RunTransportError,
)

_STATUS_BY_WIRE: dict[int, RunStatus] = {
    run_pb.RUN_STATUS_PREPARING: RunStatus.PREPARING,
    run_pb.RUN_STATUS_CREATED: RunStatus.CREATED,
    run_pb.RUN_STATUS_RUNNING: RunStatus.RUNNING,
    run_pb.RUN_STATUS_PAUSED: RunStatus.PAUSED,
    run_pb.RUN_STATUS_KILLING: RunStatus.KILLING,
    run_pb.RUN_STATUS_SUCCEEDED: RunStatus.SUCCEEDED,
    run_pb.RUN_STATUS_FAILED: RunStatus.FAILED,
    run_pb.RUN_STATUS_KILLED: RunStatus.KILLED,
}


def _encode_requested_source(
    source: AttachmentWorkflowSource
    | PublishedBranchWorkflowSource
    | PublishedCommitWorkflowSource,
) -> run_pb.RequestedRunSource:
    if isinstance(source, AttachmentWorkflowSource):
        return run_pb.RequestedRunSource(
            attachment=run_pb.AttachmentSelector(
                source_id=source.source_id,
                selection_version=source.selection_version,
            )
        )
    if isinstance(source, PublishedBranchWorkflowSource):
        return run_pb.RequestedRunSource(
            published_branch=run_pb.PublishedBranchSelector(
                repo_url=source.repo_url,
                branch_name=source.branch_name,
            )
        )
    if isinstance(source, PublishedCommitWorkflowSource):
        return run_pb.RequestedRunSource(
            published_commit=run_pb.PublishedCommitSelector(
                repo_url=source.repo_url,
                commit_sha=source.commit_sha,
            )
        )
    raise TypeError(f"unsupported Run source type: {type(source).__name__}")


def _encode_profile(selection: RunProfileSelection) -> profile_pb.RunProfileSelection:
    if selection.kind is RunProfileSelectionKind.DEFAULT:
        return profile_pb.RunProfileSelection(default_profile=profile_pb.DefaultRunProfile())
    if selection.kind is RunProfileSelectionKind.NO_PROFILE:
        return profile_pb.RunProfileSelection(no_profile=profile_pb.NoRunProfile())
    if selection.kind is RunProfileSelectionKind.SAVED:
        if selection.profile_id is None:
            raise RunProtocolError("saved Run profile selection omitted profile_id")
        saved = profile_pb.SavedRunProfile(profile_id=str(selection.profile_id))
        if selection.spec is not None:
            saved.overrides.CopyFrom(selection.spec.message)
        return profile_pb.RunProfileSelection(saved_profile=saved)
    if selection.kind is RunProfileSelectionKind.INLINE:
        if selection.spec is None:
            raise RunProtocolError("inline Run profile selection omitted spec")
        return profile_pb.RunProfileSelection(
            inline_profile=profile_pb.InlineRunProfile(spec=selection.spec.message)
        )
    raise RunProtocolError(f"unsupported Run profile selection: {selection.kind!r}")


def _decode_value(value: value_pb.Value, *, field_name: str) -> Any:
    try:
        return _decode_canonical_value(value, field_name=field_name)
    except ProtoValueError as exc:
        raise RunProtocolError(str(exc)) from exc


def _decode_run_summary(value: service_pb.RunSummary) -> RunSummary:
    if not value.HasField("created_at"):
        raise RunProtocolError("RunSummary omitted created_at")
    return RunSummary(
        id=_wire_uuid(value.run_id, field_name="RunSummary.run_id"),
        lab_id=_wire_uuid(value.lab_id, field_name="RunSummary.lab_id"),
        run_number=int(value.run_number),
        name=value.name if value.HasField("name") else None,
        workflow_key=value.workflow_key,
        status=_decode_status(value.status),
        is_terminal=bool(value.is_terminal),
        session_id=(
            _wire_uuid(value.session_id, field_name="RunSummary.session_id")
            if value.HasField("session_id")
            else None
        ),
        created_at=_decode_timestamp(value.created_at, field_name="RunSummary.created_at"),
        started_at=(
            _decode_timestamp(value.started_at, field_name="RunSummary.started_at")
            if value.HasField("started_at")
            else None
        ),
        completed_at=(
            _decode_timestamp(value.completed_at, field_name="RunSummary.completed_at")
            if value.HasField("completed_at")
            else None
        ),
    )


def _decode_optional_json_object(
    raw: str,
    *,
    field_name: str,
    parse_float: Any | None = None,
) -> dict[str, Any]:
    try:
        parsed = json.loads(raw, parse_float=parse_float)
    except ValueError as exc:
        raise RunProtocolError(f"{field_name} contained invalid JSON") from exc
    if not isinstance(parsed, dict):
        raise RunProtocolError(f"{field_name} must be a JSON object")
    return parsed


def _decode_snapshot(value: Any) -> RunSnapshot:
    if not isinstance(value, run_pb.RunSnapshot):
        raise RunProtocolError("Run service returned a non-RunSnapshot message")
    if not value.HasField("launch_source"):
        raise RunProtocolError("RunSnapshot omitted launch_source")
    if not value.HasField("created_at"):
        raise RunProtocolError("RunSnapshot omitted created_at")
    failure = _decode_required_failure(value.failure) if value.HasField("failure") else None
    try:
        schema = None
        if value.HasField("pause_input_schema_json"):
            schema = _decode_optional_json_object(
                value.pause_input_schema_json,
                field_name="RunSnapshot.pause_input_schema",
                parse_float=Decimal,
            )
        return RunSnapshot(
            id=_wire_uuid(value.run_id, field_name="RunSnapshot.run_id"),
            lab_id=_wire_uuid(value.lab_id, field_name="RunSnapshot.lab_id"),
            workflow_key=value.workflow_key,
            _launch_source=_decode_launch_source(value.launch_source),
            _resource_version=int(value.resource_version),
            status=_decode_status(value.status),
            is_terminal=value.is_terminal,
            failure=failure,
            held_node_ids=tuple(value.held_node_ids),
            pause_input_schema=schema,
            pause_review_id=value.pause_review_id if value.HasField("pause_review_id") else None,
            held_review_ids=dict(value.held_review_ids),
            held_input_schemas={
                node: _decode_optional_json_object(
                    raw,
                    field_name=f"RunSnapshot.held_input_schemas[{node!r}]",
                    parse_float=Decimal,
                )
                for node, raw in value.held_input_schemas_json.items()
            },
            created_at=_decode_timestamp(value.created_at, field_name="RunSnapshot.created_at"),
            started_at=(
                _decode_timestamp(value.started_at, field_name="RunSnapshot.started_at")
                if value.HasField("started_at")
                else None
            ),
            completed_at=(
                _decode_timestamp(value.completed_at, field_name="RunSnapshot.completed_at")
                if value.HasField("completed_at")
                else None
            ),
        )
    except (TypeError, ValueError) as exc:
        raise RunProtocolError(f"RunSnapshot violated the SDK contract: {exc}") from exc


def _decode_launch_source(
    value: run_pb.RunLaunchSource,
) -> PublishedRunLaunchSource | AttachmentRunLaunchSource:
    source_kind = value.WhichOneof("source")
    if source_kind == "published":
        published = value.published
        requested_ref = published.WhichOneof("requested_ref")
        try:
            if requested_ref == "branch_name":
                return PublishedRunLaunchSource(
                    repo_id=published.repo_id,
                    repo_url=published.repo_url,
                    requested_branch_name=published.branch_name,
                    resolved_commit_sha=published.resolved_commit_sha,
                )
            if requested_ref == "requested_commit_sha":
                return PublishedRunLaunchSource(
                    repo_id=published.repo_id,
                    repo_url=published.repo_url,
                    requested_commit_sha=published.requested_commit_sha,
                    resolved_commit_sha=published.resolved_commit_sha,
                )
        except (TypeError, ValueError) as exc:
            raise RunProtocolError(
                f"published Run launch source violated the SDK contract: {exc}"
            ) from exc
        raise RunProtocolError("published Run launch source omitted requested_ref")
    if source_kind == "attachment":
        attachment = value.attachment
        revision_kind = attachment.WhichOneof("revision")
        try:
            revision: AttachmentSourceRevision
            if revision_kind == "preparing":
                revision = AttachmentPreparingRevision(
                    observed_head_sha=attachment.preparing.observed_head_sha,
                    is_dirty=attachment.preparing.is_dirty,
                )
            elif revision_kind == "published":
                revision = AttachmentPublishedRevision(
                    commit_sha=attachment.published.commit_sha,
                )
            else:
                raise RunProtocolError("attachment Run launch source omitted revision")
            return AttachmentRunLaunchSource(
                attachment_id=_wire_uuid(
                    attachment.attachment_id,
                    field_name="RunLaunchSource.attachment.attachment_id",
                ),
                workspace_id=_wire_uuid(
                    attachment.workspace_id,
                    field_name="RunLaunchSource.attachment.workspace_id",
                ),
                authoring_context_id=_wire_uuid(
                    attachment.authoring_context_id,
                    field_name="RunLaunchSource.attachment.authoring_context_id",
                ),
                repo_id=attachment.repo_id,
                repo_url=attachment.repo_url,
                branch_name=attachment.branch_name,
                revision=revision,
            )
        except (TypeError, ValueError) as exc:
            raise RunProtocolError(
                f"attachment Run launch source violated the SDK contract: {exc}"
            ) from exc
    raise RunProtocolError("Run launch source omitted source")


def _decode_status(value: int) -> RunStatus:
    try:
        return _STATUS_BY_WIRE[value]
    except KeyError as exc:
        raise RunProtocolError(f"Run service returned unknown RunStatus value {value}") from exc


def _decode_required_failure(value: errors_pb.Failure) -> RunFailure:
    kind = failure_kind_name(value.kind)
    certainty = failure_certainty_name(value.certainty)
    if kind is None or certainty is None:
        raise RunProtocolError("Run failure contained an invalid kind or certainty")
    try:
        return RunFailure(
            kind=kind,
            code=value.code,
            message=value.message,
            retryable=value.retryable,
            certainty=certainty,
        )
    except (TypeError, ValueError) as exc:
        raise RunProtocolError(f"Run failure violated the SDK contract: {exc}") from exc


def _decode_timestamp(value: Timestamp, *, field_name: str) -> datetime:
    if value.nanos % 1_000:
        raise RunProtocolError(
            f"{field_name} has nanosecond precision that Python datetime cannot preserve"
        )
    try:
        decoded = cast(datetime, value.ToDatetime(tzinfo=UTC))
    except (OverflowError, ValueError) as exc:
        raise RunProtocolError(f"{field_name} contained an invalid timestamp") from exc
    if decoded.tzinfo is None:  # pragma: no cover - ToDatetime(tzinfo=UTC) guarantees this
        raise RunProtocolError(f"{field_name} was not timezone-aware")
    return cast(datetime, decoded)


def _wire_uuid(value: str, *, field_name: str) -> UUID:
    try:
        parsed = UUID(value)
    except (AttributeError, TypeError, ValueError) as exc:
        raise RunProtocolError(f"{field_name} was not a UUID") from exc
    if str(parsed) != value:
        raise RunProtocolError(f"{field_name} was not a canonical UUID")
    return parsed


def _service_error(exc: grpc.aio.AioRpcError, *, operation: str) -> RunTransportError:
    return _run_transport_error(grpc_service_failure(exc, operation=operation))


def _run_transport_error(failure: GrpcServiceFailure) -> RunTransportError:
    return RunTransportError(
        failure.message,
        kind=failure.kind,
        certainty=failure.certainty,
        retryable=failure.retryable,
        transport_status=failure.transport_status,
        error_code=failure.error_code,
        field_violations=tuple(
            RunFieldViolation(field=item.field, description=item.description)
            for item in failure.field_violations
        ),
    )
