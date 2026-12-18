"""Decode Session gRPC responses into SDK snapshots and transcript items."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID

from google.protobuf.timestamp_pb2 import Timestamp

from athena._proto.common.v1 import errors_pb2 as errors_pb
from athena._proto.common.v1 import permissions_pb2 as permissions_pb
from athena._proto.session.v1 import agent_pb2 as agent_pb
from athena._proto.session.v1 import repo_pb2 as repo_pb
from athena._proto.session.v1 import session_pb2 as session_pb
from athena._proto.session.v1 import session_service_pb2 as service_pb
from athena._session_transport_types import (
    _ActionSubmissionSnapshot,
    _AgentItemPageSnapshot,
    _AgentLifecycleReceiptSnapshot,
    _AgentPageSnapshot,
    _AgentSnapshot,
    _AgentStopReceiptSnapshot,
    _HumanSubmissionSnapshot,
    _ManagedSubmissionSnapshot,
    _ReceiptSnapshot,
    _RelativeSnapshot,
    _RepoSnapshot,
    _ResponseReceiptSnapshot,
    _SessionRepoSnapshot,
    _SessionSnapshot,
)
from athena._value_codec import (
    ProtoValueError,
    ValueDecodeMode,
)
from athena._value_codec import decode_value as _decode_proto_value
from athena.agent_items import (
    AgentApprovalFileChange,
    AgentApprovalRequest,
    AgentApprovalRequestKind,
    AgentApprovalResponse,
    AgentAssistantMessage,
    AgentInterrupt,
    AgentItem,
    AgentItemContent,
    AgentPendingRequest,
    AgentQuestion,
    AgentQuestionOption,
    AgentQuestionRequest,
    AgentQuestionResponse,
    AgentSystemMessage,
    AgentToolCall,
    AgentToolResult,
    AgentUserMessage,
)
from athena.session_resources import (
    AgentActivity,
    AgentApprovalMode,
    AgentAuthority,
    AgentStatus,
    AgentTurn,
    AgentTurnStatus,
    AthenaProtocolError,
    BuiltInLabRole,
    SessionRepoAuthoringProjection,
    SessionRepoAuthoringState,
)

_AUTHORING_STATE_BY_WIRE = {
    session_pb.SESSION_REPO_AUTHORING_STATE_UNKNOWN: SessionRepoAuthoringState.UNKNOWN,
    session_pb.SESSION_REPO_AUTHORING_STATE_AVAILABLE: SessionRepoAuthoringState.AVAILABLE,
    session_pb.SESSION_REPO_AUTHORING_STATE_UNAVAILABLE: SessionRepoAuthoringState.UNAVAILABLE,
}

_TURN_STATUS_BY_WIRE = {
    agent_pb.AGENT_TURN_STATUS_COMPLETED: AgentTurnStatus.COMPLETED,
    agent_pb.AGENT_TURN_STATUS_FAILED: AgentTurnStatus.FAILED,
    agent_pb.AGENT_TURN_STATUS_INTERRUPTED: AgentTurnStatus.INTERRUPTED,
    agent_pb.AGENT_TURN_STATUS_WAITING_FOR_APPROVAL: AgentTurnStatus.WAITING_FOR_APPROVAL,
    agent_pb.AGENT_TURN_STATUS_WAITING_FOR_INPUT: AgentTurnStatus.WAITING_FOR_INPUT,
}

_APPROVAL_MODE_BY_WIRE = {
    permissions_pb.AGENT_APPROVAL_MODE_ASK: AgentApprovalMode.ASK,
    permissions_pb.AGENT_APPROVAL_MODE_EDITS: AgentApprovalMode.EDITS,
    permissions_pb.AGENT_APPROVAL_MODE_SKIP: AgentApprovalMode.SKIP,
}

_BUILT_IN_LAB_ROLE_BY_WIRE = {
    permissions_pb.BUILT_IN_LAB_ROLE_ADMIN: BuiltInLabRole.ADMIN,
    permissions_pb.BUILT_IN_LAB_ROLE_EDITOR: BuiltInLabRole.EDITOR,
    permissions_pb.BUILT_IN_LAB_ROLE_VIEWER: BuiltInLabRole.VIEWER,
}

_APPROVAL_KIND_BY_WIRE = {
    agent_pb.AGENT_APPROVAL_REQUEST_KIND_COMMAND: AgentApprovalRequestKind.COMMAND,
    agent_pb.AGENT_APPROVAL_REQUEST_KIND_FILE_CHANGE: AgentApprovalRequestKind.FILE_CHANGE,
    agent_pb.AGENT_APPROVAL_REQUEST_KIND_TOOL: AgentApprovalRequestKind.TOOL,
}


def _decode_repo(value: Any) -> _RepoSnapshot:
    if not isinstance(value, repo_pb.Repo):
        raise AthenaProtocolError("Repo service returned a non-Repo message")
    return _RepoSnapshot(canonical_ref=value.canonical_ref, name=value.name)


def _decode_session(value: Any) -> _SessionSnapshot:
    if not isinstance(value, session_pb.Session):
        raise AthenaProtocolError("Session service returned a non-Session message")
    repos = tuple(_decode_session_repo(item) for item in value.repos)
    positions = tuple(item.position for item in repos)
    if positions != tuple(sorted(positions)) or len(set(positions)) != len(positions):
        raise AthenaProtocolError(
            "Session service returned unordered or duplicate repository positions"
        )
    if value.authoring_pool_version < 0:
        raise AthenaProtocolError("Session returned a negative authoring pool version")
    return _SessionSnapshot(
        id=_wire_uuid(value.id, field_name="Session.id"),
        title=value.title,
        repos=repos,
        authoring_pool_id=(
            _wire_uuid(
                value.authoring_compute_pool_id,
                field_name="Session.authoring_compute_pool_id",
            )
            if value.HasField("authoring_compute_pool_id")
            else None
        ),
        authoring_pool_version=value.authoring_pool_version,
    )


def _decode_session_repo(value: Any) -> _SessionRepoSnapshot:
    if not isinstance(value, session_pb.SessionRepo):
        raise AthenaProtocolError("Session contained a non-SessionRepo message")
    if not value.HasField("repo") or not value.HasField("authoring"):
        raise AthenaProtocolError("SessionRepo omitted Repo or authoring projection")
    try:
        state = _AUTHORING_STATE_BY_WIRE[value.authoring.state]
    except KeyError as exc:
        raise AthenaProtocolError(
            f"SessionRepo returned unknown authoring state {value.authoring.state}"
        ) from exc
    preparation_failure = None
    if value.authoring.HasField("preparation_failure"):
        preparation_failure = errors_pb.Failure()
        preparation_failure.CopyFrom(value.authoring.preparation_failure)
    return _SessionRepoSnapshot(
        id=_wire_uuid(value.id, field_name="SessionRepo.id"),
        position=value.position,
        repo=_decode_repo(value.repo),
        branch_name=value.branch_name,
        seed_branch_name=(value.seed_branch_name if value.HasField("seed_branch_name") else None),
        selection_version=value.selection_version,
        authoring=SessionRepoAuthoringProjection(
            state=state,
            head_sha=value.authoring.head_sha if value.authoring.HasField("head_sha") else None,
            dirty=value.authoring.dirty if value.authoring.HasField("dirty") else None,
            preparation_failure=preparation_failure,
        ),
    )


def _agent_status(status: str) -> AgentStatus:
    try:
        return AgentStatus(status)
    except ValueError as exc:
        raise AthenaProtocolError(f"Unknown Agent status {status!r}") from exc


def _agent_activity(value: agent_pb.Agent | agent_pb.AgentRelative) -> AgentActivity | None:
    if not value.HasField("activity"):
        return None
    try:
        return AgentActivity(value.activity)
    except ValueError as exc:
        raise AthenaProtocolError(f"Unknown Agent activity {value.activity!r}") from exc


def _decode_relative(value: agent_pb.AgentRelative) -> _RelativeSnapshot:
    return _RelativeSnapshot(
        id=_wire_uuid(value.id, field_name="AgentRelative.id"),
        session_id=_wire_uuid(value.session_id, field_name="AgentRelative.session_id"),
        parent_agent_id=_wire_uuid(
            value.parent_agent_id, field_name="AgentRelative.parent_agent_id"
        )
        if value.HasField("parent_agent_id")
        else None,
        status=_agent_status(value.status),
        activity=_agent_activity(value),
        active_tools=tuple(value.active_tools),
        display_name=value.display_name,
        pending_count=value.pending_count,
    )


def _decode_approval_mode(value: permissions_pb.AgentApprovalMode) -> AgentApprovalMode:
    try:
        return _APPROVAL_MODE_BY_WIRE[value]
    except KeyError as exc:
        raise AthenaProtocolError(f"Agent service returned unknown approval mode {value}") from exc


def _decode_agent(value: Any) -> _AgentSnapshot:
    if not isinstance(value, agent_pb.Agent):
        raise AthenaProtocolError("Agent service returned a non-Agent message")
    if not value.HasField("created_at"):
        raise AthenaProtocolError("Agent omitted created_at")
    thinking = None
    if value.HasField("thinking"):
        control = value.thinking.WhichOneof("control")
        if control is None:
            raise AthenaProtocolError("Agent.thinking omitted its control")
        thinking = getattr(value.thinking, control)
    return _AgentSnapshot(
        parent_agent_id=_wire_uuid(value.parent_agent_id, field_name="Agent.parent_agent_id")
        if value.HasField("parent_agent_id")
        else None,
        status=_agent_status(value.status),
        activity=_agent_activity(value),
        active_tools=tuple(value.active_tools),
        thinking=thinking,
        id=_wire_uuid(value.id, field_name="Agent.id"),
        session_id=_wire_uuid(value.session_id, field_name="Agent.session_id"),
        model_route_id=_wire_uuid(value.model_route_id, field_name="Agent.model_route_id"),
        approval_mode=_decode_approval_mode(value.approval_mode),
        effective_approval_mode=_decode_approval_mode(value.effective_approval_mode),
        authority=(
            _decode_agent_authority(value.authority) if value.HasField("authority") else None
        ),
        created_at=_decode_timestamp(value.created_at, field_name="Agent.created_at"),
        closed_at=(
            _decode_timestamp(value.closed_at, field_name="Agent.closed_at")
            if value.HasField("closed_at")
            else None
        ),
        memory_namespaces=tuple(value.memory_namespaces.names)
        if value.HasField("memory_namespaces")
        else None,
    )


def _decode_agent_authority(value: Any) -> AgentAuthority:
    if not isinstance(value, permissions_pb.AgentAuthority):
        raise AthenaProtocolError("Agent.authority returned a non-AgentAuthority message")
    which = value.WhichOneof("authority")
    if which == "owner":
        return AgentAuthority.owner()
    if which == "built_in_role":
        try:
            role = _BUILT_IN_LAB_ROLE_BY_WIRE[value.built_in_role]
        except KeyError as exc:
            raise AthenaProtocolError(
                f"Agent.authority returned unknown built-in role {value.built_in_role}"
            ) from exc
        return AgentAuthority.built_in(role)
    if which == "custom_role_id":
        return AgentAuthority.custom(
            _wire_uuid(value.custom_role_id, field_name="Agent.authority.custom_role_id")
        )
    raise AthenaProtocolError("Agent.authority omitted its authority variant")


def _decode_stop_receipt(value: Any) -> _AgentStopReceiptSnapshot:
    if not isinstance(value, agent_pb.AgentStopReceipt):
        raise AthenaProtocolError("Agent service returned a non-AgentStopReceipt message")
    if not value.HasField("accepted_at"):
        raise AthenaProtocolError("AgentStopReceipt omitted accepted_at")
    return _AgentStopReceiptSnapshot(
        agent_id=_wire_uuid(value.agent_id, field_name="AgentStopReceipt.agent_id"),
        accepted_at=_decode_timestamp(
            value.accepted_at,
            field_name="AgentStopReceipt.accepted_at",
        ),
        had_active_work=value.had_active_work,
    )


def _decode_lifecycle_receipt(value: Any) -> _AgentLifecycleReceiptSnapshot:
    if not isinstance(value, agent_pb.AgentLifecycleReceipt):
        raise AthenaProtocolError("Agent service returned a non-AgentLifecycleReceipt message")
    return _AgentLifecycleReceiptSnapshot(
        agent_id=_wire_uuid(value.agent_id, field_name="AgentLifecycleReceipt.agent_id"),
    )


def _decode_agent_page(value: Any) -> _AgentPageSnapshot:
    if not isinstance(value, service_pb.ListAgentsResponse):
        raise AthenaProtocolError("ListAgents returned a non-ListAgentsResponse message")
    if not value.HasField("page"):
        raise AthenaProtocolError("ListAgentsResponse omitted page metadata")
    next_page_token = value.page.next_page_token if value.page.HasField("next_page_token") else None
    if next_page_token == "":
        raise AthenaProtocolError("ListAgentsResponse emitted an empty next_page_token")
    return _AgentPageSnapshot(
        agents=tuple(_decode_agent(item) for item in value.agents),
        next_page_token=next_page_token,
    )


def _decode_agent_item_page(value: Any) -> _AgentItemPageSnapshot:
    if not isinstance(value, service_pb.ListAgentItemsResponse):
        raise AthenaProtocolError("ListAgentItems returned a non-ListAgentItemsResponse message")
    if not value.HasField("page"):
        raise AthenaProtocolError("ListAgentItemsResponse omitted page metadata")
    next_page_token = value.page.next_page_token if value.page.HasField("next_page_token") else None
    if next_page_token == "":
        raise AthenaProtocolError("ListAgentItemsResponse emitted an empty next_page_token")
    return _AgentItemPageSnapshot(
        items=tuple(_decode_agent_item(item) for item in value.items),
        next_page_token=next_page_token,
    )


def _decode_agent_item(value: Any) -> AgentItem:
    if not isinstance(value, agent_pb.AgentItem):
        raise AthenaProtocolError("ListAgentItems contained a non-AgentItem message")
    if value.sequence < 1:
        raise AthenaProtocolError("AgentItem returned a non-positive sequence")
    if not value.HasField("created_at"):
        raise AthenaProtocolError("AgentItem omitted created_at")
    content_kind = value.WhichOneof("content")
    content: AgentItemContent
    if content_kind == "user_message":
        from athena.message_attachments import _message_attachment_view

        sender = value.user_message.sender if value.user_message.HasField("sender") else None
        content = AgentUserMessage(
            sender_display_name=sender.display_name
            if sender and sender.HasField("display_name")
            else None,
            sender_agent_id=(
                _wire_uuid(sender.agent_id, field_name="sender.agent_id") if sender else None
            ),
            sender_session_id=(
                _wire_uuid(sender.session_id, field_name="sender.session_id") if sender else None
            ),
            text=value.user_message.text,
            attachments=tuple(
                _message_attachment_view(attachment)
                for attachment in value.user_message.attachments
            ),
            receipt_id=_wire_uuid(
                value.user_message.receipt_id,
                field_name="AgentItem.user_message.receipt_id",
            ),
            idempotency_key=value.user_message.idempotency_key,
        )
    elif content_kind == "assistant_message":
        content = AgentAssistantMessage(text=value.assistant_message.text)
    elif content_kind == "tool_call":
        if not value.tool_call.HasField("input"):
            raise AthenaProtocolError("AgentItem.tool_call omitted input")
        content = AgentToolCall(
            call_id=_wire_uuid(
                value.tool_call.call_id,
                field_name="AgentItem.tool_call.call_id",
            ),
            provider_call_id=(
                value.tool_call.provider_call_id
                if value.tool_call.HasField("provider_call_id")
                else None
            ),
            tool_name=value.tool_call.tool_name,
            state=value.tool_call.state if value.tool_call.HasField("state") else None,
            input=_decode_exact_value(
                value.tool_call.input,
                field_name="AgentItem.tool_call.input",
            ),
        )
    elif content_kind == "tool_result":
        if not value.tool_result.HasField("output"):
            raise AthenaProtocolError("AgentItem.tool_result omitted output")
        content = AgentToolResult(
            call_id=_wire_uuid(
                value.tool_result.call_id,
                field_name="AgentItem.tool_result.call_id",
            ),
            provider_call_id=(
                value.tool_result.provider_call_id
                if value.tool_result.HasField("provider_call_id")
                else None
            ),
            tool_name=value.tool_result.tool_name,
            content=value.tool_result.content,
            is_error=value.tool_result.is_error,
            output=_decode_exact_value(
                value.tool_result.output,
                field_name="AgentItem.tool_result.output",
            ),
            status=value.tool_result.status,
        )
    elif content_kind == "approval":
        interaction_kind = value.approval.WhichOneof("interaction")
        if interaction_kind == "request":
            content = _decode_approval_request(
                value.approval.request,
                call_id=(
                    _wire_uuid(value.approval.call_id, field_name="AgentItem.approval.call_id")
                    if value.approval.call_id
                    else None
                ),
                call_state=value.approval.call_state or None,
            )
        elif interaction_kind == "response":
            content = AgentApprovalResponse(
                request_id=value.approval.response.request_id,
                approved=value.approval.response.approved,
                call_id=(
                    _wire_uuid(value.approval.call_id, field_name="AgentItem.approval.call_id")
                    if value.approval.call_id
                    else None
                ),
                call_state=value.approval.call_state or None,
            )
        else:
            raise AthenaProtocolError("AgentItem.approval omitted its interaction")
    elif content_kind == "input":
        interaction_kind = value.input.WhichOneof("interaction")
        if interaction_kind == "request":
            content = _decode_question_request(
                value.input.request,
                request_state=(
                    value.input.request_state if value.input.HasField("request_state") else None
                ),
                call_id=(
                    _wire_uuid(value.input.call_id, field_name="AgentItem.input.call_id")
                    if value.input.HasField("call_id")
                    else None
                ),
            )
        elif interaction_kind == "response":
            content = _decode_question_response(value.input.response)
        else:
            raise AthenaProtocolError("AgentItem.input omitted its interaction")
    elif content_kind == "system_message":
        content = AgentSystemMessage(text=value.system_message.text)
    elif content_kind == "interrupt":
        content = AgentInterrupt(
            reason=(value.interrupt.reason if value.interrupt.HasField("reason") else None)
        )
    else:
        raise AthenaProtocolError("AgentItem omitted its governed content")
    return AgentItem(
        id=_wire_uuid(value.id, field_name="AgentItem.id"),
        agent_id=_wire_uuid(value.agent_id, field_name="AgentItem.agent_id"),
        sequence=value.sequence,
        turn_id=(
            _wire_uuid(value.turn_id, field_name="AgentItem.turn_id")
            if value.HasField("turn_id")
            else None
        ),
        created_at=_decode_timestamp(
            value.created_at,
            field_name="AgentItem.created_at",
        ),
        content=content,
    )


def _decode_question_response(
    value: agent_pb.AgentQuestionResponse,
) -> AgentQuestionResponse:
    answers: list[tuple[str, str | tuple[str, ...]]] = []
    seen_question_ids: set[str] = set()
    for item in value.answers:
        if item.question_id in seen_question_ids:
            raise AthenaProtocolError(
                f"AgentQuestionResponse repeated question_id {item.question_id!r}"
            )
        seen_question_ids.add(item.question_id)
        answer_kind = item.WhichOneof("answer")
        if answer_kind == "single":
            answer: str | tuple[str, ...] = item.single
        elif answer_kind == "multiple":
            answer = tuple(item.multiple.values)
        else:
            raise AthenaProtocolError(
                f"AgentQuestionResponse answer {item.question_id!r} omitted its value"
            )
        answers.append((item.question_id, answer))
    redacted_question_ids = tuple(value.redacted_question_ids)
    if len(set(redacted_question_ids)) != len(redacted_question_ids):
        raise AthenaProtocolError("AgentQuestionResponse repeated a redacted_question_id")
    if seen_question_ids.intersection(redacted_question_ids):
        raise AthenaProtocolError("AgentQuestionResponse exposed and redacted the same question")
    return AgentQuestionResponse(
        request_id=value.request_id,
        answers=tuple(answers),
        redacted_question_ids=redacted_question_ids,
        public_text=value.public_text,
    )


def _decode_exact_value(value: Any, *, field_name: str) -> Any:
    try:
        return _decode_proto_value(
            value,
            field_name=field_name,
            mode=ValueDecodeMode.WIRE_EXACT,
        )
    except ProtoValueError as exc:
        raise AthenaProtocolError(str(exc)) from exc


def _decode_receipt(value: Any) -> _ReceiptSnapshot:
    if not isinstance(value, agent_pb.AgentMessageReceipt):
        raise AthenaProtocolError("SendMessage returned a non-AgentMessageReceipt message")
    if not value.HasField("accepted_at"):
        raise AthenaProtocolError("AgentMessageReceipt omitted accepted_at")
    if not value.HasField("origin"):
        raise AthenaProtocolError("AgentMessageReceipt omitted origin")
    principal_user_id = _wire_uuid(
        value.origin.principal_user_id,
        field_name="AgentMessageReceipt.origin.principal_user_id",
    )
    source = value.origin.WhichOneof("source")
    if source == "human":
        origin: (
            _HumanSubmissionSnapshot | _ActionSubmissionSnapshot | _ManagedSubmissionSnapshot
        ) = _HumanSubmissionSnapshot(principal_user_id=principal_user_id)
    elif source == "managed_agent":
        sender = value.origin.managed_agent
        origin = _ManagedSubmissionSnapshot(
            principal_user_id=principal_user_id,
            agent_id=_wire_uuid(
                sender.agent_id, field_name="AgentMessageReceipt.origin.managed_agent.agent_id"
            ),
            session_id=_wire_uuid(
                sender.session_id, field_name="AgentMessageReceipt.origin.managed_agent.session_id"
            ),
        )
    elif source == "action":
        if not value.origin.action.node_id:
            raise AthenaProtocolError("AgentMessageReceipt action origin omitted node_id")
        origin = _ActionSubmissionSnapshot(
            principal_user_id=principal_user_id,
            run_id=_wire_uuid(
                value.origin.action.run_id,
                field_name="AgentMessageReceipt.origin.action.run_id",
            ),
            node_id=value.origin.action.node_id,
            execution_attempt_id=_wire_uuid(
                value.origin.action.execution_attempt_id,
                field_name=("AgentMessageReceipt.origin.action.execution_attempt_id"),
            ),
        )
    else:
        raise AthenaProtocolError("AgentMessageReceipt origin omitted source")
    return _ReceiptSnapshot(
        id=_wire_uuid(value.id, field_name="AgentMessageReceipt.id"),
        agent_id=_wire_uuid(value.agent_id, field_name="AgentMessageReceipt.agent_id"),
        accepted_at=_decode_timestamp(
            value.accepted_at,
            field_name="AgentMessageReceipt.accepted_at",
        ),
        origin=origin,
    )


def _decode_response_receipt(value: Any) -> _ResponseReceiptSnapshot:
    if not isinstance(value, agent_pb.AgentRequestResponseReceipt):
        raise AthenaProtocolError(
            "RespondToAgentRequest returned a non-AgentRequestResponseReceipt message"
        )
    if not value.HasField("accepted_at"):
        raise AthenaProtocolError("AgentRequestResponseReceipt omitted accepted_at")
    return _ResponseReceiptSnapshot(
        id=_wire_uuid(value.id, field_name="AgentRequestResponseReceipt.id"),
        agent_id=_wire_uuid(
            value.agent_id,
            field_name="AgentRequestResponseReceipt.agent_id",
        ),
        request_id=value.request_id,
        accepted_at=_decode_timestamp(
            value.accepted_at,
            field_name="AgentRequestResponseReceipt.accepted_at",
        ),
    )


def _decode_turn(value: Any) -> AgentTurn:
    if not isinstance(value, agent_pb.AgentTurn):
        raise AthenaProtocolError("WaitForTurn returned a non-AgentTurn message")
    try:
        status = _TURN_STATUS_BY_WIRE[value.status]
    except KeyError as exc:
        raise AthenaProtocolError(
            f"WaitForTurn returned unknown AgentTurnStatus value {value.status}"
        ) from exc
    pending_kind = value.WhichOneof("pending_request")
    pending_request: AgentPendingRequest | None
    if status is AgentTurnStatus.WAITING_FOR_APPROVAL:
        if pending_kind != "approval":
            raise AthenaProtocolError(
                "WaitForTurn returned waiting_for_approval without an approval request"
            )
        pending_request = _decode_approval_request(value.approval)
    elif status is AgentTurnStatus.WAITING_FOR_INPUT:
        if pending_kind != "question":
            raise AthenaProtocolError(
                "WaitForTurn returned waiting_for_input without a question request"
            )
        pending_request = _decode_question_request(value.question)
    else:
        if pending_kind is not None:
            raise AthenaProtocolError(
                f"WaitForTurn returned terminal status {status.value!r} with a pending request"
            )
        pending_request = None
    return AgentTurn(
        final_text=value.final_text if value.HasField("final_text") else None,
        receipt_id=_wire_uuid(value.receipt_id, field_name="AgentTurn.receipt_id"),
        agent_id=_wire_uuid(value.agent_id, field_name="AgentTurn.agent_id"),
        turn_id=(
            _wire_uuid(value.turn_id, field_name="AgentTurn.turn_id")
            if value.HasField("turn_id")
            else None
        ),
        status=status,
        pending_request=pending_request,
    )


def _decode_approval_request(
    value: agent_pb.AgentApprovalRequest,
    *,
    call_id: UUID | None = None,
    call_state: str | None = None,
) -> AgentApprovalRequest:
    try:
        kind = _APPROVAL_KIND_BY_WIRE[value.kind]
    except KeyError as exc:
        raise AthenaProtocolError(
            f"AgentApprovalRequest returned unknown kind {value.kind}"
        ) from exc
    parameters_present = value.HasField("parameters")
    parameters: Any | None = None
    if parameters_present:
        parameters = _decode_exact_value(
            value.parameters,
            field_name="AgentApprovalRequest.parameters",
        )
    _validate_request_ordinal(
        ordinal=value.ordinal,
        total=value.total,
        field_name="AgentApprovalRequest",
    )
    return AgentApprovalRequest(
        request_id=value.request_id,
        kind=kind,
        summary=value.summary,
        reason=value.reason if value.HasField("reason") else None,
        tool_name=value.tool_name if value.HasField("tool_name") else None,
        parameters=parameters,
        parameters_present=parameters_present,
        command=tuple(value.command),
        cwd=value.cwd if value.HasField("cwd") else None,
        file_changes=tuple(
            AgentApprovalFileChange(path=item.path, kind=item.kind) for item in value.file_changes
        ),
        ordinal=value.ordinal,
        total=value.total,
        call_id=call_id,
        call_state=call_state,
    )


def _decode_question_request(
    value: agent_pb.AgentQuestionRequest,
    *,
    request_state: str | None = None,
    call_id: UUID | None = None,
) -> AgentQuestionRequest:
    _validate_request_ordinal(
        ordinal=value.ordinal,
        total=value.total,
        field_name="AgentQuestionRequest",
    )
    return AgentQuestionRequest(
        request_id=value.request_id,
        request_state=request_state,
        call_id=call_id,
        questions=tuple(
            AgentQuestion(
                question_id=item.question_id,
                question=item.question,
                header=item.header,
                options=tuple(
                    AgentQuestionOption(
                        label=option.label,
                        description=option.description,
                    )
                    for option in item.options
                ),
                multi_select=item.multi_select,
                allow_other=item.allow_other,
                secret=item.secret,
            )
            for item in value.questions
        ),
        ordinal=value.ordinal,
        total=value.total,
    )


def _validate_request_ordinal(*, ordinal: int, total: int, field_name: str) -> None:
    if ordinal < 1 or total < 1 or ordinal > total:
        raise AthenaProtocolError(f"{field_name} returned invalid ordinal {ordinal} of {total}")


def _decode_timestamp(value: Timestamp, *, field_name: str) -> datetime:
    if value.nanos % 1_000:
        raise AthenaProtocolError(
            f"{field_name} has nanosecond precision that Python datetime cannot preserve"
        )
    try:
        return cast(datetime, value.ToDatetime(tzinfo=UTC))
    except (OverflowError, ValueError) as exc:
        raise AthenaProtocolError(f"{field_name} is outside the supported range") from exc


def _wire_uuid(value: str, *, field_name: str) -> UUID:
    try:
        parsed = UUID(value)
    except (AttributeError, TypeError, ValueError) as exc:
        raise AthenaProtocolError(f"{field_name} was not a UUID") from exc
    if str(parsed) != value:
        raise AthenaProtocolError(f"{field_name} was not a canonical UUID")
    return parsed
