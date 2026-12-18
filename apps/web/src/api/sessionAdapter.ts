import { AgentApprovalMode } from './generated/proto/athena/common/v1/permissions_pb'
import { fromJson, type JsonValue } from '@bufbuild/protobuf'
import type { Timestamp } from '@bufbuild/protobuf/wkt'
import { type AgentApprovalRequest, type AgentQuestionRequest } from './generated/proto/athena/session/v1/agent_pb'
import {
  SessionActivityStatus, PendingRequestState, DirectiveDeliveryMode,
  SessionSummarySchema, AgentSummarySchema, SessionQueueSummarySchema,
  SessionMutationStateResponseSchema, type SessionStreamPayload,
  type SessionSummary, type AgentSummary, type ActiveRuntime, type ActivePendingRequest,
  type QueueDirectivePreview, type QueueGroupSummary, type SessionClearResponse,
} from './generated/proto/athena/session/v1/stream_pb'
import { agentItemEntry, approvalKind, exactValue } from './agentItemAdapter'
import { messageAttachment } from './messageAttachmentAdapter'
import { protoTimestampIso } from './protoTimestamp'

function required<T>(value: T | undefined, field: string): T {
  if (value === undefined) throw new Error(`Session response omitted ${field}`)
  return value
}
function timestamp(value: Timestamp | undefined): string {
  return protoTimestampIso(required(value, 'timestamp'))
}
function exactCount(value: bigint): number {
  if (value > BigInt(Number.MAX_SAFE_INTEGER)) throw new Error('Session count exceeds browser exact integer range')
  return Number(value)
}
export function activityStatus(value: SessionActivityStatus) {
  switch (value) {
    case SessionActivityStatus.IDLE: return 'idle' as const
    case SessionActivityStatus.PROCESSING: return 'processing' as const
    case SessionActivityStatus.WAITING: return 'waiting' as const
    case SessionActivityStatus.ERROR: return 'error' as const
    case SessionActivityStatus.ARCHIVED: return 'archived' as const
    default: throw new Error('Session activity status is unspecified')
  }
}
function approvalMode(value: AgentApprovalMode) {
  switch (value) {
    case AgentApprovalMode.ASK: return 'ask' as const
    case AgentApprovalMode.EDITS: return 'edits' as const
    case AgentApprovalMode.SKIP: return 'skip' as const
    default: throw new Error('Agent approval mode is unspecified')
  }
}
function pendingState(value: PendingRequestState) {
  switch (value) {
    case PendingRequestState.PENDING: return 'pending' as const
    case PendingRequestState.RESPONSE_QUEUED: return 'response_queued' as const
    case PendingRequestState.RESOLVED: return 'resolved' as const
    case PendingRequestState.CANCELLED: return 'cancelled' as const
    default: throw new Error('Pending request state is unspecified')
  }
}
function deliveryMode(value: DirectiveDeliveryMode) {
  switch (value) {
    case DirectiveDeliveryMode.MANUAL: return 'manual' as const
    case DirectiveDeliveryMode.AUTO: return 'auto' as const
    default: throw new Error('Directive delivery mode is unspecified')
  }
}
export function questionRequest(value: AgentQuestionRequest) {
  return { request_id: value.requestId, questions: value.questions.map((question) => ({
    id: question.questionId, question: question.question, header: question.header,
    options: question.options.map((option) => ({ label: option.label, description: option.description })),
    multi_select: question.multiSelect, allow_other: question.allowOther, secret: question.secret,
  })) }
}
export function permissionRequest(value: AgentApprovalRequest) {
  const parameters = value.parameters ? exactValue(value.parameters) : null
  if (parameters !== null && (typeof parameters !== 'object' || Array.isArray(parameters))) {
    throw new Error('Permission parameters must be an object')
  }
  return {
    request_id: value.requestId, kind: approvalKind(value.kind), summary: value.summary,
    reason: value.reason ?? null,
    tool_name: value.toolName ?? null,
    ...(parameters !== null ? { parameters: parameters as Record<string, unknown> } : {}),
    ...(value.command.length ? { command: [...value.command] } : {}),
    cwd: value.cwd ?? null,
    ...(value.fileChanges.length ? { file_changes: value.fileChanges.map((change) => ({ path: change.path, kind: change.kind })) } : {}),
  }
}
export function pendingRequest(value: ActivePendingRequest) {
  const state = pendingState(value.state)
  switch (value.request.case) {
    case 'approval': return { state, request_id: value.request.value.requestId,
      kind: 'permission_request' as const, ordinal: value.request.value.ordinal, total: value.request.value.total,
      question: null, permission: permissionRequest(value.request.value) }
    case 'question': return { state, request_id: value.request.value.requestId,
      kind: 'session_question' as const, ordinal: value.request.value.ordinal, total: value.request.value.total,
      question: questionRequest(value.request.value), permission: null }
    default: throw new Error('Active pending request omitted its variant')
  }
}
export function activeRuntime(value: ActiveRuntime) {
  return { turn_id: value.turnId, turn_index: value.turnIndex, turn_phase: value.turnPhase,
    active_pending_request: value.pendingRequest ? pendingRequest(value.pendingRequest) : null,
    active_tool_calls: value.toolCalls.map((call) => ({ turn_call_id: call.turnCallId,
      tool_index: call.toolIndex, ...(call.toolUseId !== undefined ? { tool_use_id: call.toolUseId } : {}),
      tool_name: call.toolName, state: call.state })),
    active_tool_call_count: value.toolCalls.length }
}
export function sessionSummary(value: SessionSummary) {
  const session = required(value.session, 'Session')
  return { id: session.id, title: session.title, created_by_user_id: value.createdByUserId ?? null,
    status: activityStatus(value.status),
    authoring_compute_pool_id: session.authoringComputePoolId ?? null, authoring_pool_version: session.authoringPoolVersion,
    pending_directive_count: value.pendingDirectiveCount, open_transcript_id: value.openAgentId ?? null,
    active_runtime: value.activeRuntime ? activeRuntime(value.activeRuntime) : null,
    created_at: timestamp(value.createdAt), last_activity: timestamp(value.lastActivity),
    ...(value.canUseSession !== undefined ? { can_use_session: value.canUseSession } : {}) }
}
export function agentSummary(value: AgentSummary) {
  const agent = required(value.agent, 'Agent')
  const control = agent.thinking?.control
  const thinking = control?.case === 'effort' ? { effort: control.value }
    : control?.case === 'budgetTokens' ? { budget_tokens: control.value } : undefined
  return { id: agent.id, session_id: agent.sessionId, ordinal: value.ordinal,
    ...(value.canInteract && value.delegatedRequests.length ? {
      delegated_requests: value.delegatedRequests.map((source) => ({
        agentId: source.agentId,
        agentOrdinal: source.agentOrdinal,
        agentName: source.agentName,
        ...(source.agentStarterPreview ? { agentStarterPreview: source.agentStarterPreview } : {}),
        sessionId: source.sessionId, sessionTitle: source.sessionTitle,
        repo: source.repoId, branch: source.branchName, worktree: source.worktreePath,
        pending: pendingRequest(required(source.pending, 'Delegated request')),
      })),
    } : {}),
    ...(value.canInteract && value.children.length ? {
      children: value.children.map((child) => ({
        id: child.id,
        sessionId: child.sessionId,
        ...(child.parentAgentId ? { parentAgentId: child.parentAgentId } : {}),
        ordinal: child.ordinal,
        displayName: child.displayName,
        ...(child.starterPreview ? { starterPreview: child.starterPreview } : {}),
        status: child.status,
        pendingCount: child.pendingCount,
        ...(child.activity ? { activity: child.activity } : {}),
        ...(child.activeTools.length ? { activeTools: [...child.activeTools] } : {}),
      })),
    } : {}),
    ...(thinking ? { thinking } : {}), model_route_id: agent.modelRouteId, approval_mode: approvalMode(agent.approvalMode),
    ...(agent.effectiveApprovalMode !== AgentApprovalMode.UNSPECIFIED ? { effective_approval_mode: approvalMode(agent.effectiveApprovalMode) } : {}),
    ...(agent.parentAgentId ? { parent_agent_id: agent.parentAgentId } : {}),
    ...(agent.activity ? { activity: agent.activity } : {}),
    ...(agent.activeTools.length ? { active_tools: [...agent.activeTools] } : {}),
    ...(agent.memoryNamespaces ? { memory_namespaces: [...agent.memoryNamespaces.names] } : {}),
    display_name: value.displayName, starter_preview: value.starterPreview ?? '',
    is_open: agent.closedAt === undefined, status: activityStatus(value.status),
    pending_directive_count: value.pendingDirectiveCount,
    active_runtime: value.activeRuntime ? activeRuntime(value.activeRuntime) : null,
    created_at: timestamp(agent.createdAt), ended_at: agent.closedAt ? timestamp(agent.closedAt) : null,
    ...(value.canInteract !== undefined ? { can_interact: value.canInteract } : {}) }
}
export function queueDirective(value: QueueDirectivePreview) {
  return { directive_id: value.directiveId, kind: value.kind, delivery_mode: deliveryMode(value.deliveryMode),
    source_event_id: value.sourceEventId ?? null, source_run_id: value.sourceRunId ?? null,
    coalescing_key: value.coalescingKey ?? null, created_at: timestamp(value.createdAt), preview_text: value.previewText,
    attachments: value.attachments.length ? value.attachments.map(messageAttachment) : null }
}
export function queueGroup(value: QueueGroupSummary) {
  return { delivery_mode: deliveryMode(value.deliveryMode), kind: value.kind,
    source_run_id: value.sourceRunId ?? null, coalescing_key: value.coalescingKey ?? null,
    count: value.count, directive_count: value.directiveCount, latest_summary: value.latestSummary,
    oldest_created_at: timestamp(value.oldestCreatedAt), newest_created_at: timestamp(value.newestCreatedAt),
    directives: value.directives.map(queueDirective) }
}
export function cleared(value: SessionClearResponse) {
  return { open_transcript_id: value.openAgentId, archived_entry_count: exactCount(value.archivedEntryCount),
    cleared_pending_directive_count: exactCount(value.clearedPendingDirectiveCount) }
}
export function decodeSessionSummary(value: JsonValue) { return sessionSummary(fromJson(SessionSummarySchema, value)) }
export function decodeAgentSummary(value: JsonValue) { return agentSummary(fromJson(AgentSummarySchema, value)) }
export function decodeQueueSummary(json: JsonValue) {
  const value = fromJson(SessionQueueSummarySchema, json)
  return { pending_count: value.pendingCount,
    manual_pending_count: value.manualPendingCount, auto_pending_count: value.autoPendingCount,
    groups: value.groups.map(queueGroup) }
}
export function decodeMutationState(json: JsonValue) {
  const value = fromJson(SessionMutationStateResponseSchema, json)
  return { status: value.status, session: sessionSummary(required(value.session, 'Session state')),
    transcript: agentSummary(required(value.agent, 'Agent state')) }
}
export function sessionStream(value: SessionStreamPayload) {
  const { payload } = value
  switch (payload.case) {
    case 'connected': return { type: 'connected' as const, transcript_id: payload.value.agentId }
    case 'resyncRequired': return { type: 'resync_required' as const, transcript_id: payload.value.agentId }
    case 'deleted': return { type: 'deleted' as const, transcript_id: payload.value.agentId }
    case 'session': return { type: 'session' as const,
      session: sessionSummary(required(payload.value.session, 'Session state')),
      transcript: agentSummary(required(payload.value.agent, 'Agent state')) }
    case 'entry': return { type: 'entry' as const, entry: agentItemEntry(payload.value) }
    case 'directive': return { type: 'directive' as const, directive: queueDirective(payload.value) }
    case 'assistantTextDelta': return { type: 'assistant_text_delta' as const,
      directive_id: payload.value.directiveId, stream_id: payload.value.streamId, delta: payload.value.delta }
    case 'assistantTextReset': return { type: 'assistant_text_reset' as const, directive_id: payload.value.directiveId }
    case 'assistantTextCommit': return { type: 'assistant_text_commit' as const,
      directive_id: payload.value.directiveId, stream_id: payload.value.streamId,
      entry: agentItemEntry(required(payload.value.entry, 'committed Agent item')) }
    case 'compactionNotice': return { type: 'compaction_notice' as const }
    case 'cleared': return { type: 'cleared' as const, cleared: cleared(payload.value) }
    default: throw new Error('Session stream payload omitted its variant')
  }
}
