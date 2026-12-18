import { AgentApprovalMode } from '@/api/generated/proto/athena/common/v1/permissions_pb'
import { create, fromJson, toJson, type JsonValue } from '@bufbuild/protobuf'
import { timestampFromDate } from '@bufbuild/protobuf/wkt'
import {
  SessionSummarySchema, AgentSummarySchema, SessionMutationStateResponseSchema,
  SessionQueueSummarySchema, QueueDirectivePreviewSchema, SessionActivityStatus,
  DirectiveDeliveryMode, ActiveRuntimeSchema,
} from '@/api/generated/proto/athena/session/v1/stream_pb'
import type { SessionSummary, SessionTranscriptSummary, SessionMutationStateResponse, SessionQueueSummary } from '@/types'

const at = (value: string) => timestampFromDate(new Date(value))
const status = (value: SessionSummary['status']) => SessionActivityStatus[value.toUpperCase() as keyof typeof SessionActivityStatus]
const delivery = (value: 'manual' | 'auto') => value === 'manual' ? DirectiveDeliveryMode.MANUAL : DirectiveDeliveryMode.AUTO

function runtime(value: SessionSummary['active_runtime']) {
  if (!value) return undefined
  const pending = value.active_pending_request
  return fromJson(ActiveRuntimeSchema, {
    turnId: value.turn_id, turnIndex: value.turn_index, turnPhase: value.turn_phase,
    toolCalls: value.active_tool_calls.map((call) => ({ turnCallId: call.turn_call_id,
      toolIndex: call.tool_index, toolUseId: call.tool_use_id, toolName: call.tool_name, state: call.state })),
    ...(pending ? { pendingRequest: {
      state: `PENDING_REQUEST_STATE_${pending.state.toUpperCase()}`,
      ...(pending.kind === 'session_question' ? { question: {
        requestId: pending.request_id, ordinal: pending.ordinal, total: pending.total,
        questions: pending.question!.questions.map(({ id, ...question }) => ({ questionId: id, ...question })),
      } } : { approval: {
        ...pending.permission!, ordinal: pending.ordinal, total: pending.total,
        kind: `AGENT_APPROVAL_REQUEST_KIND_${pending.permission!.kind.toUpperCase()}`,
      } }),
    } } : {}),
  } as JsonValue)
}

function session(value: SessionSummary) {
  return create(SessionSummarySchema, {
    session: { id: value.id, title: value.title,
      authoringComputePoolId: value.authoring_compute_pool_id ?? undefined, authoringPoolVersion: value.authoring_pool_version },
    createdByUserId: value.created_by_user_id ?? undefined, status: status(value.status),
    pendingDirectiveCount: value.pending_directive_count, openAgentId: value.open_transcript_id ?? undefined,
    activeRuntime: runtime(value.active_runtime), createdAt: at(value.created_at), lastActivity: at(value.last_activity),
  })
}
function agent(value: SessionTranscriptSummary) {
  return create(AgentSummarySchema, {
    agent: { id: value.id, sessionId: value.session_id, modelRouteId: value.model_route_id,
      approvalMode: AgentApprovalMode[value.approval_mode.toUpperCase() as keyof typeof AgentApprovalMode],
      effectiveApprovalMode: value.effective_approval_mode
        ? AgentApprovalMode[value.effective_approval_mode.toUpperCase() as keyof typeof AgentApprovalMode]
        : AgentApprovalMode.UNSPECIFIED,
      parentAgentId: value.parent_agent_id ?? undefined,
      activity: value.activity ?? undefined,
      activeTools: value.active_tools ?? [],
      memoryNamespaces: value.memory_namespaces ? { names: value.memory_namespaces } : undefined,
      createdAt: at(value.created_at), closedAt: value.ended_at ? at(value.ended_at) : undefined },
    ordinal: value.ordinal, displayName: value.display_name, starterPreview: value.starter_preview,
    status: status(value.status), pendingDirectiveCount: value.pending_directive_count,
    activeRuntime: runtime(value.active_runtime),
  })
}
export const sessionWire = (value: SessionSummary) => toJson(SessionSummarySchema, session(value))
export const agentWire = (value: SessionTranscriptSummary) => toJson(AgentSummarySchema, agent(value))
export function mutationWire(value: SessionMutationStateResponse) {
  return toJson(SessionMutationStateResponseSchema, create(SessionMutationStateResponseSchema, {
    status: value.status, session: session(value.session), agent: agent(value.transcript),
  }))
}
export function directiveWire(value: SessionQueueSummary['groups'][number]['directives'][number]) {
  return toJson(QueueDirectivePreviewSchema, create(QueueDirectivePreviewSchema, {
    directiveId: value.directive_id, kind: value.kind, deliveryMode: delivery(value.delivery_mode),
    sourceEventId: value.source_event_id ?? undefined, sourceRunId: value.source_run_id ?? undefined,
    coalescingKey: value.coalescing_key ?? undefined, createdAt: at(value.created_at), previewText: value.preview_text,
  }))
}
export function queueWire(value: SessionQueueSummary) {
  return toJson(SessionQueueSummarySchema, fromJson(SessionQueueSummarySchema, {
    pendingCount: value.pending_count,
    manualPendingCount: value.manual_pending_count, autoPendingCount: value.auto_pending_count,
    groups: value.groups.map((group) => ({ deliveryMode: delivery(group.delivery_mode), kind: group.kind,
      sourceRunId: group.source_run_id, coalescingKey: group.coalescing_key, count: group.count,
      directiveCount: group.directive_count, latestSummary: group.latest_summary,
      oldestCreatedAt: group.oldest_created_at, newestCreatedAt: group.newest_created_at,
      directives: group.directives.map(directiveWire) })),
  }))
}
