import type { RouteThinking } from '@/types'
import type { JsonValue } from '@bufbuild/protobuf'
import { decodeAgentSummary, decodeMutationState } from '@/api/sessionAdapter'
import { api } from './client'
import { messageAttachmentInput, type Attachment } from '@/types/attachments'

export interface CreateSessionTranscriptRequest {
  labId: string
  sessionId: string
  idempotencyKey: string
  thinking?: RouteThinking
  modelRouteId?: string
  approvalMode?: 'ask' | 'edits' | 'skip'
}

export function createSessionTranscript(data: CreateSessionTranscriptRequest) {
  return api.post<JsonValue>(
    `/labs/${data.labId}/sessions/${data.sessionId}/agents`,
    {
      idempotency_key: data.idempotencyKey,
      ...(data.thinking ? { thinking: data.thinking } : {}),
      ...(data.modelRouteId ? { model_route_id: data.modelRouteId } : {}),
      ...(data.approvalMode ? { approval_mode: data.approvalMode } : {}),
    },
  ).then(decodeAgentSummary)
}

export interface PatchSessionTranscriptModelRequest {
  labId: string
  sessionId: string
  transcriptId: string
  idempotencyKey: string
  thinking?: RouteThinking
  modelRouteId: string
}

export function patchSessionTranscriptModel(data: PatchSessionTranscriptModelRequest) {
  return api.patch<JsonValue>(
    `/labs/${data.labId}/sessions/${data.sessionId}/agents/${data.transcriptId}`,
    {
      idempotency_key: data.idempotencyKey,
      model_route_id: data.modelRouteId,
      ...(data.thinking ? { thinking: data.thinking } : {}),
    },
  ).then(decodeMutationState)
}

export interface SetSessionTranscriptApprovalModeRequest {
  labId: string
  sessionId: string
  transcriptId: string
  idempotencyKey: string
  approvalMode: 'ask' | 'edits' | 'skip'
}

export function setSessionTranscriptApprovalMode(
  data: SetSessionTranscriptApprovalModeRequest,
) {
  return api.put<JsonValue>(
    `/labs/${data.labId}/sessions/${data.sessionId}/agents/${data.transcriptId}/approval-mode`,
    {
      idempotency_key: data.idempotencyKey,
      approval_mode: data.approvalMode,
    },
  ).then(decodeMutationState)
}

export interface RenameSessionTranscriptRequest {
  labId: string
  sessionId: string
  transcriptId: string
  title: string | null
}

export function renameSessionTranscript(data: RenameSessionTranscriptRequest) {
  return api.put<JsonValue>(
    `/labs/${data.labId}/sessions/${data.sessionId}/agents/${data.transcriptId}/title`,
    { title: data.title },
  ).then(decodeMutationState)
}

export interface SetSessionTranscriptMemoryNamespacesRequest {
  labId: string
  sessionId: string
  transcriptId: string
  operationId: string
  memoryNamespaces: string[] | null
}

export function setSessionTranscriptMemoryNamespaces(
  data: SetSessionTranscriptMemoryNamespacesRequest,
) {
  return api.put<JsonValue>(
    `/labs/${data.labId}/sessions/${data.sessionId}/agents/${data.transcriptId}/memory-namespaces`,
    {
      idempotency_key: data.operationId,
      memory_namespaces: data.memoryNamespaces,
    },
  ).then(decodeMutationState)
}

export interface SessionTranscriptOperationRequest {
  labId: string
  sessionId: string
  transcriptId: string
  operationId: string
}

export function resumeSessionTranscript(data: SessionTranscriptOperationRequest) {
  return api.post<JsonValue>(
    `/labs/${data.labId}/sessions/${data.sessionId}/agents/${data.transcriptId}/resume`,
    { operation_id: data.operationId },
  ).then(decodeAgentSummary)
}

export function closeSessionTranscript(data: SessionTranscriptOperationRequest) {
  return api.post<JsonValue>(
    `/labs/${data.labId}/sessions/${data.sessionId}/agents/${data.transcriptId}/close`,
    { operation_id: data.operationId },
  ).then(decodeMutationState)
}

export interface PostSessionMessageRequest {
  labId: string
  sessionId: string
  transcriptId: string
  idempotencyKey: string
  content: string
  attachments?: Attachment[]
}

export interface SessionMessageReceipt {
  id: string
  agent_id: string
  accepted_at: string
}

export function postSessionMessage(data: PostSessionMessageRequest) {
  return api.post<SessionMessageReceipt>(
    `/labs/${data.labId}/sessions/${data.sessionId}/agents/${data.transcriptId}/messages`,
    {
      idempotency_key: data.idempotencyKey,
      content: data.content,
      attachments: (data.attachments ?? []).map(messageAttachmentInput),
    },
  )
}

export function clearSession(data: SessionTranscriptOperationRequest) {
  return api.post<JsonValue>(
    `/labs/${data.labId}/sessions/${data.sessionId}/agents/${data.transcriptId}/clear`,
    { operation_id: data.operationId },
  ).then(decodeMutationState)
}

export interface StopSessionTranscriptRequest {
  labId: string
  sessionId: string
  transcriptId: string
  idempotencyKey: string
  reason?: string
}

export function stopSessionTranscript(data: StopSessionTranscriptRequest) {
  return api.post<{
    directive_id: string | null
    event_id: string | null
    accepted_at: string
    had_active_work: boolean
    agent_status: string
  }>(
    `/labs/${data.labId}/sessions/${data.sessionId}/agents/${data.transcriptId}/stop`,
    {
      idempotency_key: data.idempotencyKey,
      ...(data.reason ? { reason: data.reason } : {}),
    },
  )
}

interface RespondToSessionRequest {
  labId: string
  sessionId: string
  transcriptId: string
  requestId: string
  idempotencyKey: string
}

export interface RespondToSessionUserInputRequest extends RespondToSessionRequest {
  answers: Record<string, string | string[]>
}

export function respondToSessionUserInputRequest(
  data: RespondToSessionUserInputRequest,
) {
  return api.post<JsonValue>(
    `/labs/${data.labId}/sessions/${data.sessionId}/agents/${data.transcriptId}/user-input-requests/${data.requestId}/respond`,
    {
      idempotency_key: data.idempotencyKey,
      answers: data.answers,
    },
  ).then(decodeMutationState)
}

export interface RespondToSessionPermissionRequest extends RespondToSessionRequest {
  approved: boolean
}

export function respondToSessionPermissionRequest(
  data: RespondToSessionPermissionRequest,
) {
  return api.post<JsonValue>(
    `/labs/${data.labId}/sessions/${data.sessionId}/agents/${data.transcriptId}/permission-requests/${data.requestId}/respond`,
    {
      idempotency_key: data.idempotencyKey,
      approved: data.approved,
    },
  ).then(decodeMutationState)
}
