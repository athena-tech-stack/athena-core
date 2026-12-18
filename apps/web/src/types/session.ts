import type {
  activityStatus, activeRuntime, agentSummary, cleared, decodeMutationState, decodeQueueSummary,
  pendingRequest, permissionRequest, questionRequest, queueDirective, queueGroup, sessionSummary,
} from '@/api/sessionAdapter'
import type { messageAttachment } from '@/api/messageAttachmentAdapter'

export type SessionStatus = ReturnType<typeof activityStatus>
export type SessionSummary = ReturnType<typeof sessionSummary>
export type SessionTranscriptSummary = ReturnType<typeof agentSummary>
export type SessionActiveRuntimeSummary = ReturnType<typeof activeRuntime>
export type SessionActivePendingRequestSummary = ReturnType<typeof pendingRequest>
export type SessionActiveToolCallSummary = SessionActiveRuntimeSummary['active_tool_calls'][number]
export type SessionMessageAttachment = ReturnType<typeof messageAttachment>
export type SessionQuestionPayload = ReturnType<typeof questionRequest>
export type SessionQuestionItemPayload = SessionQuestionPayload['questions'][number]
export type SessionQuestionOptionPayload = SessionQuestionItemPayload['options'][number]
export type SessionPermissionPayload = ReturnType<typeof permissionRequest>
export type SessionPermissionFileChangePayload = NonNullable<SessionPermissionPayload['file_changes']>[number]
export type SessionQueueDirectivePreview = ReturnType<typeof queueDirective>
export type SessionQueueGroupSummary = ReturnType<typeof queueGroup>
export type SessionQueueSummary = ReturnType<typeof decodeQueueSummary>
export type SessionClearResponse = ReturnType<typeof cleared>
export type SessionMutationStateResponse = ReturnType<typeof decodeMutationState>
