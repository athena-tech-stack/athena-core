import type {
  SessionPermissionFileChangePayload,
  SessionPermissionPayload,
  SessionQuestionItemPayload,
  SessionQuestionPayload,
} from '@/types/session'
import type { SessionAgentInteraction, SessionOutputMetadata } from '@/types'

// Re-export Attachment types from the shared types folder
export type { Attachment } from '@/types/attachments'

export type AgentOutputType =
  | 'text'
  | 'tool_call'
  | 'tool_result'
  | 'thinking'
  | 'error'
  | 'agent_interaction'
export type ApprovalMode = 'ask' | 'edits' | 'skip'

export type AgentOutputMetadata = Partial<SessionOutputMetadata> & {
  approval?: { requestId: string; decision?: 'Approved' | 'Rejected' | 'Stopped' }
  active_runtime?: boolean
  streaming?: boolean
  local_id?: string
  pending?: boolean
  directive_id?: string | null
  path?: string
  turn_id?: string
  turn_call_id?: string | null
  tool_index?: number | null
  state?: string | null
}

interface AgentStandardOutput {
  type: Exclude<AgentOutputType, 'agent_interaction'>
  content: string
  metadata?: AgentOutputMetadata
}

interface AgentAgentInteractionOutput {
  type: 'agent_interaction'
  content: string
  interaction: SessionAgentInteraction
  metadata?: AgentOutputMetadata
}

export type AgentOutput = AgentStandardOutput | AgentAgentInteractionOutput

export type PermissionFileChange = SessionPermissionFileChangePayload
export type PermissionRequest = SessionPermissionPayload

export type AgentQuestion = SessionQuestionPayload
export type AgentQuestionItem = SessionQuestionItemPayload
