import type { SelectionOrder } from '@/pages/lab/selectionOrder'
import type { AgentSurfaceTarget, LinkedSessionSurfaceContext, SessionStatus, SessionTranscriptSummary, Workspace } from '@/types'

export interface SessionTranscriptTab {
  id: string
  ordinal: number
  display_name: string
  starter_preview?: string
  is_open: boolean
  status: SessionStatus
  pending_directive_count: number
  activity?: SessionTranscriptSummary['activity']
  active_tools?: string[]
  parent_agent_id?: string
}

export interface SessionPanelProps {
  labId: string
  labName: string
  workspaces: Workspace[]
  /** Shared user-intent order owned by the lab route. */
  selectionOrder: SelectionOrder
  workspacesLoading?: boolean
  initialDirective?: string
  onInitialDirectiveConsumed?: () => void
  activeSessionId: string | null
  activeTranscriptId: string | null
  onActiveTranscriptChange: (transcriptId: string | null) => void
  linkedSessionContext?: LinkedSessionSurfaceContext | null
  onRequestCreateSession?: () => void
  onOpenAgent?: (target: AgentSurfaceTarget) => void
  beginSessionRunNavigation?: (sessionId: string) => (runId: string) => void
}
