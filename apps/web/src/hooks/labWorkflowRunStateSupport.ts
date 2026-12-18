import type { BeginRunNavigation } from '@/pages/lab/runsViewSurface'
import type { WorkflowGraphProjection } from '@athena/contracts/generated/shared-contracts'

import type { SessionSummary } from '@/types'

export const EMPTY_GRAPH: WorkflowGraphProjection = {
  nodes: [],
  edges: [],
}

export type RunPreparationStatus = 'idle' | 'preparing' | null

export interface UseLabWorkflowRunStateOptions {
  labId: string
  sessionsLoading: boolean
  activeSession: SessionSummary | null
  activeTranscriptId: string | null
  beginRunNavigation: BeginRunNavigation
}
