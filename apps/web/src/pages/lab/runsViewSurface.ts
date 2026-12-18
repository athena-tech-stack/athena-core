import type { SessionSummary } from '@/types'

export interface RunsViewSurfaceSelection {
  sessionId: string | null
}

/** A committed exact navigation, distinct from resuming a retained tab. */
export interface RunOpenRequest {
  version: number
  runId: string
  artifactId: string | null
  gateId?: string | null
  inspector?: InspectorOpenSelection | null
}

export interface InspectorOpenSelection {
  id: string
  attachmentId: string
  runIds: string[]
}

export interface RunOpenOptions {
  /** Target provenance, used only to widen scope when the run is outside it. */
  targetLaunchSessionId?: string | null
  sessionId?: string | null
  artifactId?: string
  gateId?: string
  inspector?: InspectorOpenSelection
}

export type BeginSurfaceNavigation = () => (commit: () => void) => boolean

export type CompleteRunNavigation = (runId: string, options?: RunOpenOptions) => boolean
export type BeginRunNavigation = () => CompleteRunNavigation

export function resolveRunsViewSurfaceSelection(
  activeSession: SessionSummary | null,
): RunsViewSurfaceSelection {
  return {
    sessionId: activeSession?.id ?? null,
  }
}
