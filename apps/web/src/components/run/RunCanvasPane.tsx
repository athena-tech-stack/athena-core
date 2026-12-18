import CanvasEmptyState from '@/components/ui/CanvasEmptyState'
import type { RunOpenRequest } from '@/pages/lab/runsViewSurface'

import { useState } from 'react'
import { Workflow } from 'lucide-react'

import DagCanvas from '@/components/dag/DagCanvas'
import { ErrorBoundary } from '@/components/ErrorBoundary'
import InspectorOverlay from '@/components/run/InspectorOverlay'
import RunArtifactsPopup from '@/components/run/RunArtifactsPopup'
import RunEventsPopup from '@/components/run/RunEventsPopup'
import RunGatesPopup from '@/components/run/RunGatesPopup'
import StateView from '@/components/ui/StateView'
import CenteredLoader from '@/components/ui/CenteredLoader'
import { runPlanSummary, runPreparationFailed } from '@/utils/runPlan'
import type {
  Artifact,
  Event,
  Run,
  RunInspect,
  RunOverlay,
  AgentSurfaceTarget,
  SessionSurfaceTarget,
} from '@/types'
import type { ExclusiveType } from '@/components/run/useRunViewSelection'

interface RunCanvasPaneProps {
  labId: string
  selectedRunId: string | null
  run: Run | undefined
  runLoading: boolean
  runReadFailed: boolean
  awaitingAutoSelection: boolean
  runInspect: RunInspect | undefined
  overlay: RunOverlay | undefined
  overlayLoading?: boolean
  overlayUnavailable?: boolean
  onRetryOverlay?: () => void
  artifacts: Artifact[] | undefined
  events: Event[]
  eventsLoading: boolean
  eventsUnavailable?: boolean
  overlayType: 'inspectors' | ExclusiveType | null
  eyeRunIds: ReadonlySet<string>
  activeExclusive: { type: ExclusiveType; runId: string; openRequest?: RunOpenRequest } | null
  rightOffset: number
  sidebarWidth: number
  isTerminalRun: boolean
  inspectorAttachmentIds?: string[] | null
  inspectorAttachmentSourceLoading?: boolean
  inspectorAttachmentSourceError?: boolean
  onRetryInspectorAttachmentSource?: () => void
  hasNextPage: boolean
  isFetchingNextPage: boolean
  onLoadMore: () => void
  onRetryEvents?: () => void
  onRetryRun: () => void
  onNavigateToRun: (runId: string, artifactId?: string) => void
  onOpenArtifact: (artifactId: string) => void
  artifactOpenRequest?: RunOpenRequest | null
  inspectorOpenRequest?: RunOpenRequest | null
  /** Run-origin Session id when it differs from the active Session. */
  runSessionTargetId?: string | null
  onOpenSessionSurface?: (target: SessionSurfaceTarget) => void
  onOpenAgentSurface?: (target: AgentSurfaceTarget) => void
  onControlError?: (message: string) => void
}

export default function RunCanvasPane({
  labId,
  selectedRunId,
  run,
  runLoading,
  runReadFailed,
  awaitingAutoSelection,
  runInspect,
  overlay,
  overlayLoading = false,
  overlayUnavailable = false,
  onRetryOverlay,
  artifacts,
  events,
  eventsLoading,
  eventsUnavailable = false,
  overlayType,
  eyeRunIds,
  activeExclusive,
  rightOffset,
  sidebarWidth,
  isTerminalRun,
  inspectorAttachmentIds = null,
  inspectorAttachmentSourceLoading = false,
  inspectorAttachmentSourceError = false,
  onRetryInspectorAttachmentSource,
  hasNextPage,
  isFetchingNextPage,
  onLoadMore,
  onRetryEvents,
  onRetryRun,
  onNavigateToRun,
  onOpenArtifact,
  artifactOpenRequest = null,
  inspectorOpenRequest = null,
  runSessionTargetId = null,
  onOpenSessionSurface,
  onOpenAgentSurface,
  onControlError,
}: RunCanvasPaneProps) {
  const inspectorVisible = overlayType === 'inspectors' && eyeRunIds.size > 0
  // Visibility is not lifetime: retain the last displayed run scope while hidden.
  // An empty scope would revoke the iframe bootstrap and destroy its document.
  const [inspectorScope, setInspectorScope] = useState<{
    labId: string
    runIds: ReadonlySet<string>
  } | null>(null)
  if (inspectorVisible && (inspectorScope?.labId !== labId || inspectorScope.runIds !== eyeRunIds)) {
    setInspectorScope({ labId, runIds: eyeRunIds })
  } else if (inspectorScope && inspectorScope.labId !== labId) {
    setInspectorScope(null)
  }

  // A selected id is an identity boundary: never render one run's graph while
  // the page is resolving another. This can happen while a list scope changes.
  const selectedRunIsResolved = !selectedRunId || run?.id === selectedRunId

  let canvasContent: React.ReactNode
  if (runLoading || awaitingAutoSelection) {
    canvasContent = <CenteredLoader className="h-full" label="Loading run" />
  } else if (selectedRunId && !selectedRunIsResolved && runReadFailed) {
    canvasContent = (
      <StateView scope="pane"
        icon={Workflow}
        title="Could not load run"
        description="Run details could not be loaded."
        onRetry={onRetryRun}
        className="w-full flex-1"
      />
    )
  } else if (!selectedRunIsResolved) {
    canvasContent = <CenteredLoader className="h-full" label="Loading run" />
  } else if (!run) {
    canvasContent = (
      <CanvasEmptyState
        icon={Workflow}
        title="No matching runs"
        description="No runs match the current filter yet."
      />
    )
  } else if (!run.graph) {
    const preparationFailed = runPreparationFailed(run)
    const explanation = run.status === 'preparing'
      ? 'Athena is preparing source state before the execution graph is finalized.'
      : 'This run does not have a compiled execution graph available.'
    const description = preparationFailed
      ? run.failure?.message ?? 'Athena could not publish and compile this run.'
      : `${runPlanSummary(run)} · ${explanation}`
    canvasContent = (
      <StateView kind="empty" scope="pane"
        icon={Workflow}
        title={preparationFailed
          ? 'Run preparation failed'
          : run.status === 'preparing'
            ? 'Preparing graph'
            : 'Execution plan unavailable'}
        description={(
          <span className="inline-block max-w-2xl whitespace-pre-wrap break-words">
            {description}
          </span>
        )}
        className="w-full flex-1"
      />
    )
  } else {
    canvasContent = (
      <ErrorBoundary scope="page" key={selectedRunId ?? 'no-run'}>
        <DagCanvas
          key={run.id}
          dagSpec={run.graph}
          runInspect={runInspect}
          events={events}
          attempts={run.attempts}
          runId={run.id}
          runStatus={run.status}
          runIsTerminal={run.is_terminal}
          artifacts={artifacts}
          rightOffset={rightOffset}
          leftOffset={sidebarWidth}
          heldNodes={run.held_nodes}
          pauseGate={run.pause_gate}
          onNavigateToRun={onNavigateToRun}
          onOpenArtifact={onOpenArtifact}
          runSessionTargetId={runSessionTargetId}
          onOpenSessionSurface={onOpenSessionSurface}
          onOpenAgentSurface={onOpenAgentSurface}
          onControlError={onControlError}
        />
      </ErrorBoundary>
    )
  }
  const hasRunContext = Boolean(run && selectedRunIsResolved && !runLoading && !awaitingAutoSelection)
  const hasRunCanvas = Boolean(run?.graph && hasRunContext)
  const gatesVisible = Boolean(hasRunContext && run && overlayType === 'gates' && activeExclusive)
  const artifactsVisible = Boolean(hasRunCanvas && run && overlayType === 'artifacts' && activeExclusive)
  const eventsVisible = Boolean(hasRunCanvas && run && overlayType === 'events' && activeExclusive)
  // Retain opened run-scoped overlays while hidden on the same run so closing
  // and reopening preserves local browsing state, and reset on run switches.
  const [mountedExclusives, setMountedExclusives] = useState<{
    runId: string
    gates: boolean
    artifacts: boolean
    events: boolean
  } | null>(null)
  const currentRunId = hasRunContext && run ? run.id : null
  const activeMountedExclusives = currentRunId && mountedExclusives?.runId === currentRunId
    ? mountedExclusives
    : null
  if (!currentRunId) {
    if (mountedExclusives !== null) setMountedExclusives(null)
  } else if (
    !activeMountedExclusives
      ? (gatesVisible || artifactsVisible || eventsVisible)
      : (
          (gatesVisible && !activeMountedExclusives.gates)
          || (artifactsVisible && !activeMountedExclusives.artifacts)
          || (eventsVisible && !activeMountedExclusives.events)
        )
  ) {
    setMountedExclusives({
      runId: currentRunId,
      gates: Boolean(activeMountedExclusives?.gates || gatesVisible),
      artifacts: Boolean(activeMountedExclusives?.artifacts || artifactsVisible),
      events: Boolean(activeMountedExclusives?.events || eventsVisible),
    })
  } else if (mountedExclusives && mountedExclusives.runId !== currentRunId) {
    setMountedExclusives(null)
  }

  return (
    <div className="flex-1 flex overflow-hidden relative">
      <div className="isolate flex-1 relative bg-bg-secondary">
        {canvasContent}

        {overlayType && (overlayType === 'inspectors' || (overlayType === 'gates' ? hasRunContext : hasRunCanvas)) && (
          <div
            data-run-overlay-active="true"
            className="agent-panel-motion absolute inset-0 z-10 bg-bg"
            style={{ right: rightOffset }}
          />
        )}

        {inspectorScope?.labId === labId && (
          <InspectorOverlay
            key={labId}
            visible={inspectorVisible}
            runIds={Array.from(inspectorScope.runIds)}
            labId={labId}
            openRequest={inspectorOpenRequest}
            attachmentId={inspectorOpenRequest?.inspector?.attachmentId ?? null}
            attachmentIds={inspectorAttachmentIds}
            attachmentSourceLoading={inspectorAttachmentSourceLoading}
            attachmentSourceError={inspectorAttachmentSourceError}
            onRetryAttachmentSource={onRetryInspectorAttachmentSource}
            rightOffset={rightOffset}
          />
        )}
        {hasRunContext && run && (activeMountedExclusives?.gates || gatesVisible) && (
          <div key={`gates:${run.id}`} hidden={!gatesVisible}>
            <RunGatesPopup
              gates={overlay?.gates ?? []}
              openRequest={gatesVisible ? activeExclusive?.openRequest ?? null : null}
              runId={run.id}
              rightOffset={rightOffset}
              readOnly={isTerminalRun}
              isLoading={overlayLoading}
              isUnavailable={overlayUnavailable}
              onRetry={onRetryOverlay}
            />
          </div>
        )}
        {hasRunCanvas && run && (activeMountedExclusives?.artifacts || artifactsVisible) && (
          <div key={`artifacts:${run.id}`} hidden={!artifactsVisible}>
            <RunArtifactsPopup
              visible={artifactsVisible}
              runId={run.id}
              rightOffset={rightOffset}
              attempts={run.attempts}
              runGraph={run.graph}
              runtimeChildProjections={runInspect?.runtime_child_projections}
              labId={labId}
              onNavigateToRun={onNavigateToRun}
              artifactOpenRequest={artifactsVisible ? artifactOpenRequest : null}
            />
          </div>
        )}
        {hasRunCanvas && run && (activeMountedExclusives?.events || eventsVisible) && (
          <div key={`events:${run.id}`} hidden={!eventsVisible}>
            <RunEventsPopup
              visible={eventsVisible}
              events={events}
              isLoading={eventsLoading}
              isUnavailable={eventsUnavailable}
              rightOffset={rightOffset}
              hasNextPage={hasNextPage}
              isFetchingNextPage={isFetchingNextPage}
              onLoadMore={onLoadMore}
              onRetry={onRetryEvents}
            />
          </div>
        )}
      </div>
    </div>
  )
}
