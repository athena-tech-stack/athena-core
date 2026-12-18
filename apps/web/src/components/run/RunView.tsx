import CanvasEmptyState from '@/components/ui/CanvasEmptyState'
import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'

import { useState, useCallback, useEffect, useMemo, useRef } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { apiFailure, formatApiErrorMessage } from '@/api/client'
import { AlertCircle, Code2, Layers, Play, X } from 'lucide-react'
import { useRealTime } from '@/context/RealTimeContext'
import {
  useRunInspect,
  useRuns,
  useRunsByIds,
  useRunOverlay,
  useEvents,
  useLiveEvents,
  useArtifacts,
  useStartRun,
  usePauseRun,
  useResumeRun,
  useKillRun,
  useDeleteRun,
  useBulkDeleteRuns,
  runQueryOptions,
  artifactQueryOptions,
} from '@/api/hooks'
import { mergeEvents } from '@/utils/mergeEvents'
import { formatPlacementTrail } from '@/utils/placement'
import RunsSidebar from '@/components/run/RunsSidebar'
import RunBranchModal from '@/components/run/RunBranchModal'
import RunCanvasPane from '@/components/run/RunCanvasPane'
import RunDecisionDialog from './RunDecisionDialog'
import RunDeleteDialog from '@/components/run/RunDeleteDialog'
import RunViewHeader from '@/components/run/RunViewHeader'
import StateView from '@/components/ui/StateView'
import CenteredLoader from '@/components/ui/CenteredLoader'
import StandardDialog from '@/components/ui/StandardDialog'
import type { LabRunRemovalSignal } from '@/hooks/useLabEvents'
import type { Run, RunInspect, AgentSurfaceTarget, SessionSurfaceTarget } from '@/types'
import { useRunSidebarResize } from '@/components/run/useRunSidebarResize'
import {
  useRunViewSelection,
  type ExclusiveType,
} from '@/components/run/useRunViewSelection'
import {
  type BeginRunNavigation,
  type RunOpenRequest,
} from '@/pages/lab/runsViewSurface'

interface RunViewProps {
  labId: string
  initialRunId: string | null
  sessionId?: string | null
  runListMode?: 'all' | 'session'
  rightOffset: number
  externalRunRemovalSignal?: LabRunRemovalSignal | null
  onRunSelected?: (runId: string | null) => void
  beginRunNavigation: BeginRunNavigation
  runOpenRequest?: RunOpenRequest | null
  onRunInteraction?: () => void
  onRunListModeChange?: (mode: 'all' | 'session') => void
  onBuildWorkflow?: () => void
  inspectorAttachmentIds?: string[] | null
  inspectorAttachmentSourceLoading?: boolean
  inspectorAttachmentSourceError?: boolean
  onRetryInspectorAttachmentSource?: () => void
  onOpenSessionSurface?: (target: SessionSurfaceTarget) => void
  onOpenAgentSurface?: (target: AgentSurfaceTarget) => void
}

function isTextEntryTarget(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false
  return (
    target instanceof HTMLInputElement
    || target instanceof HTMLTextAreaElement
    || target.isContentEditable
  )
}

function ConfigurationYaml({ yaml }: { yaml?: string | null }) {
  return (
    <pre className="min-h-0 min-w-0 flex-1 overflow-auto whitespace-pre-wrap break-words rounded-lg border border-line bg-bg-secondary p-4 text-xs text-fg">
      {yaml?.split(/(?<=\n)/).map((line, index) => {
        const indent = line.match(/^ +/)?.[0].length ?? 0
        return (
          <span key={index} className="block" style={{ paddingInlineStart: `${indent}ch`, textIndent: `-${indent}ch` }}>
            {line}
          </span>
        )
      })}
    </pre>
  )
}

export default function RunView({
  labId,
  initialRunId,
  sessionId: contextSessionId = null,
  runListMode: requestedRunListMode,
  rightOffset,
  externalRunRemovalSignal = null,
  onRunSelected,
  beginRunNavigation,
  runOpenRequest = null,
  onRunInteraction,
  onRunListModeChange,
  onBuildWorkflow,
  inspectorAttachmentIds = null,
  inspectorAttachmentSourceLoading = false,
  inspectorAttachmentSourceError = false,
  onRetryInspectorAttachmentSource,
  onOpenSessionSurface,
  onOpenAgentSurface,
}: RunViewProps) {
  const surfaceActive = useSurfaceActive()
  const queryClient = useQueryClient()
  const { setActiveRunIds } = useRealTime()
  const runListMode = contextSessionId
    ? (requestedRunListMode ?? 'session')
    : 'all'

  // Only animate sidebar on first mount
  const isFirstMount = useRef(true)
  useEffect(() => { isFirstMount.current = false }, [])

  const [resumeReview, setResumeReview] = useState<string | null>(null)
  const [showDeleteDialog, setShowDeleteDialog] = useState(false)
  const [showRunConfiguration, setShowRunConfiguration] = useState(false)
  const [configurationView, setConfigurationView] = useState<'profile' | 'effective'>('profile')
  const [deleteDialogError, setDeleteDialogError] = useState<string | null>(null)
  const [runControlError, setRunControlError] = useState<{
    runId: string
    message: string
  } | null>(null)
  const [showBranchModal, setShowBranchModal] = useState(false)
  const effectiveRunListMode: 'all' | 'session' = runListMode
  const sidebarScope: 'all' | 'session' = effectiveRunListMode === 'all'
    ? 'all'
    : 'session'
  const runListStatusQuery = useRuns(labId, {
    scope: sidebarScope,
    sessionId: sidebarScope === 'session' ? contextSessionId : null,
  })
  const runListFirstLoadError = runListStatusQuery.isError
    && runListStatusQuery.data === undefined
  const {
    selectedRunId,
    selectedRunIds,
    selectedRunIdSet,
    eyeRunIds,
    activeExclusive,
    availableRunIds,
    hasResolvedRunList,
    awaitingAutoSelection,
    handleToggleEye,
    handleToggleExclusive,
    handleSelectRun,
    handleInteractRun,
    handleAvailableRunIdsChange,
    applyRunRemoval,
    clearAllOverlays,
  } = useRunViewSelection({
    initialRunId,
    labId,
    sessionId: contextSessionId,
    sidebarScope,
    externalRunRemovalSignal,
    onRunSelected,
    openRequest: runOpenRequest,
    onRunInteraction,
  })


  const runInspectQuery = useRunInspect(selectedRunId ?? '')
  const runInspect = selectedRunId ? runInspectQuery.data : undefined
  const run: Run | undefined = runInspect
  const runLoading = selectedRunId ? runInspectQuery.isLoading : false
  const runReadFailed = Boolean(
    selectedRunId
    && runInspectQuery.isError
    && runInspectQuery.data === undefined,
  )
  const selectedRunDetailIds = useMemo(
    () => selectedRunIds.filter((runId) => runId !== selectedRunId),
    [selectedRunId, selectedRunIds],
  )
  const selectedRunQueries = useRunsByIds(selectedRunDetailIds)
  const handleNavigateToExactRun = useCallback(async (
    targetRunId: string,
    targetArtifactId?: string,
  ) => {
    const completeNavigation = beginRunNavigation()
    try {
      const targetRun = await queryClient.fetchQuery(runQueryOptions(targetRunId))
      completeNavigation(targetRunId, {
        targetLaunchSessionId: targetRun.launch_session_id,
        ...(targetArtifactId ? { artifactId: targetArtifactId } : {}),
      })
    } catch {
      // Referenced-run navigation is best effort; preserve the current selection.
    }
  }, [beginRunNavigation, queryClient])
  const handleOpenArtifact = useCallback(async (artifactId: string) => {
    if (!selectedRunId) return
    const completeNavigation = beginRunNavigation()
    try {
      await queryClient.fetchQuery(artifactQueryOptions(artifactId))
      completeNavigation(selectedRunId, { artifactId })
    } catch {
      // Failed artifact reads leave the current view intact.
    }
  }, [beginRunNavigation, queryClient, selectedRunId])
  const selectedRunFallback = run && (
    sidebarScope === 'all'
    || run.launch_session_id === contextSessionId
  )
    ? run
    : null
  const overlayRunId = eyeRunIds.size === 1
    ? Array.from(eyeRunIds)[0]
    : selectedRunId
  const overlayQuery = useRunOverlay(overlayRunId ?? '')
  const overlay = overlayQuery.data
  const eventsQuery = useEvents(selectedRunId ?? '')
  const {
    data: paginatedEvents,
    fetchNextPage,
    hasNextPage,
    isFetchingNextPage,
    isPending: eventsLoading,
  } = eventsQuery
  const eventsUnavailable = eventsQuery.isError && paginatedEvents === undefined
  const { data: liveEventsData } = useLiveEvents(selectedRunId ?? '')
  const events = useMemo(
    () => mergeEvents(paginatedEvents?.pages, liveEventsData),
    [paginatedEvents, liveEventsData]
  )
  const { data: artifactsData } = useArtifacts(selectedRunId ?? '', labId)
  const { sidebarWidth, isResizing, handleResizeStart } = useRunSidebarResize()

  const startRun = useStartRun()
  const pauseRun = usePauseRun()
  const resumeRun = useResumeRun()
  const killRun = useKillRun()
  const pendingKillIntents = useRef(new Map<string, string>())
  const deleteRun = useDeleteRun()
  const bulkDeleteRuns = useBulkDeleteRuns()

  const showRunControlError = (runId: string, error: unknown, fallback: string) => {
    setRunControlError({ runId, message: formatApiErrorMessage(error, fallback) })
    void runInspectQuery.refetch()
  }

  const isTerminalRun = run?.is_terminal ?? false
  const runSessionTargetId = run?.launch_session_id
    && run.launch_session_id !== contextSessionId
    ? run.launch_session_id
    : null
  const handleOpenRunSession = useCallback(() => {
    if (!runSessionTargetId || !onOpenSessionSurface) return
    onOpenSessionSurface({ sessionId: runSessionTargetId })
  }, [onOpenSessionSurface, runSessionTargetId])
  const hasBranchProvenance = useMemo(
    () => !!run,
    [run],
  )
  const branchInspectRun = useMemo<RunInspect | null>(() => {
    return runInspect ?? null
  }, [runInspect])
  const selectedRuns = useMemo(
    () => {
      const runById = new Map<string, Run>()
      if (run && selectedRunIds.includes(run.id)) runById.set(run.id, run)
      for (const query of selectedRunQueries) {
        if (query.data) runById.set(query.data.id, query.data)
      }
      return selectedRunIds
        .map((runId) => runById.get(runId))
        .filter((value): value is Run => Boolean(value))
    },
    [run, selectedRunIds, selectedRunQueries],
  )
  const selectedRunsLoading = runLoading || selectedRunQueries.some((query) => query.isLoading)
  const deleteBlockedRuns = useMemo(
    () => selectedRuns.filter((candidate) => !candidate.is_terminal),
    [selectedRuns],
  )
  const selectedRunSummaries = useMemo(
    () => {
      const runById = new Map(selectedRuns.map((candidate) => [candidate.id, candidate]))
      return selectedRunIds.map((runId) => ({
        runId,
        runNumber: runById.get(runId)?.run_number ?? null,
        name: runById.get(runId)?.name?.trim() || null,
      }))
    },
    [selectedRunIds, selectedRuns],
  )

  // Register Runs with the canonical gRPC-Web journal watch.
  useEffect(() => {
    if (!surfaceActive || !selectedRunId) {
      setActiveRunIds([])
      return () => { setActiveRunIds([]) }
    }

    const allRunIds = new Set([selectedRunId, ...eyeRunIds])
    setActiveRunIds(Array.from(allRunIds))

    return () => {
      setActiveRunIds([])
    }
  }, [surfaceActive, selectedRunId, eyeRunIds, setActiveRunIds])

  // Determine overlay type from state
  const hasEyes = eyeRunIds.size > 0
  const overlayType: 'inspectors' | ExclusiveType | null = hasEyes
    ? 'inspectors'
    : activeExclusive?.type ?? null

  // Close overlay on Escape key
  useEffect(() => {
    if (!surfaceActive) return
    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape' && overlayType) {
        e.preventDefault()
        clearAllOverlays()
      }
    }
    window.addEventListener('keydown', handleKeyDown)
    return () => window.removeEventListener('keydown', handleKeyDown)
  }, [surfaceActive, clearAllOverlays, overlayType])

  const closeDeleteDialog = useCallback(() => {
    if (
      deleteRun.isPending
      || bulkDeleteRuns.isPending
    ) {
      return
    }
    setShowDeleteDialog(false)
    setDeleteDialogError(null)
  }, [bulkDeleteRuns.isPending, deleteRun.isPending])

  const handleDeleteSelectedRuns = useCallback(async () => {
    const deletedRunIds = new Set(selectedRunIds)
    setDeleteDialogError(null)
    try {
      if (selectedRunIds.length === 1) {
        await deleteRun.mutateAsync(selectedRunIds[0])
      } else {
        await bulkDeleteRuns.mutateAsync(selectedRunIds)
      }
      setShowDeleteDialog(false)
      applyRunRemoval(deletedRunIds)
    } catch (error) {
      setDeleteDialogError(formatApiErrorMessage(error, 'Failed to delete selected runs.'))
    }
  }, [
    applyRunRemoval,
    bulkDeleteRuns,
    deleteRun,
    selectedRunIds,
  ])

  useEffect(() => {
    if (!surfaceActive) return
    const handleKeyDown = (event: KeyboardEvent) => {
      if (showDeleteDialog) return
      if (event.key !== 'Delete' && event.key !== 'Backspace') return
      if (isTextEntryTarget(event.target)) return
      if (selectedRunIds.length === 0) return
      event.preventDefault()
      setDeleteDialogError(null)
      setShowDeleteDialog(true)
    }
    window.addEventListener('keydown', handleKeyDown)
    return () => window.removeEventListener('keydown', handleKeyDown)
  }, [surfaceActive, selectedRunIds.length, showDeleteDialog])

  const canStart = run?.lifecycle.capabilities.can_start ?? false
  const canPause = run?.lifecycle.capabilities.can_pause ?? false
  const canResume = run?.lifecycle.capabilities.can_resume ?? false
  const activeReview = canResume && run?.pause_input_schema_json && run.pause_review_id
    ? JSON.stringify([run.id, run.pause_review_id]) : null
  const canKill = run?.lifecycle.capabilities.can_kill ?? false
  const placementLabel = run ? formatPlacementTrail(run.placement) : null
  const showPendingRunListState = !hasResolvedRunList && !selectedRunId
  const showResolvedEmptyState = hasResolvedRunList && availableRunIds.length === 0 && !selectedRunId
  const shouldCheckAllRuns = (
    effectiveRunListMode === 'session'
    && showResolvedEmptyState
    && Boolean(onRunListModeChange)
  )
  const allRunsPresenceQuery = useRuns(labId, {
    scope: 'all',
    pageSize: 1,
    enabled: shouldCheckAllRuns,
  })
  const allRunsTotal = allRunsPresenceQuery.data?.pages[0]?.total
  const isCheckingAllRuns = shouldCheckAllRuns
    && allRunsPresenceQuery.isLoading
    && allRunsTotal === undefined
  const canShowAllRuns = shouldCheckAllRuns && (
    allRunsPresenceQuery.isError
    || (allRunsTotal ?? 0) > 0
  )
  const emptyRunsAction = isCheckingAllRuns
    ? (
      <button
        type="button"
        disabled
        className="btn-secondary btn-sm cursor-wait"
      >
        <LoadingSpinner label="Checking all runs" decorative />
        Checking all runs…
      </button>
    )
    : canShowAllRuns
      ? (
        <button
          type="button"
          onClick={() => onRunListModeChange?.('all')}
          className="btn-secondary btn-sm"
        >
          <Layers className="w-4 h-4" />
          View all runs
        </button>
      )
      : onBuildWorkflow
    ? (
      <button
        type="button"
        onClick={onBuildWorkflow}
        className="btn-secondary btn-sm"
      >
        <Code2 className="w-4 h-4" />
        Build a workflow
      </button>
    )
    : undefined
  return (
    <div className="h-full flex flex-col">
      {!showPendingRunListState && !showResolvedEmptyState ? (
        <RunViewHeader
          run={run}
          rightOffset={rightOffset}
          placementLabel={placementLabel}
          onOpenRunSession={
            effectiveRunListMode === 'all' && runSessionTargetId && onOpenSessionSurface
              ? handleOpenRunSession
              : undefined
          }
          onOpenBranch={() => setShowBranchModal(true)}
          effectiveRunListMode={effectiveRunListMode}
          onToggleRunListMode={contextSessionId ? onRunListModeChange : undefined}
          canStart={canStart}
          canPause={canPause}
          canResume={canResume}
          canKill={canKill}
          hasBranchProvenance={hasBranchProvenance}
          hasRunConfiguration={Boolean(run?.run_profile_yaml)}
          onOpenConfiguration={() => {
            setConfigurationView('profile')
            setShowRunConfiguration(true)
          }}
          startPending={startRun.isPending}
          pausePending={pauseRun.isPending}
          resumePending={resumeRun.isPending}
          killPending={killRun.isPending}
          onStart={(runId) => {
            setRunControlError(null)
            startRun.mutate(runId, {
              onError: (error) => showRunControlError(runId, error, 'Couldn’t start run.'),
            })
          }}
          onPause={(runId) => {
            setRunControlError(null)
            pauseRun.mutate(runId, {
              onError: (error) => showRunControlError(runId, error, 'Couldn’t pause run.'),
            })
          }}
          onResume={(runId) => {
            setRunControlError(null)
            if (run?.id !== runId || !run.pause_review_id) return
            if (activeReview) {
              setResumeReview(activeReview)
              return
            }
            resumeRun.mutate({ runId, reviewId: run.pause_review_id }, {
              onError: (error) => showRunControlError(runId, error, 'Couldn’t resume run.'),
            })
          }}
          onKill={(runId) => {
            setRunControlError(null)
            const idempotencyKey = pendingKillIntents.current.get(runId) ?? crypto.randomUUID()
            pendingKillIntents.current.set(runId, idempotencyKey)
            killRun.mutate({ runId, idempotencyKey }, {
              onSuccess: () => pendingKillIntents.current.delete(runId),
              onError: (error) => {
                // Retry an unresolved command with the same identity, even after changing Runs.
                if (apiFailure(error)?.certainty === 'known') pendingKillIntents.current.delete(runId)
                showRunControlError(runId, error, 'Couldn’t kill run.')
              },
            })
          }}
        />
      ) : null}

      {showPendingRunListState && runListFirstLoadError ? (
        <StateView
          icon={AlertCircle}
          title="Unable to load runs"
          description="Runs could not be loaded."
          onRetry={() => runListStatusQuery.refetch()}
          className="flex-1"
        />
      ) : showPendingRunListState ? (
        <div className="flex-1 relative">
          <RunsSidebar
            labId={labId}
            selectedRunId={selectedRunId}
            selectedRunIds={selectedRunIdSet}
            eyeRunIds={eyeRunIds}
            activeExclusive={activeExclusive}
            scope={sidebarScope}
            sessionId={sidebarScope === 'session' ? contextSessionId : null}
            selectedRunFallback={selectedRunFallback}
            onAvailableRunIdsChange={handleAvailableRunIdsChange}
            onSelectRun={handleSelectRun}
            onInteractRun={handleInteractRun}
            onToggleEye={handleToggleEye}
            onToggleExclusive={handleToggleExclusive}
            width={sidebarWidth}
            onResizeStart={handleResizeStart}
            isResizing={isResizing}
            animateIn={false}
            hidden
          />
          <CenteredLoader className="absolute inset-0" label="Loading runs" />
        </div>
      ) : showResolvedEmptyState ? (
        <CanvasEmptyState
          icon={Play}
          title="No runs"
          description="Runs will appear here when you execute workflows."
          action={emptyRunsAction}
        />
      ) : (
        <div className="relative flex flex-1 overflow-hidden">
          {/* Runs Sidebar */}
          <RunsSidebar
            labId={labId}
            selectedRunId={selectedRunId}
            selectedRunIds={selectedRunIdSet}
            eyeRunIds={eyeRunIds}
            activeExclusive={activeExclusive}
            scope={sidebarScope}
            sessionId={sidebarScope === 'session' ? contextSessionId : null}
            selectedRunFallback={selectedRunFallback}
            onAvailableRunIdsChange={handleAvailableRunIdsChange}
            onSelectRun={handleSelectRun}
            onInteractRun={handleInteractRun}
            onToggleEye={handleToggleEye}
            onToggleExclusive={handleToggleExclusive}
            width={sidebarWidth}
            onResizeStart={handleResizeStart}
            isResizing={isResizing}
            animateIn={isFirstMount.current}
          />

          <RunCanvasPane
            labId={labId}
            selectedRunId={selectedRunId}
            run={run}
            runLoading={runLoading}
            runReadFailed={runReadFailed}
            awaitingAutoSelection={awaitingAutoSelection}
            runInspect={runInspect}
            overlay={overlay}
            overlayLoading={overlayQuery.isPending}
            overlayUnavailable={overlayQuery.isError && overlay === undefined}
            onRetryOverlay={() => overlayQuery.refetch()}
            artifacts={artifactsData?.artifacts}
            events={events}
            eventsLoading={eventsLoading}
            eventsUnavailable={eventsUnavailable}
            overlayType={overlayType}
            eyeRunIds={eyeRunIds}
            activeExclusive={activeExclusive}
            rightOffset={rightOffset}
            sidebarWidth={sidebarWidth}
            isTerminalRun={isTerminalRun}
            inspectorAttachmentIds={inspectorAttachmentIds}
            inspectorAttachmentSourceLoading={inspectorAttachmentSourceLoading}
            inspectorAttachmentSourceError={inspectorAttachmentSourceError}
            onRetryInspectorAttachmentSource={onRetryInspectorAttachmentSource}
            hasNextPage={hasNextPage}
            isFetchingNextPage={isFetchingNextPage}
            onLoadMore={() => fetchNextPage()}
            onRetryEvents={() => eventsQuery.refetch()}
            onRetryRun={() => runInspectQuery.refetch()}
            onNavigateToRun={handleNavigateToExactRun}
            onOpenArtifact={handleOpenArtifact}
            artifactOpenRequest={activeExclusive?.openRequest ?? null}
            inspectorOpenRequest={runOpenRequest?.inspector ? runOpenRequest : null}
            runSessionTargetId={runSessionTargetId}
            onOpenSessionSurface={onOpenSessionSurface}
            onOpenAgentSurface={onOpenAgentSurface}
            onControlError={(message) => {
              if (selectedRunId) {
                setRunControlError({ runId: selectedRunId, message })
              }
            }}
          />

          {runControlError?.runId === selectedRunId ? (
            <div
              role="alert"
              className="agent-panel-motion absolute top-3 z-30 flex max-w-sm items-center gap-2 rounded-md border border-error/30 bg-bg-secondary/95 px-3 py-2 text-xs text-error shadow-lg backdrop-blur-sm"
              style={{ right: rightOffset + 24 }}
            >
              <AlertCircle className="h-3.5 w-3.5 flex-shrink-0" />
              <span>{runControlError.message}</span>
              <button
                type="button"
                aria-label="Dismiss run control error"
                className="ml-1 flex-shrink-0 text-error/60 transition-colors hover:text-error"
                onClick={() => setRunControlError(null)}
              >
                <X className="h-3 w-3" />
              </button>
            </div>
          ) : null}
        </div>
      )}

      {/* Branch Provenance Modal */}
      {branchInspectRun ? (
        <RunBranchModal
          open={showBranchModal}
          run={branchInspectRun}
          onClose={() => setShowBranchModal(false)}
        />
      ) : null}
      {resumeReview && resumeReview === activeReview && run?.pause_review_id && run.pause_input_schema_json && (
        <RunDecisionDialog
          key={resumeReview}
          title="Resume Run"
          action="Resume"
          schema={run.pause_input_schema_json}
          onSubmit={input => resumeRun.mutateAsync({ runId: run.id, reviewId: run.pause_review_id!, input })}
          onClose={() => setResumeReview(current => current === resumeReview ? null : current)}
        />
      )}
      <RunDeleteDialog
        open={showDeleteDialog}
        selectedRunIds={selectedRunIds}
        selectedRunSummaries={selectedRunSummaries}
        deleteBlockedRuns={deleteBlockedRuns}
        selectedRunsLoading={selectedRunsLoading}
        deleteDialogError={deleteDialogError}
        deleteRunPending={deleteRun.isPending}
        bulkDeleteRunsPending={bulkDeleteRuns.isPending}
        onClose={closeDeleteDialog}
        onConfirm={() => {
          void handleDeleteSelectedRuns()
        }}
      />
      <StandardDialog
        open={showRunConfiguration}
        title="Run configuration"
        size="xl"
        contentClassName="h-[70vh]"
        bodyClassName="flex min-h-0 flex-col"
        onClose={() => setShowRunConfiguration(false)}
        footer={(
          <button type="button" className="btn-secondary btn-sm" onClick={() => setShowRunConfiguration(false)}>
            Done
          </button>
        )}
      >
        <div role="group" aria-label="Configuration view" className="mb-4 inline-flex self-start rounded-lg border border-line bg-bg-secondary p-1">
          <button
            type="button"
            aria-pressed={configurationView === 'profile'}
            onClick={() => setConfigurationView('profile')}
            className={`rounded-md px-3 py-1.5 text-xs font-medium transition-colors ${configurationView === 'profile' ? 'bg-bg text-fg shadow-sm' : 'text-fg-muted hover:text-fg'}`}
          >
            Profile snapshot
          </button>
          <button
            type="button"
            aria-pressed={configurationView === 'effective'}
            onClick={() => setConfigurationView('effective')}
            className={`rounded-md px-3 py-1.5 text-xs font-medium transition-colors ${configurationView === 'effective' ? 'bg-bg text-fg shadow-sm' : 'text-fg-muted hover:text-fg'}`}
          >
            Effective policies
          </button>
        </div>
        <p className="mb-3 text-xs text-fg-muted">
          {configurationView === 'profile'
            ? 'The profile snapshot saved when this run launched.'
            : 'Resolved policies for each compiled root node, including defaults and overrides.'}
        </p>
        <ConfigurationYaml yaml={configurationView === 'profile' ? run?.run_profile_yaml : runInspect?.effective_policies_yaml} />
      </StandardDialog>
    </div>
  )
}
