import { useSessionSelection } from '@/hooks/useSessionSelection'
import { ReferenceProvider } from '@/components/references/ReferenceProvider'
import { NotesPanel } from '@/pages/lab/NotesPanel'
import { SurfaceActivityProvider } from '@/context/SurfaceActivityContext'
import { LabTabPanel } from '@/pages/lab/LabTabPanel'
import LabsLink from '@/components/ui/LabsLink'
import { useDismissibleSurface } from '@/components/ui/useDismissibleSurface'
import RetryButton from '@athena/frontend/RetryButton'
import { useState, useCallback, useEffect, useMemo, useRef, type CSSProperties } from 'react'
import { useParams, useSearchParams } from 'react-router-dom'
import {
  useLab,
  useRuns,
  usePrepareSession,
  useWorkspaces,
} from '@/api/hooks'
import { apiFailure } from '@/api/client'
import { syncCommand as buildSyncCommand } from '@/utils/cliCommand'
import { useComputeSummary } from '@/api/hooks/compute'
import { WorkspacePanel } from '@/components/WorkspacePanel'
import { SessionsPanel } from '@/components/SessionsPanel'
import { PoolsPanel } from '@/components/compute/PoolsPanel'
import { RunProfilePicker } from '@/components/compute/RunProfilePicker'
import { ComputeIdentitiesSection } from '@/components/compute/ComputeIdentitiesSection'
import { RunProfilesSection } from '@/components/compute/RunProfilesSection'
import { SelectedEndpointRuns } from '@/components/compute/SelectedEndpointRuns'
import { useComputeEndpointSelection } from '@/components/compute/useComputeEndpointSelection'
import CredentialsPanel from '@/components/CredentialsPanel'
import { LabSettingsPanel } from '@/components/lab/LabSettingsPanel'
import { labSettingsSections } from '@/components/lab/labSettingsSections'
import { PanelSection } from '@/components/ui/PanelSection'
import SessionPanel from '@/components/session/SessionPanel'
import PanelResizeHandle from '@/components/ui/PanelResizeHandle'
import CreateSessionDialog, {
  type CreateSessionAttachmentSource,
} from '@/components/session/CreateSessionDialog'
import EditableDagCanvas from '@/components/dag/EditableDagCanvas'
import {
  WorkflowInputsForm,
  WorkflowOutputsSummary,
} from '@/components/lab/WorkflowInputsForm'
import WorkflowTabBar from '@/components/dag/WorkflowTabBar'
import { AgentAttachmentProvider } from '@/context/AgentAttachmentContext'
import RegistryModal from '@/components/panels/RegistryModal'
import { ErrorBoundary } from '@/components/ErrorBoundary'
import StateView from '@/components/ui/StateView'
import CanvasEmptyState from '@/components/ui/CanvasEmptyState'
import CenteredLoader from '@/components/ui/CenteredLoader'
import { EmptyRunsState } from '@/components/run/EmptyRunsState'
import { RunListItem } from '@/components/run/RunListItem'
import RunSourceLabel from '@/components/run/RunSourceLabel'
import { RunsSection } from '@/components/run/RunsSection'
import RunView from '@/components/run/RunView'
import { XCircle, Layers, ArrowRight, X, Home, Code2, AlertTriangle } from 'lucide-react'
import { getRunDotConfig } from '@/constants/runStatus'
import { AGENT_PANEL_TRANSITION_MS, useAgentPanel } from '@/hooks/useAgentPanel'
import { useLabPageSurfaceState } from '@/hooks/useLabPageSurfaceState'
import { useLabWorkflowRunState } from '@/hooks/useLabWorkflowRunState'
import { runPlanSummary } from '@/utils/runPlan'
import {
  RunPreparationDialog,
} from '@/pages/lab/LabPageDialogs'
import {
  resolveRecentRunsHeading,
  SessionDemandPreparationCoordinator,
  sessionPreparationFingerprint,
  sessionPreparationIdentity,
} from '@/pages/lab/LabPageModel'
import { resolveRunsViewSurfaceSelection } from '@/pages/lab/runsViewSurface'
import { LabPageTabs } from '@/pages/lab/LabPageTabs'
import {
  useLabEvents,
  type LabRunRemovalEvent,
  type LabRunRemovalSignal,
} from '@/hooks/useLabEvents'
import { principalCacheKeyFromToken } from '@/api/queryCachePrincipalBoundary'
import { useAuthStore } from '@/stores/auth'
import type { RegistryTab } from '@/types'

function LabPageContent() {
  const syncCommand = buildSyncCommand().command
  const { labId } = useParams<{ labId: string }>()
  const labQuery = useLab(labId!)
  const { data: lab, isLoading: labLoading } = labQuery
  const showSettings = lab ? Object.values(labSettingsSections(lab.capabilities)).some(Boolean) : false
  const canManageSessions = lab?.capabilities.can_manage_sessions === true
  const [routeSearchParams] = useSearchParams()
  const requestedSessionId = routeSearchParams.get('sessionId')
  const {
    sessionsQuery,
    sessions,
    hasSessionsSnapshot,
    listUnavailable: sessionsFirstLoadError,
    session: requestedSession,
    unavailable: sessionSurfaceFirstLoadError,
    loading: sessionSurfaceLoading,
    retry: retrySessionSurfaceReads,
  } = useSessionSelection(labId!, requestedSessionId)
  const {
    mutateAsync: persistSessionDemand,
    isPending: sessionPreparationPending,
    variables: sessionPreparationVariables,
  } = usePrepareSession()
  // Dedupes with the Pools / endpoint-scoped Recent Runs queries via React Query's key cache.
  const computeSummaryQuery = useComputeSummary(labId!, { enabled: !!labId })
  const { data: computeSummary } = computeSummaryQuery
  const computePools = useMemo(() => computeSummary?.pools ?? [], [computeSummary])
  const computeSummaryLoading = computeSummary === undefined && computeSummaryQuery.isLoading
  const { selectedEndpointId, selectEndpoint, clearEndpoint } = useComputeEndpointSelection(labId!)
  const [selectedComputeIdentityId, setSelectedComputeIdentityId] = useState<string | null>(null)
  const handleSelectComputeEndpoint = useCallback((endpointId: string) => {
    setSelectedComputeIdentityId(null)
    selectEndpoint(endpointId)
  }, [selectEndpoint])
  const handleSelectComputeIdentity = useCallback((identityId: string) => {
    clearEndpoint()
    setSelectedComputeIdentityId((current) => (current === identityId ? null : identityId))
  }, [clearEndpoint])
  useEffect(() => {
    setSelectedComputeIdentityId(null)
  }, [labId])
  const workspacesQuery = useWorkspaces(labId!)
  const refetchWorkspaces = workspacesQuery.refetch
  const {
    data: workspacesData,
    isLoading: workspacesLoading,
  } = workspacesQuery
  const hasWorkspaceSnapshot = workspacesData !== undefined
  const workspaceFirstLoadError = workspacesQuery.isError && !hasWorkspaceSnapshot
  const {
    showAgent,
    isAgentMounted,
    agentPanelWidth,
    rightOffset,
    openAgentPanel,
    closeAgentPanel,
    startResizing,
    isResizing: isAgentResizing,
  } = useAgentPanel({
    initialOpen: Boolean(
      requestedSessionId
      && (
        routeSearchParams.get('agentId')
        || (
          routeSearchParams.get('sessionContextRunId')
          && routeSearchParams.get('sessionContextNodeId')
        )
      ),
    ),
  })
  const [showRegistry, setShowRegistry] = useState<RegistryTab | null>(null)
  const [latestRunRemovalSignal, setLatestRunRemovalSignal] = useState<LabRunRemovalSignal | null>(null)
  const nextRunRemovalSignalDeliveryId = useRef(0)
  const sessionDrawerRef = useRef<HTMLDivElement>(null)
  const workspaces = useMemo(() => workspacesData?.workspaces ?? [], [workspacesData])
  const hasAnyWorkspace = workspaces.length > 0
  const {
    activeSession,
    activeRunsViewRunId,
    activeTab,
    agentDirective,
    agentIdParam,
    closeCreateSessionDialog,
    createSessionDialogOpen,
    handleSessionCreateRequested,
    handleSessionCreated,
    handleSessionDeleted,
    handleSessionInitialDirectiveConsumed,
    sessionIdParam,
    selectionOrder,
    runsViewFilterMode,
    handleSelectSessionSurface,
    handleToggleSessionPanel,
    linkedSessionContext,
    openAgentSurface,
    openRunSessionSurface,
    openSessionSurface,
    openRunView,
    beginRunNavigation,
    beginSurfaceNavigation,
    invalidateRunNavigation,
    reconcileRunSelection,
    runOpenRequest,
    setActiveTab,
    setRunsViewFilterMode,
    selectTranscript,
  } = useLabPageSurfaceState({
    labId: labId!,
    sessions,
    requestedSession,
    sessionsLoading: sessionSurfaceLoading,
    showAgent,
    openAgentPanel,
    closeAgentPanel,
  })
  useEffect(() => {
    if (lab && activeTab === 'settings' && !showSettings) setActiveTab('runs')
  }, [lab, activeTab, showSettings, setActiveTab])
  const [noteOpenRequest, setNoteOpenRequest] = useState<{ labId: string; id: string; version: number } | null>(null)
  const requestedNoteId = routeSearchParams.get('noteId')
  useEffect(() => {
    if (labId && requestedNoteId) setNoteOpenRequest(current => ({ labId, id: requestedNoteId, version: (current?.version ?? 0) + 1 }))
  }, [labId, requestedNoteId])
  const openNote = (id: string) => {
    setNoteOpenRequest(current => ({ labId: labId!, id, version: (current?.version ?? 0) + 1 }))
    setActiveTab('notes')
  }
  // The URL is the authoritative identity for an exact linked surface. Keep
  // passing it through while its unlisted Session projection is still loading
  // so the drawer cannot normalize away the requested Agent.
  const selectedSessionSurfaceId = sessionIdParam ?? activeSession?.id ?? null
  // A controller Agent changes the sidebar Session while its Run stays open.
  // Remounting the canvas here would discard the node panel that opened it.
  const [runPanel, setRunPanel] = useState({
    sessionId: selectedSessionSurfaceId, runId: activeRunsViewRunId, revision: 0,
  })
  if (runPanel.sessionId !== selectedSessionSurfaceId || runPanel.runId !== activeRunsViewRunId) {
    const sameRun = activeRunsViewRunId != null && activeRunsViewRunId === runPanel.runId
    const reset = runPanel.sessionId !== selectedSessionSurfaceId && !sameRun
    setRunPanel({
      sessionId: selectedSessionSurfaceId,
      runId: activeRunsViewRunId,
      revision: reset ? runPanel.revision + 1 : runPanel.revision,
    })
  }
  const sessionDemandPreparationRef = useRef(new SessionDemandPreparationCoordinator())
  const handlePreparedSessionSurface = useCallback((sessionId: string) => {
    handleSelectSessionSurface(sessionId)
  }, [handleSelectSessionSurface])
  const runsViewSurface = useMemo(
    () => resolveRunsViewSurfaceSelection(activeSession),
    [activeSession],
  )

  const {
    actionRunDisabledReason,
    activeWorkflowId,
    activeWorkflowKey,
    activeWorkflowSourceId,
    blocks,
    resetRunPreparationDialog,
    dagSpec,
    inputsNodeInputs,
    outputsNodeOutputs,
    workflowInputSpecs,
    workflowInputValues,
    workflowInputErrors,
    workflowInputsValid,
    setWorkflowInputValue,
    executeRun,
    handleRunPipeline,
    inspectors,
    isDiscoveryLoading,
    isRunningPipeline,
    sessionAttachments,
    sessionAttachmentsLoading,
    sessionAttachmentsUnavailable,
    refetchSessionAttachments,
    runError,
    runPreparationActionLabel,
    runPreparationBusyLabel,
    runPreparationInlineError,
    runPreparationReady,
    runPreparationStatus,
    selectedRunProfile,
    setActiveWorkflowId,
    setSelectedRunProfile,
    uploadCodeBundle,
    setUploadCodeBundle,
    setRunError,
    setRunPreparationStatus,
    sources,
    workflowDiscovery,
    workflows,
  } = useLabWorkflowRunState({
    labId: labId!,
    sessionsLoading: sessionSurfaceLoading,
    activeSession,
    activeTranscriptId: agentIdParam,
    beginRunNavigation,
  })
  const createSessionAttachmentSource = useMemo<CreateSessionAttachmentSource>(() => {
    if (!activeSession) {
      return { state: 'ready', attachments: [] }
    }
    if (sessionAttachmentsUnavailable) {
      return {
        state: 'unavailable',
        retry: refetchSessionAttachments,
      }
    }
    if (sessionAttachmentsLoading) {
      return { state: 'loading' }
    }
    return { state: 'ready', attachments: sessionAttachments }
  }, [
    activeSession,
    refetchSessionAttachments,
    sessionAttachments,
    sessionAttachmentsLoading,
    sessionAttachmentsUnavailable,
  ])
  const inspectorAttachmentIds = useMemo(
    () => (
      !activeSession || sessionAttachmentsLoading || sessionAttachmentsUnavailable
        ? null
        : [...sessionAttachments]
          .sort((left, right) => left.position - right.position)
          .map((attachment) => attachment.attachment_id)
    ),
    [
      activeSession,
      sessionAttachments,
      sessionAttachmentsLoading,
      sessionAttachmentsUnavailable,
    ],
  )
  const workspaceSurfaceFirstLoadError = workspaceFirstLoadError
    || sessionAttachmentsUnavailable
  const retryWorkspaceSurfaceReads = useCallback(() => Promise.all([
    ...(workspaceFirstLoadError ? [refetchWorkspaces()] : []),
    ...(sessionAttachmentsUnavailable ? [refetchSessionAttachments()] : []),
  ]), [
    refetchSessionAttachments,
    refetchWorkspaces,
    sessionAttachmentsUnavailable,
    workspaceFirstLoadError,
  ])
  const authToken = useAuthStore((state) => state.token)
  const principalCacheKey = useMemo(
    () => principalCacheKeyFromToken(authToken),
    [authToken],
  )
  const preparationIdentity = useMemo(
    () => sessionPreparationIdentity({
      principalCacheKey,
      canManageSessions,
      labId,
      sessionId: activeSession?.id,
    }),
    [
      activeSession?.id,
      canManageSessions,
      labId,
      principalCacheKey,
    ],
  )
  const preparationFingerprint = useMemo(
    () => sessionPreparationFingerprint(
      activeSession ?? null,
      sessionAttachments,
      workspaces,
      computePools,
    ),
    [activeSession, computePools, sessionAttachments, workspaces],
  )
  useEffect(() => {
    const sessionId = activeSession?.id
    if (
      !preparationIdentity
      || !sessionId
      || sessionAttachmentsLoading
      || sessionAttachmentsUnavailable
      || !hasWorkspaceSnapshot
      || computeSummaryLoading
    ) return
    sessionDemandPreparationRef.current.prepare(
      preparationIdentity,
      preparationFingerprint,
      () => persistSessionDemand({
        labId: labId!,
        sessionId,
      }),
    )
  }, [
    activeSession?.id,
    labId,
    persistSessionDemand,
    preparationFingerprint,
    preparationIdentity,
    sessionAttachmentsLoading,
    sessionAttachmentsUnavailable,
    hasWorkspaceSnapshot,
    computeSummaryLoading,
  ])
  const retrySessionPreparation = useCallback(() => {
    const sessionId = activeSession?.id
    if (
      !preparationIdentity
      || !sessionId
      || sessionAttachmentsLoading
      || sessionAttachmentsUnavailable
    ) return
    sessionDemandPreparationRef.current.retry(
      preparationIdentity,
      preparationFingerprint,
      () => persistSessionDemand({
        labId: labId!,
        sessionId,
      }),
    )
  }, [
    activeSession?.id,
    labId,
    persistSessionDemand,
    preparationFingerprint,
    preparationIdentity,
    sessionAttachmentsLoading,
    sessionAttachmentsUnavailable,
  ])
  const recentRunsSurface = useMemo(
    () => resolveRunsViewSurfaceSelection(activeSession),
    [activeSession],
  )
  const recentRunsScope = recentRunsSurface.sessionId ? 'session' : 'all'
  const runsQuery = useRuns(labId!, {
    pageSize: 3,
    scope: recentRunsScope,
    sessionId: recentRunsSurface.sessionId,
    enabled: !sessionSurfaceLoading,
  })
  const { data: runsData, isLoading: runsLoading } = runsQuery
  const hasRunsSnapshot = runsData !== undefined
  const runsFirstLoadError = runsQuery.isError && !hasRunsSnapshot
  const runs = useMemo(() => (runsData?.pages.flatMap(p => p.runs) ?? []).slice(0, 3), [runsData])
  const runsDisplayLoading = (runsLoading && !hasRunsSnapshot)
    || (Boolean(sessionIdParam) && sessionSurfaceLoading)
  const beginSessionRunNavigation = useCallback((sessionId: string) => {
    const completeNavigation = beginRunNavigation()
    return (runId: string) => completeNavigation(runId, {
      sessionId,
    })
  }, [beginRunNavigation])

  const queueRunRemovalSignal = useCallback((event: LabRunRemovalEvent) => {
    nextRunRemovalSignalDeliveryId.current += 1
    setLatestRunRemovalSignal({
      deliveryId: nextRunRemovalSignalDeliveryId.current,
      event,
    })
  }, [])

  useEffect(() => {
    nextRunRemovalSignalDeliveryId.current = 0
    setLatestRunRemovalSignal(null)
  }, [labId])

  useEffect(() => {
    if (!latestRunRemovalSignal) {
      return
    }
    const timeoutId = window.setTimeout(() => {
      setLatestRunRemovalSignal(null)
    }, 0)
    return () => window.clearTimeout(timeoutId)
  }, [latestRunRemovalSignal])

  useLabEvents(labId, {
    onRunDeleted: queueRunRemovalSignal,
  })

  useEffect(() => {
    if (runPreparationStatus !== 'idle') return
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        setRunPreparationStatus(null)
      }
    }
    document.addEventListener('keydown', handleKeyDown)
    return () => document.removeEventListener('keydown', handleKeyDown)
  }, [runPreparationStatus, setRunPreparationStatus])

  useDismissibleSurface({
    surface: sessionDrawerRef,
    enabled: showAgent,
    canDismiss: () => runPreparationStatus === null && !document.querySelector('[data-run-overlay-active="true"]'),
    onDismiss: closeAgentPanel,
  })

  const recentRunsHeading = resolveRecentRunsHeading(activeSession)

  if (labLoading || (!lab && !labQuery.isError)) {
    return (
      <div>
        <section className="border-b border-line">
          <div className="max-w-5xl mx-auto px-5 py-6">
            <div className="animate-pulse space-y-4" role="status" aria-label="Loading lab">
              <div className="h-4 bg-bg-tertiary rounded w-32" />
              <div className="h-6 bg-bg-tertiary rounded w-64" />
              <div className="h-4 bg-bg-tertiary rounded w-96" />
            </div>
          </div>
        </section>
      </div>
    )
  }

  if (!lab && apiFailure(labQuery.error)?.kind !== 'not_found') {
    return (
      <StateView
        icon={AlertTriangle}
        title="Could not load lab"
        description="The lab could not be loaded."
        onRetry={() => labQuery.refetch()}
      />
    )
  }

  if (!lab) {
    return (
      <StateView
        icon={XCircle}
        tone="error"
        titleLevel={1}
        title="Lab not found"
        description="This lab doesn't exist or you don't have access."
        action={<LabsLink />}
        role="alert"
        className="min-h-0 flex-1"
      />
    )
  }

  return (
    <AgentAttachmentProvider
      sessionId={selectedSessionSurfaceId}
      transcriptId={agentIdParam}
    >
      <div className="flex min-h-0 flex-1 flex-col overflow-hidden">
      <LabPageTabs
        activeTab={activeTab}
        activeSession={activeSession}
        sessionsLoading={sessionSurfaceLoading}
        showAgent={showAgent}
        showSettings={showSettings}
        onTabChange={setActiveTab}
        onToggleSessionPanel={handleToggleSessionPanel}
      />

      {/* Tab content + overlay container */}
      <div
        className="relative min-h-0 flex-1 overflow-hidden"
        style={{
          '--agent-panel-transition-duration': `${isAgentResizing ? 0 : AGENT_PANEL_TRANSITION_MS}ms`,
        } as CSSProperties}
      >
        <LabTabPanel active={activeTab === 'runsView'} identity={JSON.stringify([labId, runPanel.revision])}>
          <div className="h-full">
            <RunView
              labId={labId!}
              initialRunId={activeRunsViewRunId}
              sessionId={runsViewSurface.sessionId}
              runListMode={runsViewFilterMode}
              rightOffset={rightOffset}
              inspectorAttachmentIds={inspectorAttachmentIds}
              inspectorAttachmentSourceLoading={sessionSurfaceLoading || Boolean(
                activeSession && sessionAttachmentsLoading
              )}
              inspectorAttachmentSourceError={Boolean(
                activeSession && sessionAttachmentsUnavailable
              )}
              onRetryInspectorAttachmentSource={() => refetchSessionAttachments()}
              externalRunRemovalSignal={latestRunRemovalSignal}
              onRunSelected={reconcileRunSelection}
              beginRunNavigation={beginRunNavigation}
              runOpenRequest={runOpenRequest}
              onRunInteraction={invalidateRunNavigation}
              onRunListModeChange={setRunsViewFilterMode}
              onOpenSessionSurface={openRunSessionSurface}
              onOpenAgentSurface={openAgentSurface}
              onBuildWorkflow={() => setActiveTab('workspace')}
            />
          </div>
        </LabTabPanel>
        <LabTabPanel active={activeTab === 'runs'} identity={labId!} scroll>
          <>
            {/* Sessions Section — selectable session surfaces across workspaces */}
            <section className="border-b border-line">
              <div className="max-w-5xl mx-auto px-5 py-5">
                {sessionsFirstLoadError ? (
                  <StateView
                    icon={AlertTriangle}
                    title="Could not load sessions"
                    description="Session state could not be loaded."
                    onRetry={() => sessionsQuery.refetch()}
                  />
                ) : (
                  <SessionsPanel
                    sessions={sessions}
                    isLoading={sessionsQuery.isLoading && !hasSessionsSnapshot}
                    labId={labId}
                    activeSession={activeSession}
                    canManageSessions={canManageSessions}
                    onSelectSession={handlePreparedSessionSurface}
                    onSessionDeleted={handleSessionDeleted}
                    onCreateSession={
                      canManageSessions ? handleSessionCreateRequested : undefined
                    }
                  />
                )}
              </div>
            </section>

            {/* Workspace Section */}
            <section className="border-b border-line">
              <div className="max-w-5xl mx-auto px-5 py-5">
                <WorkspacePanel
                  key={selectedSessionSurfaceId ?? 'no-session'}
                  workspaces={workspaces}
                  labId={labId!}
                  labName={lab?.name ?? ''}
                  labDefaultBranch={lab?.default_branch ?? 'main'}
                  isLoading={workspacesLoading}
                  loadError={workspaceSurfaceFirstLoadError}
                  onRetryLoad={retryWorkspaceSurfaceReads}
                  attachmentsLoading={sessionAttachmentsLoading}
                  sessionId={activeSession?.id ?? null}
                  sessionAttachments={sessionAttachments}
                  canManageSessions={canManageSessions}
                  onCreateSession={
                    canManageSessions ? handleSessionCreateRequested : undefined
                  }
                  onRetrySessionPreparation={
                    activeSession && preparationIdentity
                      ? retrySessionPreparation
                      : undefined
                  }
                  sessionPreparationPending={
                    sessionPreparationPending
                    && sessionPreparationVariables?.labId === labId
                    && sessionPreparationVariables?.sessionId === activeSession?.id
                  }
                />
              </div>
            </section>

            {/* Recent Runs Section */}
            <section className="border-b border-line">
              <div className="max-w-5xl mx-auto px-5 py-6">
                <RunsSection
                  title={recentRunsHeading.sessionTitle ? (
                    <>
                      Recent{' '}
                      <span
                        className="inline-block max-w-[8rem] truncate align-bottom text-athena-500 sm:max-w-xs md:max-w-sm"
                        title={recentRunsHeading.sessionTitle}
                      >
                        {recentRunsHeading.sessionTitle}
                      </span>{' '}
                      Runs
                    </>
                  ) : (
                    recentRunsHeading.title
                  )}
                  titleAriaLabel={recentRunsHeading.sessionTitle ? recentRunsHeading.title : undefined}
                  description="Latest workflow runs for this lab."
                  headerAction={runs.length > 0 && (
                    <button
                      onClick={() => setActiveTab('runsView')}
                      className="flex items-center gap-1 text-sm text-fg-muted hover:text-fg transition-colors"
                    >
                      Open runs
                      <ArrowRight className="w-4 h-4" />
                    </button>
                  )}
                >
                {runsDisplayLoading ? (
                  <div className="space-y-3">
                    {[...Array(3)].map((_, i) => (
                      <div key={i} className="border border-line rounded-lg p-4 animate-pulse">
                        <div className="flex items-center justify-between">
                          <div className="space-y-2">
                            <div className="h-4 bg-bg-tertiary rounded w-48" />
                            <div className="h-3 bg-bg-tertiary rounded w-64" />
                          </div>
                        </div>
                      </div>
                    ))}
                  </div>
                ) : runsFirstLoadError ? (
                  <EmptyRunsState
                    title="Unable to load runs"
                    description="Recent runs could not be loaded."
                    action={(
                      <RetryButton
                        type="button"
                        className="text-xs"
                        onClick={() => runsQuery.refetch()}
                      >
                        Retry
                      </RetryButton>
                    )}
                  />
                ) : runs.length === 0 ? (
                  <EmptyRunsState
                    title="No runs"
                    description="Runs will appear here when you execute workflows."
                    action={
                      activeSession || canManageSessions ? (
                        <button
                          onClick={() => {
                            if (activeSession) {
                              setActiveTab('workspace')
                            } else {
                              handleSessionCreateRequested()
                            }
                          }}
                          className="btn-secondary btn-sm"
                        >
                          <Code2 className="w-4 h-4" />
                          {activeSession ? 'Build a workflow' : 'New session'}
                        </button>
                      ) : undefined
                    }
                  />
                ) : (
                  <div className="space-y-3">
                    {runs.map((run) => {
                      const config = getRunDotConfig(run)
                      const runSearch = new URLSearchParams()
                      runSearch.set('tab', 'runsView')
                      runSearch.set('runId', run.id)
                      runSearch.set('runFilter', runsViewFilterMode)
                      if (activeSession?.id) {
                        runSearch.set('sessionId', activeSession.id)
                      }
                      return (
                        <RunListItem
                          key={run.id}
                          to={`/app/labs/${labId}?${runSearch.toString()}`}
                          runNumber={run.run_number}
                          runName={run.name}
                          dotClass={config.dot}
                          statusLabel={config.label}
                          timestamp={run.created_at}
                          meta={(
                            <>
                              <span className="flex items-center gap-1 flex-shrink-0">
                                <Layers className="w-3 h-3" />
                                {runPlanSummary(run)}
                              </span>
                              <RunSourceLabel run={run} />
                            </>
                          )}
                        />
                      )
                    })}
                  </div>
                )}
                </RunsSection>
              </div>
            </section>

          </>
        </LabTabPanel>
        <LabTabPanel active={activeTab === 'notes'} identity={labId!}>
          <NotesPanel openNoteRequest={noteOpenRequest?.labId === labId ? noteOpenRequest : null} labId={labId!} canManage={lab?.capabilities.can_manage_notes === true} onOpenRun={openRunView} onOpenAgent={openAgentSurface} onOpenSession={openSessionSurface} beginNavigation={beginSurfaceNavigation} />
        </LabTabPanel>
        <LabTabPanel active={activeTab === 'compute'} identity={labId!} scroll>
          <>
            {lab && (
              <PanelSection>
                <PoolsPanel
                  labId={labId!}
                  selectedEndpointId={selectedEndpointId}
                  highlightedIdentityId={selectedComputeIdentityId}
                  onSelectEndpoint={handleSelectComputeEndpoint}
                />
              </PanelSection>
            )}

            <PanelSection>
              <ComputeIdentitiesSection
                labId={labId!}
                pools={computePools}
                selectedIdentityId={selectedComputeIdentityId}
                onSelectIdentity={handleSelectComputeIdentity}
              />
            </PanelSection>

            <PanelSection>
              <RunProfilesSection labId={labId!} />
            </PanelSection>

            <PanelSection bordered={false}>
              <SelectedEndpointRuns
                labId={labId!}
                selectedEndpointId={selectedEndpointId}
                onBuildWorkflow={() => setActiveTab('workspace')}
              />
            </PanelSection>
          </>
        </LabTabPanel>
        <LabTabPanel active={activeTab === 'credentials'} identity={labId!} scroll>
          <CredentialsPanel labId={labId!} />
        </LabTabPanel>
        {showSettings ? (
          <LabTabPanel active={activeTab === 'settings'} identity={labId!} scroll>
            <LabSettingsPanel lab={lab} />
          </LabTabPanel>
        ) : null}
        <LabTabPanel active={activeTab === 'workspace'} identity={JSON.stringify([labId, selectedSessionSurfaceId])}>
          {/* Workspace Tab - Editable DAG Canvas */}
          <div className="flex h-full min-h-0 flex-col overflow-hidden">
            {sessionSurfaceFirstLoadError ? (
              <StateView
                icon={AlertTriangle}
                title="Could not load sessions"
                description="Session state could not be loaded."
                onRetry={retrySessionSurfaceReads}
              />
            ) : !activeSession ? (
              <CanvasEmptyState
                icon={Code2}
                title="No session selected"
                description={
                  canManageSessions
                    ? 'Select a session from Home or create one to discover and build workflows.'
                    : 'Select a session from Home to view its workspace.'
                }
                action={
                  canManageSessions ? (
                    <button
                      type="button"
                      onClick={handleSessionCreateRequested}
                      className="btn-secondary btn-sm"
                    >
                      <Code2 className="h-4 w-4" />
                      New session
                    </button>
                  ) : undefined
                }
              />
            ) : workspacesLoading && !hasWorkspaceSnapshot ? (
              <CenteredLoader className="h-full" />
            ) : workspaceSurfaceFirstLoadError ? (
              <StateView
                icon={AlertTriangle}
                title="Could not load workspace state"
                description="Workspaces and session attachments could not be loaded."
                onRetry={retryWorkspaceSurfaceReads}
              />
            ) : hasAnyWorkspace ? (
              <>
                <div className="min-h-0 flex-1">
                  <ErrorBoundary scope="page">
                    <EditableDagCanvas
                      key={`${activeSession.id}:${activeWorkflowId ?? 'empty'}`}
                      dagSpec={dagSpec}
                      onOpenRegistry={(tab) => setShowRegistry(tab)}
                      registryCounts={{
                        workflows: workflows.length,
                        blocks: blocks.length,
                        inspectors: inspectors.length,
                      }}
                      rightOffset={rightOffset}
                      blocks={blocks}
                      sources={sources}
                      workflowSourceId={activeWorkflowSourceId}
                      workflowKey={activeWorkflowKey}
                      isDiscoveryLoading={isDiscoveryLoading}
                      discoveryOverride={workflowDiscovery}
                      inputsNodeInputs={inputsNodeInputs}
                      outputsNodeOutputs={outputsNodeOutputs}
                      onRunPipeline={() => { void handleRunPipeline() }}
                    />
                  </ErrorBoundary>
                </div>
                <WorkflowTabBar
                  workflows={workflows}
                  activeWorkflowId={activeWorkflowId}
                  onSelectWorkflow={setActiveWorkflowId}
                  onRunPipeline={() => { void handleRunPipeline() }}
                  canRun={(dagSpec.nodes?.length ?? 0) > 0 && !actionRunDisabledReason}
                  isRunning={isRunningPipeline}
                  disabledReason={actionRunDisabledReason}
                  rightOffset={rightOffset}
                />
                {runError && (
                  <div className="absolute bottom-16 left-1/2 -translate-x-1/2 z-40 max-w-md w-full px-4">
                    <div className="bg-error/10 border border-error/30 rounded-lg px-4 py-3 flex items-start gap-3 shadow-lg">
                      <AlertTriangle className="w-4 h-4 text-error flex-shrink-0 mt-0.5" />
                      <div className="flex-1 text-sm text-error">{runError}</div>
                      <button onClick={() => setRunError(null)} className="text-error/60 hover:text-error flex-shrink-0">
                        <X className="w-4 h-4" />
                      </button>
                    </div>
                  </div>
                )}
              </>
            ) : (
              <CanvasEmptyState
                icon={Code2}
                title="No repositories synced"
                description={(
                  <>
                    Connect a workspace with{' '}
                    <code className="rounded bg-bg-tertiary px-1 py-0.5 text-athena-400">{syncCommand}</code>
                    {' '}to start building workflows.
                  </>
                )}
                action={(
                  <button
                    onClick={() => setActiveTab('runs')}
                    className="btn-secondary btn-sm"
                  >
                    <Home className="w-4 h-4" />
                    Go to Home
                  </button>
                )}
              />
            )}
          </div>
        </LabTabPanel>

          {/* Keep the shell mounted so opening and closing can reverse the same transition. */}
          {labId && (
            <div
              ref={sessionDrawerRef}
              aria-hidden={!isAgentMounted}
              className={`agent-panel-motion absolute top-0 right-0 z-10 h-full border-l border-line flex flex-col bg-bg shadow-xl ${
                isAgentMounted ? '' : 'invisible'
              } ${showAgent ? '' : 'pointer-events-none'}`}
              style={{
                width: agentPanelWidth,
                right: showAgent ? 0 : -agentPanelWidth,
              }}
            >
              {isAgentMounted && (
                <>
                  <PanelResizeHandle
                    side="left"
                    isResizing={isAgentResizing}
                    onMouseDown={startResizing}
                  />
                  <div className="flex-1 overflow-hidden">
                    <ErrorBoundary scope="page">
                      <ReferenceProvider labId={labId} onOpenRun={openRunView} onOpenNote={openNote} onOpenAgent={openAgentSurface} onOpenSession={openSessionSurface} beginNavigation={beginSurfaceNavigation} resetKey={`${selectedSessionSurfaceId}:${agentIdParam}`}>
                        <SessionPanel
                          selectionOrder={selectionOrder}
                          labId={labId}
                          labName={lab?.name ?? 'Lab'}
                          workspaces={workspaces}
                          workspacesLoading={workspacesLoading}
                          initialDirective={agentDirective}
                          onInitialDirectiveConsumed={handleSessionInitialDirectiveConsumed}
                          activeSessionId={selectedSessionSurfaceId}
                          activeTranscriptId={agentIdParam}
                          onActiveTranscriptChange={selectTranscript}
                          linkedSessionContext={linkedSessionContext}
                          onRequestCreateSession={
                            canManageSessions ? handleSessionCreateRequested : undefined
                          }
                          onOpenAgent={openAgentSurface}
                          beginSessionRunNavigation={beginSessionRunNavigation}
                        />
                      </ReferenceProvider>
                    </ErrorBoundary>
                  </div>
                </>
              )}
            </div>
          )}
        </div>

      {/* Registry modal */}
      <SurfaceActivityProvider active={activeTab === 'workspace'}>
        <RegistryModal
          open={showRegistry !== null}
          initialTab={showRegistry ?? undefined}
          onClose={() => setShowRegistry(null)}
          discoveryOverride={workflowDiscovery}
        />
      </SurfaceActivityProvider>

      {labId && canManageSessions ? (
        <CreateSessionDialog
          open={createSessionDialogOpen}
          labId={labId}
          labDefaultBranch={lab.default_branch}
          workspaces={workspaces}
          workspacesLoading={workspacesLoading}
          attachmentSource={createSessionAttachmentSource}
          onClose={closeCreateSessionDialog}
          onCreated={handleSessionCreated}
        />
      ) : null}

      <RunPreparationDialog
        error={runPreparationInlineError}
        status={runPreparationStatus}
        actionLabel={runPreparationActionLabel}
        busyLabel={runPreparationBusyLabel}
        uploadCodeBundle={uploadCodeBundle}
        onUploadCodeBundleChange={setUploadCodeBundle}
        ready={runPreparationReady && workflowInputsValid}
        workflowInterface={(
          <div className="space-y-4">
            <WorkflowInputsForm
              workflowResetKey={activeWorkflowId ?? ''}
              inputs={workflowInputSpecs}
              values={workflowInputValues}
              errors={workflowInputErrors}
              onChange={setWorkflowInputValue}
            />
            <WorkflowOutputsSummary outputs={outputsNodeOutputs} />
          </div>
        )}
        runProfilePicker={labId ? (
          <RunProfilePicker
            labId={labId}
            value={selectedRunProfile}
            onChange={setSelectedRunProfile}
          />
        ) : undefined}
        onCloseIdle={() => {
          if (runPreparationStatus === 'idle') {
            setRunPreparationStatus(null)
          }
        }}
        onExited={resetRunPreparationDialog}
        onCancel={() => setRunPreparationStatus(null)}
        onPrepare={() => {
          setRunPreparationStatus('preparing')
          void executeRun()
        }}
      />
      </div>
    </AgentAttachmentProvider>
  )
}

export default function LabPage() {
  return <LabPageContent />
}
