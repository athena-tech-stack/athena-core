import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import ReadFailure from '@athena/frontend/ReadFailure'
import RetryButton from '@athena/frontend/RetryButton'
import { useClipboard } from '@athena/frontend/useClipboard'
import { useRef, type ReactNode, type WheelEvent } from 'react'
import { AlertCircle, Bot, Check, Copy, Info, Link2, MessageSquare, Plus, Settings, X } from 'lucide-react'
import { useNavigate } from 'react-router-dom'

import ActiveSubagents from './ActiveSubagents'
import DelegatedRequests from './DelegatedRequests'
import BuildInputBar from '@/components/agent/BuildInputBar'
import BuildOutputStream from '@/components/agent/BuildOutputStream'
import { durablePermission } from '@/components/agent/agentInteractionProjections'
import type { Command } from '@/components/agent/commands'
import StateView from '@/components/ui/StateView'
import CenteredLoader from '@/components/ui/CenteredLoader'
import {
  agentPreviewLabel,
  formatAgentActivity,
  isOptimisticTranscriptId,
  transcriptActivityTone,
  transcriptModelRouteId,
} from './sessionPanelProjections'
import AgentListDropdown from './AgentListDropdown'
import { type SessionPanelProps, useSessionPanelController } from './useSessionPanelController'

const SESSION_COMMANDS: Command[] = [
  { name: 'new', description: 'Open a new agent' },
  { name: 'rename', description: 'Rename this agent', requiresArgs: true },
  { name: 'clear', description: 'Clear this agent' },
  { name: 'resume', description: 'Resume an agent' },
  { name: 'model', description: 'Select agent model' },
  { name: 'role', description: 'Set agent permission ceiling' },
  { name: 'memory', description: 'Scope agent memory namespaces' },
]

const MODEL_SETTINGS_ACTION = 'configure_connection'
const INSTALLATION_ADMIN_ACTION = 'contact_installation_admin'

function canResolveInModelSettings(requiredAction: string | null | undefined): boolean {
  return requiredAction === MODEL_SETTINGS_ACTION
}

function modelRemediationGuidance(
  requiredAction: string | null | undefined,
  canManageModelConnections: boolean | null,
): string {
  if (requiredAction === MODEL_SETTINGS_ACTION) {
    if (canManageModelConnections === null) return ''
    return canManageModelConnections
      ? ' Open Model settings to configure a connection.'
      : ' Ask a team admin to configure a connection.'
  }
  if (requiredAction === INSTALLATION_ADMIN_ACTION) {
    return ' Contact the installation administrator.'
  }
  return ''
}

function ModelSettingsAccessAction({
  loading,
  unavailable,
  retrying,
  onRetry,
}: {
  loading: boolean
  unavailable: boolean
  retrying: boolean
  onRetry: () => void
}) {
  if (loading) {
    return <LoadingSpinner label="Checking model settings access" />
  }
  if (!unavailable) return null
  return (
    <RetryButton
      type="button"
      aria-label="Retry model settings access"
      className="text-xs"
      disabled={retrying}
      aria-busy={retrying}
      onClick={onRetry}
    >
      {retrying ? <LoadingSpinner label="Checking model settings access" /> : null}
      Retry access
    </RetryButton>
  )
}

function ModelAvailabilityRetry({ checking, onRetry }: { checking: boolean; onRetry: () => void }) {
  return (
    <RetryButton
      className="text-xs"
      disabled={checking}
      aria-busy={checking}
      onClick={onRetry}
    >
      {checking ? <LoadingSpinner label="Checking agent model availability" decorative /> : null}
      Check again
    </RetryButton>
  )
}

function sessionTabLabel(title: string): string {
  const trimmed = title.trim() || 'Agent'
  return trimmed.length > 18 ? `${trimmed.slice(0, 18)}…` : trimmed
}

function AgentIdCopyButton({
  transcriptId,
  displayName,
}: {
  transcriptId: string
  displayName: string
}) {
  const { copied, failed, copy: copyAgentId, label: copyLabel } = useClipboard(transcriptId, 2000)

  return (
    <button
      type="button"
      aria-label={copyLabel(`Copy Agent ID for ${displayName}`)}
      title={copyLabel('Copy Agent ID', 'Agent ID copied')}
      className={`flex h-5 w-5 shrink-0 items-center justify-center rounded transition ${
        copied || failed
          ? 'text-success opacity-100'
          : 'text-fg-muted opacity-0 hover:text-fg group-hover:opacity-100 focus:opacity-100'
      }`}
      onClick={(event) => {
        event.stopPropagation()
        copyAgentId()
      }}
    >
      {copied ? (
        <Check className="h-3 w-3 flex-shrink-0" />
      ) : failed ? (
        <X className="h-3 w-3 flex-shrink-0 text-error" />
      ) : (
        <Copy className="h-3 w-3 flex-shrink-0" />
      )}
      <span className="sr-only" role="status" aria-live="polite">
        {copied ? 'Agent ID copied' : ''}
      </span>
    </button>
  )
}

function LinkedReadOnlyMarker() {
  return (
    <span
      aria-label="Linked session, read only"
      className="flex flex-shrink-0 items-center gap-1.5 rounded-md border border-line/70 bg-bg-tertiary/40 px-2 py-1 text-[10px] font-medium text-fg-subtle"
    >
      <Link2 className="h-3 w-3" />
      <span>Linked</span>
      <span aria-hidden="true">·</span>
      <span>Read only</span>
    </span>
  )
}

function AgentHistoryLoadingState() {
  return <CenteredLoader className="h-full min-h-0 flex-1" label="Loading agent messages" />
}

function AgentHistoryErrorState({ onRetry }: { onRetry: () => void }) {
  return (
    <ReadFailure
      message="Could not load messages."
      icon={<AlertCircle aria-hidden="true" className="h-4 w-4" />}
      align="center"
      className="h-full min-h-0 flex-1 justify-center"
      onRetry={onRetry}
    />
  )
}

function SessionNoticeBanner({
  notice,
  onDismiss,
}: {
  notice: { content: string; tone: 'info' | 'error' }
  onDismiss: () => void
}) {
  return (
    <div
      role={notice.tone === 'error' ? 'alert' : 'status'}
      data-testid="session-notice"
      className="mx-3 mb-2 flex w-fit max-w-[calc(100%-1.5rem)] shrink-0 self-start items-center gap-2 rounded-lg border border-line bg-bg-secondary/95 px-3 py-2 text-xs text-fg-muted shadow-sm"
    >
      <span
        aria-hidden="true"
        className={`flex h-5 w-5 shrink-0 items-center justify-center rounded-md ${
          notice.tone === 'error'
            ? 'bg-error/10 text-error'
            : 'bg-bg-tertiary text-fg-muted'
        }`}
      >
        {notice.tone === 'error' ? (
          <AlertCircle className="h-3.5 w-3.5" />
        ) : (
          <Info className="h-3.5 w-3.5" />
        )}
      </span>
      <span className="min-w-0 flex-1 leading-5">{notice.content}</span>
      <button
        type="button"
        aria-label="Dismiss notice"
        className="rounded p-0.5 text-fg-subtle transition hover:bg-bg-hover hover:text-fg"
        onClick={onDismiss}
      >
        <X className="h-3 w-3" />
      </button>
    </div>
  )
}

function ModelUnavailableBanner({
  detail,
  guidance,
  hasSelectableAlternative,
  modelSettingsAccessAction,
  showSettings,
  openingSettings,
  onOpenSettings,
  checking,
  onCheckAgain,
}: {
  detail: string
  guidance: string
  hasSelectableAlternative: boolean
  modelSettingsAccessAction?: ReactNode
  showSettings: boolean
  openingSettings: boolean
  onOpenSettings: () => void
  checking: boolean
  onCheckAgain: () => void
}) {
  return (
    <div
      role="alert"
      data-testid="agent-model-unavailable"
      className="mx-3 mb-2 flex flex-wrap items-center gap-x-3 gap-y-2 rounded-lg border border-error/30 bg-error/5 px-3 py-2 text-xs text-fg-muted"
    >
      <AlertCircle className="h-3.5 w-3.5 shrink-0 text-error" />
      <span className="min-w-0 flex-1 leading-5">
        {detail}
        {hasSelectableAlternative ? ' Select an available model before retrying.' : null}
        {guidance}
      </span>
      <div className="flex shrink-0 items-center gap-2">
        {modelSettingsAccessAction}
        {showSettings ? (
          <button
            type="button"
            className="btn-ghost btn-sm"
            disabled={openingSettings}
            onClick={onOpenSettings}
          >
            <Settings className="h-3.5 w-3.5" />
            Model settings
          </button>
        ) : null}
        <ModelAvailabilityRetry checking={checking} onRetry={onCheckAgain} />
      </div>
    </div>
  )
}

export default function SessionPanel(props: SessionPanelProps) {
  const agentTabScrollRef = useRef<HTMLDivElement | null>(null)
  const navigate = useNavigate()
  const {
    activeSession,
    activeSessionIsLinked,
    activeSessionNotice,
    activeTranscript,
    activeSessionIsRunning,
    activeTranscriptModelUnavailable,
    activeTranscriptModelUnavailableReason,
    sessionActivityIsRunning,
    applyTranscriptModelChange,
    canCreateAgent,
    canManageModelConnections,
    modelSettingsAccessReady,
    modelSettingsAccessLoading,
    modelSettingsAccessUnavailable,
    modelSettingsAccessRefetching,
    effectiveDefaultModelRouteId,
    prepareModelSettings,
    prepareModelSettingsPending,
    combinedSessionOutputs,
    closeSessionTranscriptPending,
    createSessionTranscriptPending,
    dismissSessionNotice,
    handleApprovalModeChange,
    handleCloseAgent,
    handleDismissSubagent,
    handleCreateAgent,
    handleCreateSession,
    handleExecuteCommand,
    handleInputFocus,
    handleSelectTranscript,
    hasOlderSessionEntries,
    handleSessionPermissionApprove,
    handleSessionPermissionReject,
    handleSessionQuestionResponse,
    handleSubmit,
    panelRef,
    pendingSessionPermission,
    pendingSessionQuestion,
    pendingSessionContext,
    sessionEntriesFetchingOlder,
    sessionEntriesFailed,
    agentHistoryLoading,
    sessionModelRoutes,
    unroutedModels,
    hasSessionModelRoutesSnapshot,
    sessionCommandSelectors,
    sessionTranscripts,
    selectedTranscriptTabId,
    fetchOlderSessionEntries,
    refetchSessionEntries,
    refetchModelSettingsAccess,
    refetchSessions,
    refetchSessionModelRoutes,
    refetchSessionTranscripts,
    sessionModelRoutesError,
    sessionModelRoutesLoading,
    sessionModelRoutesRefetching,
    sessionsLoading,
    sessionsUnavailable,
    transcriptsLoading,
    transcriptsUnavailable,
    stopActiveSession,
  } = useSessionPanelController(props)
  const sessionCommands = SESSION_COMMANDS

  const hasActiveAgents = sessionTranscripts.length > 0 && !transcriptsUnavailable
  const createAgentDisabled = !canCreateAgent
  const selectedModelRouteId = transcriptModelRouteId(activeTranscript)
  const selectableModelRoutes = sessionModelRoutes.filter((route) => route.selectable)
  const firstUnavailableReason = sessionModelRoutes.find(
    (route) => !route.selectable && route.unavailable_reason,
  )?.unavailable_reason ?? null
  const activeModelSettingsAction = canResolveInModelSettings(
    activeTranscriptModelUnavailableReason?.required_action,
  )
  const resolvedCanManageModelConnections = modelSettingsAccessReady
    ? canManageModelConnections
    : null
  const activeModelGuidance = modelRemediationGuidance(
    activeTranscriptModelUnavailableReason?.required_action,
    resolvedCanManageModelConnections,
  )
  const unresolvedModelSettingsAccessAction = (
    <ModelSettingsAccessAction
      loading={modelSettingsAccessLoading}
      unavailable={modelSettingsAccessUnavailable}
      retrying={modelSettingsAccessRefetching}
      onRetry={() => refetchModelSettingsAccess()}
    />
  )
  const handleOpenModelSettings = () => {
    void (async () => {
      if (await prepareModelSettings()) {
        navigate('/app/settings?tab=developer')
      }
    })()
  }
  const actionablePendingPermission = pendingSessionPermission && !combinedSessionOutputs.some(
    (output) => (
      output.type === 'agent_interaction'
      && output.interaction.kind === 'approval_response'
      && output.interaction.request_id === pendingSessionPermission.request_id
    ),
  ) ? pendingSessionPermission : undefined
  const actionablePendingQuestion = pendingSessionQuestion && !combinedSessionOutputs.some(
    (output) => (
      output.type === 'agent_interaction'
      && output.interaction.kind === 'question_response'
      && output.interaction.request_id === pendingSessionQuestion.request_id
    ),
  ) ? pendingSessionQuestion : undefined
  const durablePendingPermissionOutput = actionablePendingPermission
    ? combinedSessionOutputs.find((output) => (
      output.type === 'agent_interaction'
      && output.interaction.kind === 'approval_request'
      && output.interaction.request_id === actionablePendingPermission.request_id
    ))
    : undefined
  const pendingPermissionControl = (
    durablePendingPermissionOutput?.type === 'agent_interaction'
    && durablePendingPermissionOutput.interaction.kind === 'approval_request'
  )
    ? durablePermission(durablePendingPermissionOutput.interaction)
    : actionablePendingPermission
  const pendingQuestionHydrated = Boolean(
    actionablePendingQuestion
    && combinedSessionOutputs.some((output) => (
      output.type === 'agent_interaction'
      && output.interaction.kind === 'question_request'
      && output.interaction.request_id === actionablePendingQuestion.request_id
    )),
  )
  const handleAgentTabWheel = (event: WheelEvent<HTMLDivElement>) => {
    const container = agentTabScrollRef.current
    if (!container) return
    if (container.scrollWidth <= container.clientWidth) return

    const dominantDelta = Math.abs(event.deltaY) >= Math.abs(event.deltaX)
      ? event.deltaY
      : event.deltaX
    if (dominantDelta === 0) return

    container.scrollLeft += dominantDelta
    event.preventDefault()
  }

  let noAgentTitle: ReactNode = 'No active agents'
  let noAgentKind: 'status' | 'empty' = 'empty'
  let noAgentDescription: ReactNode = activeSessionIsLinked
    ? 'No agent history is available for this linked session.'
    : 'Start a new agent with this session.'
  let noAgentAction: ReactNode = null
  const noAgentLoadingLabel = transcriptsLoading
    ? 'Loading agents'
    : !activeSessionIsLinked && !transcriptsUnavailable && sessionModelRoutesLoading
      ? 'Loading agent models'
      : null

  if (noAgentLoadingLabel === null && transcriptsUnavailable) {
    noAgentKind = 'status'
    noAgentTitle = 'Agents unavailable'
    noAgentDescription = 'Retry to load this session’s agents.'
    noAgentAction = (
      <RetryButton
        type="button"
        className="text-xs"
        onClick={() => refetchSessionTranscripts()}
      >
        Retry
      </RetryButton>
    )
  } else if (!activeSessionIsLinked && noAgentLoadingLabel === null) {
    if (sessionModelRoutesError) {
      noAgentKind = 'status'
      noAgentTitle = 'Could not load agent models'
      noAgentDescription = 'Retry the availability check before starting an agent.'
      noAgentAction = (
        <RetryButton
          type="button"
          className="text-xs"
          disabled={sessionModelRoutesRefetching}
          onClick={() => refetchSessionModelRoutes()}
        >
          Retry
        </RetryButton>
      )
    } else if (sessionModelRoutes.length === 0) {
      noAgentTitle = 'No agent models configured'
      noAgentDescription = resolvedCanManageModelConnections === null
        ? modelSettingsAccessUnavailable
          ? 'Retry to check who can configure a model connection.'
          : ''
        : resolvedCanManageModelConnections
          ? 'Add a model connection in Settings before starting an agent.'
          : 'Ask a team admin to configure a model connection.'
      noAgentAction = (
        <div className="flex items-center justify-center gap-2">
          {resolvedCanManageModelConnections === null
            ? unresolvedModelSettingsAccessAction
            : null}
          {resolvedCanManageModelConnections ? (
            <button
              type="button"
              className="btn-secondary btn-sm"
              disabled={prepareModelSettingsPending}
              onClick={handleOpenModelSettings}
            >
              <Settings className="h-3.5 w-3.5" />
              Model settings
            </button>
          ) : null}
          <ModelAvailabilityRetry
            checking={sessionModelRoutesRefetching}
            onRetry={() => refetchSessionModelRoutes()}
          />
        </div>
      )
    } else if (!effectiveDefaultModelRouteId) {
      const settingsCanResolve = canResolveInModelSettings(firstUnavailableReason?.required_action)
      const guidance = modelRemediationGuidance(
        firstUnavailableReason?.required_action,
        resolvedCanManageModelConnections,
      )
      noAgentTitle = firstUnavailableReason?.short_label || 'Agent models unavailable'
      noAgentDescription = `${
        firstUnavailableReason?.detail || 'No configured agent model is currently available.'
      }${guidance}`
      noAgentAction = (
        <div className="flex items-center justify-center gap-2">
          {settingsCanResolve && resolvedCanManageModelConnections === null
            ? unresolvedModelSettingsAccessAction
            : null}
          {settingsCanResolve && resolvedCanManageModelConnections ? (
            <button
              type="button"
              className="btn-secondary btn-sm"
              disabled={prepareModelSettingsPending}
              onClick={handleOpenModelSettings}
            >
              <Settings className="h-3.5 w-3.5" />
              Model settings
            </button>
          ) : null}
          <ModelAvailabilityRetry
            checking={sessionModelRoutesRefetching}
            onRetry={() => refetchSessionModelRoutes()}
          />
        </div>
      )
    } else {
      noAgentAction = (
        <button
          type="button"
          aria-label="Start new agent"
          className="btn-primary btn-sm"
          disabled={createAgentDisabled}
          onClick={() => { void handleCreateAgent() }}
          aria-busy={createSessionTranscriptPending}
        >
          {createSessionTranscriptPending ? (
            <LoadingSpinner label="Creating agent" tone="current" decorative />
          ) : (
            <Plus className="h-3.5 w-3.5" />
          )}
          New agent
        </button>
      )
    }
  }

  if (sessionsLoading && !activeSession) {
    return (
      <div ref={panelRef} className="flex h-full min-h-0 flex-col overflow-hidden bg-panel">
        <CenteredLoader className="h-full min-h-0 flex-1" label="Loading sessions" />
      </div>
    )
  }

  if (sessionsUnavailable && !activeSession) {
    return (
      <div ref={panelRef} className="flex h-full min-h-0 flex-col overflow-hidden bg-panel">
        <StateView
          icon={Bot}
          title="Sessions unavailable"
          description="Retry to load this lab’s sessions."
          titleLevel={3}
          onRetry={() => refetchSessions()}
        />
      </div>
    )
  }

  if (!sessionsLoading && !activeSession) {
    return (
      <div ref={panelRef} className="flex h-full min-h-0 flex-col overflow-hidden bg-panel">
        <StateView kind="empty"
          icon={Bot}
          title="No session selected"
          description="Select a session from Home or create one to start a private agent."
          titleLevel={3}
          action={(
            <button
              type="button"
              onClick={handleCreateSession}
              className="btn-secondary btn-sm"
            >
              <Plus className="h-3.5 w-3.5" />
              New session
            </button>
          )}
        />
      </div>
    )
  }

  return (
    <div ref={panelRef} className="flex h-full min-h-0 flex-col overflow-hidden bg-panel">
      {hasActiveAgents ? (
        <div className="flex h-[var(--panel-topbar-height)] flex-shrink-0 items-stretch border-b border-line bg-bg-secondary/70 px-3">
          <div
            ref={agentTabScrollRef}
            data-testid="session-agent-tab-scroll"
            onWheel={handleAgentTabWheel}
            className="scrollbar-hidden flex min-w-0 flex-1 items-stretch gap-2 overflow-x-auto"
          >
            {sessionTranscripts.map((transcript) => {
              const active = transcript.id === selectedTranscriptTabId
              const activityTone = transcriptActivityTone(transcript)
              const hasActivity = activityTone !== null
              const activityLabel =
                activityTone === 'waiting'
                  ? 'Waiting for input'
                  : formatAgentActivity(transcript.activity, transcript.active_tools)
              const isSubagent = Boolean(transcript.parent_agent_id)
              const tabSummary = agentPreviewLabel(transcript)
              return (
                <div
                  key={transcript.id}
                  className={`group -mb-px flex h-full flex-shrink-0 items-center border-b-2 text-xs font-medium whitespace-nowrap transition-colors ${
                    active
                      ? 'border-athena-500 text-fg'
                      : 'border-transparent text-fg-muted hover:text-fg'
                  }`}
                >
                  <div className="flex h-full min-w-0 items-center">
                    <button
                      type="button"
                      onClick={() => handleSelectTranscript(transcript.id)}
                      className="flex h-full min-w-0 max-w-[140px] items-center px-1 text-left"
                      aria-label={tabSummary.tabText}
                      title={activityLabel ? `${tabSummary.tabText} · ${activityLabel}` : tabSummary.tabText}
                      aria-current={active ? 'page' : undefined}
                    >
                      <span className="min-w-0 truncate">
                        {tabSummary.hasPreview ? (
                          <>
                            <span className="mr-1 font-mono text-[11px] font-normal text-fg-subtle">
                              {transcript.ordinal}.
                            </span>
                            {tabSummary.text}
                          </>
                        ) : (
                          sessionTabLabel(tabSummary.tabText)
                        )}
                      </span>
                    </button>
                    <span aria-hidden="true" className="flex h-full w-4 shrink-0 items-center justify-center">
                      {activityTone === 'waiting' ? (
                        <span className="block h-1.5 w-1.5 rounded-full bg-amber-400" />
                      ) : activityTone === 'running' ? (
                        <span className="block h-1.5 w-1.5 rounded-full bg-athena-500/70 animate-pulse" />
                      ) : null}
                    </span>
                  </div>
                  {!activeSessionIsLinked ? (
                    <div className="flex shrink-0 items-center">
                      {isOptimisticTranscriptId(transcript.id) ? (
                        <span aria-hidden="true" className="h-5 w-5 shrink-0" />
                      ) : (
                        <AgentIdCopyButton
                          transcriptId={transcript.id}
                          displayName={transcript.display_name}
                        />
                      )}
                      <button
                        type="button"
                        aria-label={
                          isSubagent
                            ? `Go back from ${transcript.display_name}`
                            : `Close ${transcript.display_name}`
                        }
                        title={
                          isSubagent
                            ? 'Go back'
                            : !transcript.is_open
                              ? `${transcript.display_name} is closed`
                              : hasActivity
                                ? 'Agent has active work'
                                : `Close ${transcript.display_name}`
                        }
                        className="flex h-5 w-5 shrink-0 items-center justify-center rounded text-fg-muted opacity-0 transition hover:text-fg disabled:cursor-not-allowed disabled:opacity-30 group-hover:opacity-100 focus:opacity-100"
                        disabled={
                          !isSubagent && (
                            !transcript.is_open
                            || hasActivity
                            || closeSessionTranscriptPending
                          )
                        }
                        onClick={(event) => {
                          event.stopPropagation()
                          if (isSubagent) {
                            handleDismissSubagent(transcript.id)
                          } else {
                            void handleCloseAgent(transcript.id)
                          }
                        }}
                      >
                        <X className="h-3 w-3 flex-shrink-0" />
                      </button>
                    </div>
                  ) : null}
                </div>
              )
            })}
          </div>
          <AgentListDropdown
            transcripts={sessionTranscripts}
            selectedTranscriptId={selectedTranscriptTabId}
            readOnly={activeSessionIsLinked}
            closePending={closeSessionTranscriptPending}
            onSelect={handleSelectTranscript}
            onCloseAgent={(transcriptId) => {
              void handleCloseAgent(transcriptId)
            }}
            onDismissSubagent={handleDismissSubagent}
          />
          {activeSessionIsLinked ? (
            <div className="ml-2 flex items-center">
              <LinkedReadOnlyMarker />
            </div>
          ) : (
            <button
              type="button"
              onClick={() => {
                void handleCreateAgent()
              }}
              className="-mb-px ml-2 flex h-full flex-shrink-0 items-center border-b-2 border-transparent px-0.5 text-fg-muted transition hover:text-fg disabled:cursor-not-allowed disabled:opacity-50"
              title="New agent"
              aria-label="New agent"
              disabled={createAgentDisabled}
              aria-busy={createSessionTranscriptPending}
            >
              {createSessionTranscriptPending ? (
                <LoadingSpinner label="Creating agent" decorative />
              ) : (
                <Plus className="h-3.5 w-3.5" />
              )}
            </button>
          )}
        </div>
      ) : (
        <div className="flex h-[var(--panel-topbar-height)] flex-shrink-0 items-center justify-end border-b border-line bg-bg-secondary/70 px-3">
          {activeSessionIsLinked ? (
            <LinkedReadOnlyMarker />
          ) : (
            <button
              type="button"
              onClick={() => {
                void handleCreateAgent()
              }}
              className="-mb-px flex h-full flex-shrink-0 items-center border-b-2 border-transparent px-0.5 text-fg-muted transition hover:text-fg disabled:cursor-not-allowed disabled:opacity-50"
              title="New agent"
              aria-label="New agent"
              disabled={createAgentDisabled}
              aria-busy={createSessionTranscriptPending}
            >
              {createSessionTranscriptPending ? (
                <LoadingSpinner label="Creating agent" decorative />
              ) : (
                <Plus className="h-3.5 w-3.5" />
              )}
            </button>
          )}
        </div>
      )}

      {hasActiveAgents ? (
        <div className="flex min-h-0 flex-1 flex-col">
          <div className="flex min-h-0 flex-1 flex-col">
            {agentHistoryLoading && combinedSessionOutputs.length === 0 ? (
              <AgentHistoryLoadingState />
            ) : sessionEntriesFailed && combinedSessionOutputs.length === 0 ? (
              <AgentHistoryErrorState onRetry={() => refetchSessionEntries()} />
            ) : (
              <BuildOutputStream
                outputs={combinedSessionOutputs}
                isRunning={sessionActivityIsRunning}
                hasOlderOutputs={hasOlderSessionEntries}
                isLoadingOlderOutputs={sessionEntriesFetchingOlder}
                onLoadOlderOutputs={() => fetchOlderSessionEntries()}
                pendingQuestion={activeSessionIsLinked ? undefined : actionablePendingQuestion}
                onQuestionResponse={activeSessionIsLinked ? undefined : (answers) => {
                  void handleSessionQuestionResponse(answers)
                }}
              />
            )}
          </div>

          {!activeSessionIsLinked ? (
            <>
              <div className="relative shrink-0">
                <DelegatedRequests
                  requests={activeTranscript?.delegated_requests}
                  onApprove={handleSessionPermissionApprove}
                  onReject={handleSessionPermissionReject}
                  onAnswer={handleSessionQuestionResponse}
                />
                <ActiveSubagents
                  subagents={activeTranscript?.children}
                  onOpenSubagent={(subagent) => {
                    if (props.onOpenAgent) {
                      props.onOpenAgent({ sessionId: subagent.sessionId, agentId: subagent.id })
                    } else if (activeSession && subagent.sessionId === activeSession.id) {
                      handleSelectTranscript(subagent.id)
                    }
                  }}
                />
                {activeTranscriptModelUnavailable ? (
                  <ModelUnavailableBanner
                    detail={
                      activeTranscriptModelUnavailableReason?.detail
                      || activeTranscriptModelUnavailableReason?.short_label
                      || 'This agent model is no longer available.'
                    }
                    guidance={activeModelGuidance}
                    hasSelectableAlternative={selectableModelRoutes.length > 0}
                    modelSettingsAccessAction={
                      activeModelSettingsAction && resolvedCanManageModelConnections === null
                        ? unresolvedModelSettingsAccessAction
                        : undefined
                    }
                    showSettings={Boolean(
                      resolvedCanManageModelConnections && activeModelSettingsAction,
                    )}
                    openingSettings={prepareModelSettingsPending}
                    onOpenSettings={handleOpenModelSettings}
                    checking={sessionModelRoutesRefetching}
                    onCheckAgain={() => { void refetchSessionModelRoutes() }}
                  />
                ) : null}
                {activeSessionNotice ? (
                  <div className="pointer-events-none absolute inset-x-0 bottom-full z-10">
                    <div className="pointer-events-auto">
                      <SessionNoticeBanner
                        notice={activeSessionNotice}
                        onDismiss={dismissSessionNotice}
                      />
                    </div>
                  </div>
                ) : null}
                <BuildInputBar
                  isRunning={activeSessionIsRunning}
                  disabled={
                    sessionsLoading
                    || !activeTranscript
                    || !activeTranscript.is_open
                  }
                  selectedModel={selectedModelRouteId}
                  selectedThinking={activeTranscript?.thinking}
                  availableModels={hasSessionModelRoutesSnapshot ? sessionModelRoutes : undefined}
                  modelSelectors={hasSessionModelRoutesSnapshot
                    ? [
                        {
                          commandName: 'model',
                          models: sessionModelRoutes,
                          unroutedModels,
                          selectedModelId: selectedModelRouteId,
                          selectedThinking: activeTranscript?.thinking,
                          onSelect: (route, thinking) => {
                            void applyTranscriptModelChange(route.id, activeTranscript, thinking)
                          },
                        },
                      ]
                    : []}
                  commands={sessionCommands}
                  commandSelectors={sessionCommandSelectors}
                  placeholder="Message session..."
                  approvalMode={activeTranscript?.approval_mode ?? 'edits'}
                  effectiveApprovalMode={activeTranscript?.effective_approval_mode}
                  onApprovalModeChange={handleApprovalModeChange}
                  showApprovalMode
                  pendingRequest={pendingPermissionControl}
                  pendingQuestion={pendingQuestionHydrated ? undefined : actionablePendingQuestion}
                  pendingRequestRenderedInHistory={pendingQuestionHydrated}
                  pendingContext={
                    pendingQuestionHydrated
                      ? undefined
                      : pendingSessionContext
                  }
                  onPermissionApprove={() => {
                    void handleSessionPermissionApprove()
                  }}
                  onPermissionReject={() => {
                    void handleSessionPermissionReject()
                  }}
                  onQuestionResponse={(answers) => {
                    void handleSessionQuestionResponse(answers)
                  }}
                  onSubmit={handleSubmit}
                  onExecuteCommand={(cmd, args) => {
                    void handleExecuteCommand(cmd, args)
                  }}
                  onStop={stopActiveSession}
                  onInputFocus={handleInputFocus}
                />
              </div>
            </>
          ) : null}
        </div>
      ) : (
        <div className="relative flex min-h-0 flex-1 flex-col">
          {noAgentLoadingLabel ? (
            <CenteredLoader
              className="min-h-0 flex-1"
              label={noAgentLoadingLabel}
            />
          ) : (
            <StateView
              kind={noAgentKind}
              scope={noAgentKind === 'status' ? 'pane' : 'page'}
              role={noAgentKind === 'status' ? 'alert' : undefined}
              icon={MessageSquare}
              title={noAgentTitle}
              className="min-h-0 flex-1"
              description={noAgentDescription}
              action={noAgentAction}
              titleLevel={3}
            />
          )}
          {!activeSessionIsLinked && activeSessionNotice ? (
            <div className="pointer-events-none absolute inset-x-0 bottom-3 z-10">
              <div className="pointer-events-auto">
                <SessionNoticeBanner
                  notice={activeSessionNotice}
                  onDismiss={dismissSessionNotice}
                />
              </div>
            </div>
          ) : null}
        </div>
      )}
    </div>
  )
}
