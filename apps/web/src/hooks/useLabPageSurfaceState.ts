import { createSelectionOrder } from '@/pages/lab/selectionOrder'
import type { RunOpenOptions, RunOpenRequest, BeginRunNavigation, BeginSurfaceNavigation } from '@/pages/lab/runsViewSurface'
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { useLocation, useSearchParams } from 'react-router-dom'

import type {
  AgentSurfaceTarget,
  LinkedSessionSurfaceContext,
  SessionSurfaceTarget,
  SessionSummary,
} from '@/types'

export type TabType = 'runs' | 'workspace' | 'runsView' | 'notes' | 'compute' | 'credentials' | 'settings'
export type RunsViewFilterMode = 'all' | 'session'

const LAB_TABS: TabType[] = ['runs', 'workspace', 'runsView', 'notes', 'compute', 'credentials', 'settings']
const LAST_SELECTED_SESSION_STORAGE_KEY_PREFIX = 'athena.lab.last-selected-session'

function lastSelectedSessionStorageKey(labId: string): string {
  return `${LAST_SELECTED_SESSION_STORAGE_KEY_PREFIX}:${labId}`
}

function readLastSelectedSessionId(labId: string): string | null {
  if (typeof window === 'undefined') return null
  try {
    const value = window.localStorage.getItem(lastSelectedSessionStorageKey(labId))
    return value?.trim() ? value : null
  } catch {
    return null
  }
}

function writeLastSelectedSessionId(labId: string, sessionId: string | null): void {
  if (typeof window === 'undefined') return
  try {
    const key = lastSelectedSessionStorageKey(labId)
    if (sessionId) {
      window.localStorage.setItem(key, sessionId)
    } else {
      window.localStorage.removeItem(key)
    }
  } catch {
    // URL and server order remain sufficient when storage is unavailable.
  }
}

function isTabType(value: string | null): value is TabType {
  return value != null && LAB_TABS.includes(value as TabType)
}

function isRunsViewFilterMode(value: string | null): value is RunsViewFilterMode {
  return value === 'all' || value === 'session'
}

interface UseLabPageSurfaceStateOptions {
  labId: string
  sessions: SessionSummary[]
  /** Resolved URL selection from useSessionSelection; null is authoritative. */
  requestedSession: SessionSummary | null
  sessionsLoading: boolean
  showAgent: boolean
  openAgentPanel: () => void
  closeAgentPanel: () => void
}

export function useLabPageSurfaceState({
  labId,
  sessions,
  requestedSession,
  sessionsLoading,
  showAgent,
  openAgentPanel,
  closeAgentPanel,
}: UseLabPageSurfaceStateOptions) {
  const [agentDirective, setAgentDirective] = useState<string | undefined>()
  const [createSessionDialogOpen, setCreateSessionDialogOpen] = useState(false)
  const [storedSessionId, setStoredSessionId] = useState<string | null>(
    () => readLastSelectedSessionId(labId),
  )
  const location = useLocation()
  const [selectionOrder] = useState(createSelectionOrder)
  const locationKey = `${location.pathname}${location.search}${location.hash}`
  const expectedLocation = useRef<{ route: string; key: string | null; pending: boolean }>({
    route: locationKey, key: null, pending: false,
  })
  const [searchParams, setSearchParams] = useSearchParams()
  const sessionIdParam = searchParams.get('sessionId')
  const agentIdParam = searchParams.get('agentId')
  const sessionContextRunIdParam = searchParams.get('sessionContextRunId')
  const sessionContextNodeIdParam = searchParams.get('sessionContextNodeId')
  const rawTab = searchParams.get('tab')
  const rawRunFilter = searchParams.get('runFilter')
  const activeTab = isTabType(rawTab) ? rawTab : 'runs'
  const urlRunId = searchParams.get('runId')
  const urlArtifactId = searchParams.get('artifactId')
  const urlGateId = searchParams.get('gateId')
  const urlInspectorId = searchParams.get('inspectorId')
  const urlInspectorAttachmentId = searchParams.get('attachmentId')
  const urlInspectorRunIds = searchParams.get('runIds')
  const urlInspector = useMemo(() => urlInspectorId && urlInspectorAttachmentId && urlInspectorRunIds ? {
    id: urlInspectorId,
    attachmentId: urlInspectorAttachmentId,
    runIds: Array.from(new Set(urlInspectorRunIds.split(',').filter(Boolean))),
  } : null, [urlInspectorId, urlInspectorAttachmentId, urlInspectorRunIds])

  const [exactRunOpen, setExactRunOpen] = useState<{
    identity: string
    request: RunOpenRequest
  } | null>(null)
  const storedSession = useMemo(
    () => (
      storedSessionId
        ? sessions.find((session) => session.id === storedSessionId) ?? null
        : null
    ),
    [sessions, storedSessionId],
  )
  const activeSession = sessionIdParam
    ? requestedSession
    : storedSession ?? sessions[0] ?? null
  const urlRunsViewFilterMode: RunsViewFilterMode = activeSession
    ? (isRunsViewFilterMode(rawRunFilter) ? rawRunFilter : 'session')
    : 'all'
  // One current surface only. Exact routes own navigation while Runs is active;
  // ordinary tab returns restore the last committed selection for this surface.
  const surfaceIdentity = JSON.stringify([labId, sessionIdParam ?? activeSession?.id ?? null])
  useLayoutEffect(() => {
    const expected = expectedLocation.current
    // Local state can render before React Router commits the requested URL.
    // That previous location is not a new browser navigation.
    if (expected.pending && expected.key === location.key) return
    if (expected.key === location.key && expected.route === locationKey
      && (!(urlArtifactId || urlGateId || urlInspector) || exactRunOpen?.identity === surfaceIdentity)) return
    if (!expected.pending || expected.route !== locationKey) {
      const version = selectionOrder.invalidate()
      // Browser links and history are explicit opens. Internal URL updates
      // report selection state and must not reopen a closing/closed sidebar.
      if (sessionIdParam && (agentIdParam || (sessionContextRunIdParam && sessionContextNodeIdParam))) {
        openAgentPanel()
      }
      if (urlRunId && (!rawTab || isTabType(rawTab))) {
        setExactRunOpen({
          identity: surfaceIdentity,
          request: { version, runId: urlRunId, artifactId: urlArtifactId, gateId: urlGateId, inspector: urlInspector },
        })
      }
    }
    expectedLocation.current = { route: locationKey, key: location.key, pending: false }
  }, [location.key, locationKey, rawTab, selectionOrder, surfaceIdentity, urlRunId, urlArtifactId, urlGateId, urlInspector, exactRunOpen?.identity, sessionIdParam, agentIdParam, sessionContextRunIdParam, sessionContextNodeIdParam, openAgentPanel])
  useLayoutEffect(() => () => { selectionOrder.invalidate() }, [selectionOrder])

  const [rememberedRuns, setRememberedRuns] = useState({
    identity: surfaceIdentity,
    runId: urlRunId,
    filterMode: urlRunsViewFilterMode,
  })
  const rememberedCurrent = rememberedRuns.identity === surfaceIdentity
  const runsViewFilterMode = activeTab === 'runsView' || !rememberedCurrent
    ? urlRunsViewFilterMode : rememberedRuns.filterMode
  const activeRunsViewRunId = activeTab === 'runsView' || !rememberedCurrent
    ? urlRunId : rememberedRuns.runId
  // A session selection stages the next surface before its URL commits.
  // Do not overwrite that selection using the still-current route.
  if ((!rememberedCurrent && !expectedLocation.current.pending) || (rememberedCurrent && activeTab === 'runsView' && (
    rememberedRuns.runId !== urlRunId || rememberedRuns.filterMode !== urlRunsViewFilterMode
  ))) {
    setRememberedRuns({ identity: surfaceIdentity, runId: urlRunId, filterMode: urlRunsViewFilterMode })
  }

  if (exactRunOpen && exactRunOpen.identity !== surfaceIdentity && !expectedLocation.current.pending) setExactRunOpen(null)
  const runOpenRequest = exactRunOpen?.identity === surfaceIdentity ? exactRunOpen.request : null

  const linkedSessionContext = useMemo<LinkedSessionSurfaceContext | null>(() => {
    if (!sessionIdParam || !sessionContextRunIdParam || !sessionContextNodeIdParam) return null
    return {
      runId: sessionContextRunIdParam,
      nodeId: sessionContextNodeIdParam,
      sessionId: sessionIdParam,
    }
  }, [sessionContextNodeIdParam, sessionContextRunIdParam, sessionIdParam])

  const updateSearchParams = useCallback((
    updates: Record<string, string | null>,
    {
      replace = true,
      state = replace ? location.state : undefined,
      selectionIntent = true,
    }: { replace?: boolean; state?: unknown; selectionIntent?: boolean } = {},
  ) => {
    setSearchParams((current) => {
      const next = new URLSearchParams(current)
      if ('runId' in updates && updates.runId !== current.get('runId')) {
        next.delete('artifactId')
        next.delete('gateId')
        next.delete('inspectorId')
        next.delete('attachmentId')
        next.delete('runIds')
      }
      Object.entries(updates).forEach(([key, value]) => {
        if (!value) {
          next.delete(key)
        } else {
          next.set(key, value)
        }
      })
      const search = next.toString()
      const nextLocation = `${location.pathname}${search ? `?${search}` : ''}${location.hash}`
      if (selectionIntent && expectedLocation.current.route !== nextLocation) {
        selectionOrder.invalidate()
      }
      expectedLocation.current.route = nextLocation
      expectedLocation.current.pending = true
      return next
    }, { replace, state })
  }, [location.hash, location.pathname, location.state, selectionOrder, setSearchParams])

  const selectTranscript = useCallback((agentId: string | null, replace = true) => {
    updateSearchParams({ agentId }, { replace })
  }, [updateSearchParams])

  const selectSession = useCallback((sessionId: string | null, replace = false, tab?: TabType) => {
    const sessionChanged = sessionId !== (sessionIdParam ?? activeSession?.id ?? null)
    if (!sessionChanged && (!tab || tab === 'runsView')) return
    const nextTab = tab ?? activeTab
    const preserveAllRuns = tab === 'runsView' || (activeTab === 'runsView' ? rawRunFilter : rememberedRuns.filterMode) === 'all'
    const nextFilterMode = preserveAllRuns || !sessionId ? 'all' : 'session'
    const nextRunId = preserveAllRuns ? activeRunsViewRunId : null
    if (sessionChanged) {
      writeLastSelectedSessionId(labId, sessionId)
      setStoredSessionId(sessionId)
      setRememberedRuns({
        identity: JSON.stringify([labId, sessionId]),
        runId: nextRunId,
        filterMode: nextFilterMode,
      })
    }
    updateSearchParams({
      ...(tab ? { tab: tab === 'runs' ? null : tab, noteId: null } : {}),
      sessionId,
      agentId: sessionChanged ? null : agentIdParam,
      sessionContextRunId: sessionChanged ? null : sessionContextRunIdParam,
      sessionContextNodeId: sessionChanged ? null : sessionContextNodeIdParam,
      runFilter: nextTab === 'runsView' ? nextFilterMode : null,
      runId: nextTab === 'runsView' ? nextRunId : null,
    }, {
      replace,
    })
  }, [
    activeSession?.id,
    activeTab,
    activeRunsViewRunId,
    agentIdParam,
    labId,
    rawRunFilter,
    rememberedRuns.filterMode,
    sessionContextRunIdParam,
    sessionContextNodeIdParam,
    sessionIdParam,
    updateSearchParams,
  ])

  const handleSessionDeleted = useCallback((sessionId: string) => {
    if ((sessionIdParam ?? activeSession?.id) !== sessionId) return
    selectSession(sessions.find((session) => session.id !== sessionId)?.id ?? null, true)
  }, [activeSession?.id, sessionIdParam, sessions, selectSession])

  const openCreateSessionDialog = useCallback(() => {
    setCreateSessionDialogOpen(true)
  }, [])

  const closeCreateSessionDialog = useCallback(() => {
    setCreateSessionDialogOpen(false)
  }, [])

  const handleSessionCreateRequested = useCallback(() => {
    openCreateSessionDialog()
  }, [openCreateSessionDialog])

  const handleSessionCreated = useCallback((sessionId: string) => {
    closeCreateSessionDialog()
    selectSession(sessionId)
    openAgentPanel()
  }, [closeCreateSessionDialog, openAgentPanel, selectSession])

  const handleSessionInitialDirectiveConsumed = useCallback(() => {
    setAgentDirective(undefined)
  }, [])

  const handleAgentDirective = useCallback((directive: string) => {
    setAgentDirective(directive)
    openAgentPanel()
  }, [openAgentPanel])

  const handleToggleSessionPanel = useCallback(() => {
    if (showAgent) {
      closeAgentPanel()
    } else {
      openAgentPanel()
    }
  }, [closeAgentPanel, openAgentPanel, showAgent])

  const handleSelectSessionSurface = useCallback((sessionId: string | null) => {
    selectSession(sessionId)
  }, [selectSession])

  const openRunView = useCallback((
    runId: string,
    options?: RunOpenOptions,
  ) => {
    const version = selectionOrder.invalidate()
    const requestedSessionId = options && 'sessionId' in options
      ? options.sessionId ?? null
      : activeSession?.id ?? null
    setExactRunOpen({
      identity: JSON.stringify([labId, requestedSessionId]),
      request: { version, runId, artifactId: options?.artifactId ?? null, gateId: options?.gateId ?? null, inspector: options?.inspector },
    })
    if (requestedSessionId !== sessionIdParam) {
      writeLastSelectedSessionId(labId, requestedSessionId)
      setStoredSessionId(requestedSessionId)
    }
    // Navigation may widen scope to reveal a target, but only the scope
    // control (or an explicit URL/history entry) may turn All Runs off.
    const targetOutsideSession = options?.targetLaunchSessionId !== undefined
      && options.targetLaunchSessionId !== requestedSessionId
    const requestedRunFilter = !requestedSessionId || targetOutsideSession || options?.inspector
      ? 'all'
      : runsViewFilterMode
    const sessionChanged = requestedSessionId !== sessionIdParam
    updateSearchParams({
      tab: 'runsView',
      runId,
      artifactId: options?.artifactId ?? null,
      gateId: options?.gateId ?? null,
      inspectorId: options?.inspector?.id ?? null,
      attachmentId: options?.inspector?.attachmentId ?? null,
      runIds: options?.inspector?.runIds.join(',') ?? null,
      runFilter: requestedRunFilter,
      sessionId: requestedSessionId,
      agentId: requestedSessionId === sessionIdParam ? agentIdParam : null,
      ...(sessionChanged
        ? {
            sessionContextRunId: null,
            sessionContextNodeId: null,
          }
        : {}),
    })
  }, [
    activeSession?.id,
    agentIdParam,
    labId,
    runsViewFilterMode,
    selectionOrder,
    sessionIdParam,
    updateSearchParams,
  ])

  const beginSurfaceNavigation: BeginSurfaceNavigation = useCallback(() => {
    const intent = selectionOrder.begin()
    return intent.complete
  }, [selectionOrder])

  const beginRunNavigation: BeginRunNavigation = useCallback(() => {
    const complete = beginSurfaceNavigation()
    return (runId, options) => complete(() => openRunView(runId, options))
  }, [beginSurfaceNavigation, openRunView])

  const invalidateRunNavigation = useCallback(() => { selectionOrder.invalidate() }, [selectionOrder])

  const openRunSessionSurface = useCallback(({ sessionId }: SessionSurfaceTarget) => {
    selectSession(sessionId, false, 'runsView')
  }, [selectSession])

  const openSessionSurface = useCallback(({ sessionId }: SessionSurfaceTarget) => {
    selectSession(sessionId, false, 'runs')
  }, [selectSession])

  const openAgentSurface = useCallback((target: AgentSurfaceTarget) => {
    const { sessionId, agentId, controller } = target
    if (controller) {
      setExactRunOpen({
        identity: JSON.stringify([labId, sessionId]),
        request: { version: selectionOrder.invalidate(), runId: controller.runId, artifactId: null },
      })
      updateSearchParams({
        tab: 'runsView',
        runId: controller.runId,
        runFilter: 'all',
        sessionId,
        agentId,
        sessionContextRunId: controller.runId,
        sessionContextNodeId: controller.nodeId,
      }, { replace: false })
      openAgentPanel()
      return
    }
    const sessionChanged = sessionId !== (sessionIdParam ?? activeSession?.id)
    // Selecting an Agent changes its sidebar context, not the main page.
    // Keep a displayed Run visible when moving to the Agent's owning Session.
    const nextFilterMode = sessionChanged && activeRunsViewRunId ? 'all' : runsViewFilterMode
    if (sessionChanged) {
      const identity = JSON.stringify([labId, sessionId])
      writeLastSelectedSessionId(labId, sessionId)
      setStoredSessionId(sessionId)
      setRememberedRuns({ identity, runId: activeRunsViewRunId, filterMode: nextFilterMode })
      if (runOpenRequest) setExactRunOpen({
        identity,
        request: { ...runOpenRequest, version: selectionOrder.invalidate() },
      })
    }
    updateSearchParams({
      sessionId,
      agentId,
      sessionContextRunId: null,
      sessionContextNodeId: null,
      ...(activeTab === 'runsView' ? { runFilter: nextFilterMode } : {}),
    }, { replace: false })
    openAgentPanel()
  }, [activeRunsViewRunId, activeSession?.id, activeTab, labId, openAgentPanel, runOpenRequest, runsViewFilterMode, selectionOrder, sessionIdParam, updateSearchParams])

  const setActiveTab = useCallback((tab: TabType) => {
    updateSearchParams({
      tab: tab === 'runs' ? null : tab,
      runId: tab === 'runsView' ? activeRunsViewRunId : null,
      runFilter: tab === 'runsView' ? (activeSession ? runsViewFilterMode : 'all') : null,
    })
  }, [
    activeSession,
    runsViewFilterMode,
    updateSearchParams,
    activeRunsViewRunId,
  ])

  // Reconciliation reports a selection fact; it never requests a tab change.
  // Read the committed surface so callbacks held by pending work cannot use an
  // old activeTab, and reject reports from a different lab/session lifetime.
  const surfaceLifetime = useMemo(() => ({ identity: surfaceIdentity }), [surfaceIdentity])
  const currentSurface = useRef({ lifetime: surfaceLifetime, activeTab, updateSearchParams })
  useLayoutEffect(() => {
    currentSurface.current = { lifetime: surfaceLifetime, activeTab, updateSearchParams }
  }, [surfaceLifetime, activeTab, updateSearchParams])
  const reconcileRunSelection = useCallback((runId: string | null) => {
    const current = currentSurface.current
    if (current.lifetime !== surfaceLifetime) return
    if (current.activeTab === 'runsView') current.updateSearchParams({ runId }, { selectionIntent: false })
    else setRememberedRuns(previous => previous.identity === surfaceIdentity
      ? { ...previous, runId } : previous)
  }, [surfaceIdentity, surfaceLifetime])

  const setRunsViewFilterMode = useCallback((mode: RunsViewFilterMode) => {
    updateSearchParams({ runFilter: activeSession ? mode : 'all' })
  }, [activeSession, updateSearchParams])

  useEffect(() => {
    setStoredSessionId(readLastSelectedSessionId(labId))
  }, [labId])

  useEffect(() => {
    if (sessionsLoading) return
    // An explicit exact link is an authority-bearing selection, not a request
    // to choose another visible Session. Preserve unresolved/denied links so
    // the page fails closed instead of rewriting to a collection fallback.
    if (sessionIdParam && !activeSession) return
    const nextSessionId = activeSession?.id ?? null
    const nextRunFilter = activeTab === 'runsView'
      ? (
          nextSessionId
            ? (isRunsViewFilterMode(rawRunFilter) ? rawRunFilter : 'session')
            : 'all'
        )
      : null
    if (storedSessionId !== nextSessionId) {
      writeLastSelectedSessionId(labId, nextSessionId)
      setStoredSessionId(nextSessionId)
    }
    if (sessionIdParam !== nextSessionId) {
      updateSearchParams({
        sessionId: nextSessionId,
        agentId: null,
        sessionContextRunId: null,
        sessionContextNodeId: null,
        runFilter: nextRunFilter,
        runId: activeTab === 'runsView' && nextRunFilter === 'session' ? null : urlRunId,
      })
      return
    }
    if ((!nextSessionId && agentIdParam) || rawRunFilter !== nextRunFilter) {
      updateSearchParams({
        agentId: nextSessionId ? agentIdParam : null,
        runFilter: nextRunFilter,
      })
    }
  }, [
    activeSession,
    activeTab,
    agentIdParam,
    labId,
    rawRunFilter,
    sessionIdParam,
    sessionsLoading,
    storedSessionId,
    updateSearchParams,
    urlRunId,
  ])

  useEffect(() => {
    const hasPartialLinkedContext = Boolean(
      sessionContextRunIdParam || sessionContextNodeIdParam,
    )
    if (!hasPartialLinkedContext || linkedSessionContext) return
    updateSearchParams({
      sessionContextRunId: null,
      sessionContextNodeId: null,
    })
  }, [
    linkedSessionContext,
    sessionContextNodeIdParam,
    sessionContextRunIdParam,
    updateSearchParams,
  ])

  useEffect(() => {
    if (!rawTab || isTabType(rawTab)) return
    updateSearchParams({ tab: null, runId: null, runFilter: null })
  }, [rawTab, updateSearchParams])

  useEffect(() => {
    if (rawTab && !isTabType(rawTab)) return
    if (urlRunId) {
      if (activeTab !== 'runsView' || !isRunsViewFilterMode(rawRunFilter)) {
        updateSearchParams({
          tab: 'runsView',
          runId: urlRunId,
          runFilter: activeSession
            ? (isRunsViewFilterMode(rawRunFilter) ? rawRunFilter : 'session')
            : 'all',
        })
      }
      return
    }
  }, [
    activeSession,
    activeTab,
    rawRunFilter,
    rawTab,
    updateSearchParams,
    urlRunId,
  ])

  return {
    activeSession,
    activeRunsViewRunId,
    activeTab,
    agentDirective,
    agentIdParam,
    closeCreateSessionDialog,
    createSessionDialogOpen,
    handleAgentDirective,
    handleSessionCreateRequested,
    handleSessionCreated,
    handleSessionDeleted,
    handleSessionInitialDirectiveConsumed,
    handleSelectSessionSurface,
    handleToggleSessionPanel,
    linkedSessionContext,
    openAgentSurface,
    openRunView,
    beginRunNavigation,
    beginSurfaceNavigation,
    invalidateRunNavigation,
    reconcileRunSelection,
    runOpenRequest,
    openRunSessionSurface,
    openSessionSurface,
    sessionIdParam,
    selectionOrder,
    runsViewFilterMode,
    setActiveTab,
    setRunsViewFilterMode,
    selectTranscript,
  }
}
