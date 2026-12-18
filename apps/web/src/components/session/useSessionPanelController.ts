import type { RouteThinking } from '@/types'
import type { CommandOption } from '@/components/agent/CommandOptionDropdown'
import type { SelectionIntent } from '@/pages/lab/selectionOrder'
import { useSessionSelection } from '@/hooks/useSessionSelection'
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { useQueryClient } from '@tanstack/react-query'

import {
  useSessionEntriesInfinite,
  useSessionQueue,
  useSessionTranscript,
  useSessionTranscripts,
  useRunNodeSessions,
} from '@/api/hooks'
import { formatApiErrorMessage, isAmbiguousMutationOutcome } from '@/api/client'
import { refreshSessionEntrySnapshot } from '@/api/sessionEntryCache'
import { sessionKeys } from '@/api/sessionKeys'
import { projectAgentLabel } from '@/utils/agentLabel'
import { useAgentAttachmentsOptional } from '@/context/AgentAttachmentContext'
import type { SessionSummary, SessionTranscriptSummary } from '@/types'
import type { Attachment } from '@/types/attachments'
import { type AssistantTextCommitEvent, type AssistantTextDeltaEvent, useSessionStream } from './useSessionStream'
import { maxSessionEntrySeq, useSessionSignals } from './useSessionSignals'
import { changeTranscriptModel } from './sessionModelChange'
import { useSessionTranscriptLifecycle } from './useSessionTranscriptLifecycle'
import {
  activeRuntimePendingContext,
  activeRuntimePermission,
  activeRuntimeQuestion,
  committedAssistantStreamIds,
  createOptimisticTranscriptSummary,
  isClosedTranscriptConflict,
  isOptimisticTranscriptId,
  nextTranscriptOrdinal,
  normalizeSessionEntries,
  projectAllSessionTranscripts,
  projectClosedSessionTranscripts,
  projectContextualTranscriptTabs,
  projectDisplayedSessionTranscripts,
  projectVisibleOpenSessionTranscripts,
  resolveActiveTranscript,
  sessionHasActiveExecution,
  sortSessionTranscripts,
  transcriptModelRouteId,
  type TranscriptSelectionOverride,
} from './sessionPanelProjections'
import type { SessionPanelProps } from './sessionPanelTypes'
import { useInitialSessionDirective } from './useInitialSessionDirective'
import { useSessionPanelFocus } from './useSessionPanelFocus'
import { useSessionCommandExecution } from './useSessionCommandExecution'
import { useSessionPanelResources } from './useSessionPanelResources'
import { useSessionPanelNotice } from './useSessionPanelNotice'
import { useSessionPanelPendingActions } from './useSessionPanelPendingActions'
import { useSessionTranscriptOutputState } from './useSessionTranscriptOutputState'
import { useSessionAgentPolicyControls } from './useSessionAgentPolicyControls'
import { useStopActiveSession } from './useStopActiveSession'

export type { SessionPanelProps } from './sessionPanelTypes'

interface TranscriptSelectionIntent extends SelectionIntent {
  sessionId: string
}

export function useSessionPanelController({
  labId,
  selectionOrder,
  initialDirective,
  onInitialDirectiveConsumed,
  activeSessionId,
  activeTranscriptId,
  onActiveTranscriptChange,
  linkedSessionContext = null,
  onRequestCreateSession,
  beginSessionRunNavigation,
}: SessionPanelProps) {
  const queryClient = useQueryClient()
  const attachmentsContext = useAgentAttachmentsOptional()
  const clearAttachmentsForScope = attachmentsContext?.clearAttachmentsForScope

  const {
    labMemoryNamespaces,
    sessionModelRoutes,
    unroutedModels,
    hasSessionModelRoutesSnapshot,
    effectiveDefaultModelRouteId,
    sessionModelRoutesError,
    sessionModelRoutesLoading,
    sessionModelRoutesRefetching,
    sessionModelRoutesUpdatedAt,
    refetchSessionModelRoutes,
    canManageModelConnections,
    modelSettingsAccessReady,
    modelSettingsAccessLoading,
    modelSettingsAccessUnavailable,
    modelSettingsAccessRefetching,
    refetchModelSettingsAccess,
    modelSettingsTeamId,
    selectedModelSettingsTeamId,
    selectModelSettingsTeam,
    createSessionTranscript,
    resumeSessionTranscript,
    closeSessionTranscript,
    clearSessionMutation,
    patchSessionTranscriptModel,
    renameSessionTranscript,
    setSessionTranscriptApprovalMode,
    setSessionTranscriptMemoryNamespaces,
    postSessionMessage,
    respondToSessionPermission,
    respondToSessionUserInput,
    stopSessionTranscript,
  } = useSessionPanelResources(labId)

  const [optimisticTranscriptSelection, setOptimisticTranscriptSelection] =
    useState<TranscriptSelectionOverride | null>(null)
  const [optimisticOpenTranscriptsBySession, setOptimisticOpenTranscriptsBySession] = useState<
    Record<string, SessionTranscriptSummary[]>
  >({})
  const [hiddenTranscriptIdsBySession, setHiddenTranscriptIdsBySession] = useState<Record<string, string[]>>({})
  const panelRef = useRef<HTMLDivElement>(null)

  const currentSessionId = useRef(activeSessionId)
  useLayoutEffect(() => {
    if (currentSessionId.current !== activeSessionId) {
      selectionOrder.invalidate()
      currentSessionId.current = activeSessionId
    }
  }, [activeSessionId, selectionOrder])
  useLayoutEffect(() => () => {
    selectionOrder.invalidate()
  }, [selectionOrder])
  const beginSelectionIntent = useCallback((sessionId: string): TranscriptSelectionIntent => ({
    sessionId,
    ...selectionOrder.begin(),
  }), [selectionOrder])
  const selectionIsCurrent = useCallback((intent: TranscriptSelectionIntent) => (
    intent.sessionId === currentSessionId.current && intent.isCurrent()
  ), [])
  const {
    listedSession: listedActiveSession,
    session: activeSession,
    unavailable: sessionsUnavailable,
    loading: sessionsLoading,
    retry: refetchSessions,
  } = useSessionSelection(labId, activeSessionId)
  const linkedContextMatchesRequestedSession = Boolean(
    activeSessionId && linkedSessionContext?.sessionId === activeSessionId,
  )
  const hasLinkedNodeContext = linkedContextMatchesRequestedSession
  const linkedNodeSessionsQuery = useRunNodeSessions(
    linkedSessionContext?.runId ?? '',
    linkedSessionContext?.nodeId ?? '',
    {
      enabled: hasLinkedNodeContext,
      refetchInterval: hasLinkedNodeContext ? 3000 : false,
    },
  )
  const linkedNodeSessions = linkedNodeSessionsQuery.data
  const linkedNodeSessionsLoading = hasLinkedNodeContext && linkedNodeSessions === undefined
  const linkedNodeSession = useMemo(
    () => linkedNodeSessions?.sessions.find((session) => session.id === activeSessionId) ?? null,
    [activeSessionId, linkedNodeSessions],
  )
  const listedSessionTranscriptsQuery = useSessionTranscripts(
    labId,
    activeSession?.id ?? null,
    {
    enabled: !!activeSession && !hasLinkedNodeContext,
    },
  )
  const listedSessionTranscripts = useMemo(
    () => listedSessionTranscriptsQuery.data ?? [],
    [listedSessionTranscriptsQuery.data],
  )
  const listedTranscriptsLoading = listedSessionTranscriptsQuery.isLoading
  const listedTranscriptsUnavailable = Boolean(
    activeSession
    && !hasLinkedNodeContext
    && listedSessionTranscriptsQuery.error
    && listedSessionTranscriptsQuery.data === undefined,
  )
  const listedControlledTranscript = activeTranscriptId
    ? (listedSessionTranscripts.find((transcript) => transcript.id === activeTranscriptId) ?? null)
    : null
  const shouldHydrateExactTranscript = Boolean(
    activeSession &&
    activeTranscriptId &&
    (hasLinkedNodeContext || (!listedTranscriptsLoading && !listedControlledTranscript)),
  )
  const exactTranscriptQuery = useSessionTranscript(
    labId,
    activeSession?.id ?? null,
    activeTranscriptId,
    { enabled: shouldHydrateExactTranscript },
  )
  const exactTranscript = exactTranscriptQuery.data ?? null
  const exactTranscriptLoading = exactTranscriptQuery.isLoading
  const exactTranscriptUnavailable = Boolean(
    shouldHydrateExactTranscript
    && exactTranscriptQuery.error
    && exactTranscriptQuery.data === undefined,
  )
  const transcriptsUnavailable = exactTranscriptUnavailable
    || (listedTranscriptsUnavailable && !shouldHydrateExactTranscript)
  const linkedTranscript =
    exactTranscript?.id === activeTranscriptId && exactTranscript?.session_id === activeSession?.id
      ? exactTranscript
      : null
  const allSessionTranscripts = useMemo(
    () => projectAllSessionTranscripts(hasLinkedNodeContext, listedSessionTranscripts, linkedTranscript),
    [hasLinkedNodeContext, linkedTranscript, listedSessionTranscripts],
  )
  const transcriptsLoading = shouldHydrateExactTranscript
    ? exactTranscriptLoading
    : hasLinkedNodeContext ? linkedNodeSessionsLoading : listedTranscriptsLoading
  const openSessionTranscripts = useMemo(
    () => allSessionTranscripts.filter((transcript) => transcript.is_open),
    [allSessionTranscripts],
  )
  const optimisticOpenSessionTranscripts = useMemo(
    () => (activeSession ? (optimisticOpenTranscriptsBySession[activeSession.id] ?? []) : []),
    [activeSession, optimisticOpenTranscriptsBySession],
  )
  const hiddenTranscriptIds = useMemo(
    () => new Set(activeSession ? (hiddenTranscriptIdsBySession[activeSession.id] ?? []) : []),
    [activeSession, hiddenTranscriptIdsBySession],
  )
  const closedSessionTranscripts = useMemo(
    () => projectClosedSessionTranscripts(allSessionTranscripts),
    [allSessionTranscripts],
  )
  const selectedTranscriptId =
    optimisticTranscriptSelection && optimisticTranscriptSelection.sessionId === activeSession?.id
      ? optimisticTranscriptSelection.transcriptId
      : activeTranscriptId
  const visibleOpenSessionTranscripts = useMemo(
    () => projectVisibleOpenSessionTranscripts(
      openSessionTranscripts, optimisticOpenSessionTranscripts, hiddenTranscriptIds,
    ),
    [hiddenTranscriptIds, openSessionTranscripts, optimisticOpenSessionTranscripts],
  )
  const displayedSessionTranscripts = useMemo(
    () => projectDisplayedSessionTranscripts(visibleOpenSessionTranscripts, linkedTranscript),
    [linkedTranscript, visibleOpenSessionTranscripts],
  )
  const contextualSessionTranscriptTabs = useMemo(
    () => projectContextualTranscriptTabs(hasLinkedNodeContext, linkedNodeSession, linkedTranscript),
    [hasLinkedNodeContext, linkedNodeSession, linkedTranscript],
  )
  const sessionTranscriptTabs = hasLinkedNodeContext ? contextualSessionTranscriptTabs : displayedSessionTranscripts
  const defaultTranscript = visibleOpenSessionTranscripts[visibleOpenSessionTranscripts.length - 1] ?? null
  const preserveExplicitTranscriptSelection = Boolean(
    activeTranscriptId && selectedTranscriptId === activeTranscriptId,
  )
  const activeTranscript = useMemo(
    () => resolveActiveTranscript(
      hasLinkedNodeContext, linkedTranscript, selectedTranscriptId,
      displayedSessionTranscripts, preserveExplicitTranscriptSelection, defaultTranscript,
    ),
    [
      defaultTranscript, displayedSessionTranscripts, hasLinkedNodeContext,
      linkedTranscript, preserveExplicitTranscriptSelection, selectedTranscriptId,
    ],
  )
  const activeSessionIsLinked = Boolean(
    activeSessionId && (
      activeTranscript
        ? (
          activeTranscript.can_interact !== undefined
            ? !activeTranscript.can_interact
            : (activeSession?.can_use_session === false || hasLinkedNodeContext)
        )
        : shouldHydrateExactTranscript
          ? true
          : (
            activeSession?.can_use_session !== undefined
              ? !activeSession.can_use_session
              : (!listedActiveSession || hasLinkedNodeContext)
          )
    ),
  )
  const resolvedActiveTranscriptId = activeTranscript?.id ?? null
  const selectedTranscriptTabId = hasLinkedNodeContext ? selectedTranscriptId : resolvedActiveTranscriptId
  const activeCanonicalTranscriptId =
    resolvedActiveTranscriptId && !isOptimisticTranscriptId(resolvedActiveTranscriptId)
      ? resolvedActiveTranscriptId
      : null
  const selectedModelRoute = useMemo(
    () => sessionModelRoutes.find((route) => route.id === transcriptModelRouteId(activeTranscript)) ?? null,
    [activeTranscript, sessionModelRoutes],
  )
  const activeTranscriptModelUnavailable = Boolean(
    activeTranscript &&
    !activeSessionIsLinked &&
    !sessionModelRoutesLoading &&
    !sessionModelRoutesError &&
    selectedModelRoute?.selectable === false,
  )
  const activeRuntime =
    activeTranscript?.active_runtime ??
    (activeCanonicalTranscriptId && activeCanonicalTranscriptId === activeSession?.open_transcript_id
        ? activeSession?.active_runtime
      : null)

  const setActiveTranscriptId = useCallback(
    (transcriptId: string | null) => {
      selectionOrder.invalidate()
      onActiveTranscriptChange(transcriptId)
    },
    [onActiveTranscriptChange, selectionOrder],
  )

  const selectTranscriptForIntent = useCallback((intent: TranscriptSelectionIntent, transcriptId: string) => {
    if (!selectionIsCurrent(intent)) return false
    return intent.apply(() => setActiveTranscriptId(transcriptId))
  }, [selectionIsCurrent, setActiveTranscriptId])

  const hideTranscript = useCallback((sessionId: string, transcriptId: string) => {
    setHiddenTranscriptIdsBySession((current) => {
      const existing = current[sessionId] ?? []
      if (existing.includes(transcriptId)) return current
      return { ...current, [sessionId]: [...existing, transcriptId] }
    })
  }, [])

  const unhideTranscript = useCallback((sessionId: string, transcriptId: string) => {
    setHiddenTranscriptIdsBySession((current) => {
      const existing = current[sessionId]
      if (!existing?.includes(transcriptId)) return current
      const nextItems = existing.filter((item) => item !== transcriptId)
      const next = { ...current }
      if (nextItems.length > 0) {
        next[sessionId] = nextItems
      } else {
        delete next[sessionId]
      }
      return next
    })
  }, [])

  const addOptimisticTranscript = useCallback((sessionId: string, transcript: SessionTranscriptSummary) => {
    setOptimisticOpenTranscriptsBySession((current) => {
      const existing = current[sessionId] ?? []
      const nextItems = sortSessionTranscripts([...existing.filter((item) => item.id !== transcript.id), transcript])
      return { ...current, [sessionId]: nextItems }
    })
  }, [])

  const holdCanonicalTranscriptSelection = useCallback(
    (intent: TranscriptSelectionIntent, transcript: SessionTranscriptSummary) => {
    addOptimisticTranscript(intent.sessionId, transcript)
    if (!selectTranscriptForIntent(intent, transcript.id)) return
    setOptimisticTranscriptSelection({
      sessionId: intent.sessionId,
      transcriptId: transcript.id,
    })
    },
    [addOptimisticTranscript, selectTranscriptForIntent],
  )

  const clearTranscriptSelectionOverride = useCallback((sessionId?: string) => {
    setOptimisticTranscriptSelection((current) => {
      if (!current) return current
      if (sessionId && current.sessionId !== sessionId) return current
      return null
    })
  }, [])

  useEffect(() => {
    if (sessionsUnavailable) return
    if (!activeSession) {
      if (activeSessionId) return
      if (activeTranscriptId !== null) {
        setActiveTranscriptId(null)
      }
      if (optimisticTranscriptSelection !== null) {
        setOptimisticTranscriptSelection(null)
      }
      return
    }
    if (hasLinkedNodeContext) {
      if (linkedNodeSessionsLoading) return
      const selectedAgentExists = Boolean(
        activeTranscriptId &&
        contextualSessionTranscriptTabs.some((transcript) => transcript.id === activeTranscriptId),
      )
      const nextTranscriptId = selectedAgentExists
        ? activeTranscriptId
        : (contextualSessionTranscriptTabs.at(-1)?.id ?? null)
      if (activeTranscriptId !== nextTranscriptId) {
        setActiveTranscriptId(nextTranscriptId)
      }
      return
    }
    if (transcriptsLoading || transcriptsUnavailable) return
    const optimisticSelectionApplies =
      optimisticTranscriptSelection?.sessionId === activeSession.id ? optimisticTranscriptSelection : null
    if (optimisticSelectionApplies) {
      if (optimisticSelectionApplies.transcriptId === null) return
      if (
        visibleOpenSessionTranscripts.some((transcript) => transcript.id === optimisticSelectionApplies.transcriptId)
      ) {
        if (openSessionTranscripts.some((transcript) => transcript.id === optimisticSelectionApplies.transcriptId)) {
          setOptimisticTranscriptSelection(null)
          if (activeTranscriptId !== optimisticSelectionApplies.transcriptId) {
            setActiveTranscriptId(optimisticSelectionApplies.transcriptId)
          }
        }
        return
      }
      setOptimisticTranscriptSelection(null)
      return
    }
    if (
      activeTranscriptId &&
      !allSessionTranscripts.some((transcript) => transcript.id === activeTranscriptId)
    ) {
      return
    }
    const canonicalVisibleTranscriptId = activeTranscriptId
      ? displayedSessionTranscripts.some(
          (transcript) => transcript.id === activeTranscriptId && !hiddenTranscriptIds.has(transcript.id),
      )
        ? activeTranscriptId
        : null
      : null
    const nextCanonicalTranscriptId =
      canonicalVisibleTranscriptId ??
      visibleOpenSessionTranscripts.filter((transcript) => !isOptimisticTranscriptId(transcript.id)).at(-1)?.id ??
      null
    if (activeTranscriptId !== nextCanonicalTranscriptId) {
      setActiveTranscriptId(nextCanonicalTranscriptId)
    }
  }, [
    activeSession,
    activeTranscriptId,
    allSessionTranscripts,
    contextualSessionTranscriptTabs,
    activeSessionId,
    displayedSessionTranscripts,
    hasLinkedNodeContext,
    hiddenTranscriptIds,
    linkedNodeSessionsLoading,
    transcriptsUnavailable,
    openSessionTranscripts,
    optimisticTranscriptSelection,
    setActiveTranscriptId,
    sessionsUnavailable,
    transcriptsLoading,
    visibleOpenSessionTranscripts,
  ])

  useEffect(() => {
    if (!activeSession) return
    if (transcriptsUnavailable) return
    const canonicalOpenIds = new Set(openSessionTranscripts.map((transcript) => transcript.id))
    setHiddenTranscriptIdsBySession((current) => {
      const existing = current[activeSession.id]
      if (!existing?.length) {
        return current
      }
      const nextIds = existing.filter((transcriptId) => canonicalOpenIds.has(transcriptId))
      if (nextIds.length === existing.length) {
        return current
      }
      const next = { ...current }
      if (nextIds.length > 0) {
        next[activeSession.id] = nextIds
      } else {
        delete next[activeSession.id]
      }
      return next
    })
    setOptimisticOpenTranscriptsBySession((current) => {
      const existing = current[activeSession.id]
      if (!existing?.some((transcript) => canonicalOpenIds.has(transcript.id))) {
        return current
      }
      const nextItems = existing.filter((transcript) => !canonicalOpenIds.has(transcript.id))
      const next = { ...current }
      if (nextItems.length > 0) {
        next[activeSession.id] = nextItems
      } else {
        delete next[activeSession.id]
      }
      return next
    })
  }, [activeSession, openSessionTranscripts, transcriptsUnavailable])

  useEffect(() => {
    if (sessionsUnavailable || transcriptsUnavailable) return
    if (!optimisticTranscriptSelection) return
    if (optimisticTranscriptSelection.sessionId !== activeSession?.id) return
    if (
      visibleOpenSessionTranscripts.some((transcript) => transcript.id === optimisticTranscriptSelection.transcriptId)
    ) {
      return
    }
    setOptimisticTranscriptSelection(null)
  }, [
    activeSession?.id,
    optimisticTranscriptSelection,
    sessionsUnavailable,
    transcriptsUnavailable,
    visibleOpenSessionTranscripts,
  ])

  const {
    data: entriesPages,
    liveEntries = [],
    fetchNextPage: fetchOlderEntriesPage,
    hasNextPage: hasOlderEntries,
    isError: sessionEntriesFailed,
    isLoading: sessionEntriesLoading,
    isFetchingNextPage: entriesFetchingOlder,
    refetch: refetchSessionEntries,
    streamCursor: sessionStreamCursor,
  } = useSessionEntriesInfinite(labId, activeSession?.id ?? null, activeCanonicalTranscriptId)
  const agentHistoryLoading = Boolean(
    selectedTranscriptTabId && (transcriptsLoading || sessionEntriesLoading),
  )
  const entries = useMemo(
    () => [...liveEntries, ...(entriesPages ? [...entriesPages.pages].reverse().flatMap((page) => page.entries) : [])],
    [entriesPages, liveEntries],
  )
  const { data: sessionQueue } = useSessionQueue(labId, activeSession?.id ?? null, activeCanonicalTranscriptId)
  const normalizedEntries = useMemo(() => normalizeSessionEntries(entries), [entries])
  const committedStreamIds = useMemo(() => committedAssistantStreamIds(normalizedEntries), [normalizedEntries])

  const { armSessionRunNavigation } = useSessionSignals({
    activeSessionId: activeSession?.id ?? null,
    entries: normalizedEntries,
    beginSessionRunNavigation,
  })

  const armRunNavigation = useCallback(
    (sessionId: string) => {
      armSessionRunNavigation(sessionId, maxSessionEntrySeq(normalizedEntries))
    },
    [armSessionRunNavigation, normalizedEntries],
  )

  const {
    addPendingUserMessage,
    appendStreamingSessionText,
    assistantActivitySettled,
    clearLocalTranscriptState,
    clearStreamingSessionText,
    combinedSessionOutputs,
    commitStreamingSessionText,
    markAssistantActivityStarted,
    movePendingUserMessage,
    reconcileAssistantActivity,
    removePendingUserMessage,
  } = useSessionTranscriptOutputState({
    activeRuntime,
    committedStreamIds,
    normalizedEntries,
    queue: sessionQueue,
    resolvedActiveTranscriptId,
  })

  const { activeSessionNotice, dismissSessionNotice, showSessionNotice } = useSessionPanelNotice({
    activeSessionId: activeSession?.id ?? null,
    activeTranscriptId: resolvedActiveTranscriptId,
    entries: normalizedEntries,
  })

  const sessionStreamHandlers = useMemo(() => ({
    onConnected: () => {
      if (!activeCanonicalTranscriptId) return
      clearStreamingSessionText(activeCanonicalTranscriptId)
    },
    onAssistantTextDelta: (payload: AssistantTextDeltaEvent) => {
      if (!activeCanonicalTranscriptId) return
      appendStreamingSessionText(activeCanonicalTranscriptId, payload)
    },
    onAssistantTextReset: () => {
      if (!activeCanonicalTranscriptId) return
      markAssistantActivityStarted(activeCanonicalTranscriptId)
      clearStreamingSessionText(activeCanonicalTranscriptId)
    },
    onAssistantTextCommit: (payload: AssistantTextCommitEvent) => {
      if (!activeCanonicalTranscriptId) return
      commitStreamingSessionText(activeCanonicalTranscriptId, payload.stream_id, activeRuntime?.turn_id ?? null)
    },
    onCompactionNotice: () => {
      if (!activeSession || !activeCanonicalTranscriptId) return
      showSessionNotice(activeSession.id, activeCanonicalTranscriptId, 'Context compacted.')
    },
    onDeleted: (deletedTranscriptId: string) => {
      if (!activeSession) return
      hideTranscript(activeSession.id, deletedTranscriptId)
      clearLocalTranscriptState(deletedTranscriptId)
      clearAttachmentsForScope?.(activeSession.id, deletedTranscriptId)
      if (resolvedActiveTranscriptId === deletedTranscriptId) {
        const remainingVisibleTranscripts = visibleOpenSessionTranscripts.filter(
          (transcript) => transcript.id !== deletedTranscriptId,
        )
        const nextTranscriptId = remainingVisibleTranscripts.at(-1)?.id ?? null
        if (nextTranscriptId && isOptimisticTranscriptId(nextTranscriptId)) {
          setOptimisticTranscriptSelection({
            sessionId: activeSession.id,
            transcriptId: nextTranscriptId,
          })
        } else {
          clearTranscriptSelectionOverride(activeSession.id)
          setActiveTranscriptId(nextTranscriptId)
        }
      }
      queryClient.invalidateQueries({
        queryKey: sessionKeys.sessions(labId),
      })
      queryClient.invalidateQueries({
        queryKey: sessionKeys.transcripts(labId, activeSession.id),
      })
    },
    onResyncRequired: async () => {
      if (!activeSession || !activeCanonicalTranscriptId) return
      clearStreamingSessionText(activeCanonicalTranscriptId)
      await Promise.all([
        refreshSessionEntrySnapshot(queryClient, labId, activeSession.id, activeCanonicalTranscriptId),
        queryClient.invalidateQueries({
          queryKey: sessionKeys.sessions(labId),
        }),
        queryClient.invalidateQueries({
          queryKey: sessionKeys.transcripts(labId, activeSession.id),
        }),
        queryClient.invalidateQueries({
          queryKey: sessionKeys.queue(labId, activeSession.id, activeCanonicalTranscriptId),
        }),
      ])
    },
    onCleared: (payload: { open_transcript_id?: string | null }) => {
      if (!activeSession || !activeCanonicalTranscriptId) return
      const nextTranscriptId = payload.open_transcript_id
      hideTranscript(activeSession.id, activeCanonicalTranscriptId)
      clearLocalTranscriptState(activeCanonicalTranscriptId)
      clearAttachmentsForScope?.(activeSession.id, activeCanonicalTranscriptId)
      if (nextTranscriptId && optimisticOpenSessionTranscripts.length === 0) {
        if (!activeTranscript) return
        const optimisticTranscript = createOptimisticTranscriptSummary(
          activeSession.id,
          nextTranscriptId,
          nextTranscriptOrdinal(allSessionTranscripts, optimisticOpenSessionTranscripts),
          activeTranscript.model_route_id,
          activeTranscript.approval_mode,
        )
        addOptimisticTranscript(activeSession.id, optimisticTranscript)
        setOptimisticTranscriptSelection({
          sessionId: activeSession.id,
          transcriptId: nextTranscriptId,
        })
      } else if (nextTranscriptId) {
        setOptimisticTranscriptSelection({
          sessionId: activeSession.id,
          transcriptId: optimisticOpenSessionTranscripts.at(-1)?.id ?? nextTranscriptId,
        })
      }
      queryClient.invalidateQueries({
        queryKey: sessionKeys.sessions(labId),
      })
      queryClient.invalidateQueries({
        queryKey: sessionKeys.transcripts(labId, activeSession.id),
      })
      queryClient.invalidateQueries({
        queryKey: sessionKeys.queue(labId, activeSession.id, activeCanonicalTranscriptId),
      })
    },
    onSessionUpdate: (_session: SessionSummary, transcript: SessionTranscriptSummary) => {
      if (!activeCanonicalTranscriptId) return
      reconcileAssistantActivity(activeCanonicalTranscriptId, transcript.active_runtime)
      if (
        sessionHasActiveExecution({
          status: transcript.status,
          active_runtime: transcript.active_runtime,
        })
      )
        return
      clearStreamingSessionText(activeCanonicalTranscriptId)
    },
  }), [
    activeCanonicalTranscriptId,
    activeRuntime?.turn_id,
    activeSession,
    activeTranscript,
    addOptimisticTranscript,
    allSessionTranscripts,
    appendStreamingSessionText,
    clearAttachmentsForScope,
    clearLocalTranscriptState,
    clearStreamingSessionText,
    clearTranscriptSelectionOverride,
    commitStreamingSessionText,
    hideTranscript,
    labId,
    markAssistantActivityStarted,
    optimisticOpenSessionTranscripts,
    queryClient,
    reconcileAssistantActivity,
    resolvedActiveTranscriptId,
    setActiveTranscriptId,
    setOptimisticTranscriptSelection,
    showSessionNotice,
    visibleOpenSessionTranscripts,
  ])

  useSessionStream(labId, activeSession?.id ?? null, activeCanonicalTranscriptId, sessionStreamCursor, sessionStreamHandlers)

  const pendingSessionQuestion = useMemo(() => activeRuntimeQuestion(activeRuntime), [activeRuntime])
  const pendingSessionPermission = useMemo(() => activeRuntimePermission(activeRuntime), [activeRuntime])
  const pendingSessionContext = useMemo(() => activeRuntimePendingContext(activeRuntime), [activeRuntime])

  const activeSessionIsRunning = sessionHasActiveExecution(
    activeTranscript ? { status: activeTranscript.status, active_runtime: activeRuntime } : null,
  )
  const activeRuntimeHasToolWork = (activeRuntime?.active_tool_call_count ?? 0) > 0
  const sessionActivityIsRunning = activeSessionIsRunning && (!assistantActivitySettled || activeRuntimeHasToolWork)
  const resumeCommandOptions = useMemo<CommandOption[]>(
    () =>
      closedSessionTranscripts
      .filter((transcript) => transcript.id !== resolvedActiveTranscriptId)
      .map((transcript) => {
        const projected = projectAgentLabel(transcript)
        return {
          value: transcript.id,
          label: projected.label,
          description: projected.isCustomTitle ? (projected.preview ?? '') : '',
        }
      }),
    [closedSessionTranscripts, resolvedActiveTranscriptId],
  )

  const ensureSession = useCallback(async (): Promise<SessionSummary> => {
    if (activeSession) return activeSession
    throw new Error('Create or select a session first.')
  }, [activeSession])

  const inheritedModelSelection = useCallback(
    (transcript: SessionTranscriptSummary | null) => {
      const modelRouteId = transcriptModelRouteId(transcript)
      if (!transcript || !modelRouteId) return {}
      // Lab experiment routes are intentionally absent from the shared picker.
      const sharedRoute = sessionModelRoutes.find((route) => route.id === modelRouteId)
      if (sharedRoute?.selectable === false) return {}
      return { modelRouteId, thinking: transcript.thinking ?? undefined }
    },
    [sessionModelRoutes],
  )

  const ensureTranscript = useCallback(
    async (
      session: SessionSummary,
      createTranscriptIdempotencyKey: string = crypto.randomUUID(),
      intent: TranscriptSelectionIntent = beginSelectionIntent(session.id),
    ): Promise<SessionTranscriptSummary> => {
      if (
        activeSession?.id === session.id &&
        activeCanonicalTranscriptId &&
        activeTranscript?.id === activeCanonicalTranscriptId &&
        activeTranscript.is_open
      ) {
        return activeTranscript
      }
      if (session.open_transcript_id && !hiddenTranscriptIds.has(session.open_transcript_id)) {
        const openTranscript = openSessionTranscripts.find((transcript) => transcript.id === session.open_transcript_id)
        if (openTranscript) {
          selectTranscriptForIntent(intent, openTranscript.id)
          return openTranscript
        }
      }
      const fallbackTranscript =
        activeSession?.id === session.id
          ? (openSessionTranscripts.filter((transcript) => !hiddenTranscriptIds.has(transcript.id)).at(-1) ?? null)
          : null
      if (fallbackTranscript) {
        selectTranscriptForIntent(intent, fallbackTranscript.id)
        return fallbackTranscript
      }
      const sourceTranscript = allSessionTranscripts.at(-1) ?? null
      const created = await createSessionTranscript.mutateAsync({
        labId,
        sessionId: session.id,
        idempotencyKey: createTranscriptIdempotencyKey,
        ...(sourceTranscript
          ? {
              ...inheritedModelSelection(sourceTranscript),
              approvalMode: sourceTranscript.approval_mode,
            }
          : {}),
      })
      holdCanonicalTranscriptSelection(intent, created)
      return created
    },
    [
      activeCanonicalTranscriptId,
      activeSession?.id,
      activeTranscript,
      allSessionTranscripts,
      beginSelectionIntent,
      hiddenTranscriptIds,
      holdCanonicalTranscriptSelection,
      createSessionTranscript,
      labId,
      openSessionTranscripts,
      inheritedModelSelection,
      selectTranscriptForIntent,
    ],
  )

  const handleCreateSession = useCallback(() => {
    onRequestCreateSession?.()
  }, [onRequestCreateSession])

  const newAgentSourceTranscript = useMemo(() => {
    if (transcriptsLoading || !activeSession) return null
    if (activeCanonicalTranscriptId) {
      const activeTranscript = allSessionTranscripts.find((transcript) => transcript.id === activeCanonicalTranscriptId)
      if (activeTranscript) return activeTranscript
    }
    return sortSessionTranscripts(allSessionTranscripts).at(-1) ?? null
  }, [activeCanonicalTranscriptId, activeSession, allSessionTranscripts, transcriptsLoading])
  const canCreateAgent = Boolean(
    activeSession &&
    !activeSessionIsLinked &&
    !transcriptsLoading &&
    !transcriptsUnavailable &&
    !sessionModelRoutesLoading &&
    !sessionModelRoutesError &&
    effectiveDefaultModelRouteId &&
    !createSessionTranscript.isPending,
  )

  const prepareModelSettings = useCallback(async (): Promise<boolean> => {
    if (!modelSettingsTeamId) return false
    if (selectedModelSettingsTeamId === modelSettingsTeamId) return true
    try {
      await selectModelSettingsTeam.mutateAsync(modelSettingsTeamId)
      return true
    } catch (error) {
      if (activeSession) {
        showSessionNotice(
          activeSession.id,
          activeCanonicalTranscriptId,
          formatApiErrorMessage(error, 'Could not open Model settings.'),
          'error',
        )
      }
      return false
    }
  }, [
    activeCanonicalTranscriptId,
    activeSession,
    modelSettingsTeamId,
    selectModelSettingsTeam,
    selectedModelSettingsTeamId,
    showSessionNotice,
  ])

  const handleCreateAgent = useCallback(async () => {
    if (!activeSession || !canCreateAgent) return
    const session = activeSession
    const intent = beginSelectionIntent(session.id)
    const sourceTranscript = newAgentSourceTranscript
    dismissSessionNotice()
    try {
      const created = await createSessionTranscript.mutateAsync({
        labId,
        sessionId: session.id,
        idempotencyKey: crypto.randomUUID(),
        ...(sourceTranscript
          ? {
              ...inheritedModelSelection(sourceTranscript),
              approvalMode: sourceTranscript.approval_mode,
            }
          : {}),
      })
      holdCanonicalTranscriptSelection(intent, created)
    } catch (error) {
      showSessionNotice(
        session.id,
        activeCanonicalTranscriptId,
        formatApiErrorMessage(error, 'Failed to create agent.'),
        'error',
      )
    }
  }, [
    activeCanonicalTranscriptId,
    activeSession,
    beginSelectionIntent,
    canCreateAgent,
    createSessionTranscript,
    dismissSessionNotice,
    holdCanonicalTranscriptSelection,
    labId,
    newAgentSourceTranscript,
    inheritedModelSelection,
    showSessionNotice,
  ])

  const {
    approvalModeChangesRef,
    memoryChangesRef,
    handleApprovalModeChange,
    roleCommandOptions,
    handleSelectAgentRole,
    memoryCommandOptions,
    handleToggleMemoryNamespace,
  } = useSessionAgentPolicyControls({
    labId,
    activeSession,
    activeSessionId,
    activeSessionIsLinked,
    activeTranscript,
    activeCanonicalTranscriptId,
    labMemoryNamespaces,
    ensureSession,
    ensureTranscript,
    setSessionTranscriptApprovalMode,
    setSessionTranscriptMemoryNamespaces,
    showSessionNotice,
  })

  const {
    handleResumeAgent,
    handleCloseAgent,
    handleClearActiveTranscript,
  } = useSessionTranscriptLifecycle({
    labId,
    activeSession,
    activeSessionIsLinked,
    activeTranscript,
    activeCanonicalTranscriptId,
    resolvedActiveTranscriptId,
    openSessionTranscripts,
    visibleOpenSessionTranscripts,
    approvalModeChangesRef,
    selectionOrder,
    beginSelectionIntent,
    selectionIsCurrent,
    setActiveTranscriptId,
    setOptimisticTranscriptSelection,
    clearTranscriptSelectionOverride,
    holdCanonicalTranscriptSelection,
    hideTranscript,
    unhideTranscript,
    clearLocalTranscriptState,
    clearAttachmentsForScope,
    showSessionNotice,
    resumeSessionTranscript,
    closeSessionTranscript,
    clearSessionMutation,
  })

  const sessionCommandSelectors = useMemo(
    () => [
      {
        commandName: 'resume',
        options: resumeCommandOptions,
        onSelect: handleResumeAgent,
      },
      {
        commandName: 'role',
        options: roleCommandOptions,
        onSelect: handleSelectAgentRole,
      },
      {
        commandName: 'memory',
        options: memoryCommandOptions,
        closeOnSelect: false,
        onSelect: handleToggleMemoryNamespace,
      },
    ],
    [
      handleResumeAgent,
      resumeCommandOptions,
      handleSelectAgentRole,
      roleCommandOptions,
      memoryCommandOptions,
      handleToggleMemoryNamespace,
    ],
  )

  const resolveRetryTranscript = useCallback(
    async (
      session: SessionSummary,
      sourceTranscript: SessionTranscriptSummary,
      approvalMode: SessionTranscriptSummary['approval_mode'],
      intent: TranscriptSelectionIntent,
    ): Promise<SessionTranscriptSummary> => {
      // A send retry belongs to the Agent that accepted the user's composer
      // state. Never commandeer another open Agent merely because it is newest,
      // and never relax an inherited approval restriction on replacement.
      const approvalRank: Record<SessionTranscriptSummary['approval_mode'], number> = {
        ask: 0,
        edits: 1,
        skip: 2,
      }
      const effectiveRetryMode =
        sourceTranscript.effective_approval_mode
        && approvalRank[sourceTranscript.effective_approval_mode] < approvalRank[approvalMode]
          ? sourceTranscript.effective_approval_mode
          : approvalMode
      const created = await createSessionTranscript.mutateAsync({
        labId,
        sessionId: session.id,
        idempotencyKey: crypto.randomUUID(),
        ...inheritedModelSelection(sourceTranscript),
        approvalMode: effectiveRetryMode,
      })
      holdCanonicalTranscriptSelection(intent, created)
      return created
    },
    [createSessionTranscript, holdCanonicalTranscriptSelection, labId, inheritedModelSelection],
  )

  const handleSubmit = useCallback(
    async (directive: string, approvalMode: 'ask' | 'edits' | 'skip', attachments: Attachment[]) => {
      if (activeSessionIsLinked) return
      const intent = beginSelectionIntent(activeSessionId ?? '')
      let session: SessionSummary
      let transcript: SessionTranscriptSummary
      try {
        session = await ensureSession()
        dismissSessionNotice()
        transcript = await ensureTranscript(session, crypto.randomUUID(), intent)
        const pendingApprovalModeChange = approvalModeChangesRef.current.get(transcript.id)
        await Promise.all([pendingApprovalModeChange, memoryChangesRef.current.get(transcript.id)])
      } catch (error) {
        if (activeSessionId) {
          showSessionNotice(
            activeSessionId,
            activeCanonicalTranscriptId,
            formatApiErrorMessage(error, 'Could not prepare agent for message.'),
            'error',
          )
        }
        throw error
      }
      let transcriptId = transcript.id
      clearStreamingSessionText(transcriptId)
      const idempotencyKey = crypto.randomUUID()
      const pendingUserMessageId = addPendingUserMessage(
        transcriptId, idempotencyKey, directive, attachments,
      )
      try {
        if (selectionIsCurrent(intent)) {
          intent.apply(() => armRunNavigation(session.id))
        }
        await postSessionMessage.mutateAsync({
          labId,
          sessionId: session.id,
          transcriptId,
          idempotencyKey,
          content: directive,
          attachments,
        })
        clearAttachmentsForScope?.(session.id, transcriptId)
      } catch (error) {
        if (isAmbiguousMutationOutcome(error)) {
          clearAttachmentsForScope?.(session.id, transcriptId)
          return
        }
        if (isClosedTranscriptConflict(error)) {
          try {
            transcript = await resolveRetryTranscript(session, transcript, approvalMode, intent)
            const retryTranscriptId = transcript.id
            movePendingUserMessage(transcriptId, retryTranscriptId, pendingUserMessageId)
            transcriptId = retryTranscriptId
            if (selectionIsCurrent(intent)) {
              intent.apply(() => armRunNavigation(session.id))
            }
            await postSessionMessage.mutateAsync({
              labId,
              sessionId: session.id,
              transcriptId,
              idempotencyKey,
              content: directive,
              attachments,
            })
            clearAttachmentsForScope?.(session.id, transcriptId)
            return
          } catch (retryError) {
            if (isAmbiguousMutationOutcome(retryError)) {
              clearAttachmentsForScope?.(session.id, transcriptId)
              return
            }
            removePendingUserMessage(transcriptId, pendingUserMessageId)
            showSessionNotice(
              session.id,
              transcriptId,
              formatApiErrorMessage(retryError, 'Could not send message.'),
              'error',
            )
            throw retryError
          }
        }
        removePendingUserMessage(transcriptId, pendingUserMessageId)
        showSessionNotice(
          session.id,
          transcriptId,
          formatApiErrorMessage(error, 'Could not send message.'),
          'error',
        )
        throw error
      }
    },
    [
      activeCanonicalTranscriptId,
      armRunNavigation,
      activeSessionId,
      activeSessionIsLinked,
      addPendingUserMessage,
      approvalModeChangesRef,
      beginSelectionIntent,
      clearAttachmentsForScope,
      clearStreamingSessionText,
      dismissSessionNotice,
      ensureTranscript,
      ensureSession,
      labId,
      memoryChangesRef,
      movePendingUserMessage,
      postSessionMessage,
      removePendingUserMessage,
      resolveRetryTranscript,
      selectionIsCurrent,
      showSessionNotice,
    ],
  )

  const {
    handleSessionQuestionResponse,
    handleSessionPermissionApprove,
    handleSessionPermissionReject,
  } = useSessionPanelPendingActions({
    labId,
    activeSession,
    activeSessionIsLinked,
    activeCanonicalTranscriptId,
    pendingSessionQuestion,
    pendingSessionPermission,
    armRunNavigation,
    showSessionNotice,
    respondToSessionUserInput,
    respondToSessionPermission,
  })

  const applyTranscriptModelChange = useCallback(
    async (modelRouteId: string | null, targetTranscript?: SessionTranscriptSummary | null, thinking?: RouteThinking) => {
      if (activeSessionIsLinked) return
      const transcript = targetTranscript ?? activeTranscript
      const route = modelRouteId
        ? (sessionModelRoutes.find((candidate) => candidate.id === modelRouteId) ?? null)
        : null
      if (modelRouteId && !route?.selectable) {
        if (activeSession && transcript) {
          showSessionNotice(
            activeSession.id,
            transcript.id,
            route?.unavailable_reason?.detail ||
              route?.unavailable_reason?.short_label ||
              'This agent model is unavailable.',
            'error',
          )
        }
        return
      }
      await changeTranscriptModel({
        labId,
        session: activeSession,
        transcript,
        modelRouteId,
        thinking,
        mutation: patchSessionTranscriptModel,
        onError: (transcriptId, message) => {
          if (!activeSession) return
          showSessionNotice(activeSession.id, transcriptId, message, 'error')
        },
      })
    },
    [
      activeSession,
      activeSessionIsLinked,
      activeTranscript,
      labId,
      patchSessionTranscriptModel,
      sessionModelRoutes,
      showSessionNotice,
    ],
  )

  const handleExecuteCommand = useSessionCommandExecution({
    activeSession,
    activeSessionIsLinked,
    activeTranscript,
    activeCanonicalTranscriptId,
    applyTranscriptModelChange,
    ensureSession,
    ensureTranscript,
    handleClearActiveTranscript,
    handleCreateAgent,
    labId,
    renameSessionTranscript,
    sessionModelRoutes,
    showSessionNotice,
  })

  const handleDismissSubagent = useCallback(
    (transcriptId: string) => {
      if (!activeSession) return
      const target = allSessionTranscripts.find((transcript) => transcript.id === transcriptId)
      const parentId = target?.parent_agent_id
      const parentInSession = parentId
        ? (visibleOpenSessionTranscripts.find((transcript) => transcript.id === parentId)?.id ?? null)
        : null
      const fallbackRootId =
        visibleOpenSessionTranscripts
          .filter((transcript) => transcript.id !== transcriptId && !transcript.parent_agent_id)
          .at(-1)?.id ?? null
      clearTranscriptSelectionOverride(activeSession.id)
      setActiveTranscriptId(parentInSession ?? fallbackRootId)
    },
    [
      activeSession,
      allSessionTranscripts,
      clearTranscriptSelectionOverride,
      setActiveTranscriptId,
      visibleOpenSessionTranscripts,
    ],
  )

  const handleSelectTranscript = useCallback(
    (transcriptId: string) => {
    if (!activeSession) return
    if (isOptimisticTranscriptId(transcriptId)) {
      selectionOrder.invalidate()
      setOptimisticTranscriptSelection({
        sessionId: activeSession.id,
        transcriptId,
      })
      return
    }
    clearTranscriptSelectionOverride(activeSession.id)
    setActiveTranscriptId(transcriptId)
    },
    [activeSession, clearTranscriptSelectionOverride, selectionOrder, setActiveTranscriptId],
  )

  const handleInputFocus = useSessionPanelFocus(panelRef, activeSession?.id, resolvedActiveTranscriptId)

  useInitialSessionDirective({
    labId,
    initialDirective,
    onInitialDirectiveConsumed,
    activeSession,
    activeTranscriptId: activeCanonicalTranscriptId,
    activeSessionIsLinked,
    transcriptsLoading,
    modelRoutesReady:
      !sessionModelRoutesLoading &&
      !sessionModelRoutesError &&
      !sessionModelRoutesRefetching &&
      Boolean(effectiveDefaultModelRouteId),
    modelRoutesUpdatedAt: sessionModelRoutesUpdatedAt,
    ensureTranscript,
    clearStreamingSessionText,
    armRunNavigation,
    postMessage: postSessionMessage.mutateAsync,
    dismissSessionNotice,
    showSessionNotice,
  })

  const stopActiveSession = useStopActiveSession({
    labId, sessionId: activeSession?.id ?? null, transcriptId: activeCanonicalTranscriptId,
    disabled: activeSessionIsLinked, stop: stopSessionTranscript.mutateAsync, clearStreamingSessionText,
    showSessionNotice,
  })

  return {
    activeSession,
    activeSessionIsLinked,
    activeTranscript,
    activeSessionNotice,
    activeSessionIsRunning,
    activeTranscriptModelUnavailable,
    activeTranscriptModelUnavailableReason: selectedModelRoute?.unavailable_reason ?? null,
    sessionActivityIsRunning,
    applyTranscriptModelChange,
    combinedSessionOutputs,
    closeSessionTranscriptPending: closeSessionTranscript.isPending,
    canCreateAgent,
    canManageModelConnections,
    modelSettingsAccessReady,
    modelSettingsAccessLoading,
    modelSettingsAccessUnavailable,
    modelSettingsAccessRefetching,
    refetchModelSettingsAccess,
    effectiveDefaultModelRouteId,
    prepareModelSettings,
    prepareModelSettingsPending: selectModelSettingsTeam.isPending,
    createSessionTranscriptPending: createSessionTranscript.isPending,
    dismissSessionNotice,
    handleCloseAgent,
    handleDismissSubagent,
    handleApprovalModeChange,
    handleCreateAgent,
    handleCreateSession,
    handleExecuteCommand,
    handleInputFocus,
    handleSelectTranscript,
    hasOlderSessionEntries: Boolean(hasOlderEntries),
    handleSessionPermissionApprove,
    handleSessionPermissionReject,
    handleSessionQuestionResponse,
    handleSubmit,
    panelRef,
    pendingSessionPermission,
    pendingSessionQuestion,
    pendingSessionContext,
    sessionEntriesFetchingOlder: entriesFetchingOlder,
    sessionEntriesFailed: Boolean(sessionEntriesFailed),
    agentHistoryLoading,
    refetchSessionEntries,
    refetchSessions,
    refetchSessionTranscripts: exactTranscriptUnavailable
      ? exactTranscriptQuery.refetch
      : listedSessionTranscriptsQuery.refetch,
    refetchSessionModelRoutes,
    fetchOlderSessionEntries: fetchOlderEntriesPage,
    sessionModelRoutes,
    unroutedModels,
    hasSessionModelRoutesSnapshot,
    sessionModelRoutesError,
    sessionModelRoutesLoading,
    sessionModelRoutesRefetching,
    sessionsUnavailable,
    transcriptsLoading,
    transcriptsUnavailable,
    sessionCommandSelectors,
    sessionTranscripts: sessionTranscriptTabs,
    selectedTranscriptTabId,
    sessionsLoading: sessionsLoading || Boolean(activeSession && transcriptsLoading),
    setActiveTranscriptId,
    stopActiveSession,
  }
}
