import { useCallback, useEffect, useRef, useState } from 'react'
import { useQueryClient } from '@tanstack/react-query'

import { appendLiveSessionEntry, clearSessionEntryCaches, refreshSessionEntrySnapshot } from '@/api/sessionEntryCache'
import { sessionStream } from '@/api/sessionAdapter'
import { sessionKeys } from '@/api/sessionKeys'
import { useGrpcStream } from '@/hooks/useGrpcStream'
import { AgentService } from '@/api/generated/proto/athena/session/v1/session_service_pb'
import type { SessionStreamPayload, WatchAgentResponse } from '@/api/generated/proto/athena/session/v1/stream_pb'

import type {
  SessionClearResult,
  SessionEntry,
  SessionQueueSummary,
  SessionSummary,
  SessionTranscriptSummary,
} from '@/types'

export interface AssistantTextDeltaEvent {
  directive_id: string | null
  stream_id: string
  delta: string
}

export interface AssistantTextCommitEvent {
  directive_id: string | null
  stream_id: string
  entry: SessionEntry
}

export interface AssistantTextResetEvent {
  directive_id: string
}

function parseSessionStreamPayload(data: SessionStreamPayload): ReturnType<typeof sessionStream> | null {
  try { return sessionStream(data) } catch { return null }
}

function updateListedSession(
  current: SessionSummary[] | undefined,
  session: SessionSummary,
): SessionSummary[] | undefined {
  if (!current) return current
  const next = [...current]
  const index = next.findIndex((item) => item.id === session.id)
  if (index < 0) return current
  const prev = next[index]
  next[index] = session.can_use_session === undefined && prev.can_use_session !== undefined
    ? { ...session, can_use_session: prev.can_use_session }
    : session
  return next
}

function updateListedSessionTranscript(
  current: SessionTranscriptSummary[] | undefined,
  transcript: SessionTranscriptSummary,
): SessionTranscriptSummary[] | undefined {
  if (!current) return current
  const next = [...current]
  const index = next.findIndex((item) => item.id === transcript.id)
  if (index < 0) return current
  const prev = next[index]
  next[index] = transcript.can_interact === undefined && prev.can_interact !== undefined
    ? {
        ...transcript,
        can_interact: prev.can_interact,
        delegated_requests: prev.delegated_requests,
        children: prev.children,
      }
    : transcript
  return next.sort((left, right) => {
    const ordinalDiff = left.ordinal - right.ordinal
    if (ordinalDiff !== 0) return ordinalDiff
    const createdDiff = Date.parse(left.created_at) - Date.parse(right.created_at)
    if (createdDiff !== 0) return createdDiff
    return left.id.localeCompare(right.id)
  })
}

export function useSessionStream(
  labId: string,
  sessionId: string | null,
  transcriptId: string | null,
  snapshotCursor: string | null,
  options?: {
    onCleared?: (payload: SessionClearResult) => void
    onConnected?: () => void
    onDeleted?: (transcriptId: string) => void
    onEntry?: (entry: SessionEntry) => void
    onAssistantTextDelta?: (payload: AssistantTextDeltaEvent) => void
    onAssistantTextReset?: (payload: AssistantTextResetEvent) => void
    onAssistantTextCommit?: (payload: AssistantTextCommitEvent) => void
    onCompactionNotice?: () => void
    onResyncRequired?: () => void | Promise<void>
    onSessionUpdate?: (session: SessionSummary, transcript: SessionTranscriptSummary) => void
  },
) {
  const queryClient = useQueryClient()
  const replayCursorsRef = useRef<Record<string, string>>({})
  // Stream fanout replays durable transport records before sending its
  // connection acknowledgement. Ephemeral transcript output must only be
  // accepted after that acknowledgement, otherwise it would reappear after a
  // refresh or reconnect.
  const acceptsEphemeralEventsRef = useRef(false)
  // If a model response started before the connection acknowledgement, do not
  // resume it from a suffix of post-connect deltas. Its complete committed
  // entry will arrive through the live commit or the refreshed Agent snapshot.
  const replayedAssistantStreamIdsRef = useRef<Set<string>>(new Set())
  // A replayed clear is a wake for canonical lifecycle state, never a reason
  // to repeat the original navigation and cache side effects.
  const replayedClearScopesRef = useRef<Set<string>>(new Set())
  const replayCursorKey = sessionId && transcriptId ? `${sessionId}:${transcriptId}` : null
  const activeReplayCursorKeyRef = useRef(replayCursorKey)
  const reconnectStreamRef = useRef<(() => void) | null>(null)
  const [resyncBlockedScopeKey, setResyncBlockedScopeKey] = useState<string | null>(null)
  activeReplayCursorKeyRef.current = replayCursorKey

  useEffect(() => {
    setResyncBlockedScopeKey(null)
    return () => {
      if (activeReplayCursorKeyRef.current === replayCursorKey) {
        activeReplayCursorKeyRef.current = null
      }
    }
  }, [replayCursorKey])

  const getReplayCursor = useCallback(
    (capturedScopeKey?: string) => {
      const cursorKey = capturedScopeKey ?? replayCursorKey
      if (!cursorKey) return null
      return replayCursorsRef.current[cursorKey] ?? (cursorKey === replayCursorKey ? snapshotCursor : null)
    },
    [replayCursorKey, snapshotCursor],
  )

  const reconcileSnapshotOrReconnect = useCallback(
    (eventScopeKey: string) => {
      if (!sessionId || !transcriptId) return
      void refreshSessionEntrySnapshot(queryClient, labId, sessionId, transcriptId).catch(() => {
        if (activeReplayCursorKeyRef.current === eventScopeKey) {
          reconnectStreamRef.current?.()
        }
      })
    },
    [labId, queryClient, sessionId, transcriptId],
  )

  const handleEvent = useCallback(
    (event: WatchAgentResponse, capturedScopeKey?: string) => {
      if (!sessionId || !transcriptId) return
      const eventScopeKey = capturedScopeKey ?? replayCursorKey
      if (!eventScopeKey) return
      if (!event.event) return
      const parsed = parseSessionStreamPayload(event.event)
      if (!parsed) {
        if (eventScopeKey === replayCursorKey) reconcileSnapshotOrReconnect(eventScopeKey)
        return
      }
      const streamEventId = event.resumeToken.trim()

      if (parsed.type === 'deleted') {
        delete replayCursorsRef.current[eventScopeKey]
      } else if (streamEventId) {
        replayCursorsRef.current[eventScopeKey] = streamEventId
      }

      if (eventScopeKey !== replayCursorKey) return

      if (parsed.type === 'connected') {
        acceptsEphemeralEventsRef.current = true
        // Durable records are replayed before this acknowledgement. Reconcile
        // against one fresh signed ListAgentItems snapshot without blanking the
        // currently rendered snapshot or post-connect live occurrences. A
        // failed refresh restarts the stream handshake so reconciliation is
        // retried after the provider query's normal retry policy is exhausted.
        reconcileSnapshotOrReconnect(eventScopeKey)
        if (replayedClearScopesRef.current.delete(eventScopeKey)) {
          for (const queryKey of [
            sessionKeys.sessions(labId),
            sessionKeys.session(labId, sessionId),
            sessionKeys.transcripts(labId, sessionId),
            sessionKeys.transcript(labId, sessionId, transcriptId),
            sessionKeys.queue(labId, sessionId, transcriptId),
          ]) {
            void queryClient.invalidateQueries({ queryKey, exact: true })
          }
        }
        options?.onConnected?.()
      }

      if (parsed.type === 'deleted') {
        options?.onDeleted?.(parsed.transcript_id)
      }

      if (parsed.type === 'resync_required') {
        setResyncBlockedScopeKey(eventScopeKey)
        const releaseResyncBlock = () => {
          setResyncBlockedScopeKey((current) => (current === eventScopeKey ? null : current))
        }
        let reconciliation: void | Promise<void>
        try {
          reconciliation = options?.onResyncRequired?.()
        } catch {
          releaseResyncBlock()
          return
        }
        void Promise.resolve(reconciliation).then(releaseResyncBlock, releaseResyncBlock)
      }

      if (parsed.type === 'session') {
        const session = parsed.session
        // The transcript stream is authorized for one exact Session and Agent;
        // its state payload carries no default-collection membership fact.
        // Keep exact resources live, but only update collection entries that
        // were already admitted by the corresponding list endpoint.
        // Delayed stream frames cannot overturn absence confirmed by an exact read.
        queryClient.setQueryData<SessionSummary | null>(sessionKeys.session(labId, session.id), (current) => {
          if (current === null) return null
          return session.can_use_session === undefined && current?.can_use_session !== undefined
            ? { ...session, can_use_session: current.can_use_session }
            : session
        })
        queryClient.setQueryData<SessionSummary[]>(sessionKeys.sessions(labId), (current) =>
          updateListedSession(current, session),
        )
        const transcriptKey = sessionKeys.transcript(labId, session.id, parsed.transcript.id)
        const previous = queryClient.getQueryData<SessionTranscriptSummary>(transcriptKey)
        queryClient.setQueryData<SessionTranscriptSummary>(
          transcriptKey,
          (current) => (
            parsed.transcript.can_interact === undefined && current?.can_interact !== undefined
              ? {
                  ...parsed.transcript,
                  can_interact: current.can_interact,
                  delegated_requests: current.delegated_requests,
                  children: current.children,
                }
              : parsed.transcript
          ),
        )
        queryClient.setQueryData<SessionTranscriptSummary[]>(sessionKeys.transcripts(labId, session.id), (current) =>
          updateListedSessionTranscript(current, parsed.transcript),
        )
        // Resolving a request or stopping a turn can change previously delivered items.
        const previousRequest = previous?.active_runtime?.active_pending_request?.request_id
        const requestChanged = previousRequest && previousRequest !== parsed.transcript.active_runtime?.active_pending_request?.request_id
        const settled = previous && previous.status !== parsed.transcript.status
          && (previous.status === 'waiting' || parsed.transcript.status === 'idle')
        if (acceptsEphemeralEventsRef.current && (requestChanged || settled)) {
          reconcileSnapshotOrReconnect(eventScopeKey)
        }
        // Broadcast frames omit owner-only prompts. Refresh the caller's
        // projection even when a child changed while its root was idle.
        if (parsed.transcript.can_interact === undefined) {
          void queryClient.invalidateQueries({ queryKey: sessionKeys.transcripts(labId, session.id), exact: true })
          void queryClient.invalidateQueries({ queryKey: sessionKeys.transcript(labId, session.id, transcriptId), exact: true })
        }
        // Claim and completion transitions publish a session snapshot, not a
        // directive event. Refresh the durable queue on either signal so a row
        // disappears as soon as the backend owns it.
        queryClient.invalidateQueries({
          queryKey: sessionKeys.queue(labId, sessionId, transcriptId),
          exact: true,
        })
        options?.onSessionUpdate?.(session, parsed.transcript)
      }

      if (parsed.type === 'entry') {
        try {
          const entry = parsed.entry
          if (entry.transcript_id !== transcriptId) throw new Error('Agent stream scope mismatch')
          // Keep committed replay in the live overlay until the signed
          // history refresh succeeds; both paths use the same decoder.
          appendLiveSessionEntry(queryClient, labId, sessionId, transcriptId, entry)
          if (acceptsEphemeralEventsRef.current) options?.onEntry?.(entry)
        } catch {
          reconcileSnapshotOrReconnect(eventScopeKey)
        }
      }

      if (parsed.type === 'directive') {
        queryClient.invalidateQueries({
          queryKey: sessionKeys.queue(labId, sessionId, transcriptId),
          exact: true,
        })
      }

      if (parsed.type === 'assistant_text_delta') {
        if (!acceptsEphemeralEventsRef.current) {
          replayedAssistantStreamIdsRef.current.add(parsed.stream_id)
        } else if (!replayedAssistantStreamIdsRef.current.has(parsed.stream_id)) {
          options?.onAssistantTextDelta?.({
            directive_id: parsed.directive_id,
            stream_id: parsed.stream_id,
            delta: parsed.delta,
          })
        }
      }

      if (parsed.type === 'assistant_text_reset' && acceptsEphemeralEventsRef.current) {
        options?.onAssistantTextReset?.({ directive_id: parsed.directive_id })
      }

      if (parsed.type === 'assistant_text_commit' && acceptsEphemeralEventsRef.current) {
        try {
          const entry = parsed.entry
          if (entry.transcript_id !== transcriptId || entry.kind !== 'assistant_text') {
            throw new Error('Assistant commit does not match the Agent stream')
          }
          appendLiveSessionEntry(queryClient, labId, sessionId, transcriptId, entry)
          options?.onAssistantTextCommit?.({
            directive_id: parsed.directive_id,
            stream_id: parsed.stream_id,
            entry,
          })
        } catch {
          reconcileSnapshotOrReconnect(eventScopeKey)
        }
      }

      if (parsed.type === 'compaction_notice' && acceptsEphemeralEventsRef.current) {
        options?.onCompactionNotice?.()
      }

      if (parsed.type === 'cleared' && !acceptsEphemeralEventsRef.current) {
        replayedClearScopesRef.current.add(eventScopeKey)
      }

      if (parsed.type === 'cleared' && acceptsEphemeralEventsRef.current) {
        clearSessionEntryCaches(queryClient, labId, sessionId, transcriptId)
        queryClient.setQueryData<SessionQueueSummary | undefined>(
          sessionKeys.queue(labId, sessionId, transcriptId),
          (current) =>
            current
              ? {
                  ...current,
                  pending_count: 0,
                  manual_pending_count: 0,
                  auto_pending_count: 0,
                  groups: [],
                }
              : current,
        )
        options?.onCleared?.(parsed.cleared)
      }
    },
    [labId, options, queryClient, reconcileSnapshotOrReconnect, replayCursorKey, sessionId, transcriptId],
  )

  const { reconnect } = useGrpcStream({
    method: AgentService.method.watchAgent,
    scopeKey: replayCursorKey,
    request: (scope) => ({ agentId: transcriptId!, resumeToken: getReplayCursor(scope) ?? undefined }),
    enabled:
      !!sessionId &&
      !!transcriptId &&
      !!snapshotCursor &&
      resyncBlockedScopeKey !== replayCursorKey,
    onOpen: (capturedScopeKey) => {
      if ((capturedScopeKey ?? replayCursorKey) !== replayCursorKey) return
      acceptsEphemeralEventsRef.current = false
      replayedAssistantStreamIdsRef.current.clear()
    },
    onMessage: handleEvent,
  })

  useEffect(() => {
    reconnectStreamRef.current = reconnect
    return () => {
      if (reconnectStreamRef.current === reconnect) {
        reconnectStreamRef.current = null
      }
    }
  }, [reconnect])
}
