import { useCallback, useEffect, useMemo, useRef, useState } from 'react'

import type {
  SessionActiveRuntimeSummary,
  SessionEntry,
  SessionQueueSummary,
} from '@/types'
import type { Attachment } from '@/types/attachments'
import {
  applyActiveRuntimeToolStates,
  removeStreamingSessionText,
  sessionEntriesToOutputs,
  sessionEntryMatchesPendingUserMessage,
  sessionStreamingTextToOutputs,
  upsertStreamingSessionText,
  type LocalPendingUserMessage,
  type StreamingSessionText,
} from './sessionPanelProjections'
import type { AssistantTextDeltaEvent } from './useSessionStream'

interface UseSessionTranscriptOutputStateOptions {
  activeRuntime: SessionActiveRuntimeSummary | null | undefined
  committedStreamIds: Set<string>
  normalizedEntries: SessionEntry[]
  queue: SessionQueueSummary | undefined
  resolvedActiveTranscriptId: string | null
}

interface SettledAssistantActivity {
  /** null means the commit arrived before an authoritative turn projection. */
  turnId: string | null
}

function queuedUserMessageReceiptIds(queue: SessionQueueSummary | undefined): Set<string> {
  const receiptIds = new Set<string>()
  for (const group of queue?.groups ?? []) {
    if (group.delivery_mode !== 'manual' || group.kind !== 'user_message') continue
    for (const directive of group.directives) {
      if (
        directive.delivery_mode === 'manual'
        && directive.kind === 'user_message'
        && directive.directive_id
      ) {
        receiptIds.add(directive.directive_id)
      }
    }
  }
  return receiptIds
}

/**
 * Owns browser-only transcript output state. Canonical entries still come from
 * the API; these records only bridge optimistic sends and streaming events.
 */
export function useSessionTranscriptOutputState({
  activeRuntime,
  committedStreamIds,
  normalizedEntries,
  queue,
  resolvedActiveTranscriptId,
}: UseSessionTranscriptOutputStateOptions) {
  const [pendingUserMessagesByTranscript, setPendingUserMessagesByTranscript] = useState<
    Record<string, LocalPendingUserMessage[]>
  >({})
  const [streamingSessionTextByTranscript, setStreamingSessionTextByTranscript] = useState<
    Record<string, StreamingSessionText[]>
  >({})
  const [settledAssistantActivityByTranscript, setSettledAssistantActivityByTranscript] = useState<
    Record<string, SettledAssistantActivity>
  >({})
  const localOutputOrdinalRef = useRef(0)

  const nextLocalOutputId = useCallback((prefix: string) => {
    localOutputOrdinalRef.current += 1
    return `${prefix}:${localOutputOrdinalRef.current}`
  }, [])

  const addPendingUserMessage = useCallback(
    (transcriptId: string, idempotencyKey: string, content: string, attachments: Attachment[]) => {
      const localId = nextLocalOutputId('user')
      setPendingUserMessagesByTranscript((current) => ({
        ...current,
        [transcriptId]: [
          ...(current[transcriptId] ?? []),
          { local_id: localId, idempotency_key: idempotencyKey, content, attachments },
        ],
      }))
      return localId
    },
    [nextLocalOutputId],
  )

  const removePendingUserMessage = useCallback((transcriptId: string, localId: string) => {
    setPendingUserMessagesByTranscript((current) => {
      const existing = current[transcriptId]
      if (!existing) return current
      const nextItems = existing.filter((message) => message.local_id !== localId)
      if (nextItems.length === existing.length) return current
      const next = { ...current }
      if (nextItems.length > 0) {
        next[transcriptId] = nextItems
      } else {
        delete next[transcriptId]
      }
      return next
    })
  }, [])

  useEffect(() => {
    if (!resolvedActiveTranscriptId) return
    setPendingUserMessagesByTranscript((current) => {
      const existing = current[resolvedActiveTranscriptId]
      if (!existing?.length) return current
      const remaining = existing.filter((message) => (
        !normalizedEntries.some((entry) => sessionEntryMatchesPendingUserMessage(entry, message))
      ))
      if (remaining.length === existing.length) return current
      return { ...current, [resolvedActiveTranscriptId]: remaining }
    })
  }, [normalizedEntries, resolvedActiveTranscriptId, pendingUserMessagesByTranscript])

  const movePendingUserMessage = useCallback((fromTranscriptId: string, toTranscriptId: string, localId: string) => {
    if (fromTranscriptId === toTranscriptId) return
    setPendingUserMessagesByTranscript((current) => {
      const fromItems = current[fromTranscriptId]
      if (!fromItems) return current
      const message = fromItems.find((item) => item.local_id === localId)
      if (!message) return current
      const nextFromItems = fromItems.filter((item) => item.local_id !== localId)
      const next = { ...current }
      if (nextFromItems.length > 0) {
        next[fromTranscriptId] = nextFromItems
      } else {
        delete next[fromTranscriptId]
      }
      next[toTranscriptId] = [...(next[toTranscriptId] ?? []), message]
      return next
    })
  }, [])

  const clearStreamingSessionText = useCallback((transcriptId: string) => {
    setStreamingSessionTextByTranscript((current) => {
      if (!(transcriptId in current)) return current
      const next = { ...current }
      delete next[transcriptId]
      return next
    })
  }, [])

  const clearLocalTranscriptState = useCallback((transcriptId: string) => {
    clearStreamingSessionText(transcriptId)
    setPendingUserMessagesByTranscript((current) => {
      if (!(transcriptId in current)) return current
      const next = { ...current }
      delete next[transcriptId]
      return next
    })
    setSettledAssistantActivityByTranscript((current) => {
      if (!(transcriptId in current)) return current
      const next = { ...current }
      delete next[transcriptId]
      return next
    })
  }, [clearStreamingSessionText])

  const markAssistantActivityStarted = useCallback((transcriptId: string) => {
    setSettledAssistantActivityByTranscript((current) => {
      if (!(transcriptId in current)) return current
      const next = { ...current }
      delete next[transcriptId]
      return next
    })
  }, [])

  const appendStreamingSessionText = useCallback(
    (transcriptId: string, payload: AssistantTextDeltaEvent) => {
      markAssistantActivityStarted(transcriptId)
      setStreamingSessionTextByTranscript((current) => ({
        ...current,
        [transcriptId]: upsertStreamingSessionText(current[transcriptId], payload),
      }))
    },
    [markAssistantActivityStarted],
  )

  const commitStreamingSessionText = useCallback((
    transcriptId: string,
    streamId: string,
    turnId: string | null,
  ) => {
    setStreamingSessionTextByTranscript((current) => {
      const nextItems = removeStreamingSessionText(current[transcriptId], streamId)
      if (nextItems === current[transcriptId]) return current
      if (!nextItems) {
        const next = { ...current }
        delete next[transcriptId]
        return next
      }
      return { ...current, [transcriptId]: nextItems }
    })
    setSettledAssistantActivityByTranscript((current) => ({
      ...current,
      [transcriptId]: { turnId },
    }))
  }, [])

  const reconcileAssistantActivity = useCallback((
    transcriptId: string,
    runtime: SessionActiveRuntimeSummary | null | undefined,
  ) => {
    setSettledAssistantActivityByTranscript((current) => {
      const settled = current[transcriptId]
      if (!settled) return current
      if (settled.turnId !== null && settled.turnId === runtime?.turn_id) return current
      const next = { ...current }
      delete next[transcriptId]
      return next
    })
  }, [])

  useEffect(() => {
    if (!resolvedActiveTranscriptId || committedStreamIds.size === 0) return
    setStreamingSessionTextByTranscript((current) => {
      const currentItems = current[resolvedActiveTranscriptId]
      if (!currentItems) return current
      const nextItems = currentItems.filter((item) => !committedStreamIds.has(item.stream_id))
      if (nextItems.length === currentItems.length) return current
      const next = { ...current }
      if (nextItems.length > 0) {
        next[resolvedActiveTranscriptId] = nextItems
      } else {
        delete next[resolvedActiveTranscriptId]
      }
      return next
    })
  }, [committedStreamIds, resolvedActiveTranscriptId])

  const sessionOutputs = useMemo(() => sessionEntriesToOutputs(normalizedEntries), [normalizedEntries])
  const runtimeDecoratedSessionOutputs = useMemo(
    () => applyActiveRuntimeToolStates(sessionOutputs, activeRuntime),
    [activeRuntime, sessionOutputs],
  )
  const queuedReceiptIds = useMemo(() => queuedUserMessageReceiptIds(queue), [queue])
  const decoratedSessionOutputs = useMemo(
    () => runtimeDecoratedSessionOutputs.map((output) => {
      const receiptId = output.metadata?.receipt_id
      if (
        output.type !== 'text'
        || output.metadata?.role !== 'user'
        || typeof receiptId !== 'string'
        || !queuedReceiptIds.has(receiptId)
      ) {
        return output
      }
      return {
        ...output,
        metadata: {
          ...output.metadata,
          delivery_state: 'queued' as const,
        },
      }
    }),
    [queuedReceiptIds, runtimeDecoratedSessionOutputs],
  )
  const pendingUserOutputs = useMemo(() => {
    if (!resolvedActiveTranscriptId) return []
    const canonicalizedMessages = pendingUserMessagesByTranscript[resolvedActiveTranscriptId] ?? []
    const visibleMessages = canonicalizedMessages.filter((message) => (
      !normalizedEntries.some((entry) => sessionEntryMatchesPendingUserMessage(entry, message))
    ))
    return visibleMessages.map((message) => ({
      type: 'text' as const,
      content: message.content,
      metadata: {
        role: 'user',
        local_id: message.local_id,
        pending: true,
        attachments: message.attachments,
      },
    }))
  }, [normalizedEntries, pendingUserMessagesByTranscript, resolvedActiveTranscriptId])
  const streamingSessionOutputs = useMemo(
    () => sessionStreamingTextToOutputs(
      resolvedActiveTranscriptId
        ? streamingSessionTextByTranscript[resolvedActiveTranscriptId]
        : undefined,
      committedStreamIds,
    ),
    [committedStreamIds, resolvedActiveTranscriptId, streamingSessionTextByTranscript],
  )
  const combinedSessionOutputs = useMemo(
    () => [
      ...decoratedSessionOutputs,
      ...pendingUserOutputs,
      ...streamingSessionOutputs,
    ],
    [
      decoratedSessionOutputs,
      pendingUserOutputs,
      streamingSessionOutputs,
    ],
  )
  const settledAssistantActivity = resolvedActiveTranscriptId
    ? settledAssistantActivityByTranscript[resolvedActiveTranscriptId]
    : undefined
  const assistantActivitySettled = Boolean(
    settledAssistantActivity
    && (
      settledAssistantActivity.turnId === null
      || settledAssistantActivity.turnId === activeRuntime?.turn_id
    ),
  )

  return {
    addPendingUserMessage,
    appendStreamingSessionText,
    clearLocalTranscriptState,
    clearStreamingSessionText,
    combinedSessionOutputs,
    commitStreamingSessionText,
    assistantActivitySettled,
    markAssistantActivityStarted,
    movePendingUserMessage,
    reconcileAssistantActivity,
    removePendingUserMessage,
  }
}
