import { useCallback, useRef } from 'react'

import type { SessionSummary, SessionTranscriptSummary } from '@/types'
import { formatApiErrorMessage } from '@/api/client'

type Source = NonNullable<SessionTranscriptSummary['delegated_requests']>[number]

interface UseSessionPanelPendingActionsArgs {
  labId: string
  activeSession: SessionSummary | null
  activeSessionIsLinked: boolean
  activeCanonicalTranscriptId: string | null
  pendingSessionQuestion: { request_id: string } | null
  pendingSessionPermission: { request_id: string } | null
  armRunNavigation: (sessionId: string) => void
  showSessionNotice: (sessionId: string, transcriptId: string, message: string, tone?: 'info' | 'error') => void
  respondToSessionUserInput: {
    isPending: boolean
    mutateAsync: (args: {
      labId: string
      sessionId: string
      transcriptId: string
      requestId: string
      idempotencyKey: string
      answers: Record<string, string | string[]>
    }) => Promise<unknown>
  }
  respondToSessionPermission: {
    isPending: boolean
    mutateAsync: (args: {
      labId: string
      sessionId: string
      transcriptId: string
      requestId: string
      idempotencyKey: string
      approved: boolean
    }) => Promise<unknown>
  }
}

export function useSessionPanelPendingActions({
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
}: UseSessionPanelPendingActionsArgs) {
  const pendingRequestIdempotencyKeysRef = useRef<Map<string, string>>(new Map())

  const stablePendingRequestIdempotencyKey = useCallback((cacheKey: string) => {
    const existing = pendingRequestIdempotencyKeysRef.current.get(cacheKey)
    if (existing) return existing
    const created = crypto.randomUUID()
    pendingRequestIdempotencyKeysRef.current.set(cacheKey, created)
    return created
  }, [])

  const handleSessionQuestionResponse = useCallback(
    async (answers: Record<string, string | string[]>, source?: Source) => {
      const question = source ? source.pending.question : pendingSessionQuestion
      if (
        !activeSession
        || activeSessionIsLinked
        || !question
        || !activeCanonicalTranscriptId
        || respondToSessionUserInput.isPending
      ) {
        return
      }
      const requestId = question.request_id
      const transcriptId = source?.agentId ?? activeCanonicalTranscriptId
      const cacheKey = `${transcriptId}:question:${requestId}`
      const idempotencyKey = stablePendingRequestIdempotencyKey(cacheKey)
      armRunNavigation(activeSession.id)
      try {
        await respondToSessionUserInput.mutateAsync({
          labId,
          sessionId: source?.sessionId ?? activeSession.id,
          transcriptId,
          requestId,
          idempotencyKey,
          answers,
        })
        pendingRequestIdempotencyKeysRef.current.delete(cacheKey)
      } catch (error) {
        showSessionNotice(
          activeSession.id,
          activeCanonicalTranscriptId,
          formatApiErrorMessage(error, 'Failed to submit answer.'),
          'error',
        )
      }
    },
    [
      activeSession,
      activeSessionIsLinked,
      activeCanonicalTranscriptId,
      armRunNavigation,
      labId,
      pendingSessionQuestion,
      respondToSessionUserInput,
      showSessionNotice,
      stablePendingRequestIdempotencyKey,
    ],
  )

  const respondToPermission = useCallback(async (approved: boolean, source?: Source) => {
    const permission = source ? source.pending.permission : pendingSessionPermission
    if (
      !activeSession
      || activeSessionIsLinked
      || !permission
      || !activeCanonicalTranscriptId
      || respondToSessionPermission.isPending
    ) {
      return
    }
    const requestId = permission.request_id
    const transcriptId = source?.agentId ?? activeCanonicalTranscriptId
    const cacheKey = `${transcriptId}:permission:${requestId}`
    const idempotencyKey = stablePendingRequestIdempotencyKey(cacheKey)
    if (approved) armRunNavigation(activeSession.id)
    try {
      await respondToSessionPermission.mutateAsync({
        labId,
        sessionId: source?.sessionId ?? activeSession.id,
        transcriptId,
        requestId,
        idempotencyKey,
        approved,
      })
      pendingRequestIdempotencyKeysRef.current.delete(cacheKey)
    } catch (error) {
      showSessionNotice(
        activeSession.id,
        activeCanonicalTranscriptId,
        formatApiErrorMessage(error, approved ? 'Failed to approve permission request.' : 'Failed to reject permission request.'),
        'error',
      )
    }
  }, [
    activeSession,
    activeSessionIsLinked,
    activeCanonicalTranscriptId,
    armRunNavigation,
    labId,
    pendingSessionPermission,
    respondToSessionPermission,
    showSessionNotice,
    stablePendingRequestIdempotencyKey,
  ])

  const handleSessionPermissionApprove = useCallback((source?: Source) =>
    respondToPermission(true, source), [respondToPermission])
  const handleSessionPermissionReject = useCallback((source?: Source) =>
    respondToPermission(false, source), [respondToPermission])

  return {
    handleSessionQuestionResponse,
    handleSessionPermissionApprove,
    handleSessionPermissionReject,
  }
}
