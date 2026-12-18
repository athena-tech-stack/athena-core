import { useEffect, useRef } from 'react'

import type { PostSessionMessageRequest, SessionMessageReceipt } from '@/api/sessionTranscriptRequests'
import type { SessionSummary, SessionTranscriptSummary } from '@/types'
import { formatApiErrorMessage } from '@/api/client'

interface InitialDirectiveAttempt {
  directive: string
  sessionId: string
  modelRoutesUpdatedAt: number | null
  transcriptIdSnapshot: string | null
  createTranscriptIdempotencyKey: string
  postMessageIdempotencyKey: string
  inFlight: boolean
}

interface UseInitialSessionDirectiveOptions {
  labId: string
  initialDirective?: string
  onInitialDirectiveConsumed?: () => void
  activeSession: SessionSummary | null
  activeTranscriptId: string | null
  activeSessionIsLinked: boolean
  transcriptsLoading: boolean
  modelRoutesReady: boolean
  modelRoutesUpdatedAt: number | null
  ensureTranscript: (
    session: SessionSummary,
    createTranscriptIdempotencyKey: string,
  ) => Promise<SessionTranscriptSummary>
  clearStreamingSessionText: (transcriptId: string) => void
  armRunNavigation: (sessionId: string) => void
  postMessage: (request: PostSessionMessageRequest) => Promise<SessionMessageReceipt>
  dismissSessionNotice: () => void
  showSessionNotice: (
    sessionId: string,
    transcriptId: string | null,
    content: string,
    tone?: 'info' | 'error',
  ) => void
}

export function useInitialSessionDirective({
  labId,
  initialDirective,
  onInitialDirectiveConsumed,
  activeSession,
  activeTranscriptId,
  activeSessionIsLinked,
  transcriptsLoading,
  modelRoutesReady,
  modelRoutesUpdatedAt,
  ensureTranscript,
  clearStreamingSessionText,
  armRunNavigation,
  postMessage,
  dismissSessionNotice,
  showSessionNotice,
}: UseInitialSessionDirectiveOptions) {
  const consumedDirectiveRef = useRef<string | null>(null)
  const attemptRef = useRef<InitialDirectiveAttempt | null>(null)

  useEffect(() => {
    if (!initialDirective || consumedDirectiveRef.current === initialDirective) return
    if (activeSessionIsLinked) {
      consumedDirectiveRef.current = initialDirective
      onInitialDirectiveConsumed?.()
      return
    }
    if (!activeSession || transcriptsLoading) return

    const priorAttempt = attemptRef.current
    const priorAttemptMatchesIntent = Boolean(
      priorAttempt && priorAttempt.directive === initialDirective && priorAttempt.sessionId === activeSession.id,
    )
    if (!modelRoutesReady) {
      if (priorAttemptMatchesIntent && priorAttempt && !priorAttempt.inFlight) {
        priorAttempt.modelRoutesUpdatedAt = null
      }
      return
    }

    let attempt = priorAttemptMatchesIntent && priorAttempt ? priorAttempt : null
    if (!attempt) {
      attempt = {
        directive: initialDirective,
        sessionId: activeSession.id,
        modelRoutesUpdatedAt: null,
        transcriptIdSnapshot: null,
        createTranscriptIdempotencyKey: crypto.randomUUID(),
        postMessageIdempotencyKey: crypto.randomUUID(),
        inFlight: false,
      }
      attemptRef.current = attempt
    }
    if (
      attempt.inFlight ||
      (attempt.modelRoutesUpdatedAt === modelRoutesUpdatedAt && attempt.transcriptIdSnapshot === activeTranscriptId)
    ) {
      return
    }

    attempt.modelRoutesUpdatedAt = modelRoutesUpdatedAt
    attempt.transcriptIdSnapshot = activeTranscriptId
    attempt.inFlight = true
    const session = activeSession
    dismissSessionNotice()
    void (async () => {
      let transcriptId = activeTranscriptId
      try {
        transcriptId = (await ensureTranscript(session, attempt.createTranscriptIdempotencyKey)).id
        clearStreamingSessionText(transcriptId)
        armRunNavigation(session.id)
        await postMessage({
          labId,
          sessionId: session.id,
          transcriptId,
          idempotencyKey: attempt.postMessageIdempotencyKey,
          content: initialDirective,
        })
        consumedDirectiveRef.current = initialDirective
        onInitialDirectiveConsumed?.()
      } catch (error) {
        showSessionNotice(
          session.id,
          transcriptId,
          formatApiErrorMessage(error, 'Could not send message.'),
          'error',
        )
      } finally {
        if (attemptRef.current === attempt) {
          attempt.inFlight = false
        }
      }
    })()
  }, [
    activeSession,
    activeSessionIsLinked,
    activeTranscriptId,
    armRunNavigation,
    clearStreamingSessionText,
    dismissSessionNotice,
    ensureTranscript,
    initialDirective,
    labId,
    modelRoutesReady,
    modelRoutesUpdatedAt,
    onInitialDirectiveConsumed,
    postMessage,
    showSessionNotice,
    transcriptsLoading,
  ])
}
