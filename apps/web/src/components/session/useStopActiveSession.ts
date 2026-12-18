import { useCallback } from 'react'

import type { StopSessionTranscriptRequest } from '@/api/sessionTranscriptRequests'
import { formatApiErrorMessage } from '@/api/client'

interface UseStopActiveSessionOptions {
  labId: string
  sessionId: string | null
  transcriptId: string | null
  disabled: boolean
  stop: (request: StopSessionTranscriptRequest) => Promise<unknown>
  clearStreamingSessionText: (transcriptId: string) => void
  showSessionNotice: (
    sessionId: string,
    transcriptId: string,
    content: string,
    tone: 'error',
  ) => void
}

export function useStopActiveSession({
  labId,
  sessionId,
  transcriptId,
  disabled,
  stop,
  clearStreamingSessionText,
  showSessionNotice,
}: UseStopActiveSessionOptions) {
  return useCallback(() => {
    if (!sessionId || disabled || !transcriptId) return
    void stop({
      labId,
      sessionId,
      transcriptId,
      idempotencyKey: crypto.randomUUID(),
    }).then(() => {
      clearStreamingSessionText(transcriptId)
    }).catch((error) => {
      showSessionNotice(
        sessionId,
        transcriptId,
        formatApiErrorMessage(error, 'Could not stop agent.'),
        'error',
      )
    })
  }, [
    clearStreamingSessionText,
    disabled,
    labId,
    sessionId,
    showSessionNotice,
    stop,
    transcriptId,
  ])
}
