import { apiFailure } from '@/api/client'
import type { RouteThinking, SessionSummary, SessionTranscriptSummary } from '@/types'
import { isOptimisticTranscriptId } from './sessionPanelProjections'

type TranscriptModelMutation = {
  mutateAsync: (input: {
    labId: string
    sessionId: string
    transcriptId: string
    idempotencyKey: string
    modelRouteId: string
    thinking?: RouteThinking
  }) => Promise<unknown>
}

export async function changeTranscriptModel(input: {
  labId: string
  session: SessionSummary | null
  transcript: SessionTranscriptSummary | null
  modelRouteId: string | null
  thinking?: RouteThinking
  mutation: TranscriptModelMutation
  onError: (transcriptId: string, message: string) => void
}) {
  const { labId, session, transcript, modelRouteId, mutation, onError } = input
  if (
    !session
    || !transcript
    || !modelRouteId
    || isOptimisticTranscriptId(transcript.id)
  ) return
  if (transcript.model_route_id === modelRouteId && JSON.stringify(input.thinking) === JSON.stringify(transcript.thinking)) return
  try {
    await mutation.mutateAsync({
      labId,
      sessionId: session.id,
      transcriptId: transcript.id,
      idempotencyKey: crypto.randomUUID(),
      modelRouteId,
      ...(input.thinking ? { thinking: input.thinking } : {}),
    })
  } catch (error) {
    onError(
      transcript.id,
      apiFailure(error)?.message ?? 'Failed to update agent model.',
    )
  }
}
