import type { QueryClient } from '@tanstack/react-query'

import { isAmbiguousMutationOutcome } from './client'
import { refreshSessionEntrySnapshot } from './sessionEntryCache'
import { sessionKeys } from './sessionKeys'
import type { SessionMutationStateResponse, SessionSummary, SessionTranscriptSummary } from '@/types'

export function upsertSessionSummary(current: SessionSummary[] | undefined, session: SessionSummary): SessionSummary[] {
  const existing = current ?? []
  if (!existing.some((item) => item.id === session.id)) return [...existing, session]
  return existing.map((item) => (item.id === session.id ? session : item))
}

export function upsertSessionTranscript(
  current: SessionTranscriptSummary[] | undefined,
  transcript: SessionTranscriptSummary,
): SessionTranscriptSummary[] {
  const existing = current ?? []
  const exists = existing.some((item) => item.id === transcript.id)
  const next = exists
    ? existing.map((item) => (item.id === transcript.id ? transcript : item))
    : [...existing, transcript]
  return next.sort((left, right) => {
    const ordinalDiff = left.ordinal - right.ordinal
    if (ordinalDiff !== 0) return ordinalDiff
    const createdDiff = Date.parse(left.created_at) - Date.parse(right.created_at)
    if (createdDiff !== 0) return createdDiff
    return left.id.localeCompare(right.id)
  })
}

export function closeSessionTranscriptLocally(
  current: SessionTranscriptSummary[] | undefined,
  transcriptId: string,
): SessionTranscriptSummary[] | undefined {
  if (!current?.some((item) => item.id === transcriptId)) return current
  const endedAt = new Date().toISOString()
  return current.map((item) =>
    item.id === transcriptId
      ? {
          ...item,
          is_open: false,
          status: 'idle',
          pending_directive_count: 0,
          active_runtime: null,
          ended_at: item.ended_at ?? endedAt,
        }
      : item,
  )
}

export function applySessionMutationState(
  queryClient: QueryClient,
  labId: string,
  result: SessionMutationStateResponse,
) {
  queryClient.setQueryData<SessionSummary[]>(sessionKeys.sessions(labId), (current) =>
    upsertSessionSummary(current, result.session),
  )
  queryClient.setQueryData<SessionTranscriptSummary[]>(sessionKeys.transcripts(labId, result.session.id), (current) =>
    upsertSessionTranscript(current, result.transcript),
  )
}

interface SessionMutationIdentity {
  labId: string
  sessionId: string
  transcriptId: string
}

export async function replayAmbiguousMutationOnce<TVariables, TResult>(
  mutation: (variables: TVariables) => Promise<TResult>,
  variables: TVariables,
): Promise<TResult> {
  try {
    return await mutation(variables)
  } catch (error) {
    if (!isAmbiguousMutationOutcome(error)) throw error
    try {
      return await mutation(variables)
    } catch (replayError) {
      // A rejected replay may never reach the operation's idempotency record.
      // Only a successful replay resolves the original uncertain outcome.
      throw isAmbiguousMutationOutcome(replayError) ? replayError : error
    }
  }
}

export function refreshSessionMutationState(queryClient: QueryClient, variables: SessionMutationIdentity) {
  void queryClient
    .invalidateQueries({
      queryKey: sessionKeys.sessions(variables.labId),
      exact: true,
    })
    .catch(() => {})
  void queryClient
    .invalidateQueries({
      queryKey: sessionKeys.transcripts(variables.labId, variables.sessionId),
    })
    .catch(() => {})
  void queryClient
    .invalidateQueries({
      queryKey: sessionKeys.queue(variables.labId, variables.sessionId, variables.transcriptId),
    })
    .catch(() => {})
  void refreshSessionEntrySnapshot(queryClient, variables.labId, variables.sessionId, variables.transcriptId).catch(
    () => {},
  )
}
