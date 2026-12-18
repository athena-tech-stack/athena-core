import { useCallback, useMemo } from 'react'
import { useSession, useSessions } from '@/api/hooks'

/** Resolve an exact Session without making collection visibility its authority. */
export function useSessionSelection(labId: string, sessionId: string | null) {
  const sessionsQuery = useSessions(labId)
  const sessions = useMemo(() => sessionsQuery.data ?? [], [sessionsQuery.data])
  const listedSession = sessions.find((session) => session.id === sessionId) ?? null
  const needsExact = Boolean(sessionId && !listedSession)
  const exactQuery = useSession(labId, sessionId, { enabled: needsExact })
  const exactSession = exactQuery.data?.id === sessionId ? exactQuery.data : null
  // An exact read can settle after a stale collection response.
  const session = exactQuery.data === null ? null : listedSession ?? exactSession
  const hasSessionsSnapshot = sessionsQuery.data !== undefined
  const listUnavailable = Boolean(sessionsQuery.error) && !hasSessionsSnapshot
  const exactUnavailable = needsExact
    && Boolean(exactQuery.error)
    && exactQuery.data === undefined
  const retry = useCallback(() => Promise.all([
    ...(listUnavailable ? [sessionsQuery.refetch()] : []),
    ...(exactUnavailable ? [exactQuery.refetch()] : []),
  ]), [exactQuery, exactUnavailable, listUnavailable, sessionsQuery])

  return {
    sessionsQuery,
    sessions,
    hasSessionsSnapshot,
    listUnavailable,
    listedSession,
    session,
    loading: needsExact
      ? exactQuery.isLoading && exactQuery.data === undefined
      : sessionsQuery.isLoading && !hasSessionsSnapshot,
    unavailable: exactUnavailable || (listUnavailable && !needsExact),
    retry,
  }
}
