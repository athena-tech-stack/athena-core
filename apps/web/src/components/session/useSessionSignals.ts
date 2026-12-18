import { useCallback, useEffect, useState } from 'react'

import type { SessionEntry } from '@/types'

const RUN_NAVIGATION_TTL_MS = 2 * 60 * 1000

type PendingRunNavigation =
  | {
    kind: 'session'
    sessionId: string
    minEntrySeq: number
    armedAt: number
    completeNavigation?: (runId: string) => void
  }

export function maxSessionEntrySeq(entries: SessionEntry[]): number {
  return entries.reduce((maxSeq, entry) => Math.max(maxSeq, entry.seq), 0)
}

interface UseSessionSignalsOptions {
  activeSessionId: string | null
  entries: SessionEntry[]
  beginSessionRunNavigation?: (sessionId: string) => (runId: string) => void
}

export function useSessionSignals({
  activeSessionId,
  entries,
  beginSessionRunNavigation,
}: UseSessionSignalsOptions) {
  const [pendingRunNavigation, setPendingRunNavigation] = useState<PendingRunNavigation | null>(null)

  const armSessionRunNavigation = useCallback((sessionId: string, minEntrySeq: number) => {
    setPendingRunNavigation({
      kind: 'session',
      sessionId,
      minEntrySeq,
      armedAt: Date.now(),
      completeNavigation: beginSessionRunNavigation?.(sessionId),
    })
  }, [beginSessionRunNavigation])

  useEffect(() => {
    if (!pendingRunNavigation) return
    const timeoutId = window.setTimeout(() => {
      setPendingRunNavigation((current) => (
        current?.armedAt === pendingRunNavigation.armedAt ? null : current
      ))
    }, RUN_NAVIGATION_TTL_MS)
    return () => window.clearTimeout(timeoutId)
  }, [pendingRunNavigation])

  useEffect(() => {
    if (!pendingRunNavigation) return
    if (!activeSessionId || pendingRunNavigation.sessionId !== activeSessionId) {
      setPendingRunNavigation(null)
    }
  }, [activeSessionId, pendingRunNavigation])

  useEffect(() => {
    if (!pendingRunNavigation || pendingRunNavigation.kind !== 'session') return
    if (!activeSessionId || pendingRunNavigation.sessionId !== activeSessionId) return

    const runTarget = entries
      .filter((entry) => entry.seq > pendingRunNavigation.minEntrySeq)
      .flatMap((entry) => entry.signals)
      .find((signal) => signal.kind === 'run_target')
    if (runTarget) {
      setPendingRunNavigation(null)
      pendingRunNavigation.completeNavigation?.(runTarget.run_id)
    }
  }, [activeSessionId, entries, pendingRunNavigation])

  return {
    armSessionRunNavigation,
  }
}
