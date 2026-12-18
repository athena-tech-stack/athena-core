import type { QueryClient } from '@tanstack/react-query'

import { sessionKeys } from './sessionKeys'
import type { SessionEntry } from '@/types'

function upsertLiveEntry(
  current: SessionEntry[] | undefined,
  entry: SessionEntry,
): SessionEntry[] {
  const byId = new Map((current ?? []).map((item) => [item.id, item]))
  byId.set(entry.id, entry)
  return [...byId.values()].sort((left, right) => {
    const sequence = left.seq - right.seq
    return sequence !== 0 ? sequence : left.id.localeCompare(right.id)
  })
}

/**
 * Live watch/mutation acknowledgements are an overlay, never mutations of the
 * signed ListAgentItems snapshot pages. Snapshot reconciliation replaces an
 * overlay occurrence by stable Agent item ID.
 */
export function appendLiveSessionEntry(
  queryClient: QueryClient,
  labId: string,
  sessionId: string,
  transcriptId: string,
  entry: SessionEntry,
) {
  queryClient.setQueryData<SessionEntry[]>(
    sessionKeys.liveEntries(labId, sessionId, transcriptId),
    (current) => upsertLiveEntry(current, entry),
  )
}

export function clearSessionEntryCaches(
  queryClient: QueryClient,
  labId: string,
  sessionId: string,
  transcriptId: string,
) {
  const snapshots = sessionKeys.entriesInfiniteRoot(labId, sessionId, transcriptId)
  void queryClient.cancelQueries({ queryKey: snapshots, exact: false })
  queryClient.removeQueries({ queryKey: snapshots, exact: false })
  queryClient.removeQueries({
    queryKey: sessionKeys.entries(labId, sessionId, transcriptId),
    exact: true,
  })
  queryClient.setQueryData<SessionEntry[]>(
    sessionKeys.liveEntries(labId, sessionId, transcriptId),
    [],
  )
}

/**
 * Refresh the durable Agent snapshot without blanking the rendered timeline.
 *
 * The live overlay is captured before the refetch. Only those captured
 * occurrences are pruned after an active snapshot refresh succeeds; entries
 * appended while the refresh is in flight remain visible. If no snapshot is
 * active, invalidation only marks it stale and the overlay remains intact for
 * the next mount.
 */
export async function refreshSessionEntrySnapshot(
  queryClient: QueryClient,
  labId: string,
  sessionId: string,
  transcriptId: string | null,
) {
  const liveKey = sessionKeys.liveEntries(labId, sessionId, transcriptId)
  const capturedLiveIds = new Set(
    (queryClient.getQueryData<SessionEntry[]>(liveKey) ?? []).map((entry) => entry.id),
  )
  const snapshotRoot = sessionKeys.entriesInfiniteRoot(labId, sessionId, transcriptId)
  const hasActiveSnapshot = queryClient.getQueryCache().findAll({
    queryKey: snapshotRoot,
    exact: false,
    type: 'active',
  }).length > 0

  await queryClient.invalidateQueries(
    {
      queryKey: snapshotRoot,
      exact: false,
      refetchType: 'active',
    },
    { throwOnError: true },
  )

  if (!hasActiveSnapshot || capturedLiveIds.size === 0) return
  queryClient.setQueryData<SessionEntry[]>(liveKey, (current) => (
    (current ?? []).filter((entry) => !capturedLiveIds.has(entry.id))
  ))
}
