import type { QueryClient } from '@tanstack/react-query'

import { artifactKeys, inspectorSessionKeys, runKeys } from './queryKeys'

export function invalidateInspectorRunContexts(queryClient: QueryClient, runId: string) {
  const ids = new Set([runId])
  return queryClient.invalidateQueries({ predicate: query => inspectorSessionKeys.includesRun(query.queryKey, ids) })
}

export function invalidateRunListQueries(queryClient: QueryClient, labId?: string) {
  queryClient.invalidateQueries({
    predicate: (query) => runKeys.isListKey(query.queryKey, labId),
  })
}

export function invalidateRunPreviewQueries(queryClient: QueryClient, labId: string) {
  queryClient.invalidateQueries({
    predicate: (query) => runKeys.previewLabId(query.queryKey) === labId,
  })
}

export function invalidateRunQueries(queryClient: QueryClient, runId: string) {
  void invalidateInspectorRunContexts(queryClient, runId)
  queryClient.invalidateQueries({ queryKey: runKeys.detail(runId) })
  invalidateRunListQueries(queryClient)
}

/** One bounded refresh window per consumer; cancel it when its subscription scope ends. */
export function createRunStatusInvalidator(queryClient: QueryClient) {
  const pending = new Map<string, boolean>()
  let timer: ReturnType<typeof setTimeout> | undefined
  return {
    schedule(runId: string, isTerminal = false) {
      pending.set(runId, isTerminal || pending.get(runId) === true)
      if (timer !== undefined) return
      timer = setTimeout(() => {
        timer = undefined
        for (const [id, terminal] of pending) {
          void invalidateInspectorRunContexts(queryClient, id)
          void queryClient.invalidateQueries({ queryKey: runKeys.detail(id), exact: true })
          void queryClient.invalidateQueries({ queryKey: runKeys.inspect(id), exact: true })
          if (terminal) void queryClient.invalidateQueries({ queryKey: runKeys.latestProgress(id) })
        }
        pending.clear()
        invalidateRunListQueries(queryClient)
      }, 500)
    },
    cancel() {
      clearTimeout(timer)
      timer = undefined
      pending.clear()
    },
  }
}

/**
 * Close the snapshot/live handoff for the materialized Run surfaces.
 *
 * The watch is already established when this runs, so a fresh snapshot covers
 * changes through its checkpoint and buffered watch events cover everything
 * after it. Cancel first so a request started before the checkpoint cannot
 * satisfy the reconciliation with an older snapshot.
 */
export async function reconcileRunSnapshotQueries(
  queryClient: QueryClient,
  runIds: readonly string[],
) {
  const watchedRunIds = new Set(runIds)
  if (watchedRunIds.size === 0) return

  const filters = {
    predicate: (query: { queryKey: readonly unknown[] }) => {
      const { queryKey } = query
      if (runKeys.isListKey(queryKey)) return true
      if (runKeys.isDetailKey(queryKey) || runKeys.isInspectKey(queryKey)) {
        return watchedRunIds.has(queryKey[1] as string)
      }
      return queryKey.length >= 3
        && queryKey[0] === 'artifacts'
        && typeof queryKey[1] === 'string'
        && watchedRunIds.has(queryKey[1])
    },
  }

  const inspectorContexts = { predicate: (query: { queryKey: readonly unknown[] }) =>
    inspectorSessionKeys.includesRun(query.queryKey, watchedRunIds) }
  await Promise.all([queryClient.cancelQueries(filters), queryClient.cancelQueries(inspectorContexts)])
  // Context refresh has its own bounded recovery; it must not hold the event-stream handoff.
  void queryClient.invalidateQueries(inspectorContexts)
  await queryClient.invalidateQueries(filters, { throwOnError: true })
}

export function reconcileDeletedRunCaches(queryClient: QueryClient, runIds: string[]) {
  const deletedRunIds = new Set(runIds)
  queryClient.invalidateQueries({ predicate: query => inspectorSessionKeys.includesRun(query.queryKey, deletedRunIds) })
  if (deletedRunIds.size === 0) return

  queryClient.removeQueries({
    predicate: (query) =>
      query.queryKey[0] === 'runs'
      && typeof query.queryKey[1] === 'string'
      && deletedRunIds.has(query.queryKey[1]),
  })
  queryClient.removeQueries({
    predicate: (query) =>
      query.queryKey[0] === 'artifacts'
      && typeof query.queryKey[1] === 'string'
      && deletedRunIds.has(query.queryKey[1]),
  })

  // A deleted source Run may have supplied a surviving Run's reuse
  // provenance or an incident artifact-lineage edge.
  queryClient.invalidateQueries({ queryKey: runKeys.root() })
  queryClient.invalidateQueries({ queryKey: artifactKeys.root() })
}
