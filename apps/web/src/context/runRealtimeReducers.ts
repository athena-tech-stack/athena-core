import type { QueryClient } from '@tanstack/react-query'

import { artifactKeys, runKeys } from '@/api/queryKeys'
import { invalidateRunListQueries } from '@/api/runCache'
import type { Event } from '@/types'

const OVERLAY_EVENTS = new Set([
  'gate',
  'inspector_attached',
  'inspector_detached',
])
export interface RunRealtimeCacheContext {
  queryClient: QueryClient
  stepDebounceTimers: Map<string, ReturnType<typeof setTimeout>>
  stepMaxWaitTimers: Map<string, ReturnType<typeof setTimeout>>
  scheduleRunStatusInvalidation: (runId: string, isTerminal: boolean) => void
}

export type RunRealtimeEvent = Event
export interface RunRealtimeEventAdmission {
  inserted: boolean
  liveEventCount: number
}

function appendLiveEvent(
  queryClient: QueryClient,
  runId: string,
  event: RunRealtimeEvent,
): RunRealtimeEventAdmission {
  let admission: RunRealtimeEventAdmission = {
    inserted: false,
    liveEventCount: 0,
  }
  queryClient.setQueryData(
    runKeys.liveEvents(runId),
    (old: Event[] | undefined) => {
      if (!old) {
        admission = { inserted: true, liveEventCount: 1 }
        return [event]
      }
      if (old.some((existing) => existing.id === event.id)) {
        admission = { inserted: false, liveEventCount: old.length }
        return old
      }
      // Durable history owns compaction. Never discard an uncovered live
      // event merely because the in-memory overlap buffer crossed a count.
      const next = [...old, event]
      admission = { inserted: true, liveEventCount: next.length }
      return next
    },
  )
  return admission
}

function compareDecimalIds(left: string, right: string): number {
  if (left.length !== right.length) return left.length - right.length
  return left < right ? -1 : left > right ? 1 : 0
}

/**
 * Remove only live occurrences proven recoverable through a newly established
 * unfiltered QueryRunEvents snapshot.
 */
export function compactCoveredRunLiveEvents(
  queryClient: QueryClient,
  runId: string,
  coveredThroughEventId: string,
): number {
  let remaining = 0
  queryClient.setQueryData(
    runKeys.liveEvents(runId),
    (old: Event[] | undefined) => {
      if (!old) return old
      const next = old.filter(
        (event) => compareDecimalIds(event.id, coveredThroughEventId) > 0,
      )
      remaining = next.length
      return next
    },
  )
  return remaining
}

function scheduleAttemptStatusInvalidation(
  runId: string,
  context: RunRealtimeCacheContext,
): void {
  const existing = context.stepDebounceTimers.get(runId)
  if (existing) clearTimeout(existing)

  context.stepDebounceTimers.set(runId, setTimeout(() => {
    context.stepDebounceTimers.delete(runId)
    const maxWaitTimer = context.stepMaxWaitTimers.get(runId)
    if (maxWaitTimer) {
      clearTimeout(maxWaitTimer)
      context.stepMaxWaitTimers.delete(runId)
    }
    context.queryClient.invalidateQueries({ queryKey: runKeys.detail(runId), exact: true })
    context.queryClient.invalidateQueries({ queryKey: runKeys.inspect(runId), exact: true })
    invalidateRunListQueries(context.queryClient)
  }, 300))

  if (!context.stepMaxWaitTimers.has(runId)) {
    context.stepMaxWaitTimers.set(runId, setTimeout(() => {
      context.stepMaxWaitTimers.delete(runId)
      const debounceTimer = context.stepDebounceTimers.get(runId)
      if (debounceTimer) {
        clearTimeout(debounceTimer)
        context.stepDebounceTimers.delete(runId)
      }
      context.queryClient.invalidateQueries({ queryKey: runKeys.detail(runId), exact: true })
      context.queryClient.invalidateQueries({ queryKey: runKeys.inspect(runId), exact: true })
      invalidateRunListQueries(context.queryClient)
    }, 1000))
  }
}

export function applyRunRealtimeCacheEvent(
  event: RunRealtimeEvent,
  runId: string,
  context: RunRealtimeCacheContext,
): RunRealtimeEventAdmission {
  // Every governed event belongs to canonical history even when it also
  // updates a specialized cache.
  const admission = appendLiveEvent(context.queryClient, runId, event)
  if (!admission.inserted) return admission

  if (event.event_type === 'run_status') {
    context.scheduleRunStatusInvalidation(runId, event.payload.is_terminal)
    return admission
  }

  // Journal events invalidate the complete server projection; they never
  // patch Run fields independently of the snapshot owner.
  if (event.event_type === 'attempt_status'
    || event.event_type === 'nodes_held' || event.event_type === 'nodes_released') {
    scheduleAttemptStatusInvalidation(runId, context)
    return admission
  }

  if (OVERLAY_EVENTS.has(event.event_type)) {
    context.queryClient.invalidateQueries({ queryKey: runKeys.overlay(runId) })
    return admission
  }

  if (event.event_type === 'artifact_written') {
    context.queryClient.invalidateQueries({ queryKey: artifactKeys.root() })
  }
  return admission
}
