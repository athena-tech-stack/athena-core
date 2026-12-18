import {
  createContext,
  useContext,
  useCallback,
  useState,
  useEffect,
  useMemo,
  useRef,
  type ReactNode,
} from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { matchesEventFilter, type EventFilter } from '@/utils/eventFilter'
import type { Event } from '@/types'
import {
  applyRunRealtimeCacheEvent,
  compactCoveredRunLiveEvents,
  type RunRealtimeEvent,
  type RunRealtimeEventAdmission,
} from './runRealtimeReducers'
import { GrpcWebError, grpcWebServerStream } from '@/api/grpcWeb'
import { ALL_RUN_EVENT_TYPES, runEvent } from '@/api/runEventAdapter'
import { establishRunEventHistory } from '@/api/runEventHistory'
import { RunEventWatchStart } from '@/api/generated/proto/athena/run/v1/event_pb'
import { RunEventService } from '@/api/generated/proto/athena/run/v1/run_service_pb'
import { createRunStatusInvalidator, reconcileRunSnapshotQueries } from '@/api/runCache'
import { streamRetryDelay, waitForStreamRetry } from '@/api/streamRetry'
import { RunEventHistoryBridgeProvider } from './RunEventHistoryBridgeContext'

// Callback type for event subscriptions
type EventCallback = (event: Event) => void

export interface RunEventHandoff {
  generation: string
  ready: boolean
  error: string | null
}

// Internal subscription tracking
interface Subscription {
  runIds: string[]
  filter?: EventFilter
  callback: EventCallback
  onHandoff?: (handoff: RunEventHandoff) => void
  lastHandoff?: string
}

export type RealTimeConnectionPhase =
  | 'idle'
  | 'connecting'
  | 'connected'
  | 'retrying'
  | 'terminal'

export interface RealTimeConnectionState {
  phase: RealTimeConnectionPhase
  error: string | null
  retryAttempt: number
}

interface RealTimeContextValue {
  // Connection state
  connectionState: RealTimeConnectionState
  isConnected: boolean
  isConnecting: boolean
  connectionError: string | null

  // Subscription management (multi-run)
  activeRunIds: string[]
  setActiveRunIds: (runIds: string[]) => void

  // Reconnection
  lastEventId: string | null
  reconnect: () => void

  // Event subscription API for inspectors
  subscribeToEvents: (subscriptionId: string, runIds: string[], filter: EventFilter | undefined, callback: EventCallback, onHandoff?: (handoff: RunEventHandoff) => void) => void
  unsubscribeFromEvents: (subscriptionId: string) => void
  waitForRunEventHandoff: (runIds: string[], signal: AbortSignal) => Promise<string>
}

const RealTimeContext = createContext<RealTimeContextValue | null>(null)

const MAX_RUNS_PER_EVENT_STREAM = 10
const MAX_BUFFERED_LIVE_EVENTS_PER_RUN = 500

class RunRealtimeHandoffError extends Error {
  constructor(public readonly failure: unknown) {
    super(failure instanceof Error ? failure.message : 'Run realtime handoff failed')
    this.name = 'RunRealtimeHandoffError'
  }
}

function isRetryableWatchFailure(error: unknown): boolean {
  if (error instanceof GrpcWebError) {
    return error.failure.retryable
  }
  // Fetch/network failures and a clean-but-unexpected EOF do not carry a
  // governed gRPC status. They are safe to resume from the durable cursor.
  return true
}

function sameOrderedRunIds(left: string[], right: string[]): boolean {
  if (left.length !== right.length) return false
  return left.every((runId, index) => runId === right[index])
}

const CONNECTION_PHASE_PRIORITY: Record<RealTimeConnectionPhase, number> = {
  idle: 0,
  connected: 1,
  connecting: 2,
  retrying: 3,
  terminal: 4,
}

function aggregateShardConnectionStates(
  shardStates: Iterable<RealTimeConnectionState>,
): RealTimeConnectionState {
  let aggregate: RealTimeConnectionState | null = null
  for (const state of shardStates) {
    if (
      aggregate === null
      || CONNECTION_PHASE_PRIORITY[state.phase] > CONNECTION_PHASE_PRIORITY[aggregate.phase]
      || (
        state.phase === 'retrying'
        && aggregate.phase === 'retrying'
        && state.retryAttempt > aggregate.retryAttempt
      )
    ) {
      aggregate = state
    }
  }
  return aggregate ?? { phase: 'idle', error: null, retryAttempt: 0 }
}

export function RealTimeProvider({ children }: { children: ReactNode }) {
  const queryClient = useQueryClient()
  const [activeRunIds, setActiveRunIdsRaw] = useState<string[]>([])
  const [lastEventId, setLastEventId] = useState<string | null>(null)
  const [connectionState, setConnectionState] = useState<RealTimeConnectionState>({
    phase: 'idle',
    error: null,
    retryAttempt: 0,
  })
  const [reconnectGeneration, setReconnectGeneration] = useState(0)
  const [eventHistoryReadyRunIds, setEventHistoryReadyRunIds] = useState<ReadonlySet<string>>(
    () => new Set(),
  )
  const activeRunIdsRef = useRef<string[]>([])
  const cursorsRef = useRef<Map<string, string>>(new Map())
  const eventHistoryReadyRef = useRef<Set<string>>(new Set())
  const eventHistoryBridgeRequiredRef = useRef<Set<string>>(new Set())

  // Debounce activeRunIds updates to avoid gRPC-Web stream churn during rapid
  // eye-clicking.
  const debounceTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null)
  const stepDebounceRef = useRef<Map<string, ReturnType<typeof setTimeout>>>(new Map())
  const stepMaxWaitRef = useRef<Map<string, ReturnType<typeof setTimeout>>>(new Map())
  const runStatusInvalidator = useMemo(() => createRunStatusInvalidator(queryClient), [queryClient])
  useEffect(() => () => runStatusInvalidator.cancel(), [runStatusInvalidator])
  const [debouncedRunIds, setDebouncedRunIds] = useState<string[]>([])
  const subscriptionsRef = useRef<Map<string, Subscription>>(new Map())
  const runHandoffsRef = useRef(new Map<string, { generation: number; ready: boolean; error: string | null }>())
  const handoffGenerationRef = useRef(0)
  const handoffWaitIdRef = useRef(0)

  const notifyHandoffs = useCallback(() => {
    for (const subscription of subscriptionsRef.current.values()) {
      if (!subscription.onHandoff) continue
      const ids = [...new Set(subscription.runIds.length ? subscription.runIds : activeRunIdsRef.current)].sort()
      const states = ids.map((id) => runHandoffsRef.current.get(id))
      const handoff: RunEventHandoff = {
        generation: JSON.stringify(ids.map((id, index) => [id, states[index]?.generation ?? 0])),
        ready: ids.length > 0 && ids.every((id, index) => activeRunIdsRef.current.includes(id) && states[index]?.ready),
        error: states.find((state) => state?.error)?.error ?? null,
      }
      const key = JSON.stringify(handoff)
      if (key === subscription.lastHandoff) continue
      subscription.lastHandoff = key
      try {
        subscription.onHandoff(handoff)
      } catch (error) {
        console.error('[RealTimeContext] Handoff callback error:', error)
      }
    }
  }, [])

  const beginRunHandoff = useCallback((runIds: readonly string[]) => {
    const generation = ++handoffGenerationRef.current
    for (const runId of runIds) {
      runHandoffsRef.current.set(runId, { generation, ready: false, error: null })
    }
    notifyHandoffs()
  }, [notifyHandoffs])

  const finishRunHandoff = useCallback((runIds: readonly string[], error: string | null = null) => {
    for (const runId of runIds) {
      const current = runHandoffsRef.current.get(runId)
      if (current) runHandoffsRef.current.set(runId, { ...current, ready: error === null, error })
    }
    notifyHandoffs()
  }, [notifyHandoffs])

  const markEventHistoryPending = useCallback((runIds: readonly string[]) => {
    let changed = false
    for (const runId of runIds) {
      eventHistoryBridgeRequiredRef.current.add(runId)
      changed = eventHistoryReadyRef.current.delete(runId) || changed
    }
    if (changed) {
      setEventHistoryReadyRunIds(new Set(eventHistoryReadyRef.current))
    }
  }, [])

  const markEventHistoryReady = useCallback((runIds: readonly string[]) => {
    let changed = false
    for (const runId of runIds) {
      eventHistoryBridgeRequiredRef.current.delete(runId)
      if (!eventHistoryReadyRef.current.has(runId)) {
        eventHistoryReadyRef.current.add(runId)
        changed = true
      }
    }
    if (changed) {
      setEventHistoryReadyRunIds(new Set(eventHistoryReadyRef.current))
    }
  }, [])

  const setActiveRunIds = useCallback((runIds: string[]) => {
    if (sameOrderedRunIds(activeRunIdsRef.current, runIds)) return

    activeRunIdsRef.current = runIds
    notifyHandoffs()
    setActiveRunIdsRaw(runIds)
    if (debounceTimerRef.current) clearTimeout(debounceTimerRef.current)
    debounceTimerRef.current = setTimeout(() => {
      debounceTimerRef.current = null
      setDebouncedRunIds((current) => sameOrderedRunIds(current, runIds) ? current : runIds)
    }, 300)
  }, [notifyHandoffs])

  useEffect(() => {
    activeRunIdsRef.current = activeRunIds
  }, [activeRunIds])

  // Sync immediate on first set (no debounce for initial connection)
  useEffect(() => {
    if (debouncedRunIds.length === 0 && activeRunIds.length > 0) {
      setDebouncedRunIds(activeRunIds)
    }
    // Clear debounced when activeRunIds empties
    if (activeRunIds.length === 0 && debouncedRunIds.length > 0) {
      setDebouncedRunIds([])
    }
  }, [activeRunIds, debouncedRunIds.length])

  useEffect(() => {
    const stepDebounceTimers = stepDebounceRef.current
    const stepMaxWaitTimers = stepMaxWaitRef.current
    const subscriptions = subscriptionsRef.current

    return () => {
      if (debounceTimerRef.current) {
        clearTimeout(debounceTimerRef.current)
        debounceTimerRef.current = null
      }
      stepDebounceTimers.forEach((timer) => clearTimeout(timer))
      stepDebounceTimers.clear()
      stepMaxWaitTimers.forEach((timer) => clearTimeout(timer))
      stepMaxWaitTimers.clear()
      subscriptions.clear()
    }
  }, [])

  // Subscribe to events with optional filter
  const subscribeToEvents = useCallback(
    (subscriptionId: string, runIds: string[], filter: EventFilter | undefined, callback: EventCallback, onHandoff?: (handoff: RunEventHandoff) => void) => {
      subscriptionsRef.current.set(subscriptionId, { runIds, filter, callback, onHandoff })
      notifyHandoffs()
    },
    [notifyHandoffs]
  )

  // Unsubscribe from events
  const unsubscribeFromEvents = useCallback((subscriptionId: string) => {
    subscriptionsRef.current.delete(subscriptionId)
  }, [])

  const waitForRunEventHandoff = useCallback((runIds: string[], signal: AbortSignal) => {
    signal.throwIfAborted()
    return new Promise<string>((resolve, reject) => {
      const id = `handoff-wait-${++handoffWaitIdRef.current}`
      const cleanup = () => {
        unsubscribeFromEvents(id)
        signal.removeEventListener('abort', abort)
      }
      const abort = () => { cleanup(); reject(signal.reason) }
      signal.addEventListener('abort', abort, { once: true })
      subscribeToEvents(id, runIds, undefined, () => {}, (handoff) => {
        if (handoff.error) { cleanup(); reject(new Error(handoff.error)) }
        else if (handoff.ready) { cleanup(); resolve(handoff.generation) }
      })
    })
  }, [subscribeToEvents, unsubscribeFromEvents])

  // Build a canonical scope so the same run set owns one signed cursor even
  // when callers provide the ids in a different order.
  const canonicalRunIds = useMemo(
    () => [...new Set(debouncedRunIds)].sort(),
    [debouncedRunIds],
  )
  const streamScope = useMemo(() => {
    if (canonicalRunIds.length === 0) return null
    return canonicalRunIds.join(',')
  }, [canonicalRunIds])
  const currentScopeKeyRef = useRef<string | null>(streamScope)
  const watchedScopeKeyRef = useRef<string | null>(null)
  currentScopeKeyRef.current = streamScope

  // Route typed journal events to the existing browser view caches.
  const handleEvent = useCallback(
    (
      data: RunRealtimeEvent,
      capturedScopeKey?: string,
    ): RunRealtimeEventAdmission | null => {
      const eventScopeKey = capturedScopeKey ?? currentScopeKeyRef.current
      if (!eventScopeKey) return null

      // An aborted stream may still yield a queued frame. Keep its cursor in
      // its own namespace, but never route its payload into the new scope.
      if (eventScopeKey !== currentScopeKeyRef.current) return null
      if (activeRunIdsRef.current.length === 0) return null

      const eventRunId = data.run_id
      const admission = applyRunRealtimeCacheEvent(data, eventRunId, {
        queryClient,
        stepDebounceTimers: stepDebounceRef.current,
        stepMaxWaitTimers: stepMaxWaitRef.current,
        scheduleRunStatusInvalidation: runStatusInvalidator.schedule,
      })
      if (!admission.inserted) return admission

      // Route to all matching subscriptions (for inspectors)
      subscriptionsRef.current.forEach((subscription) => {
        const { runIds, filter, callback } = subscription
        if (runIds.length > 0 && !runIds.includes(eventRunId)) return
        if (!matchesEventFilter(data, filter)) return
        try {
          callback(data)
        } catch (err) {
          console.error('[RealTimeContext] Event callback error:', err)
        }
      })

      return admission
    },
    [queryClient, runStatusInvalidator]
  )

  useEffect(() => {
    if (!streamScope) {
      runHandoffsRef.current.clear()
      notifyHandoffs()
      cursorsRef.current.clear()
      eventHistoryReadyRef.current.clear()
      eventHistoryBridgeRequiredRef.current.clear()
      setEventHistoryReadyRunIds(new Set())
      setLastEventId(null)
      setConnectionState({ phase: 'idle', error: null, retryAttempt: 0 })
      return
    }
    if (watchedScopeKeyRef.current !== streamScope) {
      watchedScopeKeyRef.current = streamScope
      setLastEventId(null)
    }

    const activeScopes = new Set<string>()
    const streams: Array<{ scope: string; runIds: string[] }> = []
    const scopedRunIds = streamScope.split(',')
    for (let offset = 0; offset < scopedRunIds.length; offset += MAX_RUNS_PER_EVENT_STREAM) {
      const runIds = scopedRunIds.slice(offset, offset + MAX_RUNS_PER_EVENT_STREAM)
      const scope = runIds.join(',')
      activeScopes.add(scope)
      streams.push({ scope, runIds })
    }
    for (const scope of cursorsRef.current.keys()) {
      if (!activeScopes.has(scope)) cursorsRef.current.delete(scope)
    }
    const activeRunSet = new Set(scopedRunIds)
    for (const runId of runHandoffsRef.current.keys()) {
      if (!activeRunSet.has(runId)) runHandoffsRef.current.delete(runId)
    }
    let removedReadyRun = false
    for (const runId of eventHistoryReadyRef.current) {
      if (!activeRunSet.has(runId)) {
        eventHistoryReadyRef.current.delete(runId)
        removedReadyRun = true
      }
    }
    for (const runId of eventHistoryBridgeRequiredRef.current) {
      if (!activeRunSet.has(runId)) {
        eventHistoryBridgeRequiredRef.current.delete(runId)
      }
    }
    if (removedReadyRun) {
      setEventHistoryReadyRunIds(new Set(eventHistoryReadyRef.current))
    }
    for (const stream of streams) {
      if (!cursorsRef.current.has(stream.scope)) {
        markEventHistoryPending(stream.runIds)
      }
    }
    const controller = new AbortController()
    let cancelled = false
    const shardConnectionStates = new Map<string, RealTimeConnectionState>(
      streams.map(({ scope }) => [
        scope,
        { phase: 'connecting', error: null, retryAttempt: 0 },
      ]),
    )
    const setShardConnectionState = (
      scope: string,
      state: RealTimeConnectionState,
    ) => {
      if (cancelled || streamScope !== currentScopeKeyRef.current) return
      shardConnectionStates.set(scope, state)
      setConnectionState(aggregateShardConnectionStates(shardConnectionStates.values()))
    }
    setConnectionState(aggregateShardConnectionStates(shardConnectionStates.values()))

    const establishRunHandoff = async (runIds: string[]) => {
      const requiredRunIds = runIds.filter(
        (runId) => eventHistoryBridgeRequiredRef.current.has(runId),
      )
      if (requiredRunIds.length > 0) {
        let coverage: Array<[string, string | null]>
        try {
          coverage = await Promise.all(requiredRunIds.map(async (runId) => [
            runId,
            await establishRunEventHistory(queryClient, runId),
          ] as [string, string | null]))
        } catch (error) {
          throw new RunRealtimeHandoffError(error)
        }
        if (cancelled || streamScope !== currentScopeKeyRef.current) return
        for (const [runId, coveredThroughEventId] of coverage) {
          if (coveredThroughEventId) {
            compactCoveredRunLiveEvents(queryClient, runId, coveredThroughEventId)
          }
        }
      }
      try {
        await reconcileRunSnapshotQueries(queryClient, runIds)
      } catch (error) {
        throw new RunRealtimeHandoffError(error)
      }
      if (!cancelled && streamScope === currentScopeKeyRef.current) {
        markEventHistoryReady(runIds)
      }
    }

    const compactLiveHistory = async (runId: string) => {
      markEventHistoryPending([runId])
      let coveredThroughEventId: string | null
      try {
        coveredThroughEventId = await establishRunEventHistory(queryClient, runId)
      } catch (error) {
        throw new RunRealtimeHandoffError(error)
      }
      if (cancelled || streamScope !== currentScopeKeyRef.current) return
      if (!coveredThroughEventId) {
        throw new GrpcWebError(
          13,
          'Run event history did not cover the live event buffer',
          new Map(),
          [],
          'protocol',
        )
      }
      compactCoveredRunLiveEvents(queryClient, runId, coveredThroughEventId)
      markEventHistoryReady([runId])
    }

    const watch = async (scope: string, runIds: string[]) => {
      let retryAttempt = 0
      beginRunHandoff(runIds)
      while (!cancelled) {
        setShardConnectionState(scope, {
          phase: retryAttempt === 0 ? 'connecting' : 'retrying',
          error: null,
          retryAttempt,
        })
        const attemptedResumeToken = cursorsRef.current.get(scope)
        let establishedCheckpoint = false
        try {
          let awaitingInitialCheckpoint = true
          for await (const update of grpcWebServerStream(
            RunEventService.method.watchRunEvents,
            {
              runIds,
              eventTypes: [...ALL_RUN_EVENT_TYPES],
              resumeToken: attemptedResumeToken,
              start: attemptedResumeToken
                ? RunEventWatchStart.UNSPECIFIED
                : RunEventWatchStart.LATEST,
            },
            { signal: controller.signal },
          )) {
            if (cancelled || streamScope !== currentScopeKeyRef.current) return
            if (!update.resumeToken) {
              throw new GrpcWebError(13, 'Run event watch returned an empty resume token')
            }
            if (awaitingInitialCheckpoint) {
              if (update.event) {
                throw new GrpcWebError(
                  13,
                  'Run event watch omitted its initial checkpoint',
                  new Map(),
                  [],
                  'protocol',
                )
              }
              cursorsRef.current.set(scope, update.resumeToken)
              setLastEventId(update.resumeToken)
              establishedCheckpoint = true
              await establishRunHandoff(runIds)
              if (cancelled || streamScope !== currentScopeKeyRef.current) return
              awaitingInitialCheckpoint = false
              finishRunHandoff(runIds)
              retryAttempt = 0
              setShardConnectionState(scope, {
                phase: 'connected',
                error: null,
                retryAttempt: 0,
              })
              continue
            }
            let admission: RunRealtimeEventAdmission | null = null
            if (update.event) {
              try {
                admission = handleEvent(runEvent(update.event), streamScope)
              } catch (error) {
                const message = error instanceof Error
                  ? error.message
                  : 'Run event projection failed'
                throw new GrpcWebError(13, message)
              }
            }
            retryAttempt = 0
            cursorsRef.current.set(scope, update.resumeToken)
            setLastEventId(update.resumeToken)
            setShardConnectionState(scope, {
              phase: 'connected',
              error: null,
              retryAttempt: 0,
            })
            if (
              admission?.inserted
              && admission.liveEventCount >= MAX_BUFFERED_LIVE_EVENTS_PER_RUN
            ) {
              await compactLiveHistory(update.event!.runId)
            }
          }
          throw new Error('Run event watch ended before cancellation')
        } catch (error) {
          if (cancelled || controller.signal.aborted) return
          const message = error instanceof Error ? error.message : 'Run event watch failed'
          if (
            !(error instanceof RunRealtimeHandoffError)
            && error instanceof GrpcWebError
            && error.cursorFailure !== undefined
          ) {
            if (!attemptedResumeToken && !establishedCheckpoint) {
              finishRunHandoff(runIds, message)
              setShardConnectionState(scope, {
                phase: 'terminal',
                error: message,
                retryAttempt,
              })
              return
            }
            // A governed unusable cursor invalidates only this shard. A fresh
            // LATEST checkpoint followed by a new durable snapshot closes the
            // handoff; the live overlap deduplicates by exact decimal ID.
            cursorsRef.current.delete(scope)
            markEventHistoryPending(runIds)
          } else {
            const retryableFailure = error instanceof RunRealtimeHandoffError
              ? error.failure
              : error
            if (!isRetryableWatchFailure(retryableFailure)) {
              finishRunHandoff(runIds, message)
              setShardConnectionState(scope, {
                phase: 'terminal',
                error: message,
                retryAttempt,
              })
              return
            }
          }
          retryAttempt += 1
          beginRunHandoff(runIds)
          setShardConnectionState(scope, {
            phase: 'retrying',
            error: message,
            retryAttempt,
          })
          await waitForStreamRetry(streamRetryDelay(retryAttempt), controller.signal)
        }
      }
    }

    for (const stream of streams) {
      void watch(stream.scope, stream.runIds)
    }
    return () => {
      cancelled = true
      controller.abort()
      beginRunHandoff(scopedRunIds)
    }
  }, [
    handleEvent,
    beginRunHandoff,
    finishRunHandoff,
    notifyHandoffs,
    markEventHistoryPending,
    markEventHistoryReady,
    queryClient,
    reconnectGeneration,
    streamScope,
  ])

  const reconnect = useCallback(() => {
    setReconnectGeneration((generation) => generation + 1)
  }, [])

  const isConnected = connectionState.phase === 'connected'
  const isConnecting = connectionState.phase === 'connecting'
    || connectionState.phase === 'retrying'
  const connectionError = connectionState.error

  const value = useMemo<RealTimeContextValue>(
    () => ({
      connectionState,
      isConnected,
      isConnecting,
      connectionError,
      activeRunIds,
      setActiveRunIds,
      lastEventId,
      reconnect,
      subscribeToEvents,
      unsubscribeFromEvents,
      waitForRunEventHandoff,
    }),
    [connectionState, isConnected, isConnecting, connectionError, activeRunIds, setActiveRunIds, lastEventId, reconnect, subscribeToEvents, unsubscribeFromEvents, waitForRunEventHandoff]
  )

  return (
    <RunEventHistoryBridgeProvider readyRunIds={eventHistoryReadyRunIds}>
      <RealTimeContext.Provider value={value}>{children}</RealTimeContext.Provider>
    </RunEventHistoryBridgeProvider>
  )
}

// eslint-disable-next-line react-refresh/only-export-components
export function useRealTime(): RealTimeContextValue {
  const context = useContext(RealTimeContext)
  if (!context) {
    throw new Error('useRealTime must be used within a RealTimeProvider')
  }
  return context
}
