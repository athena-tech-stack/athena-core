import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { create } from '@bufbuild/protobuf'
import { timestampFromDate } from '@bufbuild/protobuf/wkt'
import { act, render, waitFor } from '@testing-library/react'
import { Component, useEffect, type ReactNode } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { RealTimeProvider, useRealTime } from '@/context/RealTimeContext'
import { GrpcWebError, type GrpcWebStatusDetail } from '@/api/grpcWeb'
import { runKeys } from '@/api/queryKeys'
import { AttemptStatus } from '@/api/generated/proto/athena/execution/v1/attempt_pb'
import {
  CursorFailureReason,
} from '@/api/generated/proto/athena/common/v1/errors_pb'
import {
  RunEventDisplaySeverity,
  RunEventSchema,
  RunEventWatchStart,
  type WatchRunEventsResponse,
} from '@/api/generated/proto/athena/run/v1/event_pb'
import {
  RunStatus,
} from '@/api/generated/proto/athena/run/v1/run_pb'
import type { Event } from '@/types'

type WatchUpdate = WatchRunEventsResponse

interface ControlledStream {
  request: {
    runIds: string[]
    resumeToken?: string
    start?: RunEventWatchStart
  }
  push: (update: WatchUpdate) => void
  fail: (error: unknown) => void
  close: () => void
  iterable: AsyncIterable<WatchUpdate>
}

const grpcMocks = vi.hoisted(() => ({
  serverStream: vi.fn(),
  unary: vi.fn(),
}))

let streams: ControlledStream[] = []
let latestRealTime: ReturnType<typeof useRealTime> | null = null
const mockInvalidateRunListQueries = vi.fn()
const mockReconcileRunSnapshotQueries = vi.fn()

function governedGrpcError(
  code: number,
  message: string,
  retryable: boolean,
  details: readonly GrpcWebStatusDetail[] = [],
): GrpcWebError {
  return new GrpcWebError(code, message, new Map(), [
    {
      kind: 'failure',
      failure: {
        kind: retryable ? 'unavailable' : 'failed_precondition',
        code: retryable ? 'temporarily_unavailable' : 'terminal_failure',
        message,
        retryable,
        certainty: 'known',
      },
    },
    ...details,
  ])
}

vi.mock('@/api/grpcWeb', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/api/grpcWeb')>()
  return {
    ...actual,
    grpcWebServerStream: grpcMocks.serverStream,
    grpcWebUnary: grpcMocks.unary,
  }
})

vi.mock('@/api/runCache', async importOriginal => ({
  ...await importOriginal<typeof import('@/api/runCache')>(),
  invalidateRunListQueries: (...args: unknown[]) => mockInvalidateRunListQueries(...args),
  reconcileRunSnapshotQueries: (...args: unknown[]) => mockReconcileRunSnapshotQueries(...args),
}))

function SubscriptionHarness(props: {
  onRunOneEvent: (event: unknown) => void
  onRunTwoEvent: (event: unknown) => void
}) {
  const realtime = useRealTime()
  latestRealTime = realtime
  const { setActiveRunIds, subscribeToEvents, unsubscribeFromEvents } = realtime

  useEffect(() => {
    setActiveRunIds(['run-1', 'run-2'])
    subscribeToEvents('sub-run-1', ['run-1'], { eventType: 'metric' }, props.onRunOneEvent)
    subscribeToEvents('sub-run-2', ['run-2'], { eventType: 'metric' }, props.onRunTwoEvent)

    return () => {
      unsubscribeFromEvents('sub-run-1')
      unsubscribeFromEvents('sub-run-2')
    }
  }, [
    props.onRunOneEvent,
    props.onRunTwoEvent,
    setActiveRunIds,
    subscribeToEvents,
    unsubscribeFromEvents,
  ])

  return null
}

function RealTimeConsumerHarness() {
  latestRealTime = useRealTime()
  return null
}

function createControlledStream(request: ControlledStream['request']): ControlledStream {
  const queued: WatchUpdate[] = []
  const waiting: Array<{
    resolve: (value: IteratorResult<WatchUpdate>) => void
    reject: (error: unknown) => void
  }> = []
  let closed = false
  let failure: unknown = null
  const iterable: AsyncIterable<WatchUpdate> = {
    [Symbol.asyncIterator]() {
      return {
        next: () => {
          const queuedUpdate = queued.shift()
          if (queuedUpdate) return Promise.resolve({ done: false, value: queuedUpdate })
          if (failure !== null) return Promise.reject(failure)
          if (closed) return Promise.resolve({ done: true, value: undefined })
          return new Promise<IteratorResult<WatchUpdate>>((resolve, reject) => {
            waiting.push({ resolve, reject })
          })
        },
        return: async () => ({ done: true, value: undefined }),
      }
    },
  }
  return {
    request,
    iterable,
    push(update) {
      const waiter = waiting.shift()
      if (waiter) {
        waiter.resolve({ done: false, value: update })
      } else {
        queued.push(update)
      }
    },
    fail(error) {
      failure = error
      for (const waiter of waiting.splice(0)) {
        waiter.reject(error)
      }
    },
    close() {
      closed = true
      for (const waiter of waiting.splice(0)) {
        waiter.resolve({ done: true, value: undefined })
      }
    },
  }
}

function checkpoint(resumeToken: string): WatchUpdate {
  return {
    $typeName: 'athena.run.v1.WatchRunEventsResponse',
    resumeToken,
  }
}

function metricEvent(runId: string, eventId: bigint, value: number): WatchUpdate {
  return {
    $typeName: 'athena.run.v1.WatchRunEventsResponse',
    event: create(RunEventSchema, {
      eventId,
      runId,
      runSequence: eventId,
      eventName: 'train/loss',
      nodeId: 'train',
      createdAt: timestampFromDate(new Date('2026-03-12T10:00:00Z')),
      display: {
        category: 'metric',
        severity: RunEventDisplaySeverity.INFO,
        summary: 'Metric train/loss',
      },
      payload: {
        case: 'metric',
        value: { value },
      },
    }),
    resumeToken: `re1.event-${eventId}.signature`,
  }
}

function stepEvent(runId: string): WatchUpdate {
  return {
    $typeName: 'athena.run.v1.WatchRunEventsResponse',
    event: create(RunEventSchema, {
      eventId: 3n,
      runId,
      runSequence: 2n,
      eventName: 'node_started',
      nodeId: 'train',
      createdAt: timestampFromDate(new Date('2026-03-12T10:00:02Z')),
      display: {
        category: 'execution',
        severity: RunEventDisplaySeverity.INFO,
        summary: 'Step running',
      },
      payload: {
        case: 'attemptStatus',
        value: { status: AttemptStatus.RUNNING },
      },
    }),
    resumeToken: 're1.step.signature',
  }
}

function terminalEvent(runId: string): WatchUpdate {
  return {
    $typeName: 'athena.run.v1.WatchRunEventsResponse',
    event: create(RunEventSchema, {
      eventId: 4n,
      runId,
      runSequence: 3n,
      eventName: 'run_status',
      createdAt: timestampFromDate(new Date('2026-03-12T10:00:03Z')),
      display: {
        category: 'run',
        severity: RunEventDisplaySeverity.ERROR,
        summary: 'Run failed',
      },
      payload: {
        case: 'runStatus',
        value: {
          status: RunStatus.FAILED,
          isTerminal: true,
          capabilities: {},
        },
      },
    }),
    resumeToken: 're1.terminal.signature',
  }
}

function ScopeHarness({ runIds }: { runIds: string[] }) {
  const realtime = useRealTime()
  latestRealTime = realtime
  const { setActiveRunIds } = realtime

  useEffect(() => {
    setActiveRunIds(runIds)
  }, [runIds, setActiveRunIds])

  return null
}

class TestErrorBoundary extends Component<
  { children: ReactNode; onError: (error: Error) => void },
  { hasError: boolean }
> {
  state = { hasError: false }

  static getDerivedStateFromError() {
    return { hasError: true }
  }

  componentDidCatch(error: Error) {
    this.props.onError(error)
  }

  render() {
    return this.state.hasError ? null : this.props.children
  }
}

function testQueryClient() {
  return new QueryClient({
    defaultOptions: {
      queries: {
        gcTime: Infinity,
        retry: false,
      },
      mutations: {
        gcTime: Infinity,
      },
    },
  })
}

function renderRealTime(ui: ReactNode, queryClient = testQueryClient()) {
  return render(
    <QueryClientProvider client={queryClient}>
      <RealTimeProvider>{ui}</RealTimeProvider>
    </QueryClientProvider>
  )
}

describe('RealTimeContext', () => {
  beforeEach(() => {
    streams = []
    latestRealTime = null
    vi.clearAllMocks()
    mockReconcileRunSnapshotQueries.mockResolvedValue(undefined)
    grpcMocks.unary.mockResolvedValue({
      events: [],
      page: {},
    })
    grpcMocks.serverStream.mockImplementation((
      _method: unknown,
      request: ControlledStream['request'],
    ) => {
      const stream = createControlledStream(request)
      streams.push(stream)
      return stream.iterable
    })
  })

  afterEach(() => {
    streams.forEach((stream) => stream.close())
    vi.useRealTimers()
    vi.restoreAllMocks()
    vi.clearAllMocks()
  })

  it('routes events only to subscriptions whose run scope matches', async () => {
    const onRunOneEvent = vi.fn()
    const onRunTwoEvent = vi.fn()

    renderRealTime(
      <SubscriptionHarness onRunOneEvent={onRunOneEvent} onRunTwoEvent={onRunTwoEvent} />
    )

    await waitFor(() => {
      expect(streams).toHaveLength(1)
    })
    expect(streams[0]?.request.start).toBe(RunEventWatchStart.LATEST)
    expect(grpcMocks.unary).not.toHaveBeenCalled()

    act(() => {
      streams[0]?.push(checkpoint('re1.initial.signature'))
    })
    await waitFor(() => {
      expect(latestRealTime?.connectionState.phase).toBe('connected')
    })
    expect(grpcMocks.unary).toHaveBeenCalledTimes(2)

    act(() => {
      streams[0]?.push(metricEvent('run-2', 1n, 0.42))
    })

    await waitFor(() => {
      expect(onRunTwoEvent).toHaveBeenCalledTimes(1)
    })
    expect(onRunOneEvent).not.toHaveBeenCalled()

    act(() => {
      streams[0]?.push(metricEvent('run-1', 2n, 0.37))
    })

    await waitFor(() => {
      expect(onRunOneEvent).toHaveBeenCalledTimes(1)
    })
    expect(onRunTwoEvent).toHaveBeenCalledTimes(1)
  })

  it('advances the reconnect cursor from a typed checkpoint', async () => {
    const onRunOneEvent = vi.fn()
    const onRunTwoEvent = vi.fn()

    renderRealTime(
      <SubscriptionHarness onRunOneEvent={onRunOneEvent} onRunTwoEvent={onRunTwoEvent} />
    )

    await waitFor(() => {
      expect(streams).toHaveLength(1)
    })

    act(() => {
      streams[0]?.push(checkpoint('re1.checkpoint-vector.signature'))
    })

    await waitFor(() => {
      expect(latestRealTime?.lastEventId).toBe('re1.checkpoint-vector.signature')
    })
    expect(onRunOneEvent).not.toHaveBeenCalled()
    expect(onRunTwoEvent).not.toHaveBeenCalled()

    act(() => latestRealTime?.reconnect())
    await waitFor(() => {
      expect(streams).toHaveLength(2)
    })
    expect(streams[1]?.request.resumeToken).toBe(
      're1.checkpoint-vector.signature',
    )
    expect(streams[1]?.request.start).toBe(RunEventWatchStart.UNSPECIFIED)
  })

  it('finishes snapshot reconciliation before admitting events after the checkpoint', async () => {
    let finishReconciliation: (() => void) | undefined
    mockReconcileRunSnapshotQueries.mockImplementationOnce(() => new Promise<void>((resolve) => {
      finishReconciliation = resolve
    }))
    const onRunOneEvent = vi.fn()
    const onRunTwoEvent = vi.fn()

    renderRealTime(
      <SubscriptionHarness onRunOneEvent={onRunOneEvent} onRunTwoEvent={onRunTwoEvent} />
    )

    await waitFor(() => expect(streams).toHaveLength(1))
    act(() => {
      streams[0]?.push(checkpoint('re1.snapshot-handoff.signature'))
      streams[0]?.push(metricEvent('run-1', 1n, 0.42))
    })

    await waitFor(() => {
      expect(mockReconcileRunSnapshotQueries).toHaveBeenCalledWith(
        expect.any(QueryClient),
        ['run-1', 'run-2'],
      )
    })
    expect(latestRealTime?.connectionState.phase).toBe('connecting')
    expect(onRunOneEvent).not.toHaveBeenCalled()

    act(() => finishReconciliation?.())

    await waitFor(() => {
      expect(latestRealTime?.connectionState.phase).toBe('connected')
      expect(onRunOneEvent).toHaveBeenCalledTimes(1)
    })
  })

  it('keeps signed cursors scoped to the canonical watched run set', async () => {
    const queryClient = testQueryClient()
    const view = renderRealTime(<ScopeHarness runIds={['run-a']} />, queryClient)

    await waitFor(() => {
      expect(streams).toHaveLength(1)
    })
    const scopeAStream = streams[0]
    expect(scopeAStream?.request.runIds).toEqual(['run-a'])

    act(() => {
      scopeAStream?.push(checkpoint('re1.scope-a.initial.signature'))
    })
    await waitFor(() => {
      expect(latestRealTime?.lastEventId).toBe('re1.scope-a.initial.signature')
    })

    view.rerender(
      <QueryClientProvider client={queryClient}>
        <RealTimeProvider>
          <ScopeHarness runIds={['run-b']} />
        </RealTimeProvider>
      </QueryClientProvider>,
    )

    await waitFor(() => {
      expect(streams.some((stream) => stream.request.runIds[0] === 'run-b')).toBe(true)
    })
    const scopeBStream = streams.findLast(
      (stream) => stream.request.runIds[0] === 'run-b',
    )
    expect(scopeBStream?.request).toMatchObject({
      runIds: ['run-b'],
      resumeToken: undefined,
    })
    expect(latestRealTime?.lastEventId).toBeNull()

    act(() => {
      scopeBStream?.push(checkpoint('re1.scope-b.initial.signature'))
    })
    await waitFor(() => {
      expect(latestRealTime?.lastEventId).toBe('re1.scope-b.initial.signature')
    })

    view.rerender(
      <QueryClientProvider client={queryClient}>
        <RealTimeProvider>
          <ScopeHarness runIds={['run-a']} />
        </RealTimeProvider>
      </QueryClientProvider>,
    )

    await waitFor(() => {
      expect(streams.filter((stream) => stream.request.runIds[0] === 'run-a')).toHaveLength(2)
    })
    const returnedScopeAStream = streams.findLast(
      (stream) => stream.request.runIds[0] === 'run-a',
    )
    expect(returnedScopeAStream).not.toBe(scopeAStream)
    expect(returnedScopeAStream?.request.resumeToken).toBeUndefined()
    expect(latestRealTime?.lastEventId).toBeNull()

    act(() => {
      scopeAStream?.push(checkpoint('re1.scope-a.late.signature'))
    })
    await act(async () => {
      await Promise.resolve()
    })
    expect(latestRealTime?.lastEventId).toBeNull()
  })

  it('keeps one cursor and watch for equivalent normalized scopes', async () => {
    const queryClient = testQueryClient()
    const view = renderRealTime(<ScopeHarness runIds={['run-b', 'run-a']} />, queryClient)

    await waitFor(() => {
      expect(streams).toHaveLength(1)
    })
    expect(streams[0]?.request.runIds).toEqual(['run-a', 'run-b'])

    act(() => {
      streams[0]?.push(checkpoint('re1.equivalent.signature'))
    })
    await waitFor(() => {
      expect(latestRealTime?.lastEventId).toBe('re1.equivalent.signature')
    })

    view.rerender(
      <QueryClientProvider client={queryClient}>
        <RealTimeProvider>
          <ScopeHarness runIds={['run-a', 'run-b', 'run-a']} />
        </RealTimeProvider>
      </QueryClientProvider>,
    )

    await new Promise((resolve) => setTimeout(resolve, 400))
    expect(streams).toHaveLength(1)
    expect(latestRealTime?.lastEventId).toBe('re1.equivalent.signature')
  })

  it('shards scopes larger than the governed ten-Run stream limit', async () => {
    const runIds = Array.from({ length: 23 }, (_, index) => `run-${index.toString().padStart(2, '0')}`)
    renderRealTime(<ScopeHarness runIds={runIds} />)

    await waitFor(() => {
      expect(streams).toHaveLength(3)
    })
    expect(streams.map((stream) => stream.request.runIds.length)).toEqual([10, 10, 3])
    expect(streams.flatMap((stream) => stream.request.runIds)).toEqual(runIds)
    expect(streams.every(
      (stream) => stream.request.start === RunEventWatchStart.LATEST,
    )).toBe(true)
  })

  it('gates exact inspector scopes on their own checkpoint and fences resumed generations', async () => {
    const runIds = Array.from({ length: 11 }, (_, index) => `run-${index.toString().padStart(2, '0')}`)
    const view = renderRealTime(<ScopeHarness runIds={runIds} />)
    await waitFor(() => expect(streams).toHaveLength(2))
    const handoffs = vi.fn()
    const events = vi.fn()
    const controller = new AbortController()
    latestRealTime!.subscribeToEvents('inspector', ['run-10'], undefined, events, handoffs)
    const firstSnapshot = vi.fn()
    const waiting = latestRealTime!.waitForRunEventHandoff(['run-10'], controller.signal).then(firstSnapshot)

    act(() => streams[0]!.push(checkpoint('re1.other-shard.signature')))
    await waitFor(() => expect(mockReconcileRunSnapshotQueries).toHaveBeenCalled())
    expect(firstSnapshot).not.toHaveBeenCalled()
    expect(handoffs).toHaveBeenLastCalledWith(expect.objectContaining({ ready: false }))
    // An observation committed before this shard's LATEST checkpoint must be
    // read by the subsequent durable snapshot, not by an earlier query.
    act(() => streams[1]!.push(checkpoint('re1.inspector-shard.signature')))
    await act(async () => { await waiting })
    expect(firstSnapshot).toHaveBeenCalledTimes(1)
    const firstGeneration = firstSnapshot.mock.calls[0][0]
    expect(handoffs).toHaveBeenLastCalledWith({ generation: firstGeneration, ready: true, error: null })

    act(() => latestRealTime!.reconnect())
    await waitFor(() => expect(streams).toHaveLength(4))
    expect(streams[3]!.request.resumeToken).toBe('re1.inspector-shard.signature')
    expect(handoffs).toHaveBeenLastCalledWith(expect.objectContaining({ ready: false }))
    const resumedSnapshot = vi.fn()
    const resumed = latestRealTime!.waitForRunEventHandoff(['run-10'], controller.signal).then(resumedSnapshot)
    act(() => {
      streams[1]!.push(metricEvent('run-10', 9n, 99)) // cancelled generation
      streams[3]!.push(checkpoint('re1.resumed.signature'))
      streams[3]!.push(metricEvent('run-10', 10n, 1))
    })
    await act(async () => { await resumed })
    await waitFor(() => expect(events).toHaveBeenCalledTimes(1))
    expect(events.mock.calls[0][0].id).toBe('10')
    expect(resumedSnapshot.mock.calls[0][0]).not.toBe(firstGeneration)
    // Its unrelated shard is still connecting; global connection state would
    // incorrectly block this already-established exact scope.
    expect(latestRealTime!.isConnected).toBe(false)
    controller.abort()
    view.unmount()
  })

  it('cancels checkpoint waiters and reports a terminal failure only to affected Runs', async () => {
    const view = renderRealTime(<ScopeHarness runIds={['run-a']} />)
    await waitFor(() => expect(streams).toHaveLength(1))
    const controller = new AbortController()
    const cancelled = latestRealTime!.waitForRunEventHandoff(['run-a'], controller.signal)
    controller.abort(new Error('inspector disposed'))
    await expect(cancelled).rejects.toThrow('inspector disposed')
    const waiting = latestRealTime!.waitForRunEventHandoff(['run-a'], new AbortController().signal)
    const failure = expect(waiting).rejects.toThrow('scope revoked')
    act(() => streams[0]!.fail(governedGrpcError(7, 'scope revoked', false)))
    await failure
    view.unmount()
  })

  it('keeps a terminal shard visible when a healthy sibling advances beyond ten Runs', async () => {
    const runIds = Array.from({ length: 11 }, (_, index) => `run-${index.toString().padStart(2, '0')}`)
    renderRealTime(<ScopeHarness runIds={runIds} />)

    await waitFor(() => {
      expect(streams).toHaveLength(2)
    })
    expect(streams.map((stream) => stream.request.runIds.length)).toEqual([10, 1])

    act(() => {
      streams[0]?.push(checkpoint('re1.first-shard.signature'))
      streams[1]?.push(checkpoint('re1.second-shard.signature'))
    })
    await waitFor(() => {
      expect(latestRealTime?.connectionState.phase).toBe('connected')
    })

    act(() => {
      streams[0]?.fail(governedGrpcError(3, 'first shard terminal failure', false))
    })
    await waitFor(() => {
      expect(latestRealTime?.connectionState).toEqual({
        phase: 'terminal',
        error: 'first shard terminal failure',
        retryAttempt: 0,
      })
    })

    act(() => {
      streams[1]?.push(checkpoint('re1.healthy-shard-after-terminal.signature'))
    })
    await waitFor(() => {
      expect(latestRealTime?.lastEventId).toBe(
        're1.healthy-shard-after-terminal.signature',
      )
    })
    expect(latestRealTime?.connectionState).toEqual({
      phase: 'terminal',
      error: 'first shard terminal failure',
      retryAttempt: 0,
    })
  })

  it.each([
    [3, CursorFailureReason.INVALID],
    [9, CursorFailureReason.OUTSIDE_RETENTION],
  ])(
    'replaces an unusable governed cursor through LATEST plus durable history (code %s)',
    async (code, reason) => {
      vi.useFakeTimers()
      vi.spyOn(Math, 'random').mockReturnValue(0)
      const view = renderRealTime(<ScopeHarness runIds={['run-a']} />)

      const handoffs = vi.fn()
      latestRealTime!.subscribeToEvents('reset-inspector', ['run-a'], undefined, () => {}, handoffs)

      await act(async () => {
        await Promise.resolve()
        await Promise.resolve()
      })
      act(() => streams[0]?.push(checkpoint('re1.before-cursor-failure.signature')))
      await act(async () => {
        await Promise.resolve()
        await Promise.resolve()
        await Promise.resolve()
      })
      expect(latestRealTime?.connectionState.phase).toBe('connected')
      expect(grpcMocks.unary).toHaveBeenCalledTimes(1)
      const originalGeneration = handoffs.mock.calls.at(-1)![0].generation

      act(() => {
        streams[0]?.fail(governedGrpcError(
          code,
          'governed cursor cannot resume',
          false,
          [{ kind: 'cursor_failure', reason }],
        ))
      })
      await act(async () => {
        await Promise.resolve()
      })
      expect(latestRealTime?.connectionState.phase).toBe('retrying')
      expect(handoffs).toHaveBeenLastCalledWith(expect.objectContaining({ ready: false }))

      await act(async () => {
        vi.advanceTimersByTime(500)
        await Promise.resolve()
        await Promise.resolve()
      })
      expect(streams).toHaveLength(2)
      expect(streams[1]?.request).toMatchObject({
        runIds: ['run-a'],
        resumeToken: undefined,
        start: RunEventWatchStart.LATEST,
      })

      act(() => streams[1]?.push(checkpoint('re1.after-cursor-failure.signature')))
      await act(async () => {
        await Promise.resolve()
        await Promise.resolve()
        await Promise.resolve()
      })
      expect(grpcMocks.unary).toHaveBeenCalledTimes(2)
      expect(latestRealTime?.connectionState.phase).toBe('connected')
      expect(handoffs).toHaveBeenLastCalledWith(expect.objectContaining({ ready: true }))
      expect(handoffs.mock.calls.at(-1)![0].generation).not.toBe(originalGeneration)
      view.unmount()
    },
  )

  it('does not reinterpret a first-request cursor status as recoverable', async () => {
    vi.useFakeTimers()
    const view = renderRealTime(<ScopeHarness runIds={['run-a']} />)

    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })
    act(() => {
      streams[0]?.fail(governedGrpcError(
        3,
        'initial watch rejected',
        false,
        [{
          kind: 'cursor_failure',
          reason: CursorFailureReason.INVALID,
        }],
      ))
    })
    await act(async () => {
      await Promise.resolve()
    })

    expect(latestRealTime?.connectionState).toMatchObject({
      phase: 'terminal',
      error: 'initial watch rejected',
    })
    expect(streams).toHaveLength(1)
    view.unmount()
  })

  it('compacts the live overlap only after durable history covers 500 events', async () => {
    const queryClient = testQueryClient()
    const covered = metricEvent('run-a', 500n, 0.5).event!
    grpcMocks.unary
      .mockResolvedValueOnce({ events: [], page: {} })
      .mockResolvedValueOnce({ events: [covered], page: {} })
    renderRealTime(<ScopeHarness runIds={['run-a']} />, queryClient)

    await waitFor(() => expect(streams).toHaveLength(1))
    act(() => streams[0]?.push(checkpoint('re1.buffer-start.signature')))
    await waitFor(() => {
      expect(latestRealTime?.connectionState.phase).toBe('connected')
    })
    expect(grpcMocks.unary).toHaveBeenCalledTimes(1)

    act(() => {
      for (let id = 1n; id <= 500n; id += 1n) {
        streams[0]?.push(metricEvent('run-a', id, Number(id)))
      }
    })

    await waitFor(() => {
      expect(grpcMocks.unary).toHaveBeenCalledTimes(2)
      expect(queryClient.getQueryData<Event[]>(runKeys.liveEvents('run-a'))).toEqual([])
    })
    const history = queryClient.getQueryData<{
      pages: Array<{ events: Event[] }>
    }>(runKeys.events('run-a'))
    expect(history?.pages[0]?.events.map((event) => event.id)).toEqual(['500'])
  })

  it('retries retryable failures beyond ten attempts with bounded equal jitter', async () => {
    vi.useFakeTimers()
    vi.spyOn(Math, 'random').mockReturnValue(0)
    const view = renderRealTime(<ScopeHarness runIds={['run-a']} />)

    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })
    expect(streams).toHaveLength(1)

    for (let attempt = 1; attempt <= 11; attempt += 1) {
      act(() => {
        streams.at(-1)?.fail(governedGrpcError(14, 'temporarily unavailable', true))
      })
      await act(async () => {
        await Promise.resolve()
      })
      expect(latestRealTime?.connectionState).toMatchObject({
        phase: 'retrying',
        retryAttempt: attempt,
      })

      const ceiling = Math.min(1_000 * 2 ** (attempt - 1), 30_000)
      await act(async () => {
        vi.advanceTimersByTime(ceiling / 2)
        await Promise.resolve()
        await Promise.resolve()
      })
      expect(streams).toHaveLength(attempt + 1)
    }

    expect(latestRealTime?.connectionState).toMatchObject({
      phase: 'retrying',
      retryAttempt: 11,
    })
    view.unmount()
    expect(vi.getTimerCount()).toBe(0)
  })

  it.each([1, 3, 8, 14])(
    'retries when the canonical Failure is retryable regardless of gRPC code %s',
    async (code) => {
    vi.useFakeTimers()
    vi.spyOn(Math, 'random').mockReturnValue(0)
    const view = renderRealTime(<ScopeHarness runIds={['run-a']} />)

    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })
    act(() => {
      streams[0]?.fail(governedGrpcError(code, 'retryable', true))
    })
    await act(async () => {
      await Promise.resolve()
    })
    expect(latestRealTime?.connectionState.phase).toBe('retrying')

    await act(async () => {
      vi.advanceTimersByTime(500)
      await Promise.resolve()
      await Promise.resolve()
    })
    expect(streams).toHaveLength(2)
    view.unmount()
    },
  )

  it.each([2, 14])(
    'stops when the canonical Failure is non-retryable regardless of gRPC code %s',
    async (code) => {
      vi.useFakeTimers()
      const view = renderRealTime(<ScopeHarness runIds={['run-a']} />)

      await act(async () => {
        await Promise.resolve()
        await Promise.resolve()
      })
      act(() => {
        streams[0]?.fail(governedGrpcError(code, 'terminal protocol failure', false))
      })
      await act(async () => {
        await Promise.resolve()
      })
      expect(latestRealTime?.connectionState).toMatchObject({
        phase: 'terminal',
        error: 'terminal protocol failure',
      })
      expect(vi.getTimerCount()).toBeLessThanOrEqual(1)

      act(() => latestRealTime?.reconnect())
      await act(async () => {
        await Promise.resolve()
        await Promise.resolve()
      })
      expect(streams).toHaveLength(2)
      view.unmount()
    },
  )

  it('stops retrying a permanently oversized watch scope classified by Failure', async () => {
    vi.useFakeTimers()
    const view = renderRealTime(<ScopeHarness runIds={['run-a']} />)

    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })
    act(() => {
      streams[0]?.fail(new GrpcWebError(
        8,
        'WatchRunEvents accepts at most ten Run IDs',
        new Map(),
        [{
          kind: 'failure',
          failure: {
            kind: 'resource_exhausted',
            code: 'watch_run_id_limit_exceeded',
            message: 'WatchRunEvents accepts at most ten Run IDs',
            retryable: false,
            certainty: 'known',
          },
        }],
      ))
    })
    await act(async () => {
      await Promise.resolve()
    })

    expect(latestRealTime?.connectionState).toMatchObject({
      phase: 'terminal',
      error: 'WatchRunEvents accepts at most ten Run IDs',
    })
    expect(streams).toHaveLength(1)
    view.unmount()
  })

  it('retries transport failures regardless of their fallback gRPC code', async () => {
    vi.useFakeTimers()
    vi.spyOn(Math, 'random').mockReturnValue(0)
    const view = renderRealTime(<ScopeHarness runIds={['run-a']} />)

    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })
    act(() => {
      streams[0]?.fail(new GrpcWebError(
        7,
        'intermediary disconnected',
        new Map(),
        [],
        'transport',
      ))
    })
    await act(async () => {
      await Promise.resolve()
    })
    expect(latestRealTime?.connectionState).toMatchObject({
      phase: 'retrying',
      retryAttempt: 1,
    })

    await act(async () => {
      vi.advanceTimersByTime(500)
      await Promise.resolve()
      await Promise.resolve()
    })
    expect(streams).toHaveLength(2)
    view.unmount()
  })

  it('terminalizes malformed protocol responses even with a retryable gRPC code', async () => {
    vi.useFakeTimers()
    const view = renderRealTime(<ScopeHarness runIds={['run-a']} />)

    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })
    act(() => {
      streams[0]?.fail(new GrpcWebError(
        14,
        'invalid gRPC-Web frame',
        new Map(),
        [],
        'protocol',
      ))
    })
    await act(async () => {
      await Promise.resolve()
    })

    expect(latestRealTime?.connectionState).toMatchObject({
      phase: 'terminal',
      error: 'invalid gRPC-Web frame',
    })
    expect(streams).toHaveLength(1)
    view.unmount()
  })

  it('resets retry backoff after a valid checkpoint and reuses its cursor', async () => {
    vi.useFakeTimers()
    vi.spyOn(Math, 'random').mockReturnValue(0)
    const view = renderRealTime(<ScopeHarness runIds={['run-a']} />)

    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })
    act(() => streams[0]?.fail(governedGrpcError(14, 'first outage', true)))
    await act(async () => {
      await Promise.resolve()
      vi.advanceTimersByTime(500)
      await Promise.resolve()
      await Promise.resolve()
    })
    expect(streams).toHaveLength(2)

    act(() => streams[1]?.push(checkpoint('re1.recovered.signature')))
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
      await Promise.resolve()
    })
    expect(latestRealTime?.connectionState.phase).toBe('connected')

    act(() => streams[1]?.fail(governedGrpcError(14, 'second outage', true)))
    await act(async () => {
      await Promise.resolve()
    })
    expect(latestRealTime?.connectionState).toMatchObject({
      phase: 'retrying',
      retryAttempt: 1,
    })
    await act(async () => {
      vi.advanceTimersByTime(500)
      await Promise.resolve()
      await Promise.resolve()
    })
    expect(streams[2]?.request.resumeToken).toBe('re1.recovered.signature')
    view.unmount()
  })

  it('throws when used outside a RealTimeProvider', () => {
    const onError = vi.fn()
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    const preventUncaughtLog = (event: ErrorEvent) => {
      event.preventDefault()
    }
    window.addEventListener('error', preventUncaughtLog)

    try {
      render(
        <TestErrorBoundary onError={onError}>
          <RealTimeConsumerHarness />
        </TestErrorBoundary>
      )
      expect(onError).toHaveBeenCalledWith(
        expect.objectContaining({
          message: 'useRealTime must be used within a RealTimeProvider',
        })
      )
    } finally {
      window.removeEventListener('error', preventUncaughtLog)
      consoleError.mockRestore()
    }
  })

  it('clears pending timers when the provider unmounts', async () => {
    vi.useFakeTimers()

    const onRunOneEvent = vi.fn()
    const onRunTwoEvent = vi.fn()
    const view = renderRealTime(
      <SubscriptionHarness onRunOneEvent={onRunOneEvent} onRunTwoEvent={onRunTwoEvent} />
    )

    await act(async () => {
      await Promise.resolve()
    })

    expect(streams).toHaveLength(1)

    act(() => {
      streams[0]?.push(checkpoint('re1.timer-test.signature'))
    })
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
      await Promise.resolve()
    })
    expect(latestRealTime?.connectionState.phase).toBe('connected')

    act(() => {
      streams[0]?.push(stepEvent('run-1'))
    })

    await act(async () => {
      await Promise.resolve()
    })
    expect(vi.getTimerCount()).toBeGreaterThan(0)

    view.unmount()

    expect(vi.getTimerCount()).toBe(0)
  })

  it('invalidates detailed state after a terminal journal event', async () => {
    vi.useFakeTimers()
    const queryClient = testQueryClient()
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')
    renderRealTime(
      <SubscriptionHarness onRunOneEvent={vi.fn()} onRunTwoEvent={vi.fn()} />,
      queryClient,
    )

    await act(async () => {
      await Promise.resolve()
    })
    expect(streams).toHaveLength(1)

    act(() => {
      streams[0]?.push(checkpoint('re1.terminal-test.signature'))
    })
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
      await Promise.resolve()
    })
    expect(latestRealTime?.connectionState.phase).toBe('connected')

    act(() => {
      streams[0]?.push(terminalEvent('run-1'))
    })

    await act(async () => {
      await Promise.resolve()
      vi.advanceTimersByTime(500)
    })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: ['runs', 'run-1'], exact: true })
    expect(invalidate).toHaveBeenCalledWith({ predicate: expect.any(Function) })
  })
})
