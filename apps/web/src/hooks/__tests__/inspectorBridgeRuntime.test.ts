import { afterEach, describe, expect, it, vi } from 'vitest'

import bridgeSource from '@athena/inspector-assets/lib/bridge.js?raw'
import uiSource from '@athena/inspector-assets/lib/ui.js?raw'
import { parseInspectorMessage } from '@/types/inspector'

interface TestBridge {
  _dispatch: (message: Record<string, unknown>) => void
  _pending: Record<string, unknown>
  inspectorId: string | null
  ready: () => TestBridge
  listSeries: (options: Record<string, unknown>) => Promise<unknown>
  readPoints: (request: Record<string, unknown>) => Promise<unknown>
  fetchArtifact: (artifactId: string) => Promise<unknown>
  getArtifactMeta: (artifactId: string) => Promise<unknown>
  getRunProfile: (runId: string, options?: { signal?: AbortSignal }) => Promise<unknown>
  queryEvents: (
    runIds: string | string[],
    filter?: Record<string, unknown>,
    limit?: number,
  ) => Promise<unknown>
  searchArtifacts: (filter?: Record<string, unknown>) => Promise<unknown>
  subscribeEvents: (
    runIds: string | string[],
    filter: Record<string, unknown>,
    callback: (event: Record<string, unknown>) => void,
    onHandoff?: (handoff: Record<string, unknown>) => void,
  ) => string
  watchPoints: (
    options: Record<string, unknown>,
    callback: (update: Record<string, unknown>) => void,
  ) => string
  unsubscribeEvents: (subscriptionId: string) => void
  reportError: (error: unknown, recoverable?: boolean) => void
  saveState: (state: Record<string, unknown>) => void
  clearState: () => void
  getRunColor: (runId: string) => string
}

function createBridge() {
  const postMessage = vi.fn()
  const parentWindow = { postMessage }
  let messageHandler: ((event: MessageEvent) => void) | undefined
  const windowStub = {
    addEventListener: vi.fn((_type: string, handler: (event: MessageEvent) => void) => {
      messageHandler = handler
    }),
    parent: parentWindow,
  }
  const Bridge = new Function(
    'window',
    'athena',
    'THEME',
    `${bridgeSource}\nreturn AthenaBridge;`,
  )(windowStub, {}, {}) as new () => TestBridge
  const bridge = new Bridge()
  return {
    bridge,
    postMessage,
    emitParentMessage(data: unknown) {
      messageHandler?.({ source: parentWindow, data } as unknown as MessageEvent)
    },
    emitForeignMessage(data: unknown) {
      messageHandler?.({ source: {}, data } as unknown as MessageEvent)
    },
  }
}

function createSeriesListHarness(options: Record<string, unknown> = { run_ids: ['run-1'], limit: 1000 }) {
  const postMessage = vi.fn()
  let state: Record<string, unknown> = { series: [], loading: true, error: null }
  const windowStub = { addEventListener: vi.fn(), parent: { postMessage } }
  const runtime = new Function('window', 'athena', 'THEME',
    `${bridgeSource}\nreturn { AthenaBridge, observeSeriesList };`)(windowStub, {}, {})
  const bridge = new runtime.AthenaBridge() as TestBridge
  const cleanup = runtime.observeSeriesList(bridge, options, (change: unknown) => {
    state = { ...state, ...(typeof change === 'function' ? change(state) : change) }
  })
  const subscription = postMessage.mock.calls.find(([message]) => message.type === 'subscribe_events')?.[0]
  bridge._dispatch({ type: 'subscription_handoff', subscription_id: subscription.subscription_id, generation: 'initial', ready: true, error: null })
  return { bridge, cleanup, postMessage, read: () => [{ series: state.series, next_cursor: null }, state.loading, state.error] as [{ series: Array<{ key: { node_id: string } }> }, boolean, unknown] }
}

function createHookHarness() {
  const effects: Array<() => void | (() => void)> = []
  const state: unknown[] = []
  const refs: Array<{ current: unknown }> = []
  let stateIndex = 0
  let refIndex = 0
  const athena = {
    useState(initial: unknown) {
      const index = stateIndex++
      if (index >= state.length) state[index] = initial
      return [state[index], (next: unknown) => {
        state[index] = typeof next === 'function'
          ? (next as (previous: unknown) => unknown)(state[index])
          : next
      }]
    },
    useRef(initial: unknown) {
      const index = refIndex++
      if (index >= refs.length) refs[index] = { current: initial }
      return refs[index]
    },
    useEffect(effect: () => void | (() => void)) {
      effects.push(effect)
    },
  }
  const runtime = new Function(
    'window',
    'athena',
    'THEME',
    `${bridgeSource}\nreturn { useArtifact, useArtifacts, useEvents, useMetricSeries };`,
  )({ addEventListener: vi.fn(), parent: { postMessage: vi.fn() } }, athena, {}) as {
    useMetricSeries: (bridge: unknown, options: Record<string, unknown>) => unknown[]
    useArtifact: (bridge: unknown, artifactId: string) => unknown
    useArtifacts: (bridge: unknown, filter?: Record<string, unknown>) => unknown
    useEvents: (
      bridge: unknown,
      runIds: string[],
      filter?: Record<string, unknown>,
      limit?: number,
    ) => unknown
  }
  return {
    runtime,
    effects,
    state,
    rerender<T>(render: () => T): T {
      stateIndex = 0
      refIndex = 0
      return render()
    },
  }
}

async function flushPromises() {
  await Promise.resolve()
  await Promise.resolve()
}

function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (error: unknown) => void
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise
    reject = rejectPromise
  })
  return { promise, resolve, reject }
}

afterEach(() => {
  vi.useRealTimers()
})

describe('inspector metric series bridge', () => {
  it.each([null, { inputs: { learning_rate: 0.1 } }])('reads a run profile on demand without caching: %j', async profile => {
    const { bridge, postMessage, emitParentMessage } = createBridge()
    expect(postMessage).not.toHaveBeenCalled()
    for (let i = 0; i < 2; i++) {
      const pending = bridge.getRunProfile('run-1')
      const request = postMessage.mock.calls.at(-1)![0]
      expect(parseInspectorMessage(request)).toEqual({ type: 'get_run_profile', request_id: request.request_id, run_id: 'run-1' })
      emitParentMessage({ type: 'run_profile', request_id: request.request_id, profile })
      await expect(pending).resolves.toEqual(profile)
    }
    expect(postMessage).toHaveBeenCalledTimes(2)
    expect(bridge._pending).toEqual({})
    expect(parseInspectorMessage({ type: 'get_run_profile', request_id: 'bad', run_id: [] })).toBeNull()
  })

  it('cancels a profile read through the shared request protocol and ignores late data', async () => {
    const { bridge, postMessage, emitParentMessage } = createBridge()
    const controller = new AbortController()
    const pending = bridge.getRunProfile('run-1', { signal: controller.signal })
    const rejected = expect(pending).rejects.toMatchObject({ name: 'AbortError' })
    const { request_id } = postMessage.mock.calls[0][0]
    controller.abort()
    await rejected
    expect(postMessage.mock.calls[1][0]).toEqual({ type: 'cancel_request', request_id })
    emitParentMessage({ type: 'run_profile', request_id, profile: { late: true } })
    expect(bridge._pending).toEqual({})
    expect(postMessage).toHaveBeenCalledTimes(2)
  })

  it('keeps node identity in metric picker selections', () => {
    const selectionId = new Function(
      'athena',
      'THEME',
      `${uiSource}\nreturn metricPickerSelectionId;`,
    )({}, {}) as (metric: { node_id: string | null; name: string }) => string

    expect(selectionId({ node_id: 'train', name: 'loss' }))
      .not.toBe(selectionId({ node_id: 'validate', name: 'loss' }))
    expect(selectionId({ node_id: 'train', name: 'loss' }))
      .toBe(JSON.stringify(['train', 'loss']))
  })

  it('announces readiness and accepts validated parent initialization', () => {
    const { bridge, postMessage, emitParentMessage } = createBridge()

    bridge.ready()
    expect(postMessage).toHaveBeenLastCalledWith({
      type: 'ready',
    }, '*')

    emitParentMessage({
      type: 'init',
      subscription_generation: 1,
      inspector_id: 'inspector-1',
      lab_id: 'lab-1',
      inputs: {},
      runs: [],
      saved_state: null,
    })
    expect(bridge.inspectorId).toBe('inspector-1')
    expect(postMessage).toHaveBeenCalledTimes(1)
  })

  it('restores imperative watches only for admitted runs and a new subscription generation', () => {
    const { bridge, postMessage, emitParentMessage } = createBridge()
    const init = (generation: number) => emitParentMessage({ type: 'init', subscription_generation: generation,
      inspector_id: 'test', lab_id: 'lab', inputs: {}, runs: [{ id: 'run-1' }], saved_state: null })
    init(1)
    const eventId = bridge.subscribeEvents(['run-1'], {}, vi.fn())
    bridge.subscribeEvents(['run-2'], {}, vi.fn())
    const metricId = bridge.watchPoints({ series: [{ run_id: 'run-1', node_id: 'train', name: 'loss' }] }, vi.fn())
    const removedId = bridge.subscribeEvents(['run-1'], {}, vi.fn())
    bridge.unsubscribeEvents(removedId)
    postMessage.mockClear()
    init(1)
    expect(postMessage).not.toHaveBeenCalled()
    init(2)
    expect(postMessage.mock.calls.map(([message]) => message.subscription_id)).toEqual([eventId, metricId])
    postMessage.mockClear()
    bridge.unsubscribeEvents(eventId)
    bridge.unsubscribeEvents(metricId)
    postMessage.mockClear()
    init(3)
    expect(postMessage).not.toHaveBeenCalled()
  })

  it('does not revive empty subscriptions when the admitted selection changes', () => {
    const { bridge, postMessage, emitParentMessage } = createBridge()
    const init = (ids: string[]) => emitParentMessage({ type: 'init', subscription_generation: 1,
      inspector_id: 'test', lab_id: 'lab', runs: ids.map(id => ({ id })), inputs: {}, saved_state: null })
    init(['A', 'B'])
    const empty = bridge.subscribeEvents([], {}, () => {})
    bridge.unsubscribeEvents(empty)
    expect(postMessage).not.toHaveBeenCalled()
    bridge.subscribeEvents(['B'], {}, () => {})
    postMessage.mockClear()
    init(['B', 'C'])
    expect(postMessage).not.toHaveBeenCalled()
    postMessage.mockClear()
    init(['C', 'B'])
    expect(postMessage).not.toHaveBeenCalled()
  })

  it.each([undefined, -1, 1.5, '1'])('rejects initialization without a valid subscription generation (%s)', (generation) => {
    const { bridge, emitParentMessage } = createBridge()
    emitParentMessage({ type: 'init', subscription_generation: generation,
      inspector_id: 'test', lab_id: 'lab', inputs: {}, runs: [], saved_state: null })
    expect(bridge.inspectorId).toBeNull()
  })

  it('ignores foreign-window and malformed parent messages', () => {
    const { bridge, emitParentMessage, emitForeignMessage } = createBridge()

    emitForeignMessage({
      type: 'init',
      subscription_generation: 1,
      inspector_id: 'foreign',
      lab_id: 'lab-1',
      inputs: {},
      runs: [],
      saved_state: null,
    })
    emitParentMessage({
      type: 'init',
      subscription_generation: 1,
      inspector_id: 'malformed',
      lab_id: 'lab-1',
      inputs: {},
      runs: 'not-an-array',
      saved_state: null,
    })

    expect(bridge.inspectorId).toBeNull()
  })

  it('requires explicit run scope for metric discovery', async () => {
    const { bridge, postMessage } = createBridge()

    await expect(bridge.listSeries({}))
      .rejects.toThrow('listSeries requires a run ID array')
    expect(postMessage).not.toHaveBeenCalled()
  })

  it('returns empty reads without sending requests for an explicit empty selection', async () => {
    const { bridge, postMessage, emitParentMessage } = createBridge()
    emitParentMessage({ type: 'init', subscription_generation: 1, inspector_id: 'test',
      lab_id: 'lab', runs: [{ id: 'A' }], inputs: {}, saved_state: null })
    await expect(bridge.listSeries({ run_ids: [] })).resolves.toEqual({ series: [], next_cursor: null })
    await expect(bridge.queryEvents([])).resolves.toEqual({ events: [] })
    for (const selection of ['page', 'latest_per_run']) {
      await expect(bridge.searchArtifacts({ run_ids: [], selection }))
        .resolves.toEqual({ artifacts: [], next_cursor: null })
    }
    expect(postMessage).not.toHaveBeenCalled()
  })

  it('cancels replaced-context queries without reporting errors or accepting late replies', async () => {
    const { bridge, emitParentMessage, postMessage } = createBridge()
    const init = (generation: number, ids: string[]) => emitParentMessage({
      type: 'init', subscription_generation: generation, inspector_id: 'test', lab_id: 'lab',
      runs: ids.map(id => ({ id, name: id, color: '#123456' })), inputs: {}, saved_state: null,
    })
    init(1, ['run-1'])
    const old = bridge.listSeries({ run_ids: ['run-1'] })
    const oldId = postMessage.mock.calls.at(-1)![0].request_id
    const cancelled = expect(old).rejects.toMatchObject({ name: 'AbortError' })
    init(2, ['run-1', 'run-2', 'run-3', 'run-4', 'run-5'])
    await cancelled
    expect(bridge._pending).toEqual({})
    expect(postMessage.mock.calls.some(([message]) => message.type === 'inspector_error')).toBe(false)

    const intermediate = bridge.listSeries({ run_ids: ['run-1', 'run-2'] })
    const intermediateCancelled = expect(intermediate).rejects.toMatchObject({ name: 'AbortError' })
    init(3, ['run-1'])
    await intermediateCancelled
    const current = bridge.listSeries({ run_ids: ['run-1'] })
    const currentId = postMessage.mock.calls.at(-1)![0].request_id
    init(3, ['run-1']) // Input-only init must not cancel current work.
    emitParentMessage({ type: 'series_list', request_id: oldId, series: [], next_cursor: null })
    expect(Object.keys(bridge._pending)).toEqual([currentId])
    emitParentMessage({ type: 'series_list', request_id: currentId, series: [], next_cursor: null })
    await expect(current).resolves.toEqual({ series: [], next_cursor: null })
    expect(bridge._pending).toEqual({})
  })

  it('lists series and clears both pending callbacks', async () => {
    const { bridge, postMessage } = createBridge()
    const options = { run_ids: ['run-1'], metric_names: ['train/loss'] }
    const pending = bridge.listSeries(options)
    const request = postMessage.mock.calls[0][0] as { request_id: string }
    expect(parseInspectorMessage(request)).toEqual(request)
    const series = [{ key: { run_id: 'run-1', node_id: 'train', name: 'train/loss' } }]

    bridge._dispatch({
      type: 'series_list',
      request_id: request.request_id,
      series,
      next_cursor: 'cursor-2',
    })

    await expect(pending).resolves.toEqual({ series, next_cursor: 'cursor-2' })
    expect(bridge._pending).toEqual({})
  })

  it('rejects request-scoped errors', async () => {
    const { bridge, postMessage } = createBridge()
    const pending = bridge.listSeries({ run_ids: ['run-1'] })
    const rejection = expect(pending).rejects.toMatchObject({
      code: 'LIST_SERIES_ERROR',
      message: 'series unavailable',
    })
    const request = postMessage.mock.calls[0][0] as { request_id: string }

    bridge._dispatch({
      type: 'error',
      request_id: request.request_id,
      code: 'LIST_SERIES_ERROR',
      message: 'series unavailable',
    })

    await rejection
    expect(bridge._pending).toEqual({})
  })

  it('waits through parent coordination and preserves a parent deadline error', async () => {
    vi.useFakeTimers()
    const { bridge, postMessage } = createBridge()
    const pending = bridge.listSeries({ run_ids: ['run-1'] })
    const request = postMessage.mock.calls[0][0]
    await vi.advanceTimersByTimeAsync(60_000)
    expect(bridge._pending).not.toEqual({})
    const rejection = expect(pending).rejects.toThrow('deadline exceeded')
    bridge._dispatch({ type: 'error', request_id: request.request_id, code: 'TIMEOUT', message: 'deadline exceeded' })
    await rejection
    expect(bridge._pending).toEqual({})
  })

  it('returns canonical artifact values without wire-envelope fields', async () => {
    const { bridge, postMessage } = createBridge()
    const artifact = {
      id: 'artifact-1',
      name: 'summary.json',
      run_id: 'run-1',
      format: 'json',
      mime_type: 'application/json',
      node_id: 'evaluate',
      tags: ['summary'],
      metadata: {},
      size_bytes: 12,
      content_hash: 'sha256:abc',
      created_at: '2026-09-20T00:00:00Z',
    }

    const fetchPending = bridge.fetchArtifact(artifact.id)
    const fetchRequest = postMessage.mock.calls[0][0] as Record<string, unknown>
    expect(fetchRequest).not.toHaveProperty('as_json')
    bridge._dispatch({
      type: 'artifact_data',
      request_id: fetchRequest.request_id,
      artifact,
      data: false,
    })
    await expect(fetchPending).resolves.toEqual({ artifact, data: false })

    const metaPending = bridge.getArtifactMeta(artifact.id)
    const metaRequest = postMessage.mock.calls[1][0] as Record<string, unknown>
    bridge._dispatch({
      type: 'artifact_meta',
      request_id: metaRequest.request_id,
      artifact,
    })
    await expect(metaPending).resolves.toEqual(artifact)
  })

  it('keeps falsy artifact data and ignores completion after cleanup', async () => {
    const first = deferred<{ artifact: Record<string, unknown>; data: unknown }>()
    const { runtime, effects, rerender } = createHookHarness()
    const bridge = { on: vi.fn(), off: vi.fn(), reportError: vi.fn(), fetchArtifact: vi.fn(() => first.promise) }
    runtime.useArtifact(bridge, 'artifact-1')
    const cleanups = effects.map(effect => effect())
    first.resolve({ artifact: { id: 'artifact-1' }, data: false })
    await Promise.resolve()
    expect(rerender(() => runtime.useArtifact(bridge, 'artifact-1'))).toEqual({ artifact: { id: 'artifact-1' }, data: false, loading: false, error: null })

    cleanups.forEach(cleanup => { if (typeof cleanup === 'function') cleanup() })
    const second = deferred<{ artifact: Record<string, unknown>; data: unknown }>()
    bridge.fetchArtifact.mockReturnValue(second.promise)
    const nextHarness = createHookHarness()
    nextHarness.runtime.useArtifact(bridge, 'artifact-2')
    const nextCleanups = nextHarness.effects.map(effect => effect())
    nextCleanups.forEach(cleanup => { if (typeof cleanup === 'function') cleanup() })
    second.resolve({ artifact: { id: 'artifact-2' }, data: 0 })
    await Promise.resolve()
    expect(nextHarness.rerender(() => nextHarness.runtime.useArtifact(bridge, 'artifact-2'))).toEqual({ artifact: null, data: null, loading: true, error: null })
  })

  it('projects parent artifact state and disposes its subscription', () => {
    const { bridge, postMessage, emitParentMessage } = createBridge()
    const { runtime, effects, rerender } = createHookHarness()
    runtime.useArtifacts(bridge, { run_ids: ['run-1'], tags: ['summary'] })
    const cleanups = effects.map(effect => effect())
    const cleanup = () => cleanups.forEach(stop => { if (typeof stop === 'function') stop() })
    const request = postMessage.mock.calls[0][0]
    expect(parseInspectorMessage(request)).toEqual(request)
    expect(request.type).toBe('watch_artifacts')
    emitParentMessage({ type: 'artifact_watch', subscription_id: request.subscription_id,
      artifacts: [{ id: 'one' }], next_cursor: 'next', loading: false, error: null })
    expect(rerender(() => runtime.useArtifacts(bridge, { run_ids: ['run-1'], tags: ['summary'] }))).toMatchObject({ artifacts: [{ id: 'one' }], next_cursor: 'next', loading: false, error: null })
    if (typeof cleanup === 'function') cleanup()
    expect(postMessage).toHaveBeenLastCalledWith({ type: 'unsubscribe_events', subscription_id: request.subscription_id }, '*')
  })

  it('renders parent-owned artifact failures without reporting them back, including explicit caller reports', () => {
    const { bridge, postMessage, emitParentMessage } = createBridge()
    const { runtime, effects, rerender } = createHookHarness()
    runtime.useArtifacts(bridge, { run_ids: ['run-1'] })
    const cleanups = effects.map(effect => effect())
    const cleanup = () => cleanups.forEach(stop => { if (typeof stop === 'function') stop() })
    const request = postMessage.mock.calls[0][0]
    emitParentMessage({ type: 'artifact_watch', subscription_id: request.subscription_id,
      artifacts: [], next_cursor: null, loading: false, error: 'metadata deadline exceeded' })
    const state = rerender(() => runtime.useArtifacts(bridge, { run_ids: ['run-1'] })) as { error: Error; loading: boolean }
    expect(state.error.message).toBe('metadata deadline exceeded')
    expect(state.loading).toBe(false)
    bridge.reportError(state.error, true)
    expect(postMessage.mock.calls.some(([message]) => message.type === 'inspector_error')).toBe(false)
    if (typeof cleanup === 'function') cleanup()
  })

  it('renders parent-owned metric failures without reporting them back', () => {
    const { bridge, postMessage, emitParentMessage } = createBridge()
    const callback = vi.fn((update) => bridge.reportError(update.error, true))
    const id = bridge.watchPoints({ series: [{ run_id: 'run-1', node_id: null, name: 'loss' }] }, callback)
    emitParentMessage({ type: 'metric_watch', subscription_id: id, update: { type: 'error', error: 'points deadline exceeded' } })
    expect(callback).toHaveBeenCalledWith({ type: 'error', error: expect.any(Error) })
    expect(postMessage.mock.calls.some(([message]) => message.type === 'inspector_error')).toBe(false)
  })

  it('merges a durable event snapshot with the bounded live tail', async () => {
    let onEvent: ((event: Record<string, unknown>) => void) | undefined
    const snapshot = deferred<{ events: Record<string, unknown>[] }>()
    const bridge = {
      reportError: vi.fn(),      subscribeEvents: vi.fn((_ids, _filter, callback, onHandoff) => {
        onHandoff?.({ generation: 'initial', ready: true, error: null })
        onEvent = callback
        return 'events-1'
      }),
      unsubscribeEvents: vi.fn(),
      queryEvents: vi.fn(() => snapshot.promise),
    }
    const event = (id: string, second: string) => ({
      id,
      created_at: `2026-09-20T00:00:${second}Z`,
    })
    const { runtime, effects, rerender } = createHookHarness()
    runtime.useEvents(bridge, ['run-1'], { event_type: 'attempt_status' }, 2)
    const cleanup = effects[0]()
    effects[1]()
    onEvent?.(event('3', '03'))
    snapshot.resolve({ events: [event('1', '01'), event('2', '02')] })
    await Promise.resolve()
    expect(rerender(() => runtime.useEvents(bridge, ['run-1'], { event_type: 'attempt_status' }, 2))).toMatchObject({ events: [event('2', '02'), event('3', '03')], loading: false })
    if (typeof cleanup === 'function') cleanup()
    expect(bridge.unsubscribeEvents).toHaveBeenCalledWith('events-1')
  })

  it.each([
    ['9', '10'],
    ['99', '100'],
    ['9007199254740992', '9007199254740993'],
    ['999999999999999999', '1000000000000000000'],
  ])('retains exact event-ID order %s → %s across a snapshot/live merge', async (older, newer) => {
    let onEvent: ((event: Record<string, unknown>) => void) | undefined
    const snapshot = deferred<{ events: Record<string, unknown>[] }>()
    const bridge = {
      reportError: vi.fn(),      subscribeEvents: vi.fn((_ids, _filter, callback, onHandoff) => {
        onHandoff?.({ generation: 'initial', ready: true, error: null })
        onEvent = callback
        return 'events-1'
      }),
      unsubscribeEvents: vi.fn(),
      queryEvents: vi.fn(() => snapshot.promise),
    }
    const oldEvent = { id: older, created_at: '2026-09-23T00:00:00.000900Z' }
    const newEvent = { id: newer, created_at: '2026-09-23T00:00:00.000100Z' }
    const { runtime, effects, rerender } = createHookHarness()
    runtime.useEvents(bridge, ['run-1'], {}, 1)
    effects[0]()
    effects[1]()
    onEvent?.(newEvent)
    snapshot.resolve({ events: [oldEvent, newEvent] })
    await Promise.resolve()
    onEvent?.(oldEvent)
    onEvent?.(newEvent)
    expect(rerender(() => runtime.useEvents(bridge, ['run-1'], {}, 1))).toMatchObject({ events: [newEvent] })
  })

  it('sorts and deduplicates equal-time event IDs numerically before trimming', () => {
    const merge = new Function('window', 'athena', 'THEME', `${bridgeSource}\nreturn mergeBoundedEvents;`)(
      { addEventListener: vi.fn() }, {}, {},
    ) as (previous: unknown[], incoming: unknown[], limit: number) => Array<{ id: string }>
    const events = ['100', '10', '99', '9'].map(id => ({ id, created_at: '2026-09-23T00:00:00Z' }))
    expect(merge(events, events, 3).map(event => event.id)).toEqual(['10', '99', '100'])
  })

  it('emits host-admissible messages from every public one-way helper', () => {
    const { bridge, postMessage } = createBridge()

    bridge.ready()
    const subscriptionId = bridge.subscribeEvents(
      ['run-1'],
      { event_type: 'metric', names: ['loss'] },
      () => undefined,
    )
    bridge.unsubscribeEvents(subscriptionId)
    bridge.reportError(new Error('render failed'), true)
    bridge.saveState({ selected: 'loss' })
    bridge.clearState()

    for (const [message] of postMessage.mock.calls) {
      expect(parseInspectorMessage(message)).toEqual(message)
    }
  })

  it('ends metric-hook loading after an asynchronous snapshot failure and retains rendered points', async () => {
    const harness = createHookHarness()
    const { bridge, postMessage } = createBridge()
    const options = { run_ids: ['run-1'], metric_names: ['loss'] }
    const key = { run_id: 'run-1', node_id: 'train', name: 'loss' }
    const lastMessage = (type: string) => postMessage.mock.calls.map(([message]) => message).filter((message) => message.type === type).at(-1)
    harness.rerender(() => harness.runtime.useMetricSeries(bridge, options))
    const disposeCatalog = harness.effects[0]()
    harness.effects[1]()
    const catalogSubscription = lastMessage('subscribe_events').subscription_id
    bridge._dispatch({ type: 'subscription_handoff', subscription_id: catalogSubscription, generation: 'first', ready: true, error: null })
    bridge._dispatch({ type: 'series_list', request_id: lastMessage('list_series').request_id, series: [{ key, point_count: 1 }], next_cursor: null })
    await flushPromises()
    harness.rerender(() => harness.runtime.useMetricSeries(bridge, options))
    const disposeMetrics = harness.effects.at(-2)?.()
    harness.effects.at(-1)?.()
    const metricSubscription = lastMessage('watch_points').subscription_id
    expect(metricSubscription).not.toBe(catalogSubscription)
    bridge._dispatch({ type: 'metric_watch', subscription_id: metricSubscription, update: { type: 'loading' } })
    const point = { event_id: '1', run_sequence: '1', value: 42, step: 10, created_at: '' }
    bridge._dispatch({ type: 'metric_watch', subscription_id: metricSubscription, update: { type: 'snapshot', series: [{
      series: key, points: [point], snapshot_upper_sequence: '1', source_point_count: 1,
      sampled: true, has_more: false, next_cursor: null }] } })
    await flushPromises()
    expect(harness.rerender(() => harness.runtime.useMetricSeries(bridge, options))).toEqual([[{ key, points: [point] }], false, null])
    bridge._dispatch({ type: 'metric_watch', subscription_id: metricSubscription, update: { type: 'loading' } })
    expect(harness.rerender(() => harness.runtime.useMetricSeries(bridge, options))[1]).toBe(true)
    bridge._dispatch({ type: 'metric_watch', subscription_id: metricSubscription, update: { type: 'error', error: 'sample read failed' } })
    await flushPromises()
    expect(harness.rerender(() => harness.runtime.useMetricSeries(bridge, options))).toEqual([[{ key, points: [point] }], false, expect.objectContaining({ message: 'sample read failed' })])
    if (typeof disposeCatalog === 'function') disposeCatalog()
    if (typeof disposeMetrics === 'function') disposeMetrics()
  })

  it('keeps the whole-run sample while live points arrive and replaces it on refresh', async () => {
    vi.useFakeTimers()
    vi.setSystemTime(new Date('2026-09-28T00:00:00Z'))
    const harness = createHookHarness()
    const { bridge, postMessage } = createBridge()
    const options = { run_ids: ['run-1'], metric_names: ['loss'], max_points: 3 }
    const key = { run_id: 'run-1', node_id: 'train', name: 'loss' }
    const lastMessage = (type: string) => postMessage.mock.calls.map(([message]) => message).filter(message => message.type === type).at(-1)
    const point = (sequence: number) => ({
      event_id: `event-${sequence}`, run_sequence: String(sequence), value: sequence,
      step: sequence, created_at: '',
    })
    const currentSequences = () => (harness.rerender(() => harness.runtime.useMetricSeries(bridge, options))[0] as Array<{
      points: Array<{ run_sequence: string }>
    }>)[0].points.map(item => item.run_sequence)

    harness.rerender(() => harness.runtime.useMetricSeries(bridge, options))
    const disposeCatalog = harness.effects[0]()
    harness.effects[1]()
    const catalogSubscription = lastMessage('subscribe_events').subscription_id
    bridge._dispatch({ type: 'subscription_handoff', subscription_id: catalogSubscription, generation: 'first', ready: true, error: null })
    bridge._dispatch({ type: 'series_list', request_id: lastMessage('list_series').request_id,
      series: [{ key, point_count: 3 }], next_cursor: null })
    await flushPromises()
    harness.rerender(() => harness.runtime.useMetricSeries(bridge, options))
    const disposeMetrics = harness.effects.at(-2)?.()
    harness.effects.at(-1)?.()
    const metricSubscription = lastMessage('watch_points').subscription_id
    bridge._dispatch({ type: 'metric_watch', subscription_id: metricSubscription, update: { type: 'loading' } })
    bridge._dispatch({ type: 'metric_watch', subscription_id: metricSubscription, update: { type: 'snapshot', series: [{
      series: key, points: [point(1), point(2), point(3)], snapshot_upper_sequence: '3',
      source_point_count: 3, sampled: true, has_more: false, next_cursor: null }] } })
    await flushPromises()

    for (const sequence of [4, 5, 6, 7]) {
      bridge._dispatch({ type: 'metric_watch', subscription_id: metricSubscription, update: { type: 'point', series: key, point: point(sequence) } })
    }
    expect(currentSequences()).toEqual(['1', '2', '3', '7'])
    bridge._dispatch({ type: 'metric_watch', subscription_id: metricSubscription, update: { type: 'snapshot', series: [{
      series: key, points: [point(1), point(4), point(8), point(9)], snapshot_upper_sequence: '8',
      source_point_count: 8, sampled: true, has_more: false, next_cursor: null }] } })
    await flushPromises()
    expect(currentSequences()).toEqual(['1', '4', '8', '9'])
    if (typeof disposeCatalog === 'function') disposeCatalog()
    if (typeof disposeMetrics === 'function') disposeMetrics()
  })

  it('uses one typed failure for explicit errors and avoids collecting handled parent errors twice', async () => {
    const { bridge, postMessage } = createBridge()
    const error = new Error('Renderer failed')
    bridge.reportError(error, false)
    bridge.reportError(error, false)
    const failures = postMessage.mock.calls.filter(([message]) => message.type === 'inspector_error')
    expect(failures).toHaveLength(1)
    expect(failures[0][0]).toEqual(expect.objectContaining({ kind: 'runtime', recoverable: false, message: 'Renderer failed', stack: expect.any(String) }))
    const promise = bridge.readPoints({ series: { run_id: 'run-1', node_id: null, name: 'loss' }, mode: { kind: 'sampled' } })
    const request = postMessage.mock.lastCall?.[0]
    bridge._dispatch({ type: 'error', request_id: request.request_id, code: 'READ_METRIC_POINTS_ERROR', message: 'offline' })
    await promise.catch((failure) => bridge.reportError(failure, true))
    expect(postMessage.mock.calls.filter(([message]) => message.type === 'inspector_error')).toHaveLength(1)
  })

  it('emits the canonical one-object artifact search contract', async () => {
    const { bridge, postMessage } = createBridge()
    const filter = {
      run_ids: ['run-1'],
      tags: ['final'],
      limit: 1000,
    }
    const pending = bridge.searchArtifacts(filter)
    const message = postMessage.mock.calls[0][0] as Record<string, unknown>

    expect(message).toEqual({
      type: 'search_artifacts',
      request_id: expect.any(String),
      filter,
    })
    expect(parseInspectorMessage(message)).toEqual(message)

    bridge._dispatch({
      type: 'artifact_search',
      request_id: message.request_id,
      artifacts: [],
      next_cursor: 'next-page',
    })
    await expect(pending).resolves.toMatchObject({ artifacts: [], next_cursor: 'next-page' })
    expect(bridge._pending).toEqual({})
  })

  it('selects run metadata by run identity', async () => {
    const { bridge, postMessage } = createBridge()
    bridge._dispatch({
      type: 'init',
      subscription_generation: 1,
      inspector_id: 'inspector-1',
      lab_id: 'lab-1',
      runs: [
        { id: 'run-1', name: 'First', color: '#111111', status: 'failed' },
        { id: 'run-2', name: 'Second', color: '#222222', status: 'succeeded' },
      ],
    })
    expect(bridge.getRunColor('run-1')).toBe('#111111')
    expect(() => bridge.getRunColor('run-3')).toThrow(
      'Run is not admitted to this inspector: run-3',
    )
    const pending = bridge.searchArtifacts({ run_ids: ['run-2', 'run-1'], selection: 'latest_per_run' })
    const request = postMessage.mock.calls[0][0] as { request_id: string }
    bridge._dispatch({
      type: 'artifact_search',
      request_id: request.request_id,
      artifacts: [
        { id: 'artifact-1', run_id: 'producer-run', matched_run_id: 'run-1', created_at: '2026-08-31T00:00:00Z' },
        { id: 'artifact-2', run_id: 'producer-run', matched_run_id: 'run-2', created_at: '2026-08-31T00:00:00Z' },
      ],
    })

    await expect(pending).resolves.toMatchObject({ artifacts: [
      { id: 'artifact-1', run_id: 'producer-run', matched_run_id: 'run-1' },
      { id: 'artifact-2', run_id: 'producer-run', matched_run_id: 'run-2' },
    ], next_cursor: null })
  })

  it('accepts more than 32 exact series in one watch', () => {
    const { bridge, postMessage } = createBridge()
    const series = Array.from({ length: 33 }, (_, index) => ({
      run_id: 'run-1',
      node_id: `node-${index}`,
      name: 'loss',
    }))

    bridge.watchPoints({ series }, () => undefined)
    expect(postMessage.mock.calls[0][0].series).toHaveLength(33)
    expect(parseInspectorMessage(postMessage.mock.calls[0][0])).not.toBeNull()
  })

  it('subscribes before listing and discovers new exact series from live events', async () => {
    const { bridge, cleanup, postMessage, read } = createSeriesListHarness()
    const subscribeRequest = postMessage.mock.calls[0][0] as {
      subscription_id: string
      type: string
    }
    const listRequest = postMessage.mock.calls[1][0] as { request_id: string; type: string }
    expect(subscribeRequest.type).toBe('subscribe_events')
    expect(listRequest.type).toBe('list_series')
    expect(parseInspectorMessage(subscribeRequest)).toEqual(subscribeRequest)
    expect(parseInspectorMessage(listRequest)).toEqual(listRequest)

    const metricEvent = (nodeId: string, sequence: string) => ({
      id: `event-${sequence}`,
      run_id: 'run-1',
      run_sequence: sequence,
      execution_attempt_id: null,
      event_type: 'metric',
      event_name: 'loss',
      node_id: nodeId,
      payload: { value: Number(sequence), step: Number(sequence) },
      created_at: '2026-08-23T00:00:00Z',
    })
    bridge._dispatch({
      type: 'event',
      subscription_id: subscribeRequest.subscription_id,
      event: metricEvent('validate', '2'),
    })
    bridge._dispatch({
      type: 'series_list',
      request_id: listRequest.request_id,
      series: [{
        key: { run_id: 'run-1', node_id: 'train', name: 'loss' },
        point_count: 1,
        first: { event_id: '1', run_sequence: '1', execution_attempt_id: null, value: 0.25, step: 1, created_at: '2026-08-23T00:00:00Z' },
        latest: { event_id: '1', run_sequence: '1', execution_attempt_id: null, value: 0.25, step: 1, created_at: '2026-08-23T00:00:00Z' },
      }],
      next_cursor: null,
    })
    for (let i = 0; i < 8; i++) await Promise.resolve()

    const validateDiscovery = postMessage.mock.calls[2][0] as {
      request_id: string
      options: Record<string, unknown>
    }
    expect(validateDiscovery.options).toEqual({
      run_ids: ['run-1'],
      metric_names: ['loss'],
      node_id: 'validate',
      limit: 1000,
    })
    bridge._dispatch({
      type: 'series_list',
      request_id: validateDiscovery.request_id,
      series: [{
        key: { run_id: 'run-1', node_id: 'validate', name: 'loss' },
        point_count: 4,
        first: { event_id: '1', run_sequence: '1', execution_attempt_id: null, value: 0.25, step: 1, created_at: '2026-08-23T00:00:00Z' },
        latest: { event_id: '1', run_sequence: '1', execution_attempt_id: null, value: 0.25, step: 1, created_at: '2026-08-23T00:00:00Z' },
      }],
      next_cursor: null,
    })
    for (let i = 0; i < 8; i++) await Promise.resolve()

    expect(read()[0].series
      .map((summary) => summary.key.node_id)).toEqual(['train', 'validate'])

    bridge._dispatch({
      type: 'event',
      subscription_id: subscribeRequest.subscription_id,
      event: metricEvent('test', '3'),
    })
    bridge._dispatch({
      type: 'event',
      subscription_id: subscribeRequest.subscription_id,
      event: metricEvent('test', '4'),
    })
    expect(postMessage).toHaveBeenCalledTimes(4)
    const testDiscovery = postMessage.mock.calls[3][0] as { request_id: string }
    bridge._dispatch({
      type: 'series_list',
      request_id: testDiscovery.request_id,
      series: [{
        key: { run_id: 'run-1', node_id: 'test', name: 'loss' },
        point_count: 2,
        first: { event_id: '1', run_sequence: '1', execution_attempt_id: null, value: 0.25, step: 1, created_at: '2026-08-23T00:00:00Z' },
        latest: { event_id: '1', run_sequence: '1', execution_attempt_id: null, value: 0.25, step: 1, created_at: '2026-08-23T00:00:00Z' },
      }],
      next_cursor: null,
    })
    for (let i = 0; i < 8; i++) await Promise.resolve()
    expect(read()[0].series
      .map((summary) => summary.key.node_id)).toEqual(['train', 'validate', 'test'])

    if (typeof cleanup === 'function') cleanup()
    expect(postMessage).toHaveBeenLastCalledWith({
      type: 'unsubscribe_events',
      subscription_id: subscribeRequest.subscription_id,
    }, '*')
  })

  it('treats the catalog limit as a page size and follows its cursor', async () => {
    const { bridge, postMessage, read } = createSeriesListHarness({ run_ids: ['run-1'], limit: 1 })
    const first = { key: { run_id: 'run-1', node_id: 'train', name: 'loss' } }
    const second = { key: { run_id: 'run-1', node_id: 'validate', name: 'accuracy' } }
    bridge._dispatch({ type: 'series_list', request_id: postMessage.mock.calls[1][0].request_id,
      series: [first], next_cursor: 'next-page' })
    for (let i = 0; i < 8; i++) await Promise.resolve()
    expect(postMessage.mock.calls[2][0].options.cursor).toBe('next-page')
    bridge._dispatch({ type: 'series_list', request_id: postMessage.mock.calls[2][0].request_id,
      series: [second], next_cursor: null })
    for (let i = 0; i < 8; i++) await Promise.resolve()
    expect(read()[0]).toEqual({ series: [first, second], next_cursor: null })
  })

  it('uses the server selector for live discovery and does not repeatedly query excluded nodes', async () => {
    const { bridge, postMessage, read } = createSeriesListHarness({ run_ids: ['run-1'], target: { node: 'train.*' } })
    const subscription = postMessage.mock.calls[0][0]
    bridge._dispatch({ type: 'series_list', request_id: postMessage.mock.calls[1][0].request_id, series: [], next_cursor: null })
    for (let i = 0; i < 10; i++) await Promise.resolve()
    const event = { id: '1', run_id: 'run-1', run_sequence: '1', node_id: 'excluded',
      event_type: 'metric', event_name: 'loss', payload: { value: 1 } }
    bridge._dispatch({ type: 'event', subscription_id: subscription.subscription_id, event })
    const query = postMessage.mock.calls.at(-1)![0]
    expect(query.options.target).toEqual({ node: 'train.*' })
    expect(query.options.node_id).toBeUndefined()
    bridge._dispatch({ type: 'series_list', request_id: query.request_id, series: [], next_cursor: null })
    for (let i = 0; i < 10; i++) await Promise.resolve()
    bridge._dispatch({ type: 'event', subscription_id: subscription.subscription_id, event: { ...event, run_sequence: '2' } })
    expect(postMessage.mock.calls.filter(([message]) => message.type === 'list_series')).toHaveLength(2)
    expect(read()[0].series).toEqual([])
  })

  it('uses the parent metric lifecycle for plain JavaScript watches', () => {
    const { bridge, postMessage, emitParentMessage } = createBridge()
    const updates: unknown[] = []
    const series = [{ run_id: 'run-1', node_id: 'train', name: 'loss' }]
    const id = bridge.watchPoints({ series, mode: { kind: 'sampled', max_points: 100 } }, update => updates.push(update))
    expect(postMessage).toHaveBeenCalledWith({ type: 'watch_points', subscription_id: id, series, mode: { kind: 'sampled', max_points: 100 } }, '*')
    expect(parseInspectorMessage(postMessage.mock.calls[0][0])).not.toBeNull()
    emitParentMessage({ type: 'metric_watch', subscription_id: id, update: { type: 'loading' } })
    expect(updates).toEqual([{ type: 'loading' }])
    bridge.unsubscribeEvents(id)
    emitParentMessage({ type: 'metric_watch', subscription_id: id, update: { type: 'loading' } })
    expect(updates).toHaveLength(1)
  })
})
