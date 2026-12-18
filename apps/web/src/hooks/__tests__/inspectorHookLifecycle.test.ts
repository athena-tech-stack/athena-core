import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import coreSource from '@athena/inspector-assets/lib/core.js?raw'
import bridgeSource from '@athena/inspector-assets/lib/bridge.js?raw'

type RecordValue = Record<string, unknown>
type Key = { run_id: string; node_id: string; name: string }
type MetricState = [Array<{ key: Key; points: RecordValue[] }>, boolean, Error | null]
type ArtifactState = { artifact: RecordValue | null; data: unknown; loading: boolean; error: Error | null }
type WatchState = { artifacts: RecordValue[]; next_cursor: string | null; loading: boolean; error: Error | null; loadMore: () => Promise<void> }
type EventState = { events: RecordValue[]; loading: boolean; error: Error | null }
interface Bridge {
  _handlers: Record<string, Array<(message: RecordValue) => void>>
  _dispatch: (message: RecordValue) => void
  runs: Array<{ id: string; name: string; color: string }>
}
interface Runtime {
  useInit: (bridge: Bridge | null) => RecordValue | null
  AthenaBridge: new () => Bridge
  useMetricSeries: (bridge: Bridge | null, options: RecordValue) => MetricState
  useArtifact: (bridge: Bridge | null, id: string) => ArtifactState
  useArtifacts: (bridge: Bridge | null, filter: RecordValue) => WatchState
  useEvents: (bridge: Bridge | null, ids: string[], filter?: RecordValue) => EventState
}
interface Core {
  h: (component: string | (() => unknown), props: RecordValue) => unknown
  render: (node: unknown, container: HTMLElement) => void
}
const cleanups: Array<() => void> = []
beforeEach(() => vi.useFakeTimers())
afterEach(() => {
  cleanups.splice(0).forEach(cleanup => cleanup())
  vi.useRealTimers()
})
async function flush() { await vi.advanceTimersByTimeAsync(200) }

// Execute the same bundled Preact and bridge shipped to inspectors. Effects,
// dependency comparisons, rerenders and unmount cleanup are owned by Preact.
function mount<T>(select: (runtime: Runtime, bridge: Bridge) => () => T) {
  const postMessage = vi.fn()
  const frame = { athena: {} as Core, addEventListener: vi.fn(), parent: { postMessage } }
  new Function('window', coreSource)(frame)
  const runtime = new Function('window', 'athena', 'THEME', `${bridgeSource}\nreturn { AthenaBridge, useInit, useMetricSeries, useArtifact, useArtifacts, useEvents };`)(frame, frame.athena, {}) as Runtime
  const bridge = new runtime.AthenaBridge()
  bridge.runs = ['A', 'B', 'C'].map(id => ({ id, name: id, color: '#123456' }))
  const read = select(runtime, bridge)
  const container = document.createElement('div')
  document.body.append(container)
  const renders: T[] = []
  function Probe() {
    renders.push(read())
    return frame.athena.h('div', { 'data-plot': 'true' })
  }
  const render = () => { frame.athena.render(frame.athena.h(Probe, {}), container); return renders.at(-1)! }
  const unmount = () => { frame.athena.render(null, container); container.remove() }
  cleanups.push(unmount)
  const messages = (type: string) => postMessage.mock.calls.map(([message]) => message as RecordValue).filter(message => message.type === type)
  const last = (type: string) => messages(type).at(-1)!
  const dispatch = (message: RecordValue) => bridge._dispatch(message)
  render()
  return { runtime, bridge, render, unmount, container, renders, messages, last, dispatch, current: () => renders.at(-1)! }
}
const key = (run_id: string, name = 'loss', node_id = 'train'): Key => ({ run_id, name, node_id })

describe('inspector hooks with bundled Preact', () => {
  it.each(['page', 'latest_per_run'])('%s distinguishes omitted artifact scope from an empty selection', async selection => {
    let ids: string[] | undefined = []
    const view = mount((api, bridge) => () => api.useArtifacts(bridge, { run_ids: ids, selection }))
    await flush()
    expect(view.current()).toMatchObject({ artifacts: [], loading: false, error: null, next_cursor: null })
    expect(view.messages('watch_artifacts')).toHaveLength(0)

    ids = undefined
    view.render(); await flush()
    const defaults = view.messages('watch_artifacts')
    expect(defaults.flatMap(message => (message.filter as { run_ids: string[] }).run_ids)).toEqual(['A', 'B', 'C'])

    ids = ['B']
    view.render(); await flush()
    const active = view.messages('watch_artifacts').filter(message => {
      const runIds = (message.filter as { run_ids: string[] }).run_ids
      return runIds.length === 1 && runIds[0] === 'B'
    }).at(-1)!
    expect(active.filter).toMatchObject({ run_ids: ['B'] })
    view.dispatch({ type: 'artifact_watch', subscription_id: active.subscription_id,
      artifacts: [{ id: 'result-B', matched_run_id: 'B' }], next_cursor: null, loading: false, error: null })
    await flush()
    expect(view.current().artifacts).toHaveLength(1)

    const watches = view.messages('watch_artifacts').length
    ids = []
    expect(view.render()).toMatchObject({ artifacts: [], loading: false, error: null, next_cursor: null })
    await flush()
    expect(view.messages('unsubscribe_events').map(message => message.subscription_id)).toContain(active.subscription_id)
    expect(view.messages('watch_artifacts')).toHaveLength(watches)
    view.dispatch({ type: 'artifact_watch', subscription_id: active.subscription_id,
      artifacts: [{ id: 'late-B' }], next_cursor: null, loading: false, error: null })
    await flush()
    expect(view.current()).toMatchObject({ artifacts: [], loading: false, error: null })
  })

  it('cancels abandoned artifact consumers on selection changes and unmount', async () => {
    let selected = 'A'
    const view = mount((api, bridge) => () => api.useArtifact(bridge, selected))
    await flush()
    const a = view.last('fetch_artifact').request_id
    selected = 'B'; view.render(); await flush()
    const b = view.last('fetch_artifact').request_id
    selected = 'C'; view.render(); await flush()
    const c = view.last('fetch_artifact').request_id
    expect(view.messages('cancel_request').map(message => message.request_id)).toEqual([a, b])
    view.dispatch({ type: 'artifact_data', request_id: a, artifact: { id: 'A' }, data: 'late A' })
    await flush()
    expect(view.current().data).toBeNull()
    view.unmount()
    expect(view.messages('cancel_request').map(message => message.request_id)).toEqual([a, b, c])
    expect(view.messages('inspector_error')).toHaveLength(0)
  })

  it('discovers every catalog page and watches more than 32 series', async () => {
    const view = mount((api, bridge) => () => api.useMetricSeries(bridge, { run_ids: ['A'] }))
    const keys = Array.from({ length: 48 }, (_, index) => key('A', `metric-${index}`))
    await flush()
    view.dispatch({ type: 'subscription_handoff', subscription_id: view.last('subscribe_events').subscription_id,
      generation: 'ready', ready: true, error: null })
    view.dispatch({ type: 'series_list', request_id: view.last('list_series').request_id,
      series: keys.slice(0, 32).map(key => ({ key })), next_cursor: 'remaining' })
    await flush()
    expect(view.last('list_series').options.cursor).toBe('remaining')
    view.dispatch({ type: 'series_list', request_id: view.last('list_series').request_id,
      series: keys.slice(32).map(key => ({ key })), next_cursor: null })
    await flush()
    expect(view.messages('watch_points').flatMap(message => message.series)).toEqual(keys)
  })

  it('adds a 33rd live series without replacing the 32 existing watches', async () => {
    const view = mount((api, bridge) => () => api.useMetricSeries(bridge, { run_ids: ['A'] }))
    const keys = Array.from({ length: 33 }, (_, index) => key('A', `metric-${index}`))
    await flush()
    const subscription_id = view.last('subscribe_events').subscription_id
    view.dispatch({ type: 'subscription_handoff', subscription_id, generation: 'ready', ready: true, error: null })
    view.dispatch({ type: 'series_list', request_id: view.last('list_series').request_id,
      series: keys.slice(0, 32).map(key => ({ key })), next_cursor: null })
    await flush()
    view.dispatch({ type: 'event', subscription_id, event: {
      id: '1', run_sequence: '1', run_id: 'A', node_id: 'train', event_type: 'metric', event_name: 'metric-32', payload: { value: 1 },
    } })
    await flush()
    view.dispatch({ type: 'series_list', request_id: view.last('list_series').request_id,
      series: [{ key: keys[32] }], next_cursor: null })
    await flush()
    expect(view.messages('watch_points').flatMap(message => message.series)).toEqual(keys)
    expect(view.messages('unsubscribe_events')).toHaveLength(0)
  })

  it('keeps a failed series visible until that same series recovers', async () => {
    const view = mount((api, bridge) => () => api.useMetricSeries(bridge, { run_ids: ['A', 'B'] }))
    await flush()
    for (const subscription of view.messages('subscribe_events')) {
      view.dispatch({ type: 'subscription_handoff', subscription_id: subscription.subscription_id, generation: 'ready', ready: true, error: null })
      view.dispatch({ type: 'series_list', request_id: view.last('list_series').request_id,
        series: [{ key: key(subscription.run_ids[0]) }], next_cursor: null })
    }
    await flush()
    const [a, b] = view.messages('watch_points')
    view.dispatch({ type: 'metric_watch', subscription_id: a.subscription_id, update: { type: 'error', series: key('A'), error: 'A timed out' } })
    view.dispatch({ type: 'metric_watch', subscription_id: b.subscription_id,
      update: { type: 'snapshot', series: [{ series: key('B'), points: [{ value: 2 }] }] } })
    await flush()
    expect(view.current()[2]?.message).toBe('A timed out')
    expect(view.current()[0].find(series => series.key.run_id === 'B')?.points).toEqual([{ value: 2 }])
    expect(view.current()[1]).toBe(false)
    view.dispatch({ type: 'metric_watch', subscription_id: a.subscription_id,
      update: { type: 'snapshot', series: [{ series: key('A'), points: [{ value: 1 }] }] } })
    await flush()
    expect(view.current()[2]).toBeNull()
    expect(view.messages('watch_points')).toHaveLength(2)
  })

  it('updates run names and statuses without resetting requests or subscriptions', async () => {
    const view = mount((api, bridge) => () => ({
      init: api.useInit(bridge), metric: api.useMetricSeries(bridge, { run_ids: ['A'] }),
      artifact: api.useArtifact(bridge, 'artifact'),
    }))
    view.dispatch({ type: 'init', subscription_generation: 1, inspector_id: 'test', lab_id: 'lab',
      runs: [{ id: 'A', name: 'Original', status: 'running' }], inputs: {}, saved_state: null })
    await flush()
    const subscriptions = view.messages('subscribe_events').length
    const downloads = view.messages('fetch_artifact').length
    view.dispatch({ type: 'run_context', subscription_generation: 1,
      runs: [{ id: 'A', name: 'Renamed', status: 'succeeded' }] })
    await flush()
    expect(view.current().init?.runs).toEqual([{ id: 'A', name: 'Renamed', status: 'succeeded' }])
    expect(view.messages('subscribe_events')).toHaveLength(subscriptions)
    expect(view.messages('fetch_artifact')).toHaveLength(downloads)
    view.dispatch({ type: 'run_context', subscription_generation: 0,
      runs: [{ id: 'A', name: 'stale', status: 'running' }] })
    await flush()
    expect(view.current().init?.runs).toEqual([{ id: 'A', name: 'Renamed', status: 'succeeded' }])
  })

  it('restores a waiting catalog when the parent resets and returns to the same query', async () => {
    const view = mount((api, bridge) => () => {
      const init = api.useInit(bridge)
      const runs = (init?.runs ?? bridge.runs) as Array<{ id: string }>
      return api.useMetricSeries(bridge, { run_ids: runs.map(run => run.id), metric_names: ['loss'] })
    })
    view.bridge.runs = view.bridge.runs.filter(run => run.id === 'A')
    const init = (generation: number) => view.dispatch({ type: 'init', subscription_generation: generation,
      inspector_id: 'test', lab_id: 'lab', runs: view.bridge.runs, inputs: {}, saved_state: null })
    init(1)
    await flush()
    const subscriptionId = view.messages('subscribe_events').find(message => message.run_ids[0] === 'A')!.subscription_id
    view.dispatch({ type: 'subscription_handoff', subscription_id: subscriptionId,
      generation: 'waiting', ready: false, error: null })
    await flush()
    expect(view.current()[1]).toBe(true)
    const before = view.messages('subscribe_events').length
    // The intermediate selection never reaches the iframe, but the parent
    // has already removed its subscriptions before returning to this scope.
    init(2)
    await flush()
    expect(view.messages('subscribe_events')).toHaveLength(before + 1)
    expect(view.last('subscribe_events').subscription_id).toBe(subscriptionId)
    view.dispatch({ type: 'subscription_handoff', subscription_id: subscriptionId,
      generation: 'ready', ready: true, error: null })
    view.dispatch({ type: 'series_list', request_id: view.last('list_series').request_id,
      series: [{ key: key('A'), point_count: 1 }], next_cursor: null })
    await flush()
    view.dispatch({ type: 'metric_watch', subscription_id: view.last('watch_points').subscription_id,
      update: { type: 'snapshot', series: [{ series: key('A'), points: [{ value: 42 }],
        snapshot_upper_sequence: '1', source_point_count: 1, sampled: false, has_more: false, next_cursor: null }] } })
    await flush()
    expect(view.current()[1]).toBe(false)
    expect(view.current()[0][0].points).toEqual([{ value: 42 }])
    init(2)
    await flush()
    expect(view.messages('subscribe_events')).toHaveLength(before + 1)
  })

  it('restarts a pending catalog after a context reset without surfacing cancellation', async () => {
    const view = mount((api, bridge) => () => api.useMetricSeries(bridge, { run_ids: ['A'], metric_names: ['loss'] }))
    const init = (generation: number) => view.dispatch({ type: 'init', subscription_generation: generation,
      inspector_id: 'test', lab_id: 'lab', runs: view.bridge.runs, inputs: {}, saved_state: null })
    init(1)
    await flush()
    const ready = () => view.dispatch({ type: 'subscription_handoff', subscription_id: view.last('subscribe_events').subscription_id,
      generation: 'ready', ready: true, error: null })
    ready()
    const oldId = view.last('list_series').request_id
    init(2)
    await flush()
    expect(view.current()[2]).toBeNull()
    expect(view.messages('inspector_error')).toHaveLength(0)
    ready()
    const currentId = view.last('list_series').request_id
    expect(currentId).not.toBe(oldId)
    view.dispatch({ type: 'series_list', request_id: oldId, series: [], next_cursor: null })
    view.dispatch({ type: 'series_list', request_id: currentId, series: [{ key: key('A'), point_count: 1 }], next_cursor: null })
    await flush()
    view.dispatch({ type: 'metric_watch', subscription_id: view.last('watch_points').subscription_id,
      update: { type: 'snapshot', series: [{ series: key('A'), points: [{ value: 42 }],
        snapshot_upper_sequence: '1', source_point_count: 1, sampled: false, has_more: false, next_cursor: null }] } })
    await flush()
    expect(view.current()).toEqual([[{ key: key('A'), points: [{ value: 42 }] }], false, null])
  })

  it('reloads the same artifact after context replacement and ignores its cancelled request', async () => {
    const view = mount((api, bridge) => () => api.useArtifact(bridge, 'artifact'))
    const init = (generation: number) => view.dispatch({ type: 'init', subscription_generation: generation,
      inspector_id: 'test', lab_id: 'lab', runs: view.bridge.runs, inputs: {}, saved_state: null })
    init(1)
    await flush()
    const oldId = view.last('fetch_artifact').request_id
    init(2)
    await flush()
    const currentId = view.last('fetch_artifact').request_id
    expect(currentId).not.toBe(oldId)
    expect(view.current().error).toBeNull()
    expect(view.messages('inspector_error')).toHaveLength(0)
    view.dispatch({ type: 'artifact_data', request_id: currentId, artifact: { id: 'artifact' }, data: { value: 42 } })
    await flush()
    expect(view.current().loading).toBe(false)
  })

  it('restores artifact watches and forgets them on cleanup', async () => {
    const view = mount((api, bridge) => () => api.useArtifacts(bridge, { run_ids: ['A'] }))
    await flush()
    const request = view.last('watch_artifacts')
    const init = (generation: number) => view.dispatch({ type: 'init', subscription_generation: generation,
      inspector_id: 'test', lab_id: 'lab', runs: view.bridge.runs, inputs: {}, saved_state: null })
    init(2)
    expect(view.messages('watch_artifacts')).toHaveLength(2)
    expect(view.last('watch_artifacts')).toEqual(request)
    view.dispatch({ type: 'artifact_watch', subscription_id: request.subscription_id,
      artifacts: [{ id: 'artifact' }], next_cursor: null, loading: false, error: null })
    await flush()
    expect(view.current().loading).toBe(false)
    view.unmount()
    init(3)
    expect(view.messages('watch_artifacts')).toHaveLength(2)
  })

  it('removes init listeners on bridge replacement and unmount', async () => {
    let selected: Bridge
    const view = mount((api, bridge) => {
      selected = bridge
      return () => api.useInit(selected)
    })
    await flush()
    expect(view.bridge._handlers.init).toHaveLength(1)
    selected = new view.runtime.AthenaBridge()
    view.render()
    await flush()
    expect(view.bridge._handlers.init).toBeUndefined()
    expect(selected._handlers.init).toHaveLength(1)
    view.unmount()
    expect(selected._handlers.init).toBeUndefined()
  })

  it('retains B data, catalog and pending watch across A+B -> B+C without remounting', async () => {
    let options: RecordValue = { run_ids: ['A', 'B'], metric_names: ['loss'], node_id: 'train' }
    const view = mount((api, bridge) => () => api.useMetricSeries(bridge, options))
    const plot = view.container.firstChild
    const completed = new Set<unknown>()
    async function catalog() {
      await flush()
      for (const request of view.messages('subscribe_events')) {
        if (completed.has(request.subscription_id)) continue
        completed.add(request.subscription_id)
        view.dispatch({ type: 'subscription_handoff', subscription_id: request.subscription_id, generation: 'ready', ready: true, error: null })
        view.dispatch({ type: 'series_list', request_id: view.last('list_series').request_id,
          series: [{ key: key(request.run_ids[0], options.metric_names[0], options.node_id) }], next_cursor: null })
      }
      await flush()
    }
    await catalog()
    const [a, b] = view.messages('watch_points')
    view.dispatch({ type: 'metric_watch', subscription_id: b.subscription_id,
      update: { type: 'snapshot', series: [{ series: key('B'), points: [{ value: 42 }] }] } })
    await flush()
    options = { ...options, run_ids: ['B', 'C'] }
    expect(view.render()).toEqual([[{ key: key('B'), points: [{ value: 42 }] }], true, null])
    await flush()
    expect(view.messages('unsubscribe_events').map(message => message.subscription_id)).toContain(a.subscription_id)
    expect(view.messages('unsubscribe_events').map(message => message.subscription_id)).not.toContain(b.subscription_id)
    expect(view.messages('watch_points')).toHaveLength(2)
    view.dispatch({ type: 'metric_watch', subscription_id: a.subscription_id, update: { type: 'error', error: 'late A' } })
    view.dispatch({ type: 'metric_watch', subscription_id: b.subscription_id,
      update: { type: 'snapshot', series: [{ series: key('B'), points: [{ value: 43 }] }] } })
    await catalog()
    expect(view.last('watch_points').series).toEqual([key('C')])
    expect(view.messages('list_series').map(message => message.options.run_ids)).toEqual([['A'], ['B'], ['C']])
    expect(view.current()[0][0]).toEqual({ key: key('B'), points: [{ value: 43 }] })
    expect(view.current()[2]).toBeNull()
    options = { ...options, run_ids: ['C', 'B'] }
    view.render(); await flush()
    expect(view.messages('watch_points')).toHaveLength(3)
    expect(view.container.firstChild).toBe(plot)
    options = { ...options, metric_names: ['accuracy'] }
    expect(view.render()).toEqual([[], true, null])
    await catalog()
    expect(view.messages('unsubscribe_events').map(message => message.subscription_id)).toContain(b.subscription_id)
    options = { ...options, run_ids: [] }
    expect(view.render()).toEqual([[], false, null])
    await flush()
  })

  it('keeps retained latest-artifact metadata and an in-flight content request', async () => {
    let ids = ['A', 'B']
    const view = mount((api, bridge) => () => ({
      metadata: api.useArtifacts(bridge, { run_ids: ids, selection: 'latest_per_run' }),
      content: api.useArtifact(bridge, 'shared-artifact'),
    }))
    await flush()
    const [a, b] = view.messages('watch_artifacts')
    const download = view.last('fetch_artifact')
    view.dispatch({ type: 'artifact_watch', subscription_id: b.subscription_id,
      artifacts: [{ id: 'shared-artifact', run_id: 'producer', matched_run_id: 'B' }], loading: false, error: null, next_cursor: null })
    await flush()
    ids = ['B', 'C']
    expect(view.render().metadata.artifacts).toEqual([{ id: 'shared-artifact', run_id: 'producer', matched_run_id: 'B' }])
    await flush()
    expect(view.messages('watch_artifacts')).toHaveLength(3)
    expect(view.messages('unsubscribe_events').map(message => message.subscription_id)).toContain(a.subscription_id)
    expect(view.messages('unsubscribe_events').map(message => message.subscription_id)).not.toContain(b.subscription_id)
    expect(view.messages('fetch_artifact')).toHaveLength(1)
    expect(view.messages('cancel_request')).toHaveLength(0)
    view.dispatch({ type: 'artifact_data', request_id: download.request_id, artifact: { id: 'shared-artifact' }, data: 42 })
    await flush()
    expect(view.current().content.data).toBe(42)
  })

  it('never exposes previous artifact data or errors and ignores late completions', async () => {
    let id = 'A'
    const view = mount((api, bridge) => () => api.useArtifact(bridge, id))
    await flush()
    const firstRequest = view.last('fetch_artifact').request_id
    view.dispatch({ type: 'artifact_content', request_id: firstRequest, artifact: { id: 'A' }, data: false })
    await flush()
    expect(view.current()).toEqual({ artifact: { id: 'A' }, data: false, loading: false, error: null })
    id = 'B'
    expect(view.render()).toEqual({ artifact: null, data: null, loading: true, error: null })
    await flush()
    const stale = view.last('fetch_artifact').request_id
    id = 'C'
    view.render()
    await flush()
    view.dispatch({ type: 'artifact_content', request_id: stale, artifact: { id: 'B' }, data: 'late' })
    await flush()
    expect(view.current()).toEqual({ artifact: null, data: null, loading: true, error: null })
    view.dispatch({ type: 'error', request_id: view.last('fetch_artifact').request_id, error: 'C failed' })
    await flush()
    expect(view.current().error).toBeTruthy()
    id = ''
    expect(view.render()).toEqual({ artifact: null, data: null, loading: false, error: null })
  })

  it.each(['page', 'latest_per_run'] as const)('%s masks the previous filter before effects run', async selection => {
    let filter: RecordValue = { run_ids: ['A'], tags: ['old'], selection }
    const view = mount((api, bridge) => () => api.useArtifacts(bridge, filter))
    await flush()
    const subscription = view.last('watch_artifacts').subscription_id
    view.dispatch({ type: 'artifact_watch', subscription_id: subscription, artifacts: [{ id: 'old', run_id: 'A', matched_run_id: 'A' }], next_cursor: 'next', loading: false, error: null })
    await flush()
    expect(view.current().artifacts).toHaveLength(1)
    const staleLoadMore = 'loadMore' in view.current() ? (view.current() as WatchState).loadMore : null
    filter = { run_ids: ['A'], tags: ['new'], selection }
    const next = view.render()
    expect(next).toMatchObject({ artifacts: [], loading: true, error: null })
    if ('loadMore' in next) await (next as WatchState).loadMore()
    expect(view.messages('load_artifacts')).toHaveLength(0)
    await flush()
    await staleLoadMore?.()
    expect(view.messages('load_artifacts')).toHaveLength(0)
    expect(view.messages('unsubscribe_events').some(message => message.subscription_id === subscription)).toBe(true)
    view.dispatch({ type: 'artifact_watch', subscription_id: subscription, artifacts: [{ id: 'late', run_id: 'A', matched_run_id: 'A' }], next_cursor: null, loading: false, error: 'stale' })
    await flush()
    expect(view.current()).toMatchObject({ artifacts: [], loading: true, error: null })
  })

  it('hides old event history and status during filter changes', async () => {
    let filter = { event_type: 'metric' }
    const view = mount((api, bridge) => () => api.useEvents(bridge, ['A'], filter))
    await flush()
    view.dispatch({ type: 'subscription_handoff', subscription_id: view.last('subscribe_events').subscription_id, generation: 'ready', ready: true, error: null })
    const request = view.last('query_events')
    view.dispatch({ type: 'events', request_id: request.request_id, events: [{ id: '1', run_id: 'A' }] })
    await flush()
    expect(view.current()).toMatchObject({ events: [{ id: '1', run_id: 'A' }], loading: false, error: null })
    filter = { event_type: 'attempt_status' }
    expect(view.render()).toEqual({ events: [], loading: true, error: null })
    await flush()
    const subscription = view.last('subscribe_events').subscription_id
    view.dispatch({ type: 'subscription_handoff', subscription_id: subscription, generation: 'ready', ready: true, error: null })
    const staleRequest = view.last('query_events').request_id
    filter = { event_type: 'artifact_written' }
    view.render()
    await flush()
    view.dispatch({ type: 'events', request_id: staleRequest, events: [{ id: '2', run_id: 'A' }] })
    await flush()
    expect(view.current()).toEqual({ events: [], loading: true, error: null })
    view.dispatch({ type: 'subscription_handoff', subscription_id: view.last('subscribe_events').subscription_id, generation: 'failed', ready: false, error: 'old failure' })
    await flush()
    expect(view.current().error).toBeTruthy()
    filter = { event_type: 'metric' }
    expect(view.render()).toEqual({ events: [], loading: true, error: null })
  })

  it('resets data when the bridge changes, even with the same artifact ID', async () => {
    let selected: Bridge | null
    const view = mount((api, bridge) => {
      selected = bridge
      return () => api.useArtifact(selected!, 'A')
    })
    await flush()
    view.dispatch({ type: 'artifact_content', request_id: view.last('fetch_artifact').request_id, artifact: { id: 'A' }, data: 42 })
    await flush()
    expect(view.current().data).toBe(42)
    selected = new view.runtime.AthenaBridge()
    expect(view.render()).toEqual({ artifact: null, data: null, loading: true, error: null })
    await flush()
    selected = null
    expect(view.render()).toEqual({ artifact: null, data: null, loading: false, error: null })
    await flush()
    expect(view.current().loading).toBe(false)
  })
})
