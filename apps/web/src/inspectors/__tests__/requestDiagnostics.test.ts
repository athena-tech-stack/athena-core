import { afterEach, describe, expect, it, vi } from 'vitest'
import { api } from '@/api/client'
import { recoverAuth } from '@/stores/authSession'
import { InspectorDataCoordinator } from '../InspectorDataCoordinator'
import { inspectorDataError } from '../dataError'
import { inspectorRequestOptions, observeInspectorHandoff, observeInspectorOperation, recordInspectorMeasurement } from '../requestDiagnostics'

vi.mock('@/stores/authSession', async importOriginal => ({
  ...await importOriginal<typeof import('@/stores/authSession')>(),
  captureAuth: () => ({ token: 'old-token' }), recoverAuth: vi.fn(),
}))
const signal = () => new AbortController().signal
const operation = { operation: 'search_artifacts' as const, run_ids: ['run-1'], subscription_id: 'artifacts-1', params: { tags: ['result'] } }
afterEach(() => { vi.useRealTimers(); vi.unstubAllGlobals(); vi.clearAllMocks() })

describe('parent request observations', () => {
  it('starts concurrent requests immediately and correlates the final bounded retry', async () => {
    vi.useFakeTimers()
    const coordinator = new InspectorDataCoordinator()
    const headers: string[] = []
    vi.stubGlobal('fetch', vi.fn((_url, options) => {
      headers.push(options.headers['X-Request-ID'])
      return new Promise(() => {})
    }))
    const requests = Array.from({ length: 5 }, (_, index) => observeInspectorOperation({ ...operation, subscription_id: `watch-${index}` }, () =>
      coordinator.request('POST inspector-sessions/query', signal(), (requestSignal, attempt) =>
        api.post('/inspector-sessions/query', {}, inspectorRequestOptions(requestSignal, attempt))))
      .catch(error => inspectorDataError(error).diagnostic!))
    await vi.advanceTimersByTimeAsync(45_750)
    const observations = await Promise.all(requests)
    expect(new Set(headers).size).toBe(15)
    expect(observations[4]).toMatchObject({ kind: 'data', run_ids: ['run-1'], request_context: {
      operation: 'search_artifacts', subscription_id: 'watch-4', filters: { tags: ['result'], truncated: false },
      request_id: headers[14], phase: 'request', queue_elapsed_ms: 750, active_elapsed_ms: 15_000, deadline_ms: 15_000, attempt: 3,
    } })
    coordinator.dispose()
  })

  it.each(['authentication', 'response_body'] as const)('retains the observed %s phase after the browser deadline', async phase => {
    vi.useFakeTimers()
    const coordinator = new InspectorDataCoordinator()
    vi.mocked(recoverAuth).mockImplementation(() => new Promise(() => {}))
    vi.stubGlobal('fetch', vi.fn(async () => phase === 'authentication'
      ? new Response('', { status: 401 })
      : new Response(new ReadableStream({ start(controller) { controller.enqueue(new TextEncoder().encode('{')) } }))))
    const result = observeInspectorOperation(operation, () => coordinator.request('POST inspector-sessions/query', signal(), (requestSignal, attempt) =>
      api.post('/inspector-sessions/query', {}, inspectorRequestOptions(requestSignal, attempt))))
      .catch(error => inspectorDataError(error).diagnostic!)
    await vi.advanceTimersByTimeAsync(45_750)
    expect((await result).request_context).toMatchObject({ phase, active_elapsed_ms: 15_000, queue_elapsed_ms: 750, attempt: 3 })
    coordinator.dispose()
  })

  it('counts Retry-After cooldown as queue time and correlates the final attempt', async () => {
    vi.useFakeTimers()
    const coordinator = new InspectorDataCoordinator(), ids: string[] = []
    vi.stubGlobal('fetch', vi.fn((_url, options) => {
      ids.push(options.headers['X-Request-ID'])
      return ids.length === 1
        ? Promise.resolve(Response.json({ failure: { kind: 'resource_exhausted', code: 'rate_limit_exceeded',
          message: 'slow down', retryable: true, certainty: 'known' } }, { status: 429, headers: { 'Retry-After': '60' } }))
        : new Promise(() => {})
    }))
    const result = observeInspectorOperation(operation, () => coordinator.request('POST inspector-sessions/query', signal(), (requestSignal, attempt) =>
      api.post('/inspector-sessions/query', {}, inspectorRequestOptions(requestSignal, attempt))))
      .catch(error => inspectorDataError(error).diagnostic!)
    await vi.advanceTimersByTimeAsync(90_500)
    expect((await result).request_context).toMatchObject({ request_id: ids[2], phase: 'request',
      queue_elapsed_ms: 60_500, active_elapsed_ms: 15_000, deadline_ms: 15_000, attempt: 3 })
    expect(ids[0]).not.toBe(ids[1])
    coordinator.dispose()
  })

  it('distinguishes a handoff timeout from a dispatched request', async () => {
    vi.useFakeTimers()
    const result = observeInspectorOperation(operation, () => observeInspectorHandoff(() => new Promise((_, reject) => {
      setTimeout(() => reject(new DOMException('handoff expired', 'TimeoutError')), 5000)
    }))).catch(error => inspectorDataError(error).diagnostic!)
    await vi.advanceTimersByTimeAsync(5000)
    expect((await result).request_context).toMatchObject({ phase: 'handoff', route: 'run-event-handoff', active_elapsed_ms: 5000, deadline_ms: 5000 })
    expect((await result).request_context?.request_id).toBeUndefined()
  })

  it('bounds query context and excludes credentials, arbitrary fields, and opaque cursors', async () => {
    const params = { tags: Array.from({ length: 50 }, () => '😀\n'.repeat(500)), name_pattern: 'x'.repeat(1000), node_id: 'node\0\uD800',
      cursor: 'opaque-secret', session_key: 'session-secret', access_url: 'https://storage/?secret', arbitrary: 'ignored' }
    const diagnostic = await observeInspectorOperation({ ...operation, params }, async () => { throw new Error('failed') })
      .catch(error => inspectorDataError(error).diagnostic!)
    const encoded = JSON.stringify(diagnostic.request_context)
    expect(new TextEncoder().encode(encoded).byteLength).toBeLessThan(8192)
    expect(encoded).not.toMatch(/opaque-secret|session-secret|https:|arbitrary/)
    expect(diagnostic.request_context?.filters).toMatchObject({ has_cursor: true, truncated: true })
    expect(diagnostic.request_context?.filters?.node_id).toBe('node\uFFFD\uFFFD')
  })
})


it('records bounded browser observations for healthy reads and cache behavior without payloads', async () => {
  const entries = new Map<string, unknown>()
  vi.stubGlobal('performance', { now: () => 1,
    measure: (name: string, options: unknown) => entries.set(name, options),
    clearMeasures: (name: string) => entries.delete(name),
  })
  await observeInspectorOperation(operation, async () => 'private artifact bytes')
  expect([...entries.values()]).toEqual([expect.objectContaining({ detail: { route: 'search_artifacts', outcome: 'success' } })])
  for (let i = 0; i < 250; i++) recordInspectorMeasurement(0, { route: 'artifact-cache', outcome: 'success', cache: 'hit' })
  expect(entries.size).toBe(200)
  expect(JSON.stringify([...entries.values()])).not.toContain('private artifact bytes')
})

describe('latest_per_run batch coalescing', () => {
  it('coalesces same-tick per-run queries into one transport request and slices results per waiter', async () => {
    const coordinator = new InspectorDataCoordinator()
    const batches: string[][] = []
    const execute = async (runIds: string[]) => {
      batches.push(runIds)
      return {
        artifacts: runIds.map(id => ({ id: `art-${id}`, matched_run_id: id })),
        next_cursor: null,
      }
    }
    const select = (response: { artifacts: { id: string; matched_run_id: string }[]; next_cursor: null }, runIds: string[]) => {
      const allowed = new Set(runIds)
      return { artifacts: response.artifacts.filter(item => allowed.has(item.matched_run_id)), next_cursor: null }
    }

    const [a, b, c] = await Promise.all([
      coordinator.coalesceLatestRuns('latest:key', ['run-1'], signal(), execute, select),
      coordinator.coalesceLatestRuns('latest:key', ['run-2'], signal(), execute, select),
      coordinator.coalesceLatestRuns('latest:key', ['run-3'], signal(), execute, select),
    ])

    expect(batches).toEqual([['run-1', 'run-2', 'run-3']])
    expect(a.artifacts).toEqual([{ id: 'art-run-1', matched_run_id: 'run-1' }])
    expect(b.artifacts).toEqual([{ id: 'art-run-2', matched_run_id: 'run-2' }])
    expect(c.artifacts).toEqual([{ id: 'art-run-3', matched_run_id: 'run-3' }])
    coordinator.dispose()
  })

  it('aborts the shared transport request only when every coalesced waiter aborts', async () => {
    const coordinator = new InspectorDataCoordinator()
    const first = new AbortController()
    const second = new AbortController()
    let sharedSignal: AbortSignal | undefined
    let resolveBatch!: (value: { artifacts: { id: string; matched_run_id: string }[] }) => void

    const execute = (_runIds: string[], batchSignal: AbortSignal) => {
      sharedSignal = batchSignal
      return new Promise<{ artifacts: { id: string; matched_run_id: string }[] }>(resolve => {
        resolveBatch = resolve
      })
    }
    const select = (response: { artifacts: { id: string; matched_run_id: string }[] }, runIds: string[]) => ({
      artifacts: response.artifacts.filter(item => runIds.includes(item.matched_run_id)),
    })

    const p1 = coordinator.coalesceLatestRuns('latest:abort', ['run-1'], first.signal, execute, select)
    const p2 = coordinator.coalesceLatestRuns('latest:abort', ['run-2'], second.signal, execute, select)
    await Promise.resolve()
    expect(sharedSignal).toBeDefined()
    expect(sharedSignal?.aborted).toBe(false)

    first.abort(new DOMException('cancelled', 'AbortError'))
    await expect(p1).rejects.toMatchObject({ name: 'AbortError' })
    expect(sharedSignal?.aborted).toBe(false)

    resolveBatch({ artifacts: [{ id: 'a1', matched_run_id: 'run-1' }, { id: 'a2', matched_run_id: 'run-2' }] })
    await expect(p2).resolves.toEqual({ artifacts: [{ id: 'a2', matched_run_id: 'run-2' }] })
    coordinator.dispose()
  })
})
