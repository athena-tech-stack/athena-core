import { createElement, type ReactNode } from 'react'
import type { InspectorDiagnosticInput } from '@athena/contracts/generated/shared-contracts'
import { focusManager, QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, render, renderHook, waitFor } from '@testing-library/react'
import { createJSONStorage } from 'zustand/middleware'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { RealTimeProvider } from '@/context/RealTimeContext'
import {
  buildArtifactMetaMessage,
  buildInspectorBundleUrl,
  inspectorSubscriptionKey,
  INSPECTOR_ARTIFACT_MAX_BYTES,
  INSPECTOR_ARTIFACT_TIMEOUT_MS,
  resolveInspectorSubscriptionRunIds,
  useInspectorBridge,
} from '@/hooks/useInspectorBridge'
import { parseInspectorMessage } from '@/types/inspector'
import { useAuthStore } from '@/stores/auth'
import { recoverAuth } from '@/stores/authSession'
import { useInspectorIframe } from '@/components/inspectors/InspectorIframe'
import { runColorForNumber } from '@/constants/runColors'
import { invalidateInspectorRunContexts, reconcileRunSnapshotQueries } from '@/api/runCache'

const realTimeMocks = vi.hoisted(() => ({
  subscribeToEvents: vi.fn(),
  unsubscribeFromEvents: vi.fn(),
  waitForRunEventHandoff: vi.fn(),
}))

const discoveryMocks = vi.hoisted(() => ({
  current: null as null | {
    discoveryVersion: number
    surfaceInspectors: Array<{
      name: string
      source_id: string
      build_status?: string | null
    }>
  },
}))

vi.mock('@/context/RealTimeContext', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/context/RealTimeContext')>()
  return {
    ...actual,
    useRealTime: () => realTimeMocks,
  }
})

vi.mock('@/context/DiscoveryContext', () => ({
  useDiscoveryOptional: () => discoveryMocks.current,
}))

function createMockStorage() {
  const values = new Map<string, string>()
  return {
    getItem: vi.fn((key: string) => values.get(key) ?? null),
    setItem: vi.fn((key: string, value: string) => {
      values.set(key, value)
    }),
    removeItem: vi.fn((key: string) => {
      values.delete(key)
    }),
    clear: vi.fn(() => {
      values.clear()
    }),
  }
}

function createWrapper(queryClient: QueryClient) {
  return ({ children }: { children: ReactNode }) => (
    createElement(
      QueryClientProvider,
      { client: queryClient },
      createElement(RealTimeProvider, null, children),
    )
  )
}

function resetStores() {
  useAuthStore.setState({ token: null })
  discoveryMocks.current = null
}

function buildSessionBootstrap(
  bundleUrl: string = 'https://inspector.example/api/attachments/att-1/inspector/metric-line-chart/bundles/binding/revision-one/dist/index.html?grant=scoped',
  renewAfterSeconds = 600,
) {
  return {
    session_key: 'inspector:session',
    package_name: 'metric-line-chart',
    bundle_url: bundleUrl,
    asset_grant_renew_after_seconds: renewAfterSeconds,
    inspector_origin: 'https://inspector.example',
    runs: buildRunContexts(['run-1']),
    inputs: {},
  }
}

function buildRunContexts(ids: string[]) {
  return ids.map(id => ({ id, run_number: Number(id.slice(4)), name: `Run ${id.slice(4)}`, branch: null, status: 'created' }))
}

function createMessageEvent(contentWindow: Window, data: unknown) {
  return new MessageEvent('message', {
    source: contentWindow,
    origin: 'https://inspector.example',
    data,
  })
}

function stubBootstrapFetch() {
  const fetchMock = vi.fn(async (input: string | URL) => {
    if (String(input).endsWith('/bootstrap')) {
      return Response.json(buildSessionBootstrap())
    }
    throw new Error(`Unexpected fetch: ${String(input)}`)
  })
  vi.stubGlobal('fetch', fetchMock as unknown as typeof fetch)
  return fetchMock
}

describe('useInspectorBridge artifact reads', () => {
  let queryClient: QueryClient

  beforeEach(() => {
    const mockStorage = createMockStorage()
    vi.stubGlobal('localStorage', mockStorage)
    useAuthStore.persist.setOptions({
      storage: createJSONStorage(() => mockStorage),
    })
    queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          retry: false,
        },
      },
    })
    resetStores()
    useAuthStore.setState({ token: 'token-1' })
    realTimeMocks.subscribeToEvents.mockReset()
    realTimeMocks.waitForRunEventHandoff.mockReset().mockResolvedValue('initial')
    realTimeMocks.unsubscribeFromEvents.mockReset()
  })

  afterEach(() => {
    vi.useRealTimers()
    focusManager.setFocused(undefined)
    resetStores()
    useAuthStore.persist.clearStorage()
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
  })

  it.each(['request', 'response_body'])('bounds stalled bootstrap %s attempts without an outer retry loop', async phase => {
    vi.useFakeTimers()
    queryClient.setDefaultOptions({ queries: { retry: true, retryDelay: 1 } })
    const signals: AbortSignal[] = []
    const requestIds: string[] = []
    const fetchMock = vi.fn((_input: unknown, init?: RequestInit) => {
      signals.push(init!.signal as AbortSignal)
      requestIds.push(new Headers(init?.headers).get('X-Request-ID')!)
      return phase === 'request'
        ? new Promise<Response>(() => {})
        : Promise.resolve(new Response(new ReadableStream()))
    })
    vi.stubGlobal('fetch', fetchMock)
    const { result, unmount } = renderHook(() => useInspectorBridge({
      iframeRef: { current: null }, inspectorId: 'bootstrap-timeout', packageName: 'metric-line-chart',
      labId: 'lab-1', runIds: ['run-1'], attachmentId: 'att-1',
    }), { wrapper: createWrapper(queryClient) })

    await act(async () => { await vi.advanceTimersByTimeAsync(14_999) })
    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(signals[0].aborted).toBe(false)
    expect(result.current.failure).toBeNull()
    await act(async () => { await vi.advanceTimersByTimeAsync(31_001) })
    expect(fetchMock).toHaveBeenCalledTimes(3)
    expect(signals.every(signal => signal.aborted)).toBe(true)
    expect(new Set(requestIds).size).toBe(3)
    expect(requestIds.every(Boolean)).toBe(true)
    expect(result.current.sessionLoading).toBe(false)
    expect(result.current.failure).toMatchObject({ kind: 'bootstrap', recoverable: false })
    expect(queryClient.getQueriesData({ queryKey: ['inspector-session'] })).toHaveLength(1)
    expect(queryClient.getQueryCache().find({ queryKey: ['inspector-session'], exact: false })?.state.error).toMatchObject({
      timing: { phase, deadline_ms: 15_000, attempt: 3 },
    })
    await act(async () => { await vi.advanceTimersByTimeAsync(60_000) })
    expect(fetchMock).toHaveBeenCalledTimes(3)
    unmount()
  })

  it('recovers bootstrap transport failures through the shared read policy', async () => {
    vi.useFakeTimers()
    const fetchMock = vi.fn()
      .mockRejectedValueOnce(new TypeError('Failed to fetch'))
      .mockImplementation(async () => Response.json(buildSessionBootstrap()))
    vi.stubGlobal('fetch', fetchMock)
    const { result, unmount } = renderHook(() => useInspectorBridge({
      iframeRef: { current: null }, inspectorId: 'bootstrap-recovery', packageName: 'metric-line-chart',
      labId: 'lab-1', runIds: ['run-1'], attachmentId: 'att-1',
    }), { wrapper: createWrapper(queryClient) })
    await act(async () => { await vi.advanceTimersByTimeAsync(200) })
    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(result.current.failure).toBeNull()
    await act(async () => { await vi.advanceTimersByTimeAsync(100) })
    expect(fetchMock).toHaveBeenCalledTimes(2)
    expect(result.current.sessionBootstrap?.session_key).toBe('inspector:session')
    expect(result.current.failure).toBeNull()
    unmount()
  })

  it.each(['request', 'backoff'])('cancels bootstrap %s when the final observer leaves', async phase => {
    vi.useFakeTimers()
    let signal!: AbortSignal
    const fetchMock = vi.fn((_input: unknown, init?: RequestInit) => {
      signal = init!.signal as AbortSignal
      return phase === 'request' ? new Promise<Response>(() => {}) : Promise.reject(new TypeError('Failed to fetch'))
    })
    vi.stubGlobal('fetch', fetchMock)
    const { unmount } = renderHook(() => useInspectorBridge({
      iframeRef: { current: null }, inspectorId: 'cancel-bootstrap', packageName: 'metric-line-chart',
      labId: 'lab-1', runIds: ['run-1'], attachmentId: 'att-1',
    }), { wrapper: createWrapper(queryClient) })
    const remaining = renderHook(() => useInspectorBridge({
      iframeRef: { current: null }, inspectorId: 'other-observer', packageName: 'metric-line-chart',
      labId: 'lab-1', runIds: ['run-1'], attachmentId: 'att-1',
    }), { wrapper: createWrapper(queryClient) })
    await act(async () => { await vi.advanceTimersByTimeAsync(1) })
    unmount()
    expect(signal.aborted).toBe(false)
    remaining.unmount()
    expect(signal.aborted).toBe(true)
    await act(async () => { await vi.advanceTimersByTimeAsync(60_000) })
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it.each(['ready', 'exhausted'])('automatically reloads unready frames with existing admission until %s', async outcome => {
    vi.useFakeTimers()
    const fetchMock = stubBootstrapFetch()
    let inspector!: ReturnType<typeof useInspectorIframe>
    function Inspector() {
      inspector = useInspectorIframe({
        inspectorId: 'readiness-recovery', packageName: 'metric-line-chart', labId: 'lab-1',
        runIds: ['run-1'], attachmentId: 'att-1',
      })
      return inspector.element
    }
    const view = render(createElement(Inspector), { wrapper: createWrapper(queryClient) })
    await act(async () => { await vi.advanceTimersByTimeAsync(1) })
    const first = view.getByTitle('metric-line-chart') as HTMLIFrameElement
    const oldWindow = first.contentWindow!
    await act(async () => { await vi.advanceTimersByTimeAsync(30_000) })
    const second = view.getByTitle('metric-line-chart') as HTMLIFrameElement
    expect(second).not.toBe(first)
    expect(first.isConnected).toBe(false)
    act(() => window.dispatchEvent(createMessageEvent(oldWindow, { type: 'ready' })))
    expect(inspector.isReady).toBe(false)
    if (outcome === 'ready') {
      act(() => window.dispatchEvent(createMessageEvent(second.contentWindow!, { type: 'ready' })))
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000) })
      expect(inspector.isReady).toBe(true)
      expect(view.getByTitle('metric-line-chart')).toBe(second)
      expect(inspector.failure).toBeNull()
    } else {
      await act(async () => { await vi.advanceTimersByTimeAsync(30_000) })
      expect(view.getByTitle('metric-line-chart')).not.toBe(second)
      await act(async () => { await vi.advanceTimersByTimeAsync(30_000) })
      expect(view.queryByTitle('metric-line-chart')).not.toBeInTheDocument()
      expect(view.getByRole('alert')).toHaveTextContent('Inspector could not be loaded')
      expect(view.getByRole('button', { name: 'Retry' })).toBeInTheDocument()
      expect(inspector.isLoading).toBe(false)
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000) })
    }
    expect(fetchMock).toHaveBeenCalledTimes(1)
    if (outcome === 'exhausted') {
      await act(async () => { await inspector.retry() })
      await act(async () => { await vi.advanceTimersByTimeAsync(1) })
      const manualRetry = view.getByTitle('metric-line-chart')
      await act(async () => { await vi.advanceTimersByTimeAsync(30_000) })
      expect(view.getByTitle('metric-line-chart')).not.toBe(manualRetry)
      expect(inspector.failure).toBeNull()
      expect(fetchMock).toHaveBeenCalledTimes(2)
    }
    view.unmount()
  })

  it.each([false, true])('reads profiles only on demand and only for admitted runs (transient failure: %s)', async transientFailure => {
    queryClient.clear()
    const profile = { inputs: { learning_rate: 0.1 } }
    let attempts = 0
    const fetchMock = vi.fn(async (input: unknown, init?: RequestInit) => {
      if (String(input).endsWith('/bootstrap')) return Response.json(buildSessionBootstrap())
      const body = JSON.parse(String(init?.body))
      expect(body).toEqual({ session_key: 'inspector:session', context: { package_name: 'metric-line-chart', run_ids: ['run-1'] },
        query_name: 'get_run_profile', params: { run_id: 'run-1' } })
      if (++attempts === 1 && transientFailure) return Response.json({ failure: {
        kind: 'unavailable', code: 'temporarily_unavailable', message: 'Unavailable', retryable: true, certainty: 'known',
      } }, { status: 503 })
      return Response.json({ profile })
    })
    vi.stubGlobal('fetch', fetchMock)
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const { result, unmount } = renderHook(() => useInspectorBridge({
      iframeRef: { current: { contentWindow } as HTMLIFrameElement }, inspectorId: 'profiles', packageName: 'metric-line-chart',
      labId: 'lab-1', attachmentId: 'att-1', runIds: ['run-1'],
    }), { wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    act(() => window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' })))
    expect(fetchMock).toHaveBeenCalledTimes(1)
    for (const request_id of ['profile-1', 'profile-2']) {
      act(() => window.dispatchEvent(createMessageEvent(contentWindow, { type: 'get_run_profile', request_id, run_id: 'run-1' })))
      await waitFor(() => expect(postMessage).toHaveBeenCalledWith({ type: 'run_profile', request_id, profile }, 'https://inspector.example'))
    }
    expect(fetchMock).toHaveBeenCalledTimes(transientFailure ? 4 : 3)
    expect(result.current.failure).toBeNull()
    expect(realTimeMocks.waitForRunEventHandoff).not.toHaveBeenCalled()
    act(() => window.dispatchEvent(createMessageEvent(contentWindow, { type: 'get_run_profile', request_id: 'denied', run_id: 'run-2' })))
    await waitFor(() => expect(postMessage).toHaveBeenCalledWith(expect.objectContaining({ type: 'error', request_id: 'denied' }), 'https://inspector.example'))
    expect(fetchMock).toHaveBeenCalledTimes(transientFailure ? 4 : 3)
    unmount()
  })

  it.each(['cancel', 'selection', 'unmount'])('cancels a profile request on %s and fences late results', async transition => {
    let finish!: (response: Response) => void
    let signal!: AbortSignal
    vi.stubGlobal('fetch', vi.fn(async (input: unknown, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body))
      if (String(input).endsWith('/bootstrap')) return Response.json({ ...buildSessionBootstrap(), runs: buildRunContexts(body.run_ids), session_key: body.run_ids.join(',') })
      signal = init!.signal!
      return new Promise<Response>(resolve => { finish = resolve })
    }))
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const { result, rerender, unmount } = renderHook(({ runIds }) => useInspectorBridge({
      iframeRef: { current: { contentWindow } as HTMLIFrameElement }, inspectorId: 'profiles', packageName: 'metric-line-chart',
      labId: 'lab-1', attachmentId: 'att-1', runIds,
    }), { initialProps: { runIds: ['run-1'] }, wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'get_run_profile', request_id: 'old', run_id: 'run-1' }))
    })
    await waitFor(() => expect(signal).toBeDefined())
    if (transition === 'unmount') unmount()
    else if (transition === 'cancel') act(() => window.dispatchEvent(createMessageEvent(contentWindow, { type: 'cancel_request', request_id: 'old' })))
    else {
      rerender({ runIds: ['run-2'] })
      await waitFor(() => expect(result.current.sessionBootstrap?.runs[0].id).toBe('run-2'))
    }
    expect(signal.aborted).toBe(true)
    await act(async () => finish(Response.json({ profile: { stale: true } })))
    expect(postMessage.mock.calls.some(([message]) => message.type === 'run_profile')).toBe(false)
    if (transition !== 'unmount') unmount()
  })

  it('delivers current run metadata without restarting compatible subscriptions', async () => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    let context = { ...buildRunContexts(['run-1'])[0], name: 'Original', status: 'running' }
    const fetchMock = vi.fn(async () => Response.json({ ...buildSessionBootstrap(), runs: [context] }))
    vi.stubGlobal('fetch', fetchMock)
    const { result, unmount } = renderHook(() => useInspectorBridge({
      iframeRef: { current: { contentWindow } as HTMLIFrameElement },
      inspectorId: 'context-only', packageName: 'metric-line-chart', labId: 'lab-1',
      runIds: ['run-1'], attachmentId: 'att-1',
    }), { wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'subscribe_events', subscription_id: 'same', run_ids: ['run-1'],
      }))
    })
    const init = postMessage.mock.calls.find(([message]) => message.type === 'init')![0]
    context = { ...context, name: 'Renamed', status: 'succeeded' }
    await act(async () => { await invalidateInspectorRunContexts(queryClient, 'run-1') })
    await waitFor(() => expect(postMessage).toHaveBeenLastCalledWith({
      type: 'run_context', subscription_generation: init.subscription_generation,
      runs: [expect.objectContaining({ id: 'run-1', name: 'Renamed', status: 'succeeded' })],
    }, 'https://inspector.example'))
    expect(postMessage.mock.calls.filter(([message]) => message.type === 'init')).toHaveLength(1)
    expect(realTimeMocks.subscribeToEvents).toHaveBeenCalledTimes(1)
    expect(realTimeMocks.unsubscribeFromEvents).not.toHaveBeenCalled()
    expect(fetchMock).toHaveBeenCalledTimes(2)
    unmount()
  })

  it('cancels active artifact consumers while preserving a shared download', async () => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const downloads = new Map<string, AbortSignal>()
    vi.stubGlobal('fetch', vi.fn(async (input: unknown, init?: RequestInit) => {
      const url = String(input)
      if (url.endsWith('/bootstrap')) return Response.json(buildSessionBootstrap())
      if (url.endsWith('/query')) {
        const body = JSON.parse(String(init?.body))
        return Response.json({ id: body.params.artifact_id, name: 'summary', format: 'json', metadata: {} })
      }
      if (url.endsWith('/data')) {
        const artifact = /\/artifacts\/([^/]+)\/data/.exec(url)![1]
        return Response.json({ artifact_id: artifact, delivery_kind: 'signed_url', access_url: `https://storage.test/${artifact}` })
      }
      if (url.startsWith('https://storage.test/')) {
        const artifact = url.split('/').at(-1)!
        downloads.set(artifact, init!.signal!)
        return artifact === 'C' ? Response.json({ selected: 'C' }) : new Promise<Response>(() => {})
      }
      throw new Error(`Unexpected fetch: ${url}`)
    }))
    const { result, unmount } = renderHook(() => useInspectorBridge({
      iframeRef: { current: { contentWindow } as HTMLIFrameElement },
      inspectorId: 'cancel-consumer', packageName: 'metric-line-chart', labId: 'lab-1',
      runIds: ['run-1'], attachmentId: 'att-1',
    }), { wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    const send = (message: object) => act(() => window.dispatchEvent(createMessageEvent(contentWindow, message)))
    send({ type: 'ready' })
    for (const [request_id, artifact_id] of [['A1', 'A'], ['A2', 'A'], ['B', 'B'], ['obsolete', 'D'], ['C', 'C']]) {
      send({ type: 'fetch_artifact', request_id, artifact_id })
    }
    await waitFor(() => expect(downloads.size).toBe(4))
    send({ type: 'cancel_request', request_id: 'A1' })
    expect(downloads.get('A')!.aborted).toBe(false)
    send({ type: 'cancel_request', request_id: 'obsolete' })
    send({ type: 'cancel_request', request_id: 'B' })
    await waitFor(() => expect(downloads.has('C')).toBe(true))
    expect(downloads.get('B')!.aborted).toBe(true)
    expect(downloads.get('D')!.aborted).toBe(true)
    send({ type: 'cancel_request', request_id: 'A2' })
    await waitFor(() => expect(downloads.get('A')!.aborted).toBe(true))
    await waitFor(() => expect(postMessage.mock.calls.filter(([message]) => message.type === 'artifact_data')).toEqual([
      [expect.objectContaining({ request_id: 'C', data: { selected: 'C' } }), 'https://inspector.example'],
    ]))
    expect(result.current.failure).toBeNull()
    unmount()
  })

  it('reconciles compact context after a handoff without fetching full runs or accepting an old response', async () => {
    queryClient.clear()
    const contentWindow = { postMessage: vi.fn() } as unknown as Window
    const pending: Array<{ resolve: (response: Response) => void; signal: AbortSignal }> = []
    const fetchMock = vi.fn(async (_input: unknown, init?: RequestInit) => {
      const { run_ids } = JSON.parse(String(init?.body)) as { run_ids: string[] }
      if (run_ids.length > 2 && !pending.length) {
        return new Promise<Response>(resolve => pending.push({ resolve, signal: init!.signal! }))
      }
      return Response.json({ ...buildSessionBootstrap(), runs: buildRunContexts(run_ids), session_key: run_ids.join(',') })
    })
    vi.stubGlobal('fetch', fetchMock)
    const { result, rerender, unmount } = renderHook(({ ids }: { ids: string[] }) => useInspectorBridge({
      iframeRef: { current: { contentWindow } as HTMLIFrameElement }, inspectorId: 'selection-handoff', packageName: 'metric-line-chart',
      labId: 'lab-1', attachmentId: 'att-1', runIds: ids,
    }), { initialProps: { ids: ['run-1', 'run-2'] }, wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap?.runs).toHaveLength(2))
    act(() => window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' })))
    const ids = ['run-1', 'run-2', 'run-3', 'run-4', 'run-5']
    rerender({ ids })
    await waitFor(() => expect(pending).toHaveLength(1))
    await act(async () => { await reconcileRunSnapshotQueries(queryClient, ids) })
    await waitFor(() => expect(result.current.sessionBootstrap?.runs.map(run => run.id)).toEqual(ids))
    expect(pending[0].signal.aborted).toBe(true)
    await act(async () => { pending[0].resolve(Response.json(buildSessionBootstrap())) })
    expect(result.current.sessionBootstrap?.runs.map(run => run.id)).toEqual(ids)
    expect(result.current.sessionLoading).toBe(false)
    expect(result.current.sessionError).toBeNull()
    expect(result.current.isReady).toBe(true)
    expect(fetchMock.mock.calls.every(([url]) => String(url).endsWith('/bootstrap'))).toBe(true)
    unmount()
  })

  it.each(['current', 'wrong-origin', 'replaced-frame'])('validates a pending ready handshake after run-scope bootstrap: %s', async scenario => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = { current: { contentWindow } as HTMLIFrameElement }
    let finishBootstrap!: (response: Response) => void
    const pending = new Promise<Response>(resolve => { finishBootstrap = resolve })
    vi.stubGlobal('fetch', vi.fn(async (_input: unknown, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body)) as { run_ids: string[] }
      return body.run_ids.includes('run-2') ? pending : Response.json(buildSessionBootstrap())
    }))
    const { result, rerender, unmount } = renderHook(({ ids }: { ids: string[] }) => useInspectorBridge({
      iframeRef, inspectorId: 'ready-during-selection', packageName: 'metric-line-chart',
      labId: 'lab-1', attachmentId: 'att-1', runIds: ids,
    }), { initialProps: { ids: ['run-1'] }, wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap?.runs.map(run => run.id)).toEqual(['run-1']))
    // The first frame is still loading when the next eye is selected.
    rerender({ ids: ['run-1', 'run-2'] })
    expect(result.current.sessionBootstrap).toBeNull()
    act(() => window.dispatchEvent(new MessageEvent('message', {
      source: contentWindow, origin: scenario === 'wrong-origin' ? 'https://other.example' : 'https://inspector.example',
      data: { type: 'ready' },
    })))
    if (scenario === 'replaced-frame') iframeRef.current = { contentWindow: { postMessage } } as unknown as HTMLIFrameElement
    expect(postMessage).not.toHaveBeenCalled()
    await act(async () => finishBootstrap(Response.json({ ...buildSessionBootstrap(),
      session_key: 'inspector:two-runs', runs: buildRunContexts(['run-1', 'run-2']) })))
    await waitFor(() => expect(result.current.sessionBootstrap?.runs.map(run => run.id)).toEqual(['run-1', 'run-2']))
    if (scenario !== 'current') {
      expect(postMessage).not.toHaveBeenCalled()
      expect(result.current.isReady).toBe(false)
      act(() => window.dispatchEvent(createMessageEvent(iframeRef.current.contentWindow!, { type: 'ready' })))
    }
    await waitFor(() => expect(postMessage).toHaveBeenCalledWith(
      expect.objectContaining({ type: 'init', runs: [
        expect.objectContaining({ id: 'run-1' }), expect.objectContaining({ id: 'run-2' }),
      ] }), 'https://inspector.example',
    ))
    unmount()
  })

  it('retains subscription lifetime when returning before new bootstrap finishes', async () => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = { current: { contentWindow } as HTMLIFrameElement }
    vi.stubGlobal('fetch', vi.fn(async (input: unknown, init?: RequestInit) => {
      if (String(input).endsWith('/query')) return Response.json({ series: [], next_cursor: null })
      const body = JSON.parse(String(init?.body)) as { run_ids: string[] }
      if (body.run_ids.includes('run-2')) return new Promise<Response>(() => {})
      return Response.json(buildSessionBootstrap())
    }))
    const { result, rerender, unmount } = renderHook(({ ids }: { ids: string[] }) => useInspectorBridge({
      iframeRef, inspectorId: 'scope-return', packageName: 'metric-line-chart',
      labId: 'lab-1', attachmentId: 'att-1', runIds: ids,
    }), { initialProps: { ids: ['run-1'] }, wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap?.runs.map(run => run.id)).toEqual(['run-1']))
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'subscribe_events', subscription_id: 'catalog', run_ids: ['run-1'],
      }))
    })
    const initial = postMessage.mock.calls.find(([msg]) => msg.type === 'init')![0]
    postMessage.mockClear()
    rerender({ ids: ['run-1', 'run-2'] })
    expect(realTimeMocks.unsubscribeFromEvents).not.toHaveBeenCalledWith(inspectorSubscriptionKey('scope-return', 'catalog'))
    expect(postMessage.mock.calls.filter(([msg]) => msg.type === 'init')).toHaveLength(0)
    act(() => window.dispatchEvent(createMessageEvent(contentWindow, {
      type: 'list_series', request_id: 'retained-query', options: { run_ids: ['run-1'] },
    })))
    rerender({ ids: ['run-1'] })
    await waitFor(() => expect(result.current.sessionBootstrap?.runs.map(run => run.id)).toEqual(['run-1']))
    expect(postMessage.mock.calls.filter(([msg]) => msg.type === 'init')).toHaveLength(0)
    await waitFor(() => expect(postMessage).toHaveBeenCalledWith(expect.objectContaining({
      type: 'series_list', request_id: 'retained-query',
    }), 'https://inspector.example'))
    expect(postMessage.mock.calls.some(([msg]) => msg.type === 'error')).toBe(false)
    expect(initial.subscription_generation).toBeGreaterThan(0)
    expect(realTimeMocks.subscribeToEvents).toHaveBeenCalledTimes(1)
    unmount()
  })

  it.each([false, true])('retains the browsing context only for the same auth session (account switch: %s)', async accountSwitch => {
    const token = (rotation: string) => `header.${btoa(JSON.stringify({
      sub: accountSwitch && rotation === 'rotated'
        ? '20000000-0000-4000-8000-000000000002'
        : '10000000-0000-4000-8000-000000000001', rotation,
    }))}.signature`
    useAuthStore.getState().setToken(token('initial'))
    const fetchMock = vi.fn(async (input: string | URL) => {
      if (String(input).endsWith('/bootstrap')) return Response.json(buildSessionBootstrap())
      if (String(input) === '/api/auth/refresh') return Response.json({ access_token: token('rotated') })
      throw new Error(`Unexpected fetch: ${String(input)}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    function Inspector() {
      return useInspectorIframe({
        inspectorId: 'insp-1', packageName: 'metric-line-chart',
        labId: 'lab-1', runIds: ['run-1'], attachmentId: 'att-1',
      }).element
    }
    const view = render(createElement(Inspector), { wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(view.container.querySelector('iframe')).not.toBeNull())
    const frame = view.container.querySelector('iframe')!
    const source = frame.src
    const browsingContext = frame.contentWindow
    act(() => window.dispatchEvent(createMessageEvent(browsingContext!, { type: 'ready' })))

    await act(async () => { expect((await recoverAuth()).kind).toBe(accountSwitch ? 'superseded' : 'ready') })

    expect(useAuthStore.getState().token).toBe(token('rotated'))
    if (accountSwitch) {
      await waitFor(() => {
        const replacement = view.container.querySelector('iframe')
        expect(replacement).not.toBeNull()
        expect(replacement).not.toBe(frame)
        expect(replacement!.contentWindow === browsingContext).toBe(false)
      })
      expect(fetchMock.mock.calls.filter(([url]) => String(url).endsWith('/bootstrap'))).toHaveLength(2)
      view.unmount()
      return
    }
    expect(view.container.querySelector('iframe')).toBe(frame)
    expect(frame.src).toBe(source)
    expect(frame.contentWindow).toBe(browsingContext)
    expect(fetchMock.mock.calls.filter(([url]) => String(url).endsWith('/bootstrap'))).toHaveLength(1)
    view.unmount()
  })

  it.each([false, true])('does not apply old retry completion after a target change (round trip: %s)', async roundTrip => {
    let finishOldRetry!: (response: Response) => void
    let oldBootstraps = 0
    vi.stubGlobal('fetch', vi.fn(async (_input: string | URL, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body))
      if (body.package_name === 'metric-line-chart' && ++oldBootstraps === 2) {
        return new Promise<Response>(resolve => { finishOldRetry = resolve })
      }
      return Response.json({ ...buildSessionBootstrap(), package_name: body.package_name })
    }))
    const iframeRef = { current: null }
    const { result, rerender } = renderHook(({ packageName }) => useInspectorBridge({
      iframeRef, inspectorId: 'insp-1', packageName, labId: 'lab-1', runIds: ['run-1'], attachmentId: 'att-1',
    }), { initialProps: { packageName: 'metric-line-chart' }, wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap).toBeTruthy())
    let retry!: Promise<void>
    act(() => { retry = result.current.retryBridge() })
    await waitFor(() => expect(finishOldRetry).toBeDefined())
    rerender({ packageName: 'other-inspector' })
    await waitFor(() => expect(result.current.sessionBootstrap?.package_name).toBe('other-inspector'))
    if (roundTrip) rerender({ packageName: 'metric-line-chart' })
    const version = result.current.bundleVersion
    await act(async () => { finishOldRetry(Response.json(buildSessionBootstrap())); await retry })
    expect(result.current.bundleVersion).toBe(version)
  })

  it.each(['retry', 'new-bundle', 'readiness-retry'])('ignores the departing frame during %s while requiring the replacement to become ready', async transition => {
    const postMessage = vi.fn()
    const oldWindow = { postMessage } as unknown as Window
    const iframeRef = { current: { contentWindow: oldWindow } as HTMLIFrameElement }
    const fetchMock = vi.fn(async (input: unknown) => {
      if (String(input).endsWith('/bootstrap')) return Response.json(buildSessionBootstrap())
      if (String(input).endsWith('/query')) return Response.json({ id: 'artifact-1', name: 'Result' })
      throw new Error(`Unexpected fetch: ${String(input)}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    const { result, unmount } = renderHook(() => useInspectorBridge({
      iframeRef, inspectorId: 'reload-handoff', packageName: 'metric-line-chart', labId: 'lab-1',
      runIds: ['run-1'], attachmentId: 'att-1',
    }), { wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    act(() => window.dispatchEvent(createMessageEvent(oldWindow, { type: 'ready' })))
    const version = result.current.bundleVersion
    if (transition === 'retry') {
      await act(async () => { await result.current.retryBridge() })
    } else if (transition === 'readiness-retry') {
      act(() => result.current.reloadBridge())
      expect(fetchMock).toHaveBeenCalledTimes(1)
    } else {
      act(() => queryClient.setQueriesData({ queryKey: ['inspector-session'] }, buildSessionBootstrap(
        'https://inspector.example/api/attachments/att-1/inspector/metric-line-chart/bundles/binding/revision-two/dist/index.html?grant=new',
      )))
    }
    await waitFor(() => expect(result.current.bundleVersion).toBeGreaterThan(version))
    postMessage.mockClear()
    fetchMock.mockClear()
    // WebKit can deliver queued messages after the reload resets readiness,
    // but before React replaces the old iframe's browsing context.
    act(() => {
      window.dispatchEvent(createMessageEvent(oldWindow, {
        type: 'get_artifact_meta', request_id: 'departing', artifact_id: 'artifact-1',
      }))
      window.dispatchEvent(createMessageEvent(oldWindow, { type: 'ready' }))
    })
    expect(postMessage).not.toHaveBeenCalled()
    expect(fetchMock).not.toHaveBeenCalled()
    expect(result.current.failure).toBeNull()
    expect(result.current.isReady).toBe(false)

    const newWindow = { postMessage } as unknown as Window
    iframeRef.current = { contentWindow: newWindow } as HTMLIFrameElement
    act(() => result.current.resetBridge())
    act(() => window.dispatchEvent(createMessageEvent(newWindow, {
      type: 'get_artifact_meta', request_id: 'too-early', artifact_id: 'artifact-1',
    })))
    expect(postMessage).toHaveBeenCalledWith(expect.objectContaining({
      type: 'error', code: 'BRIDGE_NOT_READY', request_id: 'too-early',
    }), 'https://inspector.example')
    expect(fetchMock).not.toHaveBeenCalled()
    act(() => {
      window.dispatchEvent(createMessageEvent(newWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(newWindow, {
        type: 'get_artifact_meta', request_id: 'replacement', artifact_id: 'artifact-1',
      }))
    })
    await waitFor(() => expect(postMessage).toHaveBeenCalledWith(expect.objectContaining({
      type: 'artifact_meta', request_id: 'replacement', artifact: expect.objectContaining({ id: 'artifact-1' }),
    }), 'https://inspector.example'))
    expect(result.current.isReady).toBe(true)
    unmount()
  })

  it.each([false, true])('retains B work while reauthorizing completed content in B+C (denied: %s)', async denied => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = { current: { contentWindow } as HTMLIFrameElement }
    const reads = new Map<string, { signal: AbortSignal; resolve: (value: Response) => void }>()
    const accessScopes: string[][] = []
    let stream!: ReadableStreamDefaultController<Uint8Array>
    let contentSignal!: AbortSignal
    vi.stubGlobal('fetch', vi.fn(async (input: string | URL, init?: RequestInit) => {
      const url = String(input)
      if (url === 'https://signed.example/shared') {
        contentSignal = init!.signal as AbortSignal
        return new Response(new ReadableStream<Uint8Array>({ start(controller) { stream = controller } }))
      }
      const body = JSON.parse(String(init?.body))
      if (url.endsWith('/bootstrap')) return Response.json({ ...buildSessionBootstrap(), runs: buildRunContexts(body.run_ids), session_key: body.run_ids.join(',') })
      if (url.endsWith('/data')) {
        accessScopes.push(body.context.run_ids)
        if (denied && body.context.run_ids.includes('run-3')) return Response.json({ failure: {
          kind: 'permission_denied', code: 'permission_denied', message: 'Artifact no longer admitted', retryable: false, certainty: 'known',
        } }, { status: 403 })
        return Response.json({ access_url: 'https://signed.example/shared' })
      }
      if (body.query_name === 'get_artifact_meta') return Response.json({ id: 'shared', run_id: 'producer', format: 'json' })
      if (body.query_name === 'list_metric_series') return new Promise<Response>(resolve => reads.set(body.params.run_ids[0], { signal: init!.signal as AbortSignal, resolve }))
      throw new Error(`Unexpected fetch: ${url}`)
    }))
    const { result, rerender, unmount } = renderHook(({ ids }: { ids: string[] }) => useInspectorBridge({
      iframeRef, inspectorId: 'retained', packageName: 'metric-line-chart', labId: 'lab-1', attachmentId: 'att-1', runIds: ids,
    }), { initialProps: { ids: ['run-1', 'run-2'] }, wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    const send = (data: Record<string, unknown>) => act(() => window.dispatchEvent(createMessageEvent(contentWindow, data)))
    send({ type: 'ready' })
    const generation = postMessage.mock.calls.find(([msg]) => msg.type === 'init')![0].subscription_generation
    for (const id of ['run-1', 'run-2']) {
      send({ type: 'subscribe_events', subscription_id: id, run_ids: [id] })
      send({ type: 'list_series', request_id: id, options: { run_ids: [id] } })
    }
    send({ type: 'fetch_artifact', request_id: 'content', artifact_id: 'shared' })
    await waitFor(() => { expect(reads.size).toBe(2); expect(stream).toBeDefined() })
    rerender({ ids: ['run-2', 'run-3'] })
    await waitFor(() => expect(result.current.sessionBootstrap?.runs.map(run => run.id)).toEqual(['run-2', 'run-3']))
    expect(reads.get('run-1')!.signal.aborted).toBe(true)
    expect(reads.get('run-2')!.signal.aborted).toBe(false)
    expect(contentSignal.aborted).toBe(false)
    expect(realTimeMocks.unsubscribeFromEvents).toHaveBeenCalledWith(inspectorSubscriptionKey('retained', 'run-1'))
    expect(realTimeMocks.unsubscribeFromEvents).not.toHaveBeenCalledWith(inspectorSubscriptionKey('retained', 'run-2'))
    expect(postMessage.mock.calls.filter(([msg]) => msg.type === 'init').at(-1)![0].subscription_generation).toBe(generation)
    await act(async () => {
      reads.get('run-1')!.resolve(Response.json({ series: [], next_cursor: null }))
      reads.get('run-2')!.resolve(Response.json({ series: [], next_cursor: null }))
      stream.enqueue(new TextEncoder().encode('{"value":42}')); stream.close()
    })
    await waitFor(() => expect(postMessage.mock.calls.some(([msg]) => msg.request_id === 'content')).toBe(true))
    expect(accessScopes).toEqual([['run-1', 'run-2'], ['run-2', 'run-3']])
    expect(postMessage.mock.calls.some(([msg]) => msg.request_id === 'run-1' && msg.type === 'series_list')).toBe(false)
    expect(postMessage.mock.calls.some(([msg]) => msg.request_id === 'run-2' && msg.type === 'series_list')).toBe(true)
    const content = postMessage.mock.calls.find(([msg]) => msg.request_id === 'content')![0]
    expect(content.type).toBe(denied ? 'error' : 'artifact_data')
    if (!denied) expect(content.data).toEqual({ value: 42 })
    unmount()
  })

  it('advances the reload version only when requested, even with overlapping retries', async () => {
    const completions: Array<(response: Response) => void> = []
    let calls = 0
    vi.stubGlobal('fetch', vi.fn(async () => {
      if (++calls === 1) return Response.json(buildSessionBootstrap())
      return new Promise<Response>(resolve => completions.push(resolve))
    }))
    const iframeRef = { current: null }
    const { result } = renderHook(() => useInspectorBridge({
      iframeRef, inspectorId: 'insp-1', packageName: 'metric-line-chart', labId: 'lab-1',
      runIds: ['run-1'], attachmentId: 'att-1',
    }), { wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap).toBeTruthy())
    const initial = result.current.bundleVersion
    let first!: Promise<void>, second!: Promise<void>
    act(() => { first = result.current.retryBridge() })
    await waitFor(() => expect(completions).toHaveLength(1))
    const firstVersion = result.current.bundleVersion
    expect(firstVersion).toBeGreaterThan(initial)
    act(() => { second = result.current.retryBridge() })
    await waitFor(() => expect(completions).toHaveLength(2))
    const secondVersion = result.current.bundleVersion
    expect(secondVersion).toBeGreaterThan(firstVersion)
    await act(async () => { completions[1](Response.json(buildSessionBootstrap())); await second })
    await act(async () => { completions[0](Response.json(buildSessionBootstrap())); await first })
    expect(result.current.bundleVersion).toBe(secondVersion)
  })

  it('keeps an open inspector session on browser-tab focus after it becomes stale', async () => {
    let grantsIssued = 0
    const fetchMock = vi.fn(async (input: string | URL) => {
      if (String(input).endsWith('/bootstrap')) {
        grantsIssued += 1
        return Response.json(buildSessionBootstrap(
          `https://inspector.example/index.html?grant=${grantsIssued}`,
        ))
      }
      throw new Error(`Unexpected fetch: ${String(input)}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    const iframeRef = { current: null }
    const { result } = renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-1',
      packageName: 'metric-line-chart',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'att-1',
    }), { wrapper: createWrapper(queryClient) })

    await waitFor(() => expect(result.current.bundleUrl).toContain('grant=1'))
    focusManager.setFocused(false)
    await queryClient.invalidateQueries({
      queryKey: ['inspector-session'],
      refetchType: 'none',
    })
    await act(async () => {
      focusManager.setFocused(true)
      await Promise.resolve()
    })

    expect(fetchMock).toHaveBeenCalledOnce()
    expect(result.current.bundleUrl).toContain('grant=1')

    await act(async () => result.current.retryBridge())
    expect(fetchMock).toHaveBeenCalledTimes(2)
    expect(result.current.bundleUrl).toContain('grant=2')
  })

  it.each(['metric-line-chart', 'bundles'])('renews the asset cookie for %s without replacing a live iframe', async (packageName) => {
    const frame = document.createElement('iframe')
    frame.src = `https://inspector.example/api/attachments/att-1/inspector/${packageName}/bundles/binding/revision-one/dist/index.html?grant=1`
    document.body.appendChild(frame)
    const iframeRef = { current: frame }
    const now = Date.now()
    const dateNow = vi.spyOn(Date, 'now').mockReturnValue(now)
    let grantsIssued = 0
    const fetchMock = vi.fn(async (input: string | URL) => {
      const url = String(input)
      if (url.endsWith('/bootstrap')) {
        grantsIssued += 1
        return Response.json(buildSessionBootstrap(
          `https://inspector.example/api/attachments/att-1/inspector/${packageName}/bundles/binding/revision-one/dist/index.html?grant=${grantsIssued}`,
          5 * 60,
        ))
      }
      if (url.endsWith('/__grant')) {
        return new Response(null, { status: 204 })
      }
      throw new Error(`Unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    const { result, unmount } = renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-1',
      packageName,
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'att-1',
    }), { wrapper: createWrapper(queryClient) })

    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    act(() => {
      window.dispatchEvent(createMessageEvent(frame.contentWindow!, { type: 'ready' }))
    })
    expect(fetchMock.mock.calls.filter(([url]) => String(url).endsWith('/__grant'))).toHaveLength(0)

    dateNow.mockReturnValue(now + 6 * 60_000)
    await act(async () => {
      focusManager.setFocused(false)
      focusManager.setFocused(true)
    })
    await waitFor(() => expect(fetchMock.mock.calls.filter(([url]) => String(url).endsWith('/__grant'))).toHaveLength(1))
    expect(fetchMock).toHaveBeenLastCalledWith(
      `https://inspector.example/api/attachments/att-1/inspector/${packageName}/__grant`,
      expect.objectContaining({ body: JSON.stringify({ grant: '2' }) }),
    )
    expect(iframeRef.current).toBe(frame)
    expect(frame.isConnected).toBe(true)
    unmount()
    frame.remove()
  })

  it('keeps a ready iframe through a stalled background grant refresh', async () => {
    vi.useFakeTimers()
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(Response.json(buildSessionBootstrap(undefined, 5)))
      .mockImplementation(() => new Promise<Response>(() => {}))
    vi.stubGlobal('fetch', fetchMock)
    let inspector!: ReturnType<typeof useInspectorIframe>
    function Inspector() {
      inspector = useInspectorIframe({
        inspectorId: 'renewal-timeout', packageName: 'metric-line-chart', labId: 'lab-1',
        runIds: ['run-1'], attachmentId: 'att-1',
      })
      return inspector.element
    }
    const view = render(createElement(Inspector), { wrapper: createWrapper(queryClient) })
    await act(async () => { await vi.advanceTimersByTimeAsync(1) })
    const frame = view.getByTitle('metric-line-chart') as HTMLIFrameElement
    act(() => window.dispatchEvent(createMessageEvent(frame.contentWindow!, { type: 'ready' })))
    await act(async () => { await vi.advanceTimersByTimeAsync(51_000) })
    expect(fetchMock).toHaveBeenCalledTimes(4)
    expect(view.getByTitle('metric-line-chart')).toBe(frame)
    expect(inspector.isReady).toBe(true)
    expect(inspector.sessionLoading).toBe(false)
    expect(inspector.failure).toBeNull()
    view.unmount()
  })

  it('keeps the admitted session when a background grant refresh fails', async () => {
    const contentWindow = { postMessage: vi.fn() } as unknown as Window
    const iframeRef = { current: { contentWindow } as HTMLIFrameElement }
    let bootstrapCalls = 0
    vi.stubGlobal('fetch', vi.fn(async (input: string | URL) => {
      if (!String(input).endsWith('/bootstrap')) throw new Error(`Unexpected fetch: ${String(input)}`)
      bootstrapCalls += 1
      return bootstrapCalls === 1
        ? Response.json(buildSessionBootstrap())
        : new Response('Unavailable', { status: 503 })
    }))
    const { result } = renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-1',
      packageName: 'metric-line-chart',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'att-1',
    }), { wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
    })
    expect(result.current.isReady).toBe(true)

    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ['inspector-session'] })
    })
    expect(bootstrapCalls).toBe(4)
    expect(result.current.sessionBootstrap?.session_key).toBe('inspector:session')
    expect(result.current.failure).toBeNull()
    expect(result.current.isReady).toBe(true)
  })

  it('suspends an unavailable host and resumes with a new readiness handshake', async () => {
    const fetchMock = stubBootstrapFetch()
    const contentWindow = { postMessage: vi.fn() } as unknown as Window
    const iframeRef = { current: { contentWindow } as HTMLIFrameElement }
    discoveryMocks.current = {
      discoveryVersion: 1,
      surfaceInspectors: [{ name: 'metric-line-chart', source_id: 'attachment:att-1', build_status: 'succeeded' }],
    }
    const { result, rerender } = renderHook(({ enabled }) => useInspectorBridge({
      iframeRef, inspectorId: 'insp-1', packageName: 'metric-line-chart',
      labId: 'lab-1', runIds: ['run-1'], attachmentId: 'att-1', enabled,
    }), { wrapper: createWrapper(queryClient), initialProps: { enabled: false } })

    expect(fetchMock).not.toHaveBeenCalled()
    discoveryMocks.current = { ...discoveryMocks.current, discoveryVersion: 2 }
    rerender({ enabled: false })
    await act(() => result.current.retryBridge())
    expect(fetchMock).not.toHaveBeenCalled()

    rerender({ enabled: true })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'subscribe_events', subscription_id: 'sub', run_ids: ['run-1'] }))
    })
    expect(result.current.isReady).toBe(true)
    expect(realTimeMocks.subscribeToEvents).toHaveBeenCalledOnce()

    rerender({ enabled: false })
    expect(result.current.isReady).toBe(false)
    expect(result.current.sessionBootstrap).toBeNull()
    expect(result.current.bundleUrl).toBeNull()
    expect(result.current.sessionLoading).toBe(false)
    expect(result.current.failure).toBeNull()
    expect(realTimeMocks.unsubscribeFromEvents).toHaveBeenCalledWith(inspectorSubscriptionKey('insp-1', 'sub'))
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'subscribe_events', subscription_id: 'sub', run_ids: ['run-1'] }))
    })
    expect(result.current.isReady).toBe(false)
    expect(realTimeMocks.subscribeToEvents).toHaveBeenCalledOnce()

    rerender({ enabled: true })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    expect(result.current.isReady).toBe(false)
    act(() => window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' })))
    expect(result.current.isReady).toBe(true)
  })

  it.each([
    { recordDiagnostics: true, kind: 'uncaught_error' },
    { recordDiagnostics: false, kind: 'uncaught_error' },
    { recordDiagnostics: true, kind: 'load' },
  ])('shows $kind failures before readiness and collects only owner overlays ($recordDiagnostics)', async ({ recordDiagnostics, kind }) => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = { current: { contentWindow } as HTMLIFrameElement }
    const uploads: Array<Record<string, unknown>> = []
    const fetchMock = vi.fn(async (input: string | URL, init?: RequestInit) => {
      if (String(input).endsWith('/bootstrap')) return Response.json(buildSessionBootstrap())
      if (String(input).endsWith('/diagnostics')) {
        uploads.push(JSON.parse(String(init?.body)))
        return Response.json({ detail: 'collection unavailable' }, { status: 503 })
      }
      throw new Error(`Unexpected fetch: ${String(input)}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    const { result } = renderHook(() => useInspectorBridge({
      iframeRef, inspectorId: 'runtime:inspector-row', packageName: 'metric-line-chart',
      labId: 'lab-1', runIds: ['run-1'], attachmentId: 'att-1', recordDiagnostics,
    }), { wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    const fingerprint = `sha256:${'a'.repeat(64)}`
    act(() => {
      if (kind !== 'load') {
        window.dispatchEvent(createMessageEvent(contentWindow, { type: 'inspector_bundle', bundle_fingerprint: fingerprint }))
        window.dispatchEvent(createMessageEvent(contentWindow, { type: 'inspector_bundle', bundle_fingerprint: `sha256:${'b'.repeat(64)}` }))
      }
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'inspector_error', kind, recoverable: false, message: 'before ready', stack: 'app.js:1' }))
    })
    await waitFor(() => expect(result.current.failure?.message).toBe('before ready'))
    expect(result.current.isReady).toBe(false)
    expect(uploads).toEqual(recordDiagnostics ? [{
      kind, recoverable: false, message: 'before ready', stack: 'app.js:1',
      ...(kind !== 'load' ? { bundle_fingerprint: fingerprint } : {}), run_ids: ['run-1'],
    }] : [])
    expect(result.current.failure?.message).toBe('before ready')
    expect(postMessage).not.toHaveBeenCalled()
    act(() => result.current.resetBridge())
    expect(result.current.failure).toBeNull()
    act(() => {
      window.dispatchEvent(createMessageEvent({} as Window, { type: 'inspector_error', kind: 'runtime', recoverable: false, message: 'foreign frame' }))
    })
    expect(result.current.failure).toBeNull()
    act(() => {
      iframeRef.current = { contentWindow: { postMessage: vi.fn() } } as unknown as HTMLIFrameElement
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'inspector_error', kind: 'runtime', recoverable: false, message: 'old frame' }))
    })
    expect(result.current.failure).toBeNull()
  })

  it.each(['search_artifacts', 'watch_artifacts', 'watch_points', 'get_run_profile'] as const)('collects one parent-owned %s failure with exact operation and HTTP correlation', async type => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = { current: { contentWindow } as HTMLIFrameElement }
    const uploads: InspectorDiagnosticInput[] = []
    const requestIds: string[] = []
    vi.stubGlobal('fetch', vi.fn(async (input: unknown, init?: RequestInit) => {
      const url = String(input)
      if (url.endsWith('/bootstrap')) return Response.json({ ...buildSessionBootstrap(), runs: buildRunContexts(['run-1', 'run-2']) })
      if (url.endsWith('/diagnostics')) { uploads.push(JSON.parse(String(init?.body))); return new Response(null, { status: 204 }) }
      if (url.endsWith('/authorize-metric-read')) return new Response(null, { status: 204 })
      if (url.endsWith('/query')) {
        requestIds.push(new Headers(init?.headers).get('X-Request-ID')!)
        return Response.json({ failure: { kind: 'unavailable', code: 'temporarily_unavailable', message: 'Unavailable', retryable: true, certainty: 'known' } }, { status: 503 })
      }
      throw new Error(`Unexpected fetch: ${url}`)
    }))
    const { result, unmount } = renderHook(() => useInspectorBridge({
      iframeRef, inspectorId: 'runtime:inspector-row', packageName: 'metric-line-chart',
      labId: 'lab-1', runIds: ['run-1', 'run-2'], attachmentId: 'att-1', recordDiagnostics: true,
    }), { wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, type === 'get_run_profile'
        ? { type, request_id: 'request-1', run_id: 'run-1' }
        : type === 'watch_points'
        ? { type, subscription_id: 'watch-1', series: [{ run_id: 'run-1', node_id: 'train', name: 'loss' }], mode: { kind: 'sampled', max_points: 100 } }
        : { type, request_id: 'request-1', subscription_id: 'watch-1', filter: { selection: 'latest_per_run', run_ids: ['run-1'], tags: ['result'] } }))
    })
    if (type === 'watch_artifacts' || type === 'watch_points') await act(async () => {
      realTimeMocks.subscribeToEvents.mock.calls.at(-1)![4]({ generation: 'one', ready: true, error: null })
    })
    await waitFor(() => expect(uploads).toHaveLength(1))
    expect(uploads[0]).toMatchObject({ kind: 'data', recoverable: true, run_ids: ['run-1'], request_context: {
      operation: type === 'watch_points' ? 'read_metric_points' : type === 'get_run_profile' ? type : 'search_artifacts', request_id: requestIds[2],
      ...(type === 'search_artifacts' || type === 'get_run_profile' ? { bridge_request_id: 'request-1' } : { subscription_id: 'watch-1' }),
      ...(type === 'get_run_profile' ? {} : { filters: type === 'watch_points' ? { node_id: 'train', metric_names: ['loss'], mode: 'sampled' } : { tags: ['result'] } }),
      phase: 'response_body', route: 'POST inspector-sessions/query', deadline_ms: 15_000, attempt: 3,
    } })
    expect(requestIds).toHaveLength(3)
    expect(new Set(requestIds).size).toBe(3)
    expect(requestIds[0]).toMatch(/^[0-9a-f-]{36}$/)
    expect(result.current.failure?.request_context?.failure_id).toBe(uploads[0].request_context!.failure_id)
    expect(JSON.stringify(postMessage.mock.calls)).not.toContain('failure_id')
    if (type === 'watch_artifacts') {
      const failures = postMessage.mock.calls.filter(([message]) => message.type === 'artifact_watch' && message.error)
      expect(failures).toHaveLength(1)
      expect(failures[0][0].loading).toBe(false)
      await act(async () => realTimeMocks.subscribeToEvents.mock.calls.at(-1)![3]({ event_type: 'artifact_written' }))
      await waitFor(() => expect(uploads).toHaveLength(2))
      expect(uploads[1].request_context!.failure_id).not.toBe(uploads[0].request_context!.failure_id)
      expect(uploads[1].request_context!.request_id).toBe(requestIds[5])
    }
    unmount()
  })

  it('shows the failure again when Retry receives the same bootstrap error', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => Response.json({ failure: {
      kind: 'unavailable', code: 'inspector_offline', message: 'Attachment offline', retryable: true, certainty: 'known',
    } }, { status: 503 })))
    const iframeRef = { current: null }
    const { result } = renderHook(() => useInspectorBridge({
      iframeRef, inspectorId: 'runtime:inspector-row', packageName: 'metric-line-chart',
      labId: 'lab-1', runIds: ['run-1'], attachmentId: 'att-1',
    }), { wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.failure?.message).toBe('Attachment offline'))
    await act(async () => result.current.retryBridge())
    await waitFor(() => expect(result.current.failure).toEqual({ kind: 'bootstrap', recoverable: false, message: 'Attachment offline' }))
    expect(result.current.sessionLoading).toBe(false)
  })

  it('keeps readiness and usable content on a data failure while reporting it once', async () => {
    const fetchMock = stubBootstrapFetch()
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = { current: { contentWindow } as HTMLIFrameElement }
    const { result } = renderHook(() => useInspectorBridge({
      iframeRef, inspectorId: 'runtime:inspector-row', packageName: 'metric-line-chart',
      labId: 'lab-1', runIds: ['run-1'], attachmentId: 'att-1',
    }), { wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    act(() => window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' })))
    fetchMock.mockImplementation(async () => { throw new Error('data service offline') })
    await act(async () => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'list_series', request_id: 'failed-list', options: { run_ids: ['run-1'] } }))
    })
    await waitFor(() => expect(result.current.failure).toMatchObject({ kind: 'data', recoverable: true }))
    expect(result.current.isReady).toBe(true)
    expect(postMessage).toHaveBeenCalledWith(expect.objectContaining({ type: 'error', request_id: 'failed-list' }), 'https://inspector.example')
    expect(result.current.failure?.message).toContain('data service offline')
  })

  async function artifactBridge(content: (signal: AbortSignal) => Response, format = 'json') {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = { current: { contentWindow } as HTMLIFrameElement }
    const signals: AbortSignal[] = []
    vi.stubGlobal('fetch', vi.fn(async (input: string | URL, init?: RequestInit) => {
      const url = String(input)
      if (url.endsWith('/bootstrap')) return Response.json(buildSessionBootstrap())
      const signal = init?.signal as AbortSignal
      signals.push(signal)
      if (url.endsWith('/query')) return Response.json({ id: 'artifact-1', name: 'result', format })
      if (url.endsWith('/data')) return Response.json({ access_url: 'https://signed.example/artifact-1' })
      return content(signal)
    }))
    const hook = renderHook(({ packageName }) => useInspectorBridge({
      iframeRef, inspectorId: 'downloads', packageName, labId: 'lab-1',
      runIds: ['run-1'], attachmentId: 'att-1',
    }), {
      initialProps: { packageName: 'metric-line-chart' },
      wrapper: createWrapper(queryClient),
    })
    await waitFor(() => expect(hook.result.current.sessionBootstrap).not.toBeNull())
    const send = (data: unknown) => act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, data))
    })
    send({ type: 'ready' })
    postMessage.mockClear()
    return { ...hook, signals, postMessage, send, fetch: (request_id = 'download') => send({
      type: 'fetch_artifact', artifact_id: 'artifact-1', request_id,
    }) }
  }

  it.each([
    ['json', undefined], ['json', '1'], ['bytes', undefined], ['bytes', '1'],
  ])('rejects oversized %s content with Content-Length %s without truncation', async (format, length) => {
    const cancelled = vi.fn()
    const bridge = await artifactBridge(() => new Response(new ReadableStream({
      start(controller) {
        controller.enqueue(new Uint8Array(INSPECTOR_ARTIFACT_MAX_BYTES))
        controller.enqueue(new Uint8Array(1))
      },
      cancel: cancelled,
    }), { headers: length ? { 'Content-Length': length } : {} }), format)
    bridge.fetch()
    await waitFor(() => expect(bridge.postMessage).toHaveBeenCalledWith(
      expect.objectContaining({ type: 'error', message: expect.stringContaining('16 MiB') }),
      'https://inspector.example',
    ))
    expect(cancelled).toHaveBeenCalled()
    expect(bridge.postMessage.mock.calls.some(([message]) => message.type === 'artifact_data')).toBe(false)
    expect(bridge.signals.every((signal) => signal.aborted)).toBe(true)
  })

  it('transfers ownership of small binary content', async () => {
    const bridge = await artifactBridge(() => new Response(new Uint8Array([1, 2, 3])), 'bytes')
    let received: ArrayBuffer | undefined
    bridge.postMessage.mockImplementation((message, _origin, transfer) => {
      received = structuredClone(message, { transfer }).data
    })
    bridge.fetch()
    await waitFor(() => expect(received).toBeDefined())
    const [message, origin, transfer] = bridge.postMessage.mock.calls[0]
    expect(origin).toBe('https://inspector.example')
    expect(transfer).toEqual([message.data])
    expect(message.data.byteLength).toBe(0)
    expect(new Uint8Array(received!)).toEqual(new Uint8Array([1, 2, 3]))
  })

  it('waits for the requested Run checkpoint before reading a mutable snapshot', async () => {
    let release: ((generation: string) => void) | undefined
    realTimeMocks.waitForRunEventHandoff.mockImplementationOnce(() => new Promise<string>((resolve) => {
      release = resolve
    }))
    const bridge = await artifactBridge(() => Response.json({}))
    bridge.send({ type: 'list_series', request_id: 'snapshot', options: { run_ids: ['run-1'] } })
    expect(realTimeMocks.waitForRunEventHandoff).toHaveBeenCalledWith(['run-1'], expect.any(AbortSignal))
    expect(bridge.signals).toHaveLength(0)
    expect(bridge.postMessage).not.toHaveBeenCalled()
    await act(async () => { release!('checkpoint-one') })
    expect(bridge.signals).toHaveLength(1)
    expect(bridge.postMessage).toHaveBeenCalledWith(expect.objectContaining({
      type: 'series_list', request_id: 'snapshot',
    }), 'https://inspector.example')
  })

  it('aborts checkpoint waits on disposal and fences old handoff callbacks', async () => {
    let waitSignal: AbortSignal | undefined
    realTimeMocks.waitForRunEventHandoff.mockImplementationOnce((_ids, signal: AbortSignal) => {
      waitSignal = signal
      return new Promise((_resolve, reject) => signal.addEventListener('abort', () => reject(signal.reason)))
    })
    const bridge = await artifactBridge(() => Response.json({}))
    bridge.send({ type: 'subscribe_events', subscription_id: 'sub', run_ids: ['run-1'] })
    const handoff = realTimeMocks.subscribeToEvents.mock.calls.at(-1)![4]
    act(() => handoff({ generation: 'one', ready: false, error: null }))
    expect(bridge.postMessage).toHaveBeenLastCalledWith({
      type: 'subscription_handoff', subscription_id: 'sub',
      generation: 'one', ready: false, error: null,
    }, 'https://inspector.example')
    bridge.send({ type: 'query_events', request_id: 'snapshot', run_ids: ['run-1'] })
    bridge.unmount()
    expect(waitSignal?.aborted).toBe(true)
    bridge.postMessage.mockClear()
    await act(async () => { handoff({ generation: 'one', ready: true, error: null }) })
    expect(bridge.postMessage).not.toHaveBeenCalled()
    expect(bridge.signals).toHaveLength(0)
  })

  it.each(['unmount', 'replacement', 'reset', 'ready'])(
    'aborts an in-flight stream on %s and never delivers a late response', async (event) => {
      const cancelled = vi.fn()
      const bridge = await artifactBridge(() => new Response(new ReadableStream({
        start(controller) { controller.enqueue(new Uint8Array([1])) },
        cancel: cancelled,
      })))
      bridge.fetch()
      await waitFor(() => expect(bridge.signals).toHaveLength(3))
      await act(async () => {
        if (event === 'unmount') bridge.unmount()
        if (event === 'replacement') bridge.rerender({ packageName: 'other-inspector' })
        if (event === 'reset') bridge.result.current.resetBridge()
        if (event === 'ready') bridge.send({ type: 'ready' })
      })
      expect(cancelled).toHaveBeenCalled()
      expect(bridge.signals.every((signal) => signal.aborted)).toBe(true)
      expect(bridge.postMessage.mock.calls.some(([message]) => message.request_id === 'download')).toBe(false)
    },
  )

  it('aborts a stalled stream at its deadline and returns one explicit error', async () => {
    const cancelled = vi.fn()
    const bridge = await artifactBridge(() => new Response(new ReadableStream({ cancel: cancelled })))
    vi.useFakeTimers()
    await act(async () => bridge.fetch())
    expect(bridge.signals).toHaveLength(3)
    await act(async () => { await vi.advanceTimersByTimeAsync(INSPECTOR_ARTIFACT_TIMEOUT_MS) })
    expect(cancelled).toHaveBeenCalled()
    expect(bridge.postMessage).toHaveBeenCalledTimes(1)
    expect(bridge.postMessage).toHaveBeenCalledWith(expect.objectContaining({
      type: 'error', message: expect.stringContaining('deadline'),
    }), 'https://inspector.example')
  })

  it('cleans up replaced requests without cancelling concurrent requests', async () => {
    const cancelled = vi.fn()
    const bridge = await artifactBridge(() => new Response(new ReadableStream({ cancel: cancelled })))
    bridge.fetch('first')
    bridge.fetch('second')
    await waitFor(() => expect(bridge.signals).toHaveLength(5))
    const first = bridge.signals[0]
    const second = bridge.signals[2]
    bridge.fetch('first')
    await waitFor(() => expect(bridge.signals).toHaveLength(7))
    expect(first.aborted).toBe(true)
    // Authorization belongs to each consumer; the content stream remains shared.
    expect(bridge.signals.filter((signal) => signal.aborted)).toHaveLength(2)
    expect(second.aborted).toBe(false)
    await act(async () => bridge.unmount())
    expect(bridge.signals.every((signal) => signal.aborted)).toBe(true)
    expect(cancelled).toHaveBeenCalledTimes(1)
    expect(bridge.postMessage).not.toHaveBeenCalled()
  })

  it('gives a late metric subscriber a fresh snapshot covering events it missed', async () => {
    const bridge = await artifactBridge(() => new Response('{}'))
    const series = { run_id: 'run-1', node_id: 'train', name: 'loss' }
    const point = (sequence: number) => ({ event_id: String(sequence), run_sequence: String(sequence),
      execution_attempt_id: null, value: sequence, step: null, created_at: '' })
    const reads: Array<() => void> = []
    let upper = 10
    vi.stubGlobal('fetch', vi.fn(async (input: string | URL) => {
      if (String(input).endsWith('/authorize-metric-read')) return new Response(null, { status: 204 })
      const snapshot = { series, points: [point(upper)], snapshot_upper_sequence: String(upper),
        source_point_count: upper, sampled: true, has_more: false, next_cursor: null }
      return new Promise<Response>(resolve => reads.push(() => resolve(Response.json(snapshot))))
    }))
    const subscribe = async (id: string) => {
      bridge.send({ type: 'watch_points', subscription_id: id, series: [series], mode: { kind: 'sampled', max_points: 100 } })
      await act(async () => {
        realTimeMocks.subscribeToEvents.mock.calls.at(-1)![4]({ generation: 'one', ready: true, error: null })
      })
    }
    await subscribe('first')
    await waitFor(() => expect(reads).toHaveLength(1))
    upper = 11
    await act(async () => {
      realTimeMocks.subscribeToEvents.mock.calls[0][3]({ id: '11', run_sequence: '11',
        ...series, event_name: 'loss', event_type: 'metric', payload: { value: 11 }, created_at: '' })
    })
    await subscribe('second')
    await waitFor(() => expect(reads).toHaveLength(2))
    await act(async () => { for (const resolve of reads) resolve() })
    await waitFor(() => expect(bridge.postMessage).toHaveBeenCalledWith(expect.objectContaining({
      type: 'metric_watch', subscription_id: 'second', update: { type: 'snapshot', series: [expect.objectContaining({
        snapshot_upper_sequence: '11', points: [point(11)],
      })] },
    }), 'https://inspector.example'))
    expect(bridge.postMessage).toHaveBeenCalledWith(expect.objectContaining({
      type: 'metric_watch', subscription_id: 'first', update: expect.objectContaining({ type: 'point', point: point(11) }),
    }), 'https://inspector.example')
    await act(async () => bridge.unmount())
  })

  it('routes watches through parent lifecycles and releases their live subscriptions', async () => {
    const bridge = await artifactBridge(() => new Response('{}'))
    const series = { run_id: 'run-1', node_id: 'train', name: 'loss' }
    vi.stubGlobal('fetch', vi.fn(async (input: string | URL, init?: RequestInit) => {
      if (String(input).endsWith('/authorize-metric-read')) return new Response(null, { status: 204 })
      const body = JSON.parse(String(init?.body))
      if (body.query_name === 'search_artifacts') return Response.json({ artifacts: [], next_cursor: null })
      return Response.json({ series, points: [], snapshot_upper_sequence: '0', source_point_count: 0, sampled: true, has_more: false, next_cursor: null })
    }))
    bridge.send({ type: 'watch_points', subscription_id: 'metrics', series: [series], mode: { kind: 'sampled', max_points: 100 } })
    bridge.send({ type: 'watch_artifacts', subscription_id: 'artifacts', filter: {} })
    expect(realTimeMocks.subscribeToEvents).toHaveBeenCalledTimes(2)
    await act(async () => {
      for (const call of realTimeMocks.subscribeToEvents.mock.calls) call[4]({ generation: 'one', ready: true, error: null })
    })
    await waitFor(() => expect(bridge.postMessage).toHaveBeenCalledWith(expect.objectContaining({ type: 'metric_watch', update: { type: 'snapshot', series: [expect.objectContaining({ series })] } }), 'https://inspector.example'))
    expect(bridge.postMessage).toHaveBeenCalledWith(expect.objectContaining({ type: 'artifact_watch', loading: false, artifacts: [] }), 'https://inspector.example')
    await act(async () => {
      realTimeMocks.subscribeToEvents.mock.calls[0][3]({ id: '1', run_sequence: '1', run_id: 'run-1', node_id: 'train', event_name: 'loss', event_type: 'metric', payload: { value: 0.2 }, created_at: '' })
    })
    expect(bridge.postMessage).toHaveBeenCalledWith(expect.objectContaining({ type: 'metric_watch', update: expect.objectContaining({ type: 'point' }) }), 'https://inspector.example')
    await act(async () => bridge.unmount())
    expect(realTimeMocks.unsubscribeFromEvents).toHaveBeenCalledWith(inspectorSubscriptionKey('downloads', 'metrics'))
    expect(realTimeMocks.unsubscribeFromEvents).toHaveBeenCalledWith(inspectorSubscriptionKey('downloads', 'artifacts'))
  })

  it('loads run context for a standalone inspector with an empty query cache', async () => {
    queryClient.clear()
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: { contentWindow } as HTMLIFrameElement,
    }
    const fetchMock = vi.fn(async (input: string | URL) => {
      const url = String(input)
      if (url === '/api/attachments/att-1/inspector-sessions/bootstrap') {
        return Response.json({ ...buildSessionBootstrap(), runs: [{ ...buildRunContexts(['run-1'])[0], run_number: 7, name: 'Baseline' }] })
      }
      throw new Error(`Unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock as unknown as typeof fetch)

    const { result } = renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-standalone',
      packageName: 'metric-line-chart',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'att-1',
    }), {
      wrapper: createWrapper(queryClient),
    })

    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
    })

    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(fetchMock).toHaveBeenCalledWith('/api/attachments/att-1/inspector-sessions/bootstrap', expect.any(Object))
    expect(postMessage).toHaveBeenCalledWith(expect.objectContaining({
      type: 'init',
      runs: [expect.objectContaining({ id: 'run-1', run_number: 7, name: 'Baseline' })],
    }), 'https://inspector.example')
  })

  it('reports a failed run context read and reloads it on inspector retry', async () => {
    queryClient.clear()
    let failRunRead = true
    vi.stubGlobal('fetch', vi.fn(async (input: unknown) => {
      const url = String(input)
      if (url.endsWith('/bootstrap')) {
        return failRunRead
          ? Response.json({ failure: {
            kind: 'unavailable', code: 'run_context_unavailable', message: 'Run context unavailable',
            retryable: true, certainty: 'known',
          } }, { status: 503 })
          : Response.json(buildSessionBootstrap())
      }
      throw new Error(`Unexpected fetch: ${url}`)
    }))
    const { result, unmount } = renderHook(() => useInspectorBridge({
      iframeRef: { current: { contentWindow: { postMessage: vi.fn() } } as unknown as HTMLIFrameElement },
      inspectorId: 'retry-context', packageName: 'metric-line-chart',
      labId: 'lab-1', attachmentId: 'att-1', runIds: ['run-1'],
    }), { wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.failure).toMatchObject({
      kind: 'bootstrap', message: 'Run context unavailable',
    }))
    expect(result.current.sessionLoading).toBe(false)
    failRunRead = false
    await act(async () => { await result.current.retryBridge() })
    await waitFor(() => expect(result.current.sessionBootstrap?.runs.map(run => run.id)).toEqual(['run-1']))
    expect(result.current.failure).toBeNull()
    unmount()
  })

  it('routes bootstrapped artifact reads through the inspector session access endpoint', async () => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: {
        contentWindow,
      } as HTMLIFrameElement,
    }

    const fetchMock = vi.fn(async (input: string | URL) => {
      const url = String(input)
      if (url === '/api/attachments/att-1/inspector-sessions/bootstrap') {
        return new Response(JSON.stringify(buildSessionBootstrap()), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      if (url === '/api/attachments/att-1/inspector-sessions/authorize-metric-read') return new Response(null, { status: 204 })
      if (url === '/api/attachments/att-1/inspector-sessions/query') {
        return new Response(JSON.stringify({
          id: 'artifact-1',
          name: 'result',
          format: 'json',
          mime_type: 'application/json',
          metadata: { scope: 'session' },
        }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      if (url === '/api/attachments/att-1/inspector-sessions/artifacts/artifact-1/data') {
        return new Response(JSON.stringify({
          artifact_id: 'artifact-1',
          delivery_kind: 'signed_url',
          access_url: 'https://signed.example/artifact-1',
        }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      if (url === 'https://signed.example/artifact-1') {
        return new Response(JSON.stringify({ ok: true }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      throw new Error(`Unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock as unknown as typeof fetch)

    const { result } = renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-1',
      packageName: 'metric-line-chart',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'att-1',
    }), {
      wrapper: createWrapper(queryClient),
    })

    await waitFor(() => {
      expect(result.current.sessionBootstrap?.session_key).toBe('inspector:session')
    })

    act(() => {
      window.dispatchEvent(new MessageEvent('message', {
        source: contentWindow,
        origin: 'https://attacker.example',
        data: { type: 'ready' },
      }))
    })
    expect(postMessage).not.toHaveBeenCalled()

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
    })

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'fetch_artifact',
        request_id: 'req-1',
        artifact_id: 'artifact-1',
      }))
    })

    await waitFor(() => {
      expect(
        fetchMock.mock.calls.some(
          ([input]) => String(input) === '/api/attachments/att-1/inspector-sessions/artifacts/artifact-1/data',
        ),
      ).toBe(true)
    })
    expect(
      fetchMock.mock.calls.some(
        ([input]) => String(input) === '/api/data-plane/artifacts/handles/artifact-1/bytes',
      ),
    ).toBe(false)
    expect(
      fetchMock.mock.calls.some(
        ([input]) => String(input) === 'https://signed.example/artifact-1',
      ),
    ).toBe(true)
    await waitFor(() => {
      expect(postMessage).toHaveBeenCalledWith(
        expect.objectContaining({
          type: 'artifact_data',
          request_id: 'req-1',
          artifact: expect.objectContaining({
            id: 'artifact-1',
            format: 'json',
            mime_type: 'application/json',
          }),
          data: { ok: true },
        }),
        'https://inspector.example',
      )
    })
  })

  it('routes attachment-backed inspector sessions through attachment endpoints', async () => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: {
        contentWindow,
      } as HTMLIFrameElement,
    }

    const fetchMock = vi.fn(async (input: string | URL) => {
      const url = String(input)
      if (url === '/api/attachments/att-1/inspector-sessions/bootstrap') {
        return new Response(JSON.stringify(buildSessionBootstrap()), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      if (url === '/api/attachments/att-1/inspector-sessions/authorize-metric-read') return new Response(null, { status: 204 })
      if (url === '/api/attachments/att-1/inspector-sessions/query') {
        return new Response(JSON.stringify({
          id: 'artifact-1',
          name: 'result',
          format: 'json',
          mime_type: 'application/json',
          metadata: { scope: 'attachment-session' },
        }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      if (url === '/api/attachments/att-1/inspector-sessions/artifacts/artifact-1/data') {
        return new Response(JSON.stringify({
          artifact_id: 'artifact-1',
          delivery_kind: 'signed_url',
          access_url: 'https://signed.example/attachment-artifact-1',
        }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      if (url === 'https://signed.example/attachment-artifact-1') {
        return new Response(JSON.stringify({ ok: 'attachment' }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      throw new Error(`Unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock as unknown as typeof fetch)

    const { result } = renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-attachment',
      packageName: 'metric-line-chart',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'att-1',
    }), {
      wrapper: createWrapper(queryClient),
    })

    await waitFor(() => {
      expect(result.current.sessionBootstrap?.bundle_url).toBe(
        'https://inspector.example/api/attachments/att-1/inspector/metric-line-chart/bundles/binding/revision-one/dist/index.html?grant=scoped',
      )
    })

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
    })

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'fetch_artifact',
        request_id: 'req-attachment',
        artifact_id: 'artifact-1',
      }))
    })

    await waitFor(() => {
      expect(
        fetchMock.mock.calls.some(
          ([input]) => String(input) === '/api/attachments/att-1/inspector-sessions/artifacts/artifact-1/data',
        ),
      ).toBe(true)
    })
    expect(
      fetchMock.mock.calls.some(
        ([input]) => String(input) === '/api/workspaces/ws-1/inspector-sessions/artifacts/artifact-1/data',
      ),
    ).toBe(false)
    await waitFor(() => {
      expect(postMessage).toHaveBeenCalledWith(
        expect.objectContaining({
          type: 'artifact_data',
          request_id: 'req-attachment',
          artifact: expect.objectContaining({ id: 'artifact-1', format: 'json' }),
          data: { ok: 'attachment' },
        }),
        'https://inspector.example',
      )
    })
  })

  it('refreshes an expired access token and replays the exact inspector bootstrap', async () => {
    const token = (rotation: string) => `header.${btoa(JSON.stringify({ sub: '10000000-0000-4000-8000-000000000001', rotation }))}.signature`
    useAuthStore.getState().setToken(token('initial'))
    const iframeRef = { current: null }
    let bootstrapAttempts = 0
    const bootstrapAuthorizations: Array<string | undefined> = []
    const bootstrapBodies: Array<BodyInit | null | undefined> = []
    const fetchMock = vi.fn(async (input: string | URL, init?: RequestInit) => {
      const url = String(input)
      if (url === '/api/attachments/att-1/inspector-sessions/bootstrap') {
        bootstrapAuthorizations.push(
          (init?.headers as Record<string, string> | undefined)?.Authorization,
        )
        bootstrapBodies.push(init?.body)
        bootstrapAttempts += 1
        if (bootstrapAttempts === 1) {
          return new Response(JSON.stringify({
            failure: {
              kind: 'unauthenticated',
              code: 'invalid_access_token',
              message: 'invalid token: ExpiredSignature',
              retryable: false,
              certainty: 'known',
            },
          }), {
            status: 401,
            headers: { 'Content-Type': 'application/json' },
          })
        }
        return new Response(JSON.stringify(buildSessionBootstrap()), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      if (url === '/api/auth/refresh') {
        return new Response(JSON.stringify({ access_token: token('rotated') }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      throw new Error(`Unexpected fetch: ${url} ${String(init?.method)}`)
    })
    vi.stubGlobal('fetch', fetchMock as unknown as typeof fetch)

    const { result } = renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-refresh',
      packageName: 'metric-line-chart',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'att-1',
    }), {
      wrapper: createWrapper(queryClient),
    })

    await waitFor(() => {
      expect(result.current.sessionBootstrap?.session_key).toBe('inspector:session')
    })
    expect(result.current.sessionError).toBeNull()
    expect(useAuthStore.getState().token).toBe(token('rotated'))

    const bootstrapCalls = fetchMock.mock.calls.filter(
      ([input]) => String(input) === '/api/attachments/att-1/inspector-sessions/bootstrap',
    )
    expect(bootstrapCalls).toHaveLength(2)
    expect(bootstrapBodies[0]).toBe(bootstrapBodies[1])
    expect(bootstrapAuthorizations).toEqual([`Bearer ${token('initial')}`, `Bearer ${token('rotated')}`])
  })

  it('does not fall back to generic endpoints for an attachment with no run scope', async () => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: {
        contentWindow,
      } as HTMLIFrameElement,
    }
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock as unknown as typeof fetch)

    renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-empty',
      packageName: 'event-log',
      labId: 'lab-1',
      runIds: [],
      attachmentId: 'att-1',
    }), {
      wrapper: createWrapper(queryClient),
    })

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'list_series',
        request_id: 'req-empty',
        options: { run_ids: [], metric_names: ['loss'] },
      }))
    })

    expect(postMessage).not.toHaveBeenCalled()
    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('requires an authorized inspector session for metric reads', async () => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: { contentWindow } as HTMLIFrameElement,
    }
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock as unknown as typeof fetch)

    renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-no-surface',
      packageName: 'metric-line-chart',
      labId: 'lab-1',
      runIds: ['run-1'],
    }), {
      wrapper: createWrapper(queryClient),
    })

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'list_series',
        request_id: 'req-list-no-surface',
        options: { run_ids: ['run-1'] },
      }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'read_points',
        request_id: 'req-read-no-surface',
        request: {
          series: { run_id: 'run-1', node_id: 'train', name: 'loss' },
          mode: { kind: 'sampled', max_points: 100 },
        },
      }))
    })

    expect(postMessage).not.toHaveBeenCalled()
    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('cleans up every active event subscription when the bridge resets', async () => {
    stubBootstrapFetch()
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: { contentWindow } as HTMLIFrameElement,
    }

    const { result } = renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-reset',
      packageName: 'metric-line-chart',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'att-1',
    }), {
      wrapper: createWrapper(queryClient),
    })

    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'subscribe_events',
        subscription_id: 'series-discovery',
        run_ids: ['run-1'],
        filter: { event_type: 'metric' },
      }))
    })

    const internalId = inspectorSubscriptionKey('insp-reset', 'series-discovery')
    expect(realTimeMocks.subscribeToEvents).toHaveBeenCalledWith(
      internalId,
      ['run-1'],
      { eventType: 'metric', names: undefined, nodeId: undefined },
      expect.any(Function),
      expect.any(Function),
    )

    act(() => result.current.resetBridge())

    expect(realTimeMocks.unsubscribeFromEvents).toHaveBeenCalledWith(internalId)
    expect(result.current.isReady).toBe(false)
  })

  it('sends canonical metric, event, and artifact params to attachment sessions', async () => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: {
        contentWindow,
      } as HTMLIFrameElement,
    }
    const queryBodies: Array<Record<string, unknown>> = []
    const fetchMock = vi.fn(async (input: string | URL, init?: RequestInit) => {
      const url = String(input)
      if (url === '/api/attachments/att-1/inspector-sessions/bootstrap') {
        return new Response(JSON.stringify(buildSessionBootstrap()), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      if (url === '/api/attachments/att-1/inspector-sessions/authorize-metric-read') return new Response(null, { status: 204 })
      if (url === '/api/attachments/att-1/inspector-sessions/query') {
        const body = JSON.parse(String(init?.body)) as Record<string, unknown>
        queryBodies.push(body)
        const queryName = body.query_name
        const payload = queryName === 'list_metric_series'
          ? {
              series: [{
                key: { run_id: 'run-1', node_id: 'train', name: 'train/loss' },
                point_count: 1,
                first: { event_id: '1', run_sequence: '1', execution_attempt_id: null, value: 0.25, step: 1, created_at: '2026-08-23T00:00:00Z' },
                latest: { event_id: '1', run_sequence: '1', execution_attempt_id: null, value: 0.25, step: 1, created_at: '2026-08-23T00:00:00Z' },
              }],
              next_cursor: null,
            }
          : queryName === 'read_metric_points'
            ? {
                series: { run_id: 'run-1', node_id: 'train', name: 'train/loss' },
                points: [{
                  event_id: 'event-7',
                  run_sequence: '7',
                  execution_attempt_id: null,
                  value: 0.25,
                  step: 4,
                  created_at: '2026-08-23T00:00:00Z',
                }],
                source_point_count: 1,
                snapshot_upper_sequence: '7',
                sampled: true,
                has_more: false,
                next_cursor: null,
              }
            : queryName === 'search_artifacts'
              ? { artifacts: [], has_more: false }
              : { events: [] }
        return new Response(JSON.stringify(payload), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      throw new Error(`Unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock as unknown as typeof fetch)

    const { result } = renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-contract',
      packageName: 'event-log',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'att-1',
    }), {
      wrapper: createWrapper(queryClient),
    })
    await waitFor(() => {
      expect(result.current.sessionBootstrap).not.toBeNull()
    })

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'list_series',
        request_id: 'req-list',
        options: {
          run_ids: ['run-1'],
          metric_names: ['train/loss'],
          limit: 50,
        },
      }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'read_points',
        request_id: 'req-points',
        request: {
          series: { run_id: 'run-1', node_id: 'train', name: 'train/loss' },
          mode: { kind: 'raw', step: 1000, limit: 50 },
        },
      }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'query_events',
        request_id: 'req-events',
        run_ids: ['run-1'],
        filter: {
          event_type: 'metric',
          event_name: 'train/loss',
          node_id: 'train',
        },
        limit: 5000,
      }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'search_artifacts',
        request_id: 'req-artifacts',
        filter: {
          run_ids: ['run-1'],
          tags: ['final'],
          limit: 1000,
        },
      }))
    })

    await waitFor(() => expect(queryBodies).toHaveLength(4))
    expect(queryBodies).toEqual(expect.arrayContaining([
      expect.objectContaining({
        context: {
          package_name: 'metric-line-chart',
          run_ids: ['run-1'],
        },
        query_name: 'list_metric_series',
        params: {
          run_ids: ['run-1'],
          metric_names: ['train/loss'],
          limit: 50,
        },
      }),
      expect.objectContaining({
        query_name: 'read_metric_points',
        params: {
          series: { run_id: 'run-1', node_id: 'train', name: 'train/loss' },
          mode: { kind: 'raw', step: 1000, limit: 50 },
        },
      }),
      expect.objectContaining({
        context: {
          package_name: 'metric-line-chart',
          run_ids: ['run-1'],
        },
        query_name: 'query_events',
        params: {
          run_ids: ['run-1'],
          event_types: ['metric'],
          event_name: 'train/loss',
          node_id: 'train',
          limit: 1000,
        },
      }),
      expect.objectContaining({
        context: {
          package_name: 'metric-line-chart',
          run_ids: ['run-1'],
        },
        query_name: 'search_artifacts',
        params: {
          run_ids: ['run-1'],
          tags: ['final'],
          limit: 1000,
        },
      }),
    ]))
    expect(postMessage).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'series_list',
        request_id: 'req-list',
        series: [expect.objectContaining({
          key: { run_id: 'run-1', node_id: 'train', name: 'train/loss' },
          point_count: 1,
        })],
      }),
      'https://inspector.example',
    )
    expect(postMessage).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'point_page',
        request_id: 'req-points',
        snapshot_upper_sequence: '7',
        points: [expect.objectContaining({ value: 0.25, step: 4 })],
      }),
      'https://inspector.example',
    )
    expect(postMessage).toHaveBeenCalledWith(
      {
        type: 'event_query',
        request_id: 'req-events',
        events: [],
      },
      'https://inspector.example',
    )
  })

  it('resends current inspector inputs without rebuilding the authorization session', async () => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: {
        contentWindow,
      } as HTMLIFrameElement,
    }
    const fetchMock = vi.fn(async (input: string | URL) => {
      const url = String(input)
      if (url === '/api/attachments/att-1/inspector-sessions/bootstrap') {
        return new Response(JSON.stringify(buildSessionBootstrap()), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      throw new Error(`Unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock as unknown as typeof fetch)

    const { result, rerender } = renderHook(
      ({ inputs }: { inputs: Record<string, unknown> }) => useInspectorBridge({
        iframeRef,
        inspectorId: 'insp-inputs',
        packageName: 'metric-line-chart',
        labId: 'lab-1',
        runIds: ['run-1'],
        attachmentId: 'att-1',
        inputs,
      }),
      {
        initialProps: { inputs: { view: 'summary' } },
        wrapper: createWrapper(queryClient),
      },
    )
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
    })
    await waitFor(() => {
      expect(postMessage).toHaveBeenCalledWith(
        expect.objectContaining({ type: 'init', inputs: { view: 'summary' } }),
        'https://inspector.example',
      )
    })
    postMessage.mockClear()

    rerender({ inputs: { view: 'detail' } })

    await waitFor(() => {
      expect(postMessage).toHaveBeenCalledWith(
        expect.objectContaining({ type: 'init', inputs: { view: 'detail' } }),
        'https://inspector.example',
      )
    })
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('rejects malformed request messages without invoking bridge work', async () => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: {
        contentWindow,
      } as HTMLIFrameElement,
    }
    const fetchMock = stubBootstrapFetch()

    const { result } = renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-malformed',
      packageName: 'event-log',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'att-1',
    }), {
      wrapper: createWrapper(queryClient),
    })

    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    fetchMock.mockClear()
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
    })
    postMessage.mockClear()

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, null))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'read_points',
        request_id: 'req-malformed',
      }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'subscribe_events',
        subscription_id: 'sub-1',
        run_ids: 'run-1',
      }))
    })

    await act(async () => Promise.resolve())
    expect(fetchMock).not.toHaveBeenCalled()
    expect(postMessage).toHaveBeenCalledOnce()
    expect(postMessage).toHaveBeenCalledWith({
      type: 'error',
      request_id: 'req-malformed',
      code: 'INVALID_INSPECTOR_MESSAGE',
      message: 'Inspector request is malformed',
    }, 'https://inspector.example')
  })

  it('returns empty selections without data requests, handoffs, or subscriptions', async () => {
    const fetchMock = stubBootstrapFetch()
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const { result } = renderHook(() => useInspectorBridge({
      iframeRef: { current: { contentWindow } as HTMLIFrameElement },
      inspectorId: 'empty-selection', packageName: 'event-log', labId: 'lab-1',
      runIds: ['run-1'], attachmentId: 'att-1',
    }), { wrapper: createWrapper(queryClient) })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    await act(async () => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      for (const message of [
        { type: 'list_series', request_id: 'series', options: { run_ids: [] } },
        { type: 'query_events', request_id: 'events', run_ids: [] },
        { type: 'subscribe_events', subscription_id: 'events', run_ids: [] },
        ...['page', 'latest_per_run'].flatMap(selection => [
          { type: 'search_artifacts', request_id: selection, filter: { run_ids: [], selection } },
          { type: 'watch_artifacts', subscription_id: selection, filter: { run_ids: [], selection } },
        ]),
      ]) window.dispatchEvent(createMessageEvent(contentWindow, message))
    })
    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(realTimeMocks.subscribeToEvents).not.toHaveBeenCalled()
    expect(realTimeMocks.waitForRunEventHandoff).not.toHaveBeenCalled()
    expect(postMessage).toHaveBeenCalledWith({ type: 'series_list', request_id: 'series', series: [], next_cursor: null }, 'https://inspector.example')
    expect(postMessage).toHaveBeenCalledWith({ type: 'event_query', request_id: 'events', events: [] }, 'https://inspector.example')
    for (const selection of ['page', 'latest_per_run']) {
      expect(postMessage).toHaveBeenCalledWith({ type: 'artifact_search', request_id: selection, artifacts: [], next_cursor: null }, 'https://inspector.example')
      expect(postMessage).toHaveBeenCalledWith({ type: 'artifact_watch', subscription_id: selection, artifacts: [], next_cursor: null, loading: false, error: null }, 'https://inspector.example')
    }
  })

  it('enforces readiness and run scope across the full subscription lifecycle', async () => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: { contentWindow } as HTMLIFrameElement,
    }
    const fetchMock = vi.fn(async (input: string | URL, init?: RequestInit) => {
      const url = String(input)
      if (url === '/api/attachments/att-1/inspector-sessions/bootstrap') {
        const body = JSON.parse(String(init?.body)) as { run_ids: string[] }
        return Response.json({
          ...buildSessionBootstrap(),
          session_key: `inspector:${body.run_ids.join(',')}`,
          runs: buildRunContexts(body.run_ids),
        })
      }
      throw new Error(`Unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock as unknown as typeof fetch)
    const { result, rerender, unmount } = renderHook(
      ({ scopedRunIds }: { scopedRunIds: string[] }) => useInspectorBridge({
        iframeRef,
        inspectorId: 'insp-subscriptions',
        packageName: 'event-log',
        labId: 'lab-1',
        runIds: scopedRunIds,
        attachmentId: 'att-1',
      }),
      {
        initialProps: { scopedRunIds: ['run-1'] },
        wrapper: createWrapper(queryClient),
      },
    )

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'unsubscribe_events',
        subscription_id: 'too-early',
      }))
    })
    expect(postMessage).not.toHaveBeenCalled()

    await waitFor(() => {
      expect(result.current.sessionBootstrap?.runs.map(run => run.id)).toEqual(['run-1'])
    })

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'subscribe_events',
        subscription_id: 'outside-scope',
        run_ids: ['run-2'],
      }))
    })
    expect(postMessage).toHaveBeenCalledWith(expect.objectContaining({
      type: 'error',
      code: 'SUBSCRIBE_EVENTS_ERROR',
    }), 'https://inspector.example')

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'subscribe_events',
        subscription_id: 'active',
        run_ids: ['run-1'],
        filter: { event_type: 'metric', names: ['loss'], node_id: 'train' },
      }))
    })
    const firstInternalId = inspectorSubscriptionKey('insp-subscriptions', 'active')
    expect(realTimeMocks.subscribeToEvents).toHaveBeenCalledWith(
      firstInternalId,
      ['run-1'],
      { eventType: 'metric', names: ['loss'], nodeId: 'train' },
      expect.any(Function),
      expect.any(Function),
    )
    const callback = realTimeMocks.subscribeToEvents.mock.calls.at(-1)?.[3]
    act(() => callback({ id: 'event-1' }))
    expect(postMessage).toHaveBeenCalledWith({
      type: 'event',
      subscription_id: 'active',
      event: { id: 'event-1' },
    }, 'https://inspector.example')

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'unsubscribe_events',
        subscription_id: 'active',
      }))
    })
    expect(realTimeMocks.unsubscribeFromEvents).toHaveBeenCalledWith(firstInternalId)

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'subscribe_events',
        subscription_id: 'rerendered',
        run_ids: ['run-1'],
      }))
    })
    const rerenderedId = inspectorSubscriptionKey('insp-subscriptions', 'rerendered')
    await act(async () => rerender({ scopedRunIds: ['run-2'] }))
    await waitFor(() => expect(realTimeMocks.unsubscribeFromEvents).toHaveBeenCalledWith(rerenderedId))
    await waitFor(() => {
      expect(result.current.sessionBootstrap?.runs.map(run => run.id)).toEqual(['run-2'])
    })
    expect(result.current.isReady).toBe(true)
    await waitFor(() => {
      expect(postMessage).toHaveBeenCalledWith(
        expect.objectContaining({
          type: 'init',
          runs: [expect.objectContaining({
            id: 'run-2',
            color: runColorForNumber(2),
          })],
        }),
        'https://inspector.example',
      )
    })

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'subscribe_events',
        subscription_id: 'unmount',
        run_ids: ['run-2'],
      }))
    })
    const unmountId = inspectorSubscriptionKey('insp-subscriptions', 'unmount')
    unmount()
    expect(realTimeMocks.unsubscribeFromEvents).toHaveBeenCalledWith(unmountId)
  })

  it('aborts superseded query transport and drops late responses', async () => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: { contentWindow } as HTMLIFrameElement,
    }
    let oldSignal: AbortSignal | null | undefined
    let resolveOldQuery!: (response: Response) => void
    const oldQuery = new Promise<Response>((resolve) => {
      resolveOldQuery = resolve
    })
    const fetchMock = vi.fn(async (input: string | URL, init?: RequestInit) => {
      const url = String(input)
      if (url.endsWith('/bootstrap')) {
        const body = JSON.parse(String(init?.body)) as { run_ids: string[] }
        const runId = body.run_ids[0]
        return Response.json({
          ...buildSessionBootstrap(
            `https://inspector.example/api/attachments/att-1/inspector/event-log/dist/index.html?grant=${runId}`,
          ),
          session_key: `inspector:${runId}`,
          package_name: 'event-log',
          runs: buildRunContexts(body.run_ids),
        })
      }
      if (url.endsWith('/query')) {
        oldSignal = init?.signal
        return oldQuery
      }
      throw new Error(`Unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock as unknown as typeof fetch)
    const { result, rerender } = renderHook(
      ({ scopedRunIds }: { scopedRunIds: string[] }) => useInspectorBridge({
        iframeRef,
        inspectorId: 'insp-generation',
        packageName: 'event-log',
        labId: 'lab-1',
        runIds: scopedRunIds,
        attachmentId: 'att-1',
      }),
      {
        initialProps: { scopedRunIds: ['run-1'] },
        wrapper: createWrapper(queryClient),
      },
    )
    await waitFor(() => expect(result.current.sessionBootstrap?.session_key)
      .toBe('inspector:run-1'))
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'search_artifacts',
        request_id: 'old-search',
        filter: { run_ids: ['run-1'] },
      }))
    })
    await waitFor(() => expect(fetchMock.mock.calls.some(([input]) => (
      String(input).endsWith('/query')
    ))).toBe(true))

    await act(async () => rerender({ scopedRunIds: ['run-2'] }))
    await waitFor(() => expect(result.current.sessionBootstrap?.session_key)
      .toBe('inspector:run-2'))
    expect(oldSignal?.aborted).toBe(true)
    resolveOldQuery(Response.json({
      artifacts: [{ id: 'artifact-from-run-1', run_id: 'run-1' }],
      next_cursor: null,
    }))
    await act(async () => Promise.resolve())

    expect(postMessage).not.toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'artifact_search',
        request_id: 'old-search',
      }),
      'https://inspector.example',
    )
  })

  it('resets a live bridge after its matching discovery bundle is current', async () => {
    const fetchMock = stubBootstrapFetch()
    const dateNow = vi.spyOn(Date, 'now').mockReturnValue(100)
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: { contentWindow } as HTMLIFrameElement,
    }
    discoveryMocks.current = {
      discoveryVersion: 1,
      surfaceInspectors: [{
        name: 'event-log',
        source_id: 'attachment:attachment-1',
        build_status: 'succeeded',
        bundle_revision: 'revision-one',
      }],
    }
    const { result, rerender } = renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-published',
      packageName: 'event-log',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'attachment-1',
    }), {
      wrapper: createWrapper(queryClient),
    })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'subscribe_events',
        subscription_id: 'active',
        run_ids: ['run-1'],
      }))
    })
    const internalId = inspectorSubscriptionKey('insp-published', 'active')

    // A new observation triggers bootstrap, but the old bridge stays alive until it succeeds.
    fetchMock.mockImplementationOnce(async () => Response.json(buildSessionBootstrap(
      'https://inspector.example/api/attachments/att-1/inspector/metric-line-chart/bundles/binding/revision-two/dist/index.html?grant=new',
    )))
    dateNow.mockReturnValue(200)
    discoveryMocks.current = {
      discoveryVersion: 2,
      surfaceInspectors: [
        {
          name: 'event-log',
          source_id: 'attachment:attachment-1',
          build_status: 'succeeded',
          bundle_revision: 'revision-two',
        },
        {
          name: 'other-package',
          source_id: 'attachment:attachment-1',
          build_status: 'succeeded',
        },
      ],
    }
    rerender()
    expect(result.current.isReady).toBe(true)
    await waitFor(() => expect(result.current.bundleVersion).toBe(200))
    expect(realTimeMocks.unsubscribeFromEvents).toHaveBeenCalledWith(internalId)

    dateNow.mockReturnValue(300)
    discoveryMocks.current = {
      discoveryVersion: 3,
      surfaceInspectors: [{
        name: 'event-log',
        source_id: 'attachment:attachment-1',
        build_status: 'succeeded',
        bundle_revision: 'revision-two',
      }, {
        name: 'other-package',
        source_id: 'attachment:attachment-1',
        build_status: 'succeeded',
      }],
    }
    rerender()
    expect(result.current.isReady).toBe(false)
    expect(result.current.bundleVersion).toBe(200)
  })

  it('synchronizes external state and reports persistence failures to the inspector', async () => {
    stubBootstrapFetch()
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: { contentWindow } as HTMLIFrameElement,
    }
    const { result } = renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-state',
      packageName: 'event-log',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'att-1',
    }), {
      wrapper: createWrapper(queryClient),
    })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
    })
    postMessage.mockClear()

    act(() => {
      window.dispatchEvent(new CustomEvent('inspector-state-changed', {
        detail: { key: 'other-key', state: { zoom: 1 } },
      }))
      window.dispatchEvent(new CustomEvent('inspector-state-changed', {
        detail: {
          key: 'athena:inspector-state:lab-1:insp-state',
          state: { zoom: 2 },
        },
      }))
    })
    expect(postMessage).toHaveBeenCalledOnce()
    expect(postMessage).toHaveBeenCalledWith(
      { type: 'update_state', state: { zoom: 2 } },
      'https://inspector.example',
    )

    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'save_state',
        state: { zoom: 3 },
      }))
    })
    expect(localStorage.setItem).toHaveBeenCalledWith(
      'athena:inspector-state:lab-1:insp-state',
      '{"zoom":3}',
    )
    await act(async () => Promise.resolve())

    postMessage.mockClear()
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'save_state',
        state: { payload: 'x'.repeat(513 * 1024) },
      }))
    })
    expect(postMessage).toHaveBeenCalledWith(expect.objectContaining({
      type: 'error',
      code: 'STATE_TOO_LARGE',
    }), 'https://inspector.example')
    await act(async () => Promise.resolve())

    vi.mocked(localStorage.setItem).mockImplementationOnce(() => {
      throw new Error('quota denied')
    })
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'save_state',
        state: { zoom: 4 },
      }))
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'clear_state' }))
    })
    expect(postMessage).toHaveBeenCalledWith(expect.objectContaining({
      type: 'error',
      code: 'STATE_SAVE_FAILED',
    }), 'https://inspector.example')
    expect(localStorage.removeItem).toHaveBeenCalledWith(
      'athena:inspector-state:lab-1:insp-state',
    )
  })

  it('exposes bootstrap failures and keeps attachment requests inside the failed session', async () => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: { contentWindow } as HTMLIFrameElement,
    }
    const fetchMock = vi.fn(async (input: string | URL) => {
      const url = String(input)
      if (url.includes('/attachments/att-denied/')) {
        return new Response(JSON.stringify({
          failure: {
            kind: 'permission_denied',
            code: 'attachment_denied',
            message: 'attachment denied',
            retryable: false,
            certainty: 'known',
          },
        }), {
          status: 403,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      if (url.includes('/attachments/att-broken/')) {
        return new Response('not-json', { status: 502, statusText: 'Bad Gateway' })
      }
      throw new Error(`Unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock as unknown as typeof fetch)

    const denied = renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-denied',
      packageName: 'event-log',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'att-denied',
    }), {
      wrapper: createWrapper(queryClient),
    })
    await waitFor(() => expect(denied.result.current.sessionError).toBe('attachment denied'))
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'list_series',
        request_id: 'req-denied',
        options: { run_ids: ['run-1'] },
      }))
    })
    expect(postMessage).not.toHaveBeenCalled()
    expect(fetchMock).toHaveBeenCalledTimes(1)

    const broken = renderHook(() => useInspectorBridge({
      iframeRef: { current: null },
      inspectorId: 'insp-broken',
      packageName: 'event-log',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'att-broken',
    }), {
      wrapper: createWrapper(queryClient),
    })
    await waitFor(() => {
      expect(broken.result.current.sessionError)
        .toBe('Gateway request failed (502 Bad Gateway).')
    })
  })

  it('reports attachment query and artifact-access errors while preserving successful searches', async () => {
    const postMessage = vi.fn()
    const contentWindow = { postMessage } as unknown as Window
    const iframeRef = {
      current: { contentWindow } as HTMLIFrameElement,
    }
    const fetchMock = vi.fn(async (input: string | URL, init?: RequestInit) => {
      const url = String(input)
      if (url.endsWith('/bootstrap')) {
        return new Response(JSON.stringify(buildSessionBootstrap()), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      if (url.endsWith('/query')) {
        const body = JSON.parse(String(init?.body)) as { query_name: string }
        if (body.query_name === 'list_metric_series') {
          return new Response(JSON.stringify({
            failure: {
              kind: 'permission_denied',
              code: 'query_denied',
              message: 'query denied',
              retryable: false,
              certainty: 'known',
            },
          }), {
            status: 403,
            headers: { 'Content-Type': 'application/json' },
          })
        }
        if (body.query_name === 'search_artifacts') {
          return new Response(JSON.stringify({
            artifacts: [{
              id: 'artifact-1',
              run_id: 'run-1',
              name: 'checkpoint',
            }],
          }), {
            status: 200,
            headers: { 'Content-Type': 'application/json' },
          })
        }
        return new Response(JSON.stringify({ id: 'artifact-1', metadata: {} }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        })
      }
      if (url.includes('/artifacts/artifact-1/data')) {
        return new Response(JSON.stringify({
          failure: {
            kind: 'unavailable',
            code: 'artifact_data_unavailable',
            message: 'artifact data unavailable',
            retryable: true,
            certainty: 'known',
          },
        }), { status: 502, statusText: 'Bad Gateway' })
      }
      throw new Error(`Unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock as unknown as typeof fetch)
    const { result } = renderHook(() => useInspectorBridge({
      iframeRef,
      inspectorId: 'insp-session-errors',
      packageName: 'metric-line-chart',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'att-1',
    }), {
      wrapper: createWrapper(queryClient),
    })
    await waitFor(() => expect(result.current.sessionBootstrap).not.toBeNull())
    act(() => {
      window.dispatchEvent(createMessageEvent(contentWindow, { type: 'ready' }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'list_series',
        request_id: 'req-query-error',
        options: { run_ids: ['run-1'] },
      }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'fetch_artifact',
        request_id: 'req-access-error',
        artifact_id: 'artifact-1',
      }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'get_artifact_meta',
        request_id: 'req-meta',
        artifact_id: 'artifact-1',
      }))
      window.dispatchEvent(createMessageEvent(contentWindow, {
        type: 'search_artifacts',
        request_id: 'req-search',
        filter: { run_ids: ['run-1'], tags: ['final'] },
      }))
    })
    await waitFor(() => {
      expect(postMessage).toHaveBeenCalledWith(expect.objectContaining({
        type: 'error',
        request_id: 'req-query-error',
        code: 'LIST_SERIES_ERROR',
        message: 'ApiError: query denied',
      }), 'https://inspector.example')
      expect(postMessage).toHaveBeenCalledWith(expect.objectContaining({
        type: 'error',
        request_id: 'req-access-error',
        code: 'FETCH_ARTIFACT_ERROR',
        message: 'ApiError: artifact data unavailable',
      }), 'https://inspector.example')
      expect(postMessage).toHaveBeenCalledWith(expect.objectContaining({
        type: 'artifact_meta',
        request_id: 'req-meta',
        artifact: expect.objectContaining({ id: 'artifact-1' }),
      }), 'https://inspector.example')
      expect(postMessage).toHaveBeenCalledWith(expect.objectContaining({
        type: 'artifact_search',
        request_id: 'req-search',
        artifacts: [expect.objectContaining({ id: 'artifact-1' })],
        next_cursor: null,
      }), 'https://inspector.example')
    })
  })

})

describe('buildInspectorBundleUrl', () => {
  it('adds cache busting to the exact server-minted bundle URL', () => {
    expect(buildInspectorBundleUrl({
      bundleVersion: 42,
      bundleUrl: 'https://inspector.example/api/attachments/ctx/inspector/chart/dist/index.html?grant=scoped',
    })).toBe(
      'https://inspector.example/api/attachments/ctx/inspector/chart/dist/index.html?grant=scoped&v=42'
    )
  })

  it('requires a server-minted bundle URL', () => {
    expect(buildInspectorBundleUrl({
      bundleVersion: 12,
    })).toBeNull()
  })

  it('does not add browser credentials to the minted URL', () => {
    expect(buildInspectorBundleUrl({
      bundleVersion: 99,
      bundleUrl: 'https://inspector.example/api/attachments/ctx-1/inspector/chart/dist/index.html?grant=scoped',
    })).toBe(
      'https://inspector.example/api/attachments/ctx-1/inspector/chart/dist/index.html?grant=scoped&v=99'
    )
  })
})

describe('buildArtifactMetaMessage', () => {
  it('preserves format and content hash from the server payload', () => {
    expect(buildArtifactMetaMessage('req-1', 'artifact-fallback', {
      id: 'artifact-123',
      name: 'checkpoint',
      run_id: 'run-1',
      format: 'safetensors',
      mime_type: 'application/octet-stream',
      node_id: 'train',
      tags: ['final'],
      metadata: { epoch: 10 },
      created_at: '2026-03-21T00:00:00Z',
      size_bytes: 1024,
      content_hash: 'sha256:abc',
    })).toEqual({
      type: 'artifact_meta',
      request_id: 'req-1',
      artifact: {
        id: 'artifact-123',
        name: 'checkpoint',
        run_id: 'run-1',
        format: 'safetensors',
        mime_type: 'application/octet-stream',
        node_id: 'train',
        tags: ['final'],
        metadata: { epoch: 10 },
        created_at: '2026-03-21T00:00:00Z',
        size_bytes: 1024,
        content_hash: 'sha256:abc',
      },
    })
  })

  it('normalizes missing fields from sparse payloads', () => {
    expect(buildArtifactMetaMessage('req-2', 'artifact-fallback', {})).toEqual({
      type: 'artifact_meta',
      request_id: 'req-2',
      artifact: {
        id: 'artifact-fallback',
        name: '',
        run_id: null,
        format: null,
        mime_type: null,
        node_id: null,
        tags: [],
        metadata: {},
        created_at: null,
        size_bytes: null,
        content_hash: null,
      },
    })
  })
})

describe('inspector message boundary', () => {
  it('accepts exact numeric steps only for raw metric reads', () => {
    const message = (kind: string, step: unknown) => ({
      type: 'read_points',
      request_id: 'step-read',
      request: {
        series: { run_id: 'run-1', node_id: 'train', name: 'loss' },
        mode: { kind, step },
      },
    })
    for (const step of [undefined, 0, -0, 0.25, 1000]) {
      expect(parseInspectorMessage(message('raw', step))).not.toBeNull()
    }
    for (const step of [null, '1000', true, NaN, Infinity, -Infinity]) {
      expect(parseInspectorMessage(message('raw', step))).toBeNull()
    }
    expect(parseInspectorMessage(message('sampled', 1000))).toBeNull()
  })

  it('accepts canonical event query controls and rejects malformed payloads', () => {
    expect(parseInspectorMessage({
      type: 'query_events',
      request_id: 'req-1',
      run_ids: ['run-1'],
      limit: 100,
    })).not.toBeNull()
    expect(parseInspectorMessage(null)).toBeNull()
    expect(parseInspectorMessage({
      type: 'query_events',
      request_id: 'req-1',
      run_ids: 'run-1',
    })).toBeNull()
    expect(parseInspectorMessage({ type: 'ready' })).not.toBeNull()
    expect(parseInspectorMessage({ type: 'ready', inspector_name: 'Loss' })).not.toBeNull()
    expect(parseInspectorMessage({ type: 'ready', inspector_name: 42 })).toBeNull()
    expect(parseInspectorMessage({
      type: 'list_series',
      request_id: 'ls-1',
      options: { run_ids: ['run-1'] },
    })).not.toBeNull()
    expect(parseInspectorMessage({
      type: 'list_series',
      request_id: 'ls-empty',
      options: { run_ids: [] },
    })).not.toBeNull()
    expect(parseInspectorMessage({
      type: 'read_points',
      request_id: 'rp-1',
      request: {
        series: { run_id: 'run-1', node_id: null, name: 'loss' },
        mode: { kind: 'raw' },
      },
    })).not.toBeNull()
    expect(parseInspectorMessage({
      type: 'read_points',
      request_id: 'rp-2',
      request: {
        series: { run_id: 'run-1', name: 'loss' },
        mode: { kind: 'raw', limit: 100 },
      },
    })).toBeNull()
    expect(parseInspectorMessage({
      type: 'fetch_artifact',
      request_id: 'artifact-1',
      artifact_id: 'artifact-1',
    })).not.toBeNull()
    expect(parseInspectorMessage({
      type: 'fetch_artifact',
      request_id: 'artifact-1',
      artifact_id: 'artifact-1',
      as_json: true,
    })).toBeNull()
    expect(parseInspectorMessage({
      type: 'search_artifacts',
      request_id: 'latest-1',
      filter: { selection: 'latest_per_run', run_ids: ['run-1'], tags: ['summary'] },
    })).not.toBeNull()
    expect(parseInspectorMessage({
      type: 'search_artifacts',
      request_id: 'latest-1',
      filter: { selection: 'latest_per_run', limit: 10 },
    })).toBeNull()
  })
})

describe('inspector subscription scoping', () => {
  it('namespaces wire ids by inspector and preserves explicit empty selections', () => {
    expect(inspectorSubscriptionKey('inspector-a', 'sub-1'))
      .not.toBe(inspectorSubscriptionKey('inspector-b', 'sub-1'))
    expect(resolveInspectorSubscriptionRunIds([], ['run-1', 'run-2']))
      .toEqual([])
    expect(resolveInspectorSubscriptionRunIds([], [])).toEqual([])
    expect(resolveInspectorSubscriptionRunIds(['run-2', 'run-2'], ['run-1', 'run-2']))
      .toEqual(['run-2'])
    expect(resolveInspectorSubscriptionRunIds(['run-other'], ['run-1', 'run-2']))
      .toBeNull()
  })
})
