import { afterEach, describe, expect, it, vi } from 'vitest'
import { apiErrorFromResponse } from '@/api/client'
import { INSPECTOR_QUERY_TIMEOUT_MS, InspectorDataCoordinator } from '../InspectorDataCoordinator'
import { inspectorErrorCause } from '../requestDiagnostics'
function deferred<T>() {
  let resolve!: (value: T) => void
  const promise = new Promise<T>(done => { resolve = done })
  return { promise, resolve }
}
const signal = () => new AbortController().signal
const allow = async () => 'https://storage.test/data'
afterEach(() => { vi.unstubAllGlobals(); vi.useRealTimers() })
describe('InspectorDataCoordinator', () => {
  it.each(['request', 'body'])('explains %s failures without exposing signed URLs or retrying', async stage => {
    const c = new InspectorDataCoordinator()
    const url = 'https://storage.test/private?X-Amz-Signature=secret'
    const cause = new TypeError(`Failed to fetch ${url}`)
    const fetcher = vi.fn(async () => {
      if (stage === 'request') throw cause
      return new Response(new ReadableStream({
        start(controller) { controller.enqueue(new Uint8Array([1])) },
        pull(controller) { controller.error(cause) },
      }))
    })
    vi.stubGlobal('fetch', fetcher)
    const error = await c.artifact('one', signal(), async () => url).catch(error => error)
    expect(error.message).toContain('Unable to download artifact data')
    expect(error.message).toContain('network, CORS, or Content Security Policy')
    expect(error.message).not.toContain(url)
    expect(error.message).not.toContain('secret')
    expect((inspectorErrorCause(error) as Error & { cause: unknown }).cause).toBe(cause)
    expect(JSON.stringify(error)).not.toContain('secret')
    expect(fetcher).toHaveBeenCalledTimes(1)
    c.dispose()
  })
  it('does not cache partial bytes after a body failure; a new request authorizes and downloads again', async () => {
    const c = new InspectorDataCoordinator()
    const auth = vi.fn(allow)
    const fetcher = vi.fn()
      .mockResolvedValueOnce(new Response(new ReadableStream({
        start(controller) { controller.enqueue(new TextEncoder().encode('partial')) },
        pull(controller) { controller.error(new TypeError('connection lost')) },
      })))
      .mockImplementation(async () => new Response('complete'))
    vi.stubGlobal('fetch', fetcher)
    await expect(c.artifact('one', signal(), auth)).rejects.toThrow('Unable to download artifact data')
    expect(new TextDecoder().decode(await c.artifact('one', signal(), auth))).toBe('complete')
    expect(new TextDecoder().decode(await c.artifact('one', signal(), auth))).toBe('complete')
    expect(fetcher).toHaveBeenCalledTimes(2)
    expect(auth).toHaveBeenCalledTimes(3)
    c.dispose()
  })
  it('preserves HTTP download failures', async () => {
    const c = new InspectorDataCoordinator()
    vi.stubGlobal('fetch', vi.fn(async () => new Response('', { status: 403 })))
    await expect(c.artifact('one', signal(), allow)).rejects.toThrow('Failed to fetch artifact data: 403')
    c.dispose()
  })
  it('downloads once, authorizes every consumer including cache hits, and isolates transferable buffers', async () => {
    const c = new InspectorDataCoordinator(), response = deferred<Response>()
    const fetcher = vi.fn(() => response.promise), auth = vi.fn(allow)
    vi.stubGlobal('fetch', fetcher)
    const a = c.artifact('one', signal(), auth), b = c.artifact('one', signal(), auth)
    await vi.waitFor(() => expect(fetcher).toHaveBeenCalledTimes(1))
    response.resolve(new Response('hello'))
    const [first, second] = await Promise.all([a, b])
    expect(first).not.toBe(second)
    new Uint8Array(first)[0] = 0
    expect(new TextDecoder().decode(second)).toBe('hello')
    expect(new TextDecoder().decode(await c.artifact('one', signal(), auth))).toBe('hello')
    expect(fetcher).toHaveBeenCalledTimes(1)
    expect(auth).toHaveBeenCalledTimes(3)
    await expect(c.artifact('one', signal(), async () => { throw Error('revoked') })).rejects.toThrow('revoked')
    c.dispose()
  })
  it('releasing one consumer preserves the shared download; the last cancels it', async () => {
    const c = new InspectorDataCoordinator(), response = deferred<Response>()
    let downloadSignal!: AbortSignal
    vi.stubGlobal('fetch', vi.fn((_url, options) => { downloadSignal = options.signal; return response.promise }))
    const first = new AbortController(), second = new AbortController()
    const a = c.artifact('one', first.signal, allow), b = c.artifact('one', second.signal, allow)
    await vi.waitFor(() => expect(downloadSignal).toBeDefined())
    first.abort(); await expect(a).rejects.toThrow()
    expect(downloadSignal.aborted).toBe(false)
    second.abort(); await expect(b).rejects.toThrow()
    expect(downloadSignal.aborted).toBe(true)
    c.dispose()
  })
  it('shares only in-flight authorized metric reads, never persistent snapshots', async () => {
    const c = new InspectorDataCoordinator(), points = deferred<string>()
    const read = vi.fn(() => points.promise), auth = vi.fn(async () => {})
    const a = c.query('same', signal(), auth, read), b = c.query('same', signal(), auth, read)
    await vi.waitFor(() => expect(read).toHaveBeenCalledTimes(1))
    points.resolve('snapshot')
    expect(await Promise.all([a, b])).toEqual(['snapshot', 'snapshot'])
    await c.query('same', signal(), auth, read)
    expect(read).toHaveBeenCalledTimes(2)
    expect(auth).toHaveBeenCalledTimes(3)
    await expect(c.query('same', signal(), async () => { throw Error('forbidden') }, read)).rejects.toThrow('forbidden')
    expect(read).toHaveBeenCalledTimes(2)
    c.dispose()
  })
  it('starts independent downloads without a browser slot queue', async () => {
    const c = new InspectorDataCoordinator(), pending: Array<ReturnType<typeof deferred<Response>>> = []
    vi.stubGlobal('fetch', vi.fn(() => { const r = deferred<Response>(); pending.push(r); return r.promise }))
    const reads = ['1', '2', '3'].map(key => c.artifact(key, signal(), allow))
    await vi.waitFor(() => expect(pending).toHaveLength(3))
    pending[0].resolve(new Response('1'))
    pending[1].resolve(new Response('2')); pending[2].resolve(new Response('3'))
    await Promise.all(reads)
    c.dispose()
  })
  it('retains more than 32 small artifacts without downloading them again', async () => {
    const c = new InspectorDataCoordinator()
    const fetcher = vi.fn(async () => new Response('{"loss":0.1}'))
    vi.stubGlobal('fetch', fetcher)
    for (let i = 0; i < 40; i++) await c.artifact(String(i), signal(), allow)
    for (let i = 0; i < 40; i++) {
      expect(new TextDecoder().decode(await c.artifact(String(i), signal(), allow))).toBe('{"loss":0.1}')
    }
    expect(fetcher).toHaveBeenCalledTimes(40)
    c.dispose()
  })
  it('evicts the least recently used bytes only when the 64 MiB budget is exceeded', async () => {
    const c = new InspectorDataCoordinator()
    const fetcher = vi.fn(async (url: string) => new Response(new Uint8Array(url.endsWith('/extra') ? 1 : 16 * 1024 * 1024)))
    vi.stubGlobal('fetch', fetcher)
    const read = (key: string) => c.artifact(key, signal(), async () => `https://storage.test/${key}`)
    for (const key of ['A', 'B', 'C', 'D']) await read(key)
    // Exactly 64 MiB fits. Touch A so B becomes the eviction candidate.
    await read('A')
    expect(fetcher).toHaveBeenCalledTimes(4)
    await read('extra')
    for (const key of ['A', 'C', 'D', 'extra']) await read(key)
    expect(fetcher).toHaveBeenCalledTimes(5)
    await read('B')
    expect(fetcher).toHaveBeenCalledTimes(6)
    expect(fetcher).toHaveBeenLastCalledWith('https://storage.test/B', expect.anything())
    c.dispose()
  })
  it('coordinates server retry timing across a route without blocking other routes', async () => {
    vi.useFakeTimers()
    const c = new InspectorDataCoordinator()
    const error = await apiErrorFromResponse(new Response(JSON.stringify({ failure: {
      kind: 'resource_exhausted', code: 'rate_limit_exceeded', message: 'slow down', retryable: true, certainty: 'known',
    } }), { status: 429, headers: { 'Retry-After': '60' } }))
    const operation = vi.fn().mockRejectedValueOnce(error).mockResolvedValue('ok')
    const first = c.request('query', signal(), operation)
    await vi.advanceTimersByTimeAsync(1)
    const next = vi.fn(async () => 'next'), second = c.request('query', signal(), next)
    expect(await c.request('other', signal(), async () => 'other')).toBe('other')
    await vi.advanceTimersByTimeAsync(59_998)
    expect(operation).toHaveBeenCalledTimes(1); expect(next).not.toHaveBeenCalled()
    await vi.advanceTimersByTimeAsync(1)
    expect(await first).toBe('ok'); expect(await second).toBe('next')
    c.dispose()
  })
  it('bounds transient retries per read while healthy reads on the same route proceed', async () => {
    vi.useFakeTimers()
    const c = new InspectorDataCoordinator()
    const unavailable = await apiErrorFromResponse(Response.json({ failure: {
      kind: 'unavailable', code: 'inspector_storage_unavailable', message: 'temporary', retryable: true, certainty: 'known',
    } }, { status: 503 }))
    const failing = vi.fn().mockRejectedValue(unavailable)
    const result = c.request('query', signal(), failing).catch(error => error)
    await vi.advanceTimersByTimeAsync(1)
    expect(await c.request('query', signal(), async () => 'healthy')).toBe('healthy')
    await vi.advanceTimersByTimeAsync(1_000)
    expect(failing).toHaveBeenCalledTimes(3)
    expect(inspectorErrorCause(await result)).toBe(unavailable)
    await vi.advanceTimersByTimeAsync(60_000)
    expect(failing).toHaveBeenCalledTimes(3)
    c.dispose()
  })
})

describe('delivery boundaries', () => {
  it('gives every concurrent attempt its own deadline and bounds recovery', async () => {
    vi.useFakeTimers()
    const c = new InspectorDataCoordinator()
    const controllers: AbortSignal[] = []
    const slow = (signal: AbortSignal) => { controllers.push(signal); return new Promise<string>(() => {}) }
    const pending = Array.from({ length: 5 }, () => c.request('query', signal(), slow))
    const done = Promise.allSettled(pending)
    await vi.advanceTimersByTimeAsync(INSPECTOR_QUERY_TIMEOUT_MS - 1)
    expect(controllers).toHaveLength(5)
    expect(controllers.every(s => !s.aborted)).toBe(true)
    await vi.advanceTimersByTimeAsync(1)
    expect(controllers).toHaveLength(5)
    expect(controllers.every(s => s.aborted)).toBe(true)
    await vi.advanceTimersByTimeAsync(INSPECTOR_QUERY_TIMEOUT_MS * 3)
    expect((await done).every(r => r.status === 'rejected')).toBe(true)
    expect(controllers).toHaveLength(15)
    expect(controllers.every(s => s.aborted)).toBe(true)
    c.dispose()
  })
  it('retains Retry-After dates and structured server failures', async () => {
    vi.useFakeTimers()
    vi.setSystemTime(new Date('2026-10-09T00:00:00Z'))
    const failure = { kind: 'resource_exhausted', code: 'rate_limit_exceeded', message: 'wait', retryable: true, certainty: 'known' }
    const error = await apiErrorFromResponse(new Response(JSON.stringify({ failure }), { status: 429, headers: { 'Retry-After': 'Fri, 09 Oct 2026 00:01:00 GMT' } }))
    expect(error.retryAfterMs).toBe(60_000)
    expect(error.failure).toEqual(failure)
    const c = new InspectorDataCoordinator(), controller = new AbortController()
    const operation = vi.fn().mockRejectedValue(error)
    const pending = c.request('query', controller.signal, operation)
    const outcome = expect(pending).rejects.toThrow()
    await vi.advanceTimersByTimeAsync(1)
    controller.abort(); await outcome
    await vi.advanceTimersByTimeAsync(120_000)
    expect(operation).toHaveBeenCalledTimes(1)
    c.dispose()
  })
  it('disposes old-authority work and never serves retained data after disposal', async () => {
    const c = new InspectorDataCoordinator()
    const fetcher = vi.fn(async () => new Response('secret'))
    vi.stubGlobal('fetch', fetcher)
    await c.artifact('one', signal(), allow)
    c.dispose()
    await expect(c.artifact('one', signal(), allow)).rejects.toThrow()
    const next = new InspectorDataCoordinator()
    await next.artifact('one', signal(), allow)
    expect(fetcher).toHaveBeenCalledTimes(2)
    next.dispose()
  })
})
