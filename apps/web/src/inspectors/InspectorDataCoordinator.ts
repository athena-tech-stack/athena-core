import { MetricWatch } from './MetricWatch'
import type { MetricUpdate } from './MetricWatch'
import type { MetricSeriesKey, MetricPointReadRequest, MetricPointPage } from '@/types/inspector'
import { ArtifactWatch } from './ArtifactWatch'
import type { ArtifactPage, ArtifactWatchState } from './ArtifactWatch'
import type { InspectorArtifactFilter } from '@/types/inspector'
import { apiFailure, apiRetryAfterMs } from '@/api/client'
import { isRetryableReadError } from '@/api/queryRetry'
import { InspectorRequestError, recordInspectorMeasurement, type InspectorRequestAttempt } from './requestDiagnostics'

const MAX_READ_ATTEMPTS = 3
const MAX_RETRY_DELAY_MS = 60_000
const ARTIFACT_CACHE_BYTES = 64 * 1024 * 1024
export const INSPECTOR_ARTIFACT_MAX_BYTES = 16 * 1024 * 1024
export const INSPECTOR_QUERY_TIMEOUT_MS = 15_000
export const INSPECTOR_ARTIFACT_TIMEOUT_MS = 30_000

/** Stable query identity, independent of object property insertion order. */
export function inspectorQueryKey(value: unknown): string {
  return JSON.stringify(value, (_key, entry) => entry && typeof entry === 'object' && !Array.isArray(entry)
    ? Object.fromEntries(Object.entries(entry).sort(([a], [b]) => a.localeCompare(b))) : entry)
}

function aborted(): DOMException { return new DOMException('Inspector request cancelled', 'AbortError') }

/** One recovery owner. Concurrency is not a client-side admission policy. */
class InspectorRequests {
  private readonly cooldowns = new Map<string, number>()

  async run<T>(route: string, signal: AbortSignal, operation: (signal: AbortSignal, attempt: InspectorRequestAttempt) => Promise<T>, timeoutMs: number): Promise<T> {
    let queueElapsed = 0, notBefore = 0
    for (let number = 1; ; number++) {
      const waitingAt = performance.now()
      while (Math.max(notBefore, this.cooldowns.get(route) ?? 0) > Date.now()) {
        await wait(Math.max(notBefore, this.cooldowns.get(route) ?? 0) - Date.now(), signal)
      }
      queueElapsed += Math.max(0, performance.now() - waitingAt)
      signal.throwIfAborted()
      const startedAt = performance.now()
      const attempt: InspectorRequestAttempt = {
        ...(route !== 'artifact-content' ? { requestId: crypto.randomUUID() } : {}), phase: 'request',
      }
      const deadline = new AbortController()
      const timer = setTimeout(() => deadline.abort(new DOMException('Inspector request deadline exceeded', 'TimeoutError')), timeoutMs)
      const attemptSignal = AbortSignal.any([signal, deadline.signal])
      let onAbort = () => {}
      let outcome: 'success' | 'failure' | 'cancelled' = 'success'
      try {
        const result = await Promise.race([
          operation(attemptSignal, attempt),
          new Promise<never>((_, reject) => {
            onAbort = () => reject(attemptSignal.reason)
            if (attemptSignal.aborted) onAbort()
            else attemptSignal.addEventListener('abort', onAbort, { once: true })
          }),
        ])
        attemptSignal.throwIfAborted()
        return result
      } catch (error) {
        outcome = signal.aborted ? 'cancelled' : 'failure'
        const failure = apiFailure(error)
        const retryMs = apiRetryAfterMs(error) ?? 250 * 2 ** (number - 1)
        const retryable = route !== 'artifact-content' && (isRetryableReadError(error)
          || (error instanceof DOMException && error.name === 'TimeoutError'))
        if (!signal.aborted && retryable && number < MAX_READ_ATTEMPTS && retryMs <= MAX_RETRY_DELAY_MS) {
          notBefore = Date.now() + retryMs
          if (failure?.code === 'rate_limit_exceeded') {
            this.cooldowns.set(route, Math.max(this.cooldowns.get(route) ?? 0, notBefore))
          }
        } else {
          throw signal.aborted ? error : new InspectorRequestError({
            route, request_id: attempt.requestId, phase: attempt.phase, deadline_ms: timeoutMs,
            queue_elapsed_ms: Math.round(queueElapsed),
            active_elapsed_ms: Math.max(0, Math.round(performance.now() - startedAt)), attempt: number,
          }, error)
        }
      } finally {
        clearTimeout(timer)
        attemptSignal.removeEventListener('abort', onAbort)
        recordInspectorMeasurement(startedAt, {
          route, outcome, phase: attempt.phase, attempt: number,
          request_id: attempt.requestId, queue_elapsed_ms: Math.round(queueElapsed),
        })
      }
    }
  }
}

function wait(milliseconds: number, signal: AbortSignal): Promise<void> {
  signal.throwIfAborted()
  return new Promise((resolve, reject) => {
    const abort = () => { clearTimeout(timer); reject(signal.reason ?? aborted()) }
    const timer = setTimeout(() => { signal.removeEventListener('abort', abort); resolve() }, milliseconds)
    signal.addEventListener('abort', abort, { once: true })
  })
}

interface SharedRead<T> {
  controller: AbortController
  promise: Promise<T>
  consumers: number
}

interface BatchWaiter<TResponse> {
  runIds: string[]
  signal: AbortSignal
  released: boolean
  onAbort: () => void
  resolve: (value: TResponse) => void
  reject: (error: unknown) => void
}

interface PendingBatch<TResponse> {
  waiters: BatchWaiter<TResponse>[]
  execute: (runIds: string[], signal: AbortSignal) => Promise<TResponse>
  select: (response: TResponse, runIds: string[]) => TResponse
}

/** The coordinator owns requests/bytes; each consumer supplies fresh server authorization. */
export class InspectorDataCoordinator {
  private readonly lifetime = new AbortController()
  private readonly requests = new InspectorRequests()
  private readonly reads = new Map<string, SharedRead<unknown>>()
  private readonly batches = new Map<string, PendingBatch<unknown>>()
  private readonly artifacts = new Map<string, ArrayBuffer>()
  private cacheBytes = 0
  private readonly watches = new Set<{ dispose(): void }>()

  dispose(): void {
    this.lifetime.abort()
    for (const read of this.reads.values()) read.controller.abort()
    this.reads.clear()
    this.batches.clear()
    this.artifacts.clear()
    this.cacheBytes = 0
    for (const watch of this.watches) watch.dispose()
    this.watches.clear()
  }

  watchMetrics(keys: MetricSeriesKey[], maxPoints: number, signal: AbortSignal,
    read: (request: MetricPointReadRequest, signal: AbortSignal) => Promise<MetricPointPage>, publish: (update: MetricUpdate) => void, onDispose: () => void): MetricWatch {
    signal = AbortSignal.any([this.lifetime.signal, signal])
    signal.throwIfAborted()
    const watch = new MetricWatch(keys, maxPoints, read, publish, () => { this.watches.delete(watch); onDispose() })
    this.watches.add(watch)
    signal.addEventListener('abort', () => { watch.dispose(); this.watches.delete(watch) }, { once: true })
    return watch
  }

  watchArtifacts(filter: InspectorArtifactFilter, signal: AbortSignal,
    read: (filter: InspectorArtifactFilter, signal: AbortSignal) => Promise<ArtifactPage>, publish: (state: ArtifactWatchState) => void): ArtifactWatch {
    signal = AbortSignal.any([this.lifetime.signal, signal])
    signal.throwIfAborted()
    const watch = new ArtifactWatch(filter, read, publish)
    this.watches.add(watch)
    signal.addEventListener('abort', () => { watch.dispose(); this.watches.delete(watch) }, { once: true })
    return watch
  }

  request<T>(route: string, signal: AbortSignal, operation: (signal: AbortSignal, attempt: InspectorRequestAttempt) => Promise<T>, timeoutMs = INSPECTOR_QUERY_TIMEOUT_MS): Promise<T> {
    return this.requests.run(route, AbortSignal.any([this.lifetime.signal, signal]), operation, timeoutMs)
  }

  /** Coalesce same-tick per-run latest queries into one transport request without breaking per-run retention. */
  coalesceLatestRuns<TResponse>(
    key: string,
    runIds: string[],
    signal: AbortSignal,
    execute: (runIds: string[], signal: AbortSignal) => Promise<TResponse>,
    select: (response: TResponse, runIds: string[]) => TResponse,
  ): Promise<TResponse> {
    const scope = AbortSignal.any([this.lifetime.signal, signal])
    scope.throwIfAborted()
    let batch = this.batches.get(key) as PendingBatch<TResponse> | undefined
    if (!batch) {
      batch = { waiters: [], execute, select }
      this.batches.set(key, batch as PendingBatch<unknown>)
      const captured = batch
      queueMicrotask(() => {
        if (this.batches.get(key) === captured) this.batches.delete(key)
        const active = captured.waiters.filter(waiter => !waiter.released && !waiter.signal.aborted)
        if (active.length === 0) return
        const mergedRunIds = Array.from(new Set(active.flatMap(waiter => waiter.runIds)))
        const controller = new AbortController()
        let remaining = active.length
        const finishWaiter = (waiter: BatchWaiter<TResponse>, abortShared: boolean) => {
          if (waiter.released) return
          waiter.released = true
          waiter.signal.removeEventListener('abort', waiter.onAbort)
          if (abortShared && --remaining === 0) controller.abort()
        }
        for (const waiter of active) {
          waiter.signal.removeEventListener('abort', waiter.onAbort)
          waiter.onAbort = () => {
            finishWaiter(waiter, true)
            waiter.reject(waiter.signal.reason ?? aborted())
          }
          waiter.signal.addEventListener('abort', waiter.onAbort, { once: true })
        }
        void captured.execute(mergedRunIds, AbortSignal.any([this.lifetime.signal, controller.signal])).then(
          response => {
            for (const waiter of active) {
              if (!waiter.released) {
                finishWaiter(waiter, false)
                waiter.resolve(captured.select(response, waiter.runIds))
              }
            }
          },
          error => {
            for (const waiter of active) {
              if (!waiter.released) {
                finishWaiter(waiter, false)
                waiter.reject(error)
              }
            }
          },
        )
      })
    }
    const targetBatch = batch
    return new Promise<TResponse>((resolve, reject) => {
      const waiter: BatchWaiter<TResponse> = {
        runIds,
        signal: scope,
        released: false,
        onAbort: () => {},
        resolve,
        reject,
      }
      waiter.onAbort = () => {
        if (waiter.released) return
        waiter.released = true
        scope.removeEventListener('abort', waiter.onAbort)
        reject(scope.reason ?? aborted())
      }
      scope.addEventListener('abort', waiter.onAbort, { once: true })
      targetBatch.waiters.push(waiter)
    })
  }

  /** Share only reads created after the caller arrives, so its live tail covers the snapshot. */
  async query<T>(key: string, signal: AbortSignal, authorize: (signal: AbortSignal) => Promise<void>, read: (signal: AbortSignal) => Promise<T>): Promise<T> {
    const sharedKey = `query:${key}`
    const previousRead = this.reads.get(sharedKey)
    const scope = AbortSignal.any([this.lifetime.signal, signal])
    await authorize(scope)
    scope.throwIfAborted()
    return this.share(sharedKey, scope, read, previousRead)
  }

  async artifact(
    key: string,
    signal: AbortSignal,
    authorize: (signal: AbortSignal) => Promise<string>,
  ): Promise<ArrayBuffer> {
    const scope = AbortSignal.any([this.lifetime.signal, signal])
    // Never serve cache hits using a previous consumer's authorization or signed URL.
    const url = await authorize(scope)
    scope.throwIfAborted()
    const cached = this.artifacts.get(key)
    recordInspectorMeasurement(performance.now(), { route: 'artifact-cache', outcome: 'success', cache: cached ? 'hit' : 'miss' })
    if (cached) {
      this.artifacts.delete(key)
      this.artifacts.set(key, cached)
      return cached.slice(0)
    }
    const bytes = await this.share(`artifact:${key}`, scope, downloadSignal => this.requests.run(
      'artifact-content', downloadSignal, async (requestSignal, attempt) => {
        let data: ArrayBuffer
        try {
          const response = await fetch(url, { signal: requestSignal })
          if (!response.ok) throw new Error(`Failed to fetch artifact data: ${response.status}`)
          attempt.phase = 'response_body'
          data = await readArtifactBytes(response, requestSignal)
        } catch (error) {
          requestSignal.throwIfAborted()
          if (!(error instanceof TypeError)) throw error
          // Fetch hides network/CORS/CSP details. Do not guess the cause or
          // include the signed URL, which contains temporary credentials.
          const failure = new Error('Unable to download artifact data. The storage request failed or was blocked by the browser. Check the browser console for network, CORS, or Content Security Policy details.')
          Object.defineProperty(failure, 'cause', { value: error })
          throw failure
        }
        this.retain(key, data)
        return data
      }, INSPECTOR_ARTIFACT_TIMEOUT_MS,
    ))
    scope.throwIfAborted()
    // Each iframe receives its own transferable buffer; never detach cached/shared bytes.
    return bytes.slice(0)
  }

  private retain(key: string, bytes: ArrayBuffer): void {
    if (this.lifetime.signal.aborted) return
    const previous = this.artifacts.get(key)
    if (previous) this.cacheBytes -= previous.byteLength
    this.artifacts.delete(key)
    this.artifacts.set(key, bytes)
    this.cacheBytes += bytes.byteLength
    while (this.cacheBytes > ARTIFACT_CACHE_BYTES) {
      const oldest = this.artifacts.keys().next().value!
      recordInspectorMeasurement(performance.now(), { route: 'artifact-cache', outcome: 'success', cache: 'eviction' })
      this.cacheBytes -= this.artifacts.get(oldest)!.byteLength
      this.artifacts.delete(oldest)
    }
  }

  private share<T>(key: string, signal: AbortSignal, operation: (signal: AbortSignal) => Promise<T>, excludedRead?: SharedRead<unknown>): Promise<T> {
    signal.throwIfAborted()
    let entry = this.reads.get(key) as SharedRead<T> | undefined
    if (!entry || entry === excludedRead) {
      const controller = new AbortController()
      entry = { controller, consumers: 0, promise: Promise.resolve().then(() => operation(controller.signal)) }
      this.reads.set(key, entry)
      const captured = entry
      void entry.promise.finally(() => {
        if (this.reads.get(key) === captured) this.reads.delete(key)
      }).catch(() => {})
    }
    const read = entry
    read.consumers++
    return new Promise<T>((resolve, reject) => {
      let released = false
      const release = () => {
        if (released) return
        released = true
        signal.removeEventListener('abort', cancel)
        if (--read.consumers === 0) {
          if (this.reads.get(key) === read) this.reads.delete(key)
          read.controller.abort()
        }
      }
      const cancel = () => { release(); reject(signal.reason ?? aborted()) }
      signal.addEventListener('abort', cancel, { once: true })
      read.promise.then(value => { if (!released) { release(); resolve(value) } }, error => { if (!released) { release(); reject(error) } })
    })
  }
}

async function readArtifactBytes(response: Response, signal: AbortSignal): Promise<ArrayBuffer> {
  signal.throwIfAborted()
  if (!response.body) return new ArrayBuffer(0)
  const reader = response.body.getReader()
  const cancel = () => { void reader.cancel().catch(() => {}) }
  signal.addEventListener('abort', cancel, { once: true })
  const chunks: Uint8Array[] = []
  let size = 0
  try {
    while (true) {
      const { value, done } = await reader.read()
      signal.throwIfAborted()
      if (done) break
      size += value.byteLength
      if (size > INSPECTOR_ARTIFACT_MAX_BYTES) throw new Error('Artifact exceeds the 16 MiB inspector content limit. Use a smaller summary artifact.')
      chunks.push(value)
    }
    const bytes = new Uint8Array(size)
    let offset = 0
    for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.byteLength }
    return bytes.buffer
  } catch (error) { cancel(); throw error } finally {
    signal.removeEventListener('abort', cancel)
    reader.releaseLock()
  }
}
