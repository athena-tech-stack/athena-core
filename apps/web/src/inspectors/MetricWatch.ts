import type { MetricPoint, MetricPointPage, MetricPointReadRequest, MetricSeriesKey } from '@/types/inspector'
import type { Event } from '@/types'

const REFRESH_INTERVAL_MS = 30_000
export type { InspectorMetricUpdate as MetricUpdate } from '@/types/inspector'
import type { InspectorMetricUpdate as MetricUpdate } from '@/types/inspector'
import { inspectorDataError } from './dataError'
interface SeriesState {
  key: MetricSeriesKey
  buffered: MetricPoint[]
  lastSequence: string
  overflow: string
  pending: boolean
  background: boolean
  liveCount: number
  lastRead: number
  hasSnapshot: boolean
  reconcile: boolean
  timer?: ReturnType<typeof setTimeout>
}
const keyOf = (key: MetricSeriesKey) => JSON.stringify([key.run_id, key.node_id, key.name])
const after = (a: string, b: string) => BigInt(a) > BigInt(b)

/** The sole metric watch lifecycle: sampled history, immediate live tail, handoff and cleanup. */
export class MetricWatch {
  private readonly states = new Map<string, SeriesState>()
  private current = new AbortController()
  private disposed = false
  private ready = false
  private generation: string | null = null
  private readonly headroom: number
  constructor(
    keys: MetricSeriesKey[],
    private readonly maxPoints: number,
    private readonly read: (request: MetricPointReadRequest, signal: AbortSignal) => Promise<MetricPointPage>,
    private readonly publish: (update: MetricUpdate) => void,
    private readonly onDispose: () => void = () => {},
  ) {
    if (!keys.length) throw new Error('watchPoints requires at least one metric series')
    this.headroom = Math.max(1, Math.floor(maxPoints / 5))
    for (const key of keys) this.states.set(keyOf(key), {
      key, buffered: [], lastSequence: '0', overflow: '0', pending: false,
      background: false, liveCount: 0, lastRead: 0, hasSnapshot: false, reconcile: false,
    })
  }

  handoff(generation: string, ready: boolean, error: string | null): void {
    if (this.disposed) return
    if (error) { this.publish({ type: 'error', error }); this.dispose(); return }
    if (this.generation !== generation || !ready) {
      this.generation = generation
      this.ready = false
      for (const state of this.states.values()) {
        clearTimeout(state.timer); state.timer = undefined
        state.reconcile = true
      }
    }
    if (!ready || this.ready) return
    this.ready = true
    if ([...this.states.values()].some(state => !state.hasSnapshot)) this.publish({ type: 'loading' })
    for (const state of this.states.values()) {
      if (!state.pending) void this.snapshot(state, state.hasSnapshot)
    }
  }

  event(event: Event): void {
    if (this.disposed || event.event_type !== 'metric' || !event.event_name) return
    const state = this.states.get(keyOf({ run_id: event.run_id, node_id: event.node_id ?? null, name: event.event_name }))
    const payload = event.payload as Record<string, unknown> | null
    if (!state || !payload || typeof payload.value !== 'number' || !Number.isFinite(payload.value)) return
    const point: MetricPoint = {
      event_id: event.id, run_sequence: String(event.run_sequence), execution_attempt_id: event.execution_attempt_id ?? null,
      value: payload.value, step: typeof payload.step === 'number' && Number.isFinite(payload.step) ? payload.step : null,
      created_at: event.created_at,
    }
    if (state.pending || !state.hasSnapshot) {
      state.buffered.push(point)
      if (state.buffered.length > this.maxPoints) state.overflow = state.buffered.shift()!.run_sequence
      if (state.background) this.deliver(state, point)
      if (!state.pending) this.schedule(state)
    } else this.deliver(state, point)
  }

  dispose(): void {
    if (this.disposed) return
    this.disposed = true
    this.current.abort()
    this.onDispose()
    for (const state of this.states.values()) clearTimeout(state.timer)
  }

  private deliver(state: SeriesState, point: MetricPoint): void {
    if (!after(point.run_sequence, state.lastSequence)) return
    state.lastSequence = point.run_sequence
    state.liveCount++
    this.publish({ type: 'point', series: state.key, point })
    if (!state.pending && state.liveCount >= this.headroom) this.schedule(state)
  }

  private schedule(state: SeriesState): void {
    if (this.disposed || !this.ready || state.timer) return
    const signal = this.current.signal
    const delay = Math.max(0, REFRESH_INTERVAL_MS - (Date.now() - state.lastRead))
    state.timer = setTimeout(() => {
      state.timer = undefined
      if (!signal.aborted && !state.pending) void this.snapshot(state, state.hasSnapshot)
    }, delay)
  }

  private async snapshot(state: SeriesState, background: boolean): Promise<void> {
    const signal = this.current.signal
    clearTimeout(state.timer); state.timer = undefined
    state.reconcile = false
    state.pending = true; state.background = background; state.lastRead = Date.now()
    const readStart = state.lastSequence
    try {
      const response = await this.read({ series: state.key, mode: { kind: 'sampled', max_points: this.maxPoints } }, signal)
      if (signal.aborted) return
      // Shared responses are immutable to consumers; a watch owns only its live tail.
      const page = { ...response, points: [...response.points] }
      const buffered = state.buffered, overflow = after(state.overflow, page.snapshot_upper_sequence)
      state.buffered = []; state.overflow = '0'
      if (background && after(readStart, page.snapshot_upper_sequence)) {
        state.pending = false; state.background = false; this.schedule(state); return
      }
      if (background) {
        const newer = buffered.filter(point => after(point.run_sequence, page.snapshot_upper_sequence))
        page.points.push(...newer.slice(-this.headroom))
        state.liveCount = newer.length
        if (after(page.snapshot_upper_sequence, state.lastSequence)) state.lastSequence = page.snapshot_upper_sequence
      } else { state.lastSequence = page.snapshot_upper_sequence; state.liveCount = 0 }
      state.hasSnapshot = true
      this.publish({ type: 'snapshot', series: [page] })
      if (!background) for (const point of buffered) this.deliver(state, point)
      state.pending = false; state.background = false
      if (overflow || state.liveCount >= this.headroom) this.schedule(state)
    } catch (error) {
      if (signal.aborted) return
      const details = inspectorDataError(error)
      const denied = details.failure?.kind === 'permission_denied' || details.failure?.kind === 'unauthenticated'
      this.publish({ type: 'error', error: String(error), ...(!denied ? { series: state.key } : {}), ...details })
      if (denied) { this.dispose(); return }
      // The coordinator exhausts bounded read retries. Retain the watch and
      // its healthy series; a new event or handoff may request a fresh snapshot.
      // Until an initial snapshot succeeds, keep the bounded tail for merging.
      if (background) { state.buffered = []; state.overflow = '0' }
      state.pending = false; state.background = false
    } finally {
      // A handoff can change while a retained read is in flight. Finish that
      // read, then catch up once against the new checkpoint without blanking it.
      if (!signal.aborted && this.ready && state.reconcile && !state.pending) void this.snapshot(state, state.hasSnapshot)
    }
  }
}
