import { inspectorDataError } from './dataError'
import type { ArtifactMeta, InspectorArtifactFilter, InspectorDataErrorDetails } from '@/types/inspector'

export interface ArtifactPage { artifacts: ArtifactMeta[]; next_cursor: string | null }
export interface ArtifactWatchState extends ArtifactPage, InspectorDataErrorDetails { loading: boolean; error: string | null }

/** One metadata refresh in flight, with one dirty follow-up for any intervening burst. */
export class ArtifactWatch {
  private state: ArtifactWatchState = { artifacts: [], next_cursor: null, loading: true, error: null }
  private current = new AbortController()
  private handoffError: string | null = null
  private ready = false
  private generation: string | null = null
  private dirty = false
  private running: Promise<void> | null = null
  private head: string | null = null
  private disposed = false
  constructor(
    private readonly filter: InspectorArtifactFilter,
    private readonly read: (filter: InspectorArtifactFilter, signal: AbortSignal) => Promise<ArtifactPage>,
    private readonly publish: (state: ArtifactWatchState) => void,
  ) {}

  handoff(generation: string, ready: boolean, error: string | null): void {
    if (this.disposed || (generation === this.generation && ready === this.ready && !error)) return
    this.generation = generation
    this.handoffError = error
    this.ready = ready && !error
    this.dirty = true
    this.emit({ loading: !error, error, diagnostic: undefined, failure: undefined, retry_after_ms: undefined })
    if (this.ready) this.invalidate()
  }

  invalidate(): void {
    if (this.disposed) return
    this.dirty = true
    if (!this.ready || this.running) return
    void this.refresh(false)
  }

  async loadMore(): Promise<void> {
    while (!this.disposed && this.running) await this.running
    if (this.disposed || !this.ready || (this.filter.selection === 'latest_per_run') || !this.state.next_cursor) return
    await this.refresh(true)
  }

  dispose(): void { this.disposed = true; this.current.abort(); this.running = null }

  private emit(change: Partial<ArtifactWatchState>): void {
    if (this.disposed) return
    this.state = { ...this.state, ...change }
    this.publish(this.state)
  }

  private refresh(more: boolean): Promise<void> {
    this.dirty = false
    const signal = this.current.signal
    this.emit({ loading: true, error: null, failure: undefined, retry_after_ms: undefined, diagnostic: undefined })
    const work = async () => {
      let failure: Partial<ArtifactWatchState> = {}
      try {
        const previousHead = this.head
        let page = await this.read(more ? { ...this.filter, cursor: this.state.next_cursor! } : this.filter, signal)
        const incoming = [...page.artifacts]
        // Join a new head to already loaded history even when a burst spans pages.
        while (!more && !(this.filter.selection === 'latest_per_run') && previousHead && page.next_cursor && !page.artifacts.some(item => item.id === previousHead)) {
          signal.throwIfAborted()
          page = await this.read({ ...this.filter, cursor: page.next_cursor }, signal)
          incoming.push(...page.artifacts)
        }
        signal.throwIfAborted()
        if (this.handoffError) return
        if (!more) this.head = incoming[0]?.id ?? null
        const byId = new Map(this.state.artifacts.concat(incoming).map(item => [item.id, item]))
        const artifacts = (this.filter.selection === 'latest_per_run') ? incoming : [...byId.values()].sort((a, b) =>
          (b.created_at ?? '').localeCompare(a.created_at ?? '') || b.id.localeCompare(a.id))
        this.emit({ artifacts, next_cursor: more || !previousHead || !page.next_cursor ? page.next_cursor : this.state.next_cursor, error: null, failure: undefined, retry_after_ms: undefined, diagnostic: undefined })
      } catch (error) {
        failure = { error: String(error), ...inspectorDataError(error) }
      } finally {
        if (!signal.aborted) {
          this.running = null
          this.emit({ ...(!this.handoffError ? failure : {}), loading: false })
          if (this.dirty) this.invalidate()
        }
      }
    }
    // Install the in-flight owner before invoking callbacks or synchronous test transports.
    this.running = Promise.resolve().then(work)
    return this.running
  }
}
