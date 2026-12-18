import { describe, expect, it, vi } from 'vitest'
import { ArtifactWatch, type ArtifactPage, type ArtifactWatchState } from '../ArtifactWatch'
import type { ArtifactMeta, InspectorArtifactFilter } from '@/types/inspector'
const artifact = (n: number) => ({ id: String(n), created_at: String(n).padStart(5, '0') }) as ArtifactMeta
const flush = async () => { for (let n = 0; n < 10; n++) await Promise.resolve() }
function harness(latest = false) {
  const states: ArtifactWatchState[] = []
  const reads: Array<{ filter: InspectorArtifactFilter; signal: AbortSignal; resolve: (p: ArtifactPage) => void; reject: (e: Error) => void }> = []
  const watch = new ArtifactWatch({ tags: ['summary'], selection: latest ? 'latest_per_run' : 'page' }, (filter, signal) => new Promise((resolve, reject) => reads.push({ filter, signal, resolve, reject })), state => states.push(state))
  const page = (i: number, ids: number[], cursor: string | null = null) => reads[i].resolve({ artifacts: ids.map(artifact), next_cursor: cursor })
  return { watch, reads, states, page }
}
describe('parent artifact lifecycle', () => {
  it('publishes one settled failure and leaves recovery dependent on an external trigger', async () => {
    vi.useFakeTimers()
    const h = harness(true)
    try {
      h.watch.handoff('one', true, null); await flush()
      h.reads[0].reject(new DOMException('Inspector request deadline exceeded', 'TimeoutError')); await flush()
      expect(h.states.filter(state => state.error)).toEqual([
        expect.objectContaining({ error: expect.stringContaining('deadline exceeded'), loading: false }),
      ])
      await vi.advanceTimersByTimeAsync(60_000)
      expect(h.reads).toHaveLength(1)
      h.watch.invalidate(); await flush(); h.page(1, [2]); await flush()
      expect(h.states.at(-1)).toMatchObject({ error: null, loading: false, artifacts: [artifact(2)] })
    } finally { h.watch.dispose(); vi.useRealTimers() }
  })
  it.each(['resolve', 'reject'] as const)('settles waiting pagination after disposal when the refresh %ss', async outcome => {
    const h = harness()
    h.watch.handoff('one', true, null); await flush()
    h.page(0, [2], 'older'); await flush()
    h.watch.invalidate(); await flush()
    const more = h.watch.loadMore()
    const stateCount = h.states.length
    h.watch.dispose()
    expect(h.reads[1].signal.aborted).toBe(true)
    // A new pagination call must also finish while the old transport is unsettled.
    await h.watch.loadMore()
    if (outcome === 'resolve') h.page(1, [3], 'older')
    else h.reads[1].reject(new Error('aborted'))
    await more
    expect(h.reads).toHaveLength(2)
    expect(h.states).toHaveLength(stateCount)
  })
  it('coalesces 100 writes during a read into one follow-up and keeps server filtering', async () => {
    const h = harness()
    h.watch.handoff('one', true, null); await flush()
    for (let i = 0; i < 100; i++) h.watch.invalidate()
    expect(h.reads).toHaveLength(1)
    h.page(0, []); await flush()
    expect(h.reads).toHaveLength(2)
    h.page(1, [100], 'older'); await flush()
    expect(h.states.at(-1)).toMatchObject({ artifacts: [artifact(100)], next_cursor: 'older', loading: false })
    expect(h.reads.every(r => r.filter.tags?.[0] === 'summary')).toBe(true)
    h.watch.dispose()
  })
  it('backfills new head to known history and serializes pagination with refresh', async () => {
    const h = harness()
    h.watch.handoff('one', true, null); await flush(); h.page(0, [2], 'old'); await flush()
    h.watch.invalidate(); await flush()
    const more = h.watch.loadMore()
    h.page(1, [4], 'after4'); await flush()
    expect(h.reads[2].filter.cursor).toBe('after4')
    h.page(2, [3, 2], 'after2'); await flush()
    expect(h.reads[3].filter.cursor).toBe('old')
    h.page(3, [1]); await more
    expect(h.states.at(-1)).toMatchObject({ artifacts: [4, 3, 2, 1].map(artifact), next_cursor: null })
    h.watch.dispose()
  })
  it('retains accepted history on failed backfill, then recovers on the next event', async () => {
    const h = harness()
    h.watch.handoff('one', true, null); await flush(); h.page(0, [1], 'old'); await flush()
    h.watch.invalidate(); await flush(); h.page(1, [3], 'after3'); await flush()
    h.reads[2].reject(new Error('temporary')); await flush()
    expect(h.states.at(-1)).toMatchObject({ artifacts: [artifact(1)], next_cursor: 'old', error: 'Error: temporary' })
    h.watch.invalidate(); await flush(); h.page(3, [3, 2, 1]); await flush()
    expect(h.states.at(-1)).toMatchObject({ artifacts: [3, 2, 1].map(artifact), error: null })
    h.watch.dispose()
  })
  it('finishes retained reads through handoff, then reconciles once and fences disposal', async () => {
    const h = harness()
    h.watch.handoff('one', true, null); await flush()
    h.watch.handoff('two', false, null)
    expect(h.reads[0].signal.aborted).toBe(false)
    h.page(0, [1]); await flush()
    expect(h.states.at(-1)?.artifacts).toEqual([artifact(1)])
    h.watch.handoff('two', true, null); await flush()
    expect(h.reads).toHaveLength(2)
    h.watch.dispose(); h.page(1, [2]); await flush()
    expect(h.states.at(-1)?.artifacts).toEqual([artifact(1)])
    expect(h.reads[1].signal.aborted).toBe(true)
  })
  it('replaces latest results and clears transient errors', async () => {
    const h = harness(true)
    h.watch.handoff('one', true, null); await flush()
    h.reads[0].reject(new Error('temporary')); await flush()
    h.watch.invalidate(); await flush(); h.page(1, [2]); await flush()
    h.watch.invalidate(); await flush(); h.page(2, [3]); await flush()
    expect(h.states.at(-1)).toMatchObject({ artifacts: [artifact(3)], error: null, loading: false })
    await h.watch.loadMore(); expect(h.reads).toHaveLength(3)
    h.watch.dispose()
  })
})
