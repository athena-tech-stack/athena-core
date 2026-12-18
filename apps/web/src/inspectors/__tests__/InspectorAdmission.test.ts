import { describe, expect, it } from 'vitest'
import { InspectorAdmission } from '../InspectorAdmission'
import type { InspectorSessionBootstrap } from '@/types/inspector'
const bootstrap = (run_ids: string[]) => ({ runs: run_ids.map(id => ({ id })), session_key: run_ids.join(',') }) as InspectorSessionBootstrap

describe('inspector selection admission', () => {
  it('commits new membership with admission, cancelling A but retaining B', async () => {
    const admission = new InspectorAdmission()
    const lifetime = new AbortController()
    admission.update(['A', 'B'], bootstrap(['A', 'B']), null)
    const a = admission.acquire(['A'], lifetime.signal)
    const b = admission.acquire(['B'], lifetime.signal)
    const aggregate = admission.acquire(['A', 'B'], lifetime.signal)
    admission.update(['B', 'C'], null, null)
    expect(a.signal.aborted).toBe(false)
    const pendingA = admission.acquire(['A'], lifetime.signal)
    expect(pendingA.signal.aborted).toBe(false)
    const waiting = admission.ready(lifetime.signal)
    admission.update(['B', 'C'], bootstrap(['B', 'C']), null)
    expect((await waiting).runs.map(run => run.id)).toEqual(['B', 'C'])
    expect(a.signal.aborted).toBe(true)
    expect(pendingA.signal.aborted).toBe(true)
    expect(aggregate.signal.aborted).toBe(true)
    expect(b.signal.aborted).toBe(false)
    lifetime.abort()
    expect(b.signal.aborted).toBe(true)
  })

  it('retains A when an unadmitted selection is abandoned, and rejects lost authority', async () => {
    const admission = new InspectorAdmission()
    const lifetime = new AbortController()
    admission.update(['A'], bootstrap(['A']), null)
    const lease = admission.acquire(['A'], lifetime.signal)
    admission.update(['B'], null, null)
    const waiting = admission.ready(lifetime.signal)
    admission.update(['A'], bootstrap(['A']), null)
    expect((await waiting).runs.map(run => run.id)).toEqual(['A'])
    expect(lease.signal.aborted).toBe(false)
    admission.update(['A'], null, null)
    const cancelled = admission.ready(lifetime.signal)
    lifetime.abort()
    await expect(cancelled).rejects.toMatchObject({ name: 'AbortError' })
    admission.update(['A'], null, 'Access denied')
    await expect(admission.ready(new AbortController().signal)).rejects.toThrow('Access denied')
  })
})
