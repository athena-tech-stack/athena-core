import { describe, expect, it } from 'vitest'
import { deriveNodePresentation } from '../nodePresentation'

const progress = { current: 3, total: 5, message: 'processed three' }
const heldInfo = { gate_id: 'gate', gate_name: 'review', review_id: 'hold-1', held_at: '2026-09-11T00:00:00Z' }

describe('deriveNodePresentation', () => {
  it.each(['pending', 'pending_placement', 'context_pending', 'dispatched', 'skipped'])(
    'does not turn retained progress into activity for %s', (status) => {
      const view = deriveNodePresentation({ status, progress })
      expect(view.active).toBe(false)
      expect(view.progress).toBeNull()
    },
  )

  it('shows an indeterminate bar only while execution is active', () => {
    expect(deriveNodePresentation({ status: 'running' }).progress).toEqual({ mode: 'active', percent: null, label: null })
    expect(deriveNodePresentation({ status: 'running', runStatus: 'paused' }).progress).toBeNull()
    expect(deriveNodePresentation({ status: 'killing' }).progress).toBeNull()
  })

  it('preserves final and partial progress without calling it active', () => {
    expect(deriveNodePresentation({ status: 'succeeded', progress }).progress).toEqual({ mode: 'complete', percent: 60, label: 'processed three' })
    for (const status of ['failed', 'killed', 'killing']) {
      const view = deriveNodePresentation({ status, progress })
      expect(view.progress?.mode).toBe('partial')
      expect(view.active).toBe(false)
    }
  })

  it('uses the same paused or held interpretation for the dot, bar, and outgoing edge', () => {
    for (const facts of [{ runStatus: 'paused' as const }, { heldInfo }]) {
      const view = deriveNodePresentation({ status: 'running', progress, ...facts })
      expect(view.active).toBe(false)
      expect(view.frozen).toBe(true)
      expect(view.progress?.mode).toBe('paused')
      expect(view.dotClass).toContain('bg-amber-400')
      expect(view.color).toBe('#FBBF24')
    }
  })

  it('does not let a stale hold or paused run overwrite terminal or stopping status', () => {
    for (const status of ['succeeded', 'failed', 'skipped', 'killed', 'killing']) {
      const view = deriveNodePresentation({ status, heldInfo, runStatus: 'paused', progress })
      expect(view.phase).toBe(status)
      expect(view.frozen).toBe(false)
    }
  })

  it('handles invalid counters without rendering an invalid width', () => {
    expect(deriveNodePresentation({ status: 'succeeded', progress: { current: 0, total: 0 } }).progress).toBeNull()
    expect(deriveNodePresentation({ status: 'running', progress: { current: Number.NaN, total: 5 } }).progress?.percent).toBeNull()
    expect(deriveNodePresentation({ status: 'running', progress: { current: 6, total: 5 } }).progress?.percent).toBe(100)
  })

  it('shows reuse and intentional skip badges while dependency failure stays plain', () => {
    expect(deriveNodePresentation({ status: 'succeeded', resolution: 'cached' }).resolution?.label).toBe('Cached')
    expect(deriveNodePresentation({ status: 'succeeded', resolution: 'seeded' }).resolution?.label).toBe('Seeded')
    expect(deriveNodePresentation({ status: 'skipped', resolution: 'skipped' }).resolution?.label).toBe('Skipped')
    expect(deriveNodePresentation({ status: 'skipped', resolution: 'dep_failed' }).resolution).toBeNull()
  })
})
