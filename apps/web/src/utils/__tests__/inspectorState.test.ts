import { afterEach, describe, expect, it, vi } from 'vitest'

import {
  clearInspectorState,
  getInspectorStateKey,
  loadInspectorState,
  saveInspectorState,
} from '@/utils/inspectorState'

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('getInspectorStateKey', () => {
  it('scopes state to the lab and inspector', () => {
    expect(getInspectorStateKey('lab-1', 'inspector-1')).toBe(
      'athena:inspector-state:lab-1:inspector-1'
    )
  })
})

describe('saveInspectorState', () => {
  it('returns a failure for non-serializable state instead of throwing', () => {
    const state: Record<string, unknown> = {}
    state.self = state

    expect(saveInspectorState('circular-state', state)).toEqual({
      ok: false,
      error: expect.stringContaining('circular'),
    })
  })

  it('enforces the state limit in UTF-8 bytes', () => {
    const state = { value: '😀'.repeat(140_000) }

    expect(saveInspectorState('multibyte-state', state)).toEqual({
      ok: false,
      error: expect.stringMatching(/State size \d+ bytes exceeds 524288 byte limit/),
    })
  })
})

describe('unavailable inspector state storage', () => {
  it('returns null even when reading and cleanup both throw', () => {
    vi.stubGlobal('localStorage', {
      getItem: vi.fn(() => { throw new Error('storage denied') }),
      removeItem: vi.fn(() => { throw new Error('storage denied') }),
    })

    expect(() => loadInspectorState('blocked-state')).not.toThrow()
    expect(loadInspectorState('blocked-state')).toBeNull()
  })

  it('ignores persisted values that are not state objects', () => {
    vi.stubGlobal('localStorage', {
      getItem: vi.fn(() => '["not", "an", "object"]'),
      removeItem: vi.fn(),
    })

    expect(loadInspectorState('array-state')).toBeNull()
  })

  it('makes clear best-effort when storage removal throws', () => {
    vi.stubGlobal('localStorage', {
      removeItem: vi.fn(() => { throw new Error('storage denied') }),
    })

    expect(() => clearInspectorState('blocked-state')).not.toThrow()
  })
})
