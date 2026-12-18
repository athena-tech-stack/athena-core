import { beforeEach, describe, expect, it } from 'vitest'

import {
  getInspectorOverlayPreferencesKey,
  loadInspectorOverlayPreferences,
  saveInspectorOverlayPreferences,
} from '../inspectorPreferences'

describe('inspectorPreferences', () => {
  beforeEach(() => {
    localStorage.clear()
  })

  it('returns defaults when nothing is stored', () => {
    expect(loadInspectorOverlayPreferences('lab-1')).toEqual({
      layout: 'tabs',
      selectedInspectorId: null,
      tabOrder: [],
    })
  })

  it('saves and loads valid overlay preferences and deduplicates tabOrder', () => {
    saveInspectorOverlayPreferences('lab-1', {
      layout: 'grid',
      selectedInspectorId: 'runtime:row-2',
      tabOrder: ['runtime:row-2', 'runtime:row-1', 'runtime:row-2', ''],
    })

    expect(loadInspectorOverlayPreferences('lab-1')).toEqual({
      layout: 'grid',
      selectedInspectorId: 'runtime:row-2',
      tabOrder: ['runtime:row-2', 'runtime:row-1'],
    })
  })

  it('removes corrupt JSON and falls back to defaults', () => {
    const key = getInspectorOverlayPreferencesKey('lab-1')
    localStorage.setItem(key, '{not-json')

    expect(loadInspectorOverlayPreferences('lab-1')).toEqual({
      layout: 'tabs',
      selectedInspectorId: null,
      tabOrder: [],
    })
    expect(localStorage.getItem(key)).toBeNull()
  })

  it('normalizes invalid fields inside stored preferences', () => {
    const key = getInspectorOverlayPreferencesKey('lab-1')
    localStorage.setItem(key, JSON.stringify({
      layout: 'invalid',
      selectedInspectorId: 123,
      tabOrder: ['runtime:row-1', 42, '', 'runtime:row-1'],
    }))

    expect(loadInspectorOverlayPreferences('lab-1')).toEqual({
      layout: 'tabs',
      selectedInspectorId: null,
      tabOrder: ['runtime:row-1'],
    })
  })
})
