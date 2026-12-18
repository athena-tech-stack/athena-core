export type InspectorOverlayLayout = 'tabs' | 'grid'

export interface InspectorOverlayPreferences {
  layout: InspectorOverlayLayout
  selectedInspectorId: string | null
  tabOrder: string[]
}

const DEFAULT_PREFERENCES: InspectorOverlayPreferences = {
  layout: 'tabs',
  selectedInspectorId: null,
  tabOrder: [],
}

export function getInspectorOverlayPreferencesKey(labId: string): string {
  return `athena:inspector-overlay-prefs:${labId}`
}

function normalizeTabOrder(value: unknown): string[] {
  if (!Array.isArray(value)) return []
  const seen = new Set<string>()
  const result: string[] = []
  for (const entry of value) {
    if (typeof entry !== 'string' || entry.length === 0 || seen.has(entry)) continue
    seen.add(entry)
    result.push(entry)
  }
  return result
}

export function loadInspectorOverlayPreferences(labId: string): InspectorOverlayPreferences {
  const key = getInspectorOverlayPreferencesKey(labId)
  try {
    const raw = localStorage.getItem(key)
    if (!raw) return DEFAULT_PREFERENCES
    const parsed: unknown = JSON.parse(raw)
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
      return DEFAULT_PREFERENCES
    }
    const record = parsed as Record<string, unknown>
    const layout: InspectorOverlayLayout = record.layout === 'grid' ? 'grid' : 'tabs'
    const selectedInspectorId = typeof record.selectedInspectorId === 'string' && record.selectedInspectorId.length > 0
      ? record.selectedInspectorId
      : null
    const tabOrder = normalizeTabOrder(record.tabOrder)
    return { layout, selectedInspectorId, tabOrder }
  } catch {
    try {
      localStorage.removeItem(key)
    } catch {
      // Storage can be unavailable in restricted contexts.
    }
    return DEFAULT_PREFERENCES
  }
}

export function saveInspectorOverlayPreferences(
  labId: string,
  preferences: InspectorOverlayPreferences,
): void {
  const key = getInspectorOverlayPreferencesKey(labId)
  try {
    localStorage.setItem(key, JSON.stringify({
      layout: preferences.layout,
      selectedInspectorId: preferences.selectedInspectorId,
      tabOrder: normalizeTabOrder(preferences.tabOrder),
    }))
  } catch {
    // Persisting overlay preferences is best-effort when browser storage is unavailable.
  }
}
