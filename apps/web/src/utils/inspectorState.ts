const MAX_STATE_SIZE = 512 * 1024 // 512 KB

export function getInspectorStateKey(labId: string, inspectorId: string): string {
  return `athena:inspector-state:${labId}:${inspectorId}`
}

export function loadInspectorState(key: string): Record<string, unknown> | null {
  try {
    const raw = localStorage.getItem(key)
    if (raw) {
      const parsed: unknown = JSON.parse(raw)
      if (typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)) {
        return parsed as Record<string, unknown>
      }
    }
  } catch {
    try {
      localStorage.removeItem(key)
    } catch {
      // Storage can be unavailable entirely (privacy mode, denied origin).
    }
  }
  return null
}

export function saveInspectorState(
  key: string,
  state: Record<string, unknown>
): { ok: boolean; error?: string } {
  try {
    const serialized = JSON.stringify(state)
    if (serialized === undefined) {
      return { ok: false, error: 'Inspector state is not JSON-serializable' }
    }
    const sizeBytes = new Blob([serialized]).size
    if (sizeBytes > MAX_STATE_SIZE) {
      return {
        ok: false,
        error: `State size ${sizeBytes} bytes exceeds ${MAX_STATE_SIZE} byte limit`,
      }
    }
    localStorage.setItem(key, serialized)
    window.dispatchEvent(new CustomEvent('inspector-state-changed', {
      detail: { key, state },
    }))
    return { ok: true }
  } catch (e) {
    return { ok: false, error: String(e) }
  }
}

export function clearInspectorState(key: string): void {
  try {
    localStorage.removeItem(key)
  } catch {
    // Clearing state is best-effort when browser storage is unavailable.
  }
}
