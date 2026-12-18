export function buildRuntimeOverlayInspectorId(id: string): string {
  return `runtime:${id}`
}

export type ParsedOverlayInspectorId = { kind: 'runtime'; rowId: string }

export function parseOverlayInspectorId(value: string): ParsedOverlayInspectorId | null {
  if (value.startsWith('runtime:')) {
    return { kind: 'runtime', rowId: value.slice('runtime:'.length) }
  }
  return null
}
