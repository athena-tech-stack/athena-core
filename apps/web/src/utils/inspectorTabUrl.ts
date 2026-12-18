interface BuildInspectorTabUrlOptions {
  labId: string
  inspectorId: string
  runIds: string[]
  attachmentId?: string | null
  sessionId?: string | null
}

function normalizeRunIds(runIds: string[]): string[] {
  const seen = new Set<string>()
  const normalized: string[] = []
  runIds.forEach((runId) => {
    const trimmed = runId.trim()
    if (!trimmed || seen.has(trimmed)) return
    seen.add(trimmed)
    normalized.push(trimmed)
  })
  return normalized
}

export function parseInspectorTabRunIds(value: string | null | undefined): string[] {
  if (!value) return []
  return normalizeRunIds(value.split(','))
}

export function buildInspectorTabUrl({
  labId,
  inspectorId,
  runIds,
  attachmentId,
  sessionId,
}: BuildInspectorTabUrlOptions): string {
  const normalizedRunIds = normalizeRunIds(runIds)
  const params = new URLSearchParams()

  if (normalizedRunIds.length > 0) {
    params.set('runIds', normalizedRunIds.join(','))
  }
  if (sessionId) params.set('sessionId', sessionId)
  if (attachmentId) {
    params.set('attachmentId', attachmentId)
  }

  return `/app/labs/${labId}/inspectors/${inspectorId}?${params.toString()}`
}
