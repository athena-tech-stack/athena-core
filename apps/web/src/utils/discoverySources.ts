import type { DiscoverySource } from '@athena/contracts/generated/shared-contracts'

function normalizeSourceOwnerId(value: string | null | undefined): string | null {
  return typeof value === 'string' && value.trim().length > 0 ? value.trim() : null
}

function requireSourceOwnerId(
  kind: 'attachment',
  value: string,
): string {
  const normalized = normalizeSourceOwnerId(value)
  if (!normalized) {
    throw new Error(`${kind}Id is required`)
  }
  return normalized
}

export function attachmentDiscoverySourceId(attachmentId: string): string {
  return `attachment:${requireSourceOwnerId('attachment', attachmentId)}`
}

export function isActiveDiscoverySource(
  source: Pick<DiscoverySource, 'is_active'>,
): boolean {
  return source.is_active
}

export function formatEffectivePublishedSourceLabel(
  _sourceKind?: DiscoverySource['source_kind'] | null,
  options?: { capitalize?: boolean },
): string {
  const label = 'published snapshot'
  if (!options?.capitalize) return label
  return label.charAt(0).toUpperCase() + label.slice(1)
}
