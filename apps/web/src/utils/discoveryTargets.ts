export type DiscoveryTarget =
  | {
      kind: 'attachment'
      labId: string
      attachmentId: string
    }
  | {
      kind: 'attachment_collection'
      labId: string
      attachmentIds: string[]
    }

export function attachmentDiscoveryTarget(labId: string, attachmentId: string): DiscoveryTarget {
  return { kind: 'attachment', labId, attachmentId }
}

export function attachmentCollectionDiscoveryTarget(
  labId: string,
  attachmentIds: string[],
): DiscoveryTarget {
  return {
    kind: 'attachment_collection',
    labId,
    attachmentIds: [...attachmentIds],
  }
}

export function normalizeDiscoveryTarget(target: DiscoveryTarget | null): DiscoveryTarget | null {
  if (!target) return null
  if (target.kind === 'attachment') {
    return attachmentDiscoveryTarget(target.labId, target.attachmentId)
  }
  return attachmentCollectionDiscoveryTarget(target.labId, target.attachmentIds)
}

export function serializeDiscoveryTarget(target: DiscoveryTarget | null): string {
  if (!target) return 'null'
  return JSON.stringify(normalizeDiscoveryTarget(target))
}

export function discoveryTargetLabId(target: DiscoveryTarget | null): string | null {
  return target?.labId ?? null
}

export function isAttachmentCollectionDiscoveryTarget(
  target: DiscoveryTarget | null | undefined,
): target is Extract<DiscoveryTarget, { kind: 'attachment_collection' }> {
  return target?.kind === 'attachment_collection'
}
