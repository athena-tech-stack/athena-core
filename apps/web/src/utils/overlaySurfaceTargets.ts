import {
  attachmentCollectionDiscoveryTarget,
  attachmentDiscoveryTarget,
  serializeDiscoveryTarget,
  type DiscoveryTarget,
} from '@/utils/discoveryTargets'

export interface AttachmentOverlaySurfaceTarget {
  kind: 'attachment'
  labId: string
  attachmentId: string
}

export interface AttachmentOverlaySurfaceCollection {
  kind: 'attachment_collection'
  labId: string
  attachmentIds: string[]
}

export type OverlaySurfaceTarget = AttachmentOverlaySurfaceTarget
export type OverlaySurfaceSelection =
  | AttachmentOverlaySurfaceCollection
  | OverlaySurfaceTarget
  | null

interface OverlaySurfaceSelectionInput {
  labId: string
  attachmentId?: string | null
  attachmentIds?: string[] | null
}

export function attachmentOverlaySurfaceTarget(
  labId: string,
  attachmentId: string,
): AttachmentOverlaySurfaceTarget {
  return { kind: 'attachment', labId, attachmentId }
}

export function attachmentOverlaySurfaceCollection(
  labId: string,
  attachmentIds: string[],
): AttachmentOverlaySurfaceCollection {
  return {
    kind: 'attachment_collection',
    labId,
    attachmentIds: [...attachmentIds],
  }
}

export function resolveOverlaySurfaceSelection({
  labId,
  attachmentId = null,
  attachmentIds = null,
}: OverlaySurfaceSelectionInput): OverlaySurfaceSelection {
  if (attachmentId) {
    return attachmentOverlaySurfaceTarget(labId, attachmentId)
  }
  if (attachmentIds !== null) {
    return attachmentOverlaySurfaceCollection(labId, attachmentIds)
  }
  return null
}

export function overlaySurfaceTargets(selection: OverlaySurfaceSelection): OverlaySurfaceTarget[] {
  if (selection == null) return []
  if (selection.kind === 'attachment_collection') {
    return selection.attachmentIds.map((attachmentId) =>
      attachmentOverlaySurfaceTarget(selection.labId, attachmentId)
    )
  }
  return [selection]
}

export function overlaySurfaceInspectorsPath(target: OverlaySurfaceTarget): string {
  return `/labs/${target.labId}/attachments/${target.attachmentId}/inspectors`
}

export function overlaySurfaceInspectorPath(
  target: OverlaySurfaceTarget,
  inspectorId: string,
): string {
  return `${overlaySurfaceInspectorsPath(target)}/${inspectorId}`
}

export function overlaySurfaceDiscoveryTarget(
  selection: OverlaySurfaceSelection,
): DiscoveryTarget | null {
  if (selection == null) return null
  if (selection.kind === 'attachment') {
    return attachmentDiscoveryTarget(selection.labId, selection.attachmentId)
  }
  return attachmentCollectionDiscoveryTarget(selection.labId, selection.attachmentIds)
}

export function resolveAttachmentOverlaySurfaceTarget(
  selection: OverlaySurfaceSelection,
  attachmentId: string | null | undefined,
): AttachmentOverlaySurfaceTarget | null {
  if (!attachmentId || selection == null) return null
  if (selection.kind === 'attachment') {
    return selection.attachmentId === attachmentId ? selection : null
  }
  if (selection.kind === 'attachment_collection') {
    return selection.attachmentIds.includes(attachmentId)
      ? attachmentOverlaySurfaceTarget(selection.labId, attachmentId)
      : null
  }
  return null
}

export function matchesOverlaySurfaceDiscoveryTarget(
  discoveryTarget: DiscoveryTarget | null | undefined,
  selection: OverlaySurfaceSelection,
): boolean {
  if (discoveryTarget == null) return false
  const expectedTarget = overlaySurfaceDiscoveryTarget(selection)
  if (expectedTarget == null) return false
  return serializeDiscoveryTarget(discoveryTarget) === serializeDiscoveryTarget(expectedTarget)
}
