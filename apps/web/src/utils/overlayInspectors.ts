import type {
  DiscoverySource,
  SurfaceInspector,
} from '@athena/contracts/generated/shared-contracts'
import type { OverlayInspectorRuntimeRow } from '@/types'
import { buildRuntimeOverlayInspectorId } from '@/utils/overlayInspectorId'
import {
  findInspectorMetadata,
  getInspectorCatalogKey,
  getInspectorSourceLabel,
  inspectorSourceRefFromDiscoverySource,
  toInspectorOption,
  type InspectorOption,
  type InspectorSourceRef,
} from '@/utils/inspectorSource'

export interface OverlayInspectorItem extends InspectorOption {
  overlayItemId: string
  attachedKind: 'runtime'
  runtimeInspectorId?: string
  inputs: Record<string, unknown>
  removable: boolean
  available: boolean
}

interface RuntimeOverlaySourceRef extends InspectorSourceRef {
  sourceId: string
  sourceKind: 'attachment'
  workspaceId: string
  attachmentId: string
}

function sourceRefsById(
  sources: DiscoverySource[] | null | undefined,
): Map<string, InspectorSourceRef> {
  const refs = new Map<string, InspectorSourceRef>()
  for (const source of sources ?? []) {
    const ref = inspectorSourceRefFromDiscoverySource(source)
    if (!ref) continue
    refs.set(source.source_id, ref)
  }
  return refs
}

function runtimeRowSourceRef(row: OverlayInspectorRuntimeRow): RuntimeOverlaySourceRef {
  return {
    sourceId: row.source_id,
    sourceKind: row.source_kind,
    workspaceId: row.workspace_id,
    attachmentId: row.attachment_id,
  }
}

function runtimeOverlaySourceRef(
  row: OverlayInspectorRuntimeRow,
  source: InspectorSourceRef | null | undefined,
): RuntimeOverlaySourceRef {
  const runtimeSource = runtimeRowSourceRef(row)
  return {
    ...runtimeSource,
    workspaceName: source?.workspaceName ?? null,
    repoUrl: source?.repoUrl ?? null,
  }
}

function buildUnavailableItem({
  packageName,
  displayName,
  sourceId,
  sourceKind,
  workspaceId,
  workspaceName = null,
  repoUrl = null,
  attachmentId,
  inputs,
  runtimeInspectorId,
}: {
  packageName: string
  displayName?: string
  sourceId: string
  sourceKind: 'attachment'
  workspaceId: string
  workspaceName?: string | null
  repoUrl?: string | null
  attachmentId: string
  inputs: Record<string, unknown>
  runtimeInspectorId?: string
}): OverlayInspectorItem {
  const catalogKey = getInspectorCatalogKey(
    {
      sourceId,
      sourceKind,
      workspaceId,
      workspaceName,
      repoUrl,
      attachmentId,
    },
    packageName,
  )
  return {
    overlayItemId: buildRuntimeOverlayInspectorId(runtimeInspectorId ?? catalogKey),
    attachedKind: 'runtime',
    runtimeInspectorId,
    catalogKey,
    packageName,
    displayName: displayName ?? packageName,
    sourceId,
    sourceKind,
    workspaceId,
    workspaceName,
    repoUrl,
    attachmentId,
    sourceLabel: getInspectorSourceLabel({
      sourceId,
      sourceKind,
      workspaceId,
      workspaceName,
      repoUrl,
      attachmentId,
    }),
    inputs,
    removable: true,
    available: false,
  }
}

export function resolveRuntimeOverlayInspector(
  row: OverlayInspectorRuntimeRow,
  inspectors: SurfaceInspector[],
  sources: DiscoverySource[] = [],
): OverlayInspectorItem {
  const source = runtimeOverlaySourceRef(
    row,
    sourceRefsById(sources).get(row.source_id),
  )
  const metadata = findInspectorMetadata(
    inspectors,
    row.package_name,
    source,
  )

  if (!metadata) {
    return buildUnavailableItem({
      packageName: row.package_name,
      displayName: row.display_name ?? undefined,
      sourceId: row.source_id,
      sourceKind: source.sourceKind,
      workspaceId: source.workspaceId,
      workspaceName: source.workspaceName ?? null,
      repoUrl: source.repoUrl ?? null,
      attachmentId: source.attachmentId,
      inputs: row.inputs ?? {},
      runtimeInspectorId: row.id,
    })
  }

  const option = toInspectorOption(metadata, source)
  return {
    ...option,
    overlayItemId: buildRuntimeOverlayInspectorId(row.id),
    attachedKind: 'runtime',
    runtimeInspectorId: row.id,
    inputs: row.inputs ?? {},
    displayName: row.display_name ?? option.displayName ?? option.packageName,
    removable: true,
    available: true,
  }
}

export function buildAttachableInspectorOptions(
  inspectors: SurfaceInspector[] | null | undefined,
  sources: DiscoverySource[],
): InspectorOption[] {
  const sourceById = sourceRefsById(sources)
  return (inspectors ?? [])
    .flatMap((inspector) => {
      if (inspector.build_status === 'failed') return []
      const source = sourceById.get(inspector.source_id)
      if (!source) return []
      return [toInspectorOption(inspector, source)]
    })
}
