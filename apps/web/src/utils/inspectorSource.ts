import { repoDisplayName } from './repository'
import type {
  DiscoverySource,
  SurfaceInspector,
} from '@athena/contracts/generated/shared-contracts'

export interface InspectorSourceRef {
  sourceId: string
  sourceKind: 'attachment'
  workspaceId: string
  workspaceName?: string | null
  repoUrl?: string | null
  attachmentId?: string | null
}

export interface InspectorOption extends InspectorSourceRef {
  catalogKey: string
  packageName: string
  displayName?: string
  description?: string
  url?: string
  multiRun?: boolean
  buildStatus?: string
  buildError?: string
  sourceLabel: string | null
}

export function inspectorSourceRefFromDiscoverySource(
  source: DiscoverySource | null | undefined,
): InspectorSourceRef | null {
  if (!source || source.source_kind !== 'attachment' || !source.attachment_id) return null
  return {
    sourceId: source.source_id,
    sourceKind: source.source_kind,
    workspaceId: source.workspace_id,
    workspaceName: source.workspace_name ?? null,
    repoUrl: source.repo_url ?? null,
    attachmentId: source.attachment_id,
  }
}

function normalizeString(value: string | null | undefined): string | null {
  return typeof value === 'string' && value.trim().length > 0 ? value.trim() : null
}

export function getInspectorSourceId(source: InspectorSourceRef): string {
  return source.sourceId
}

export function getInspectorCatalogKey(
  source: InspectorSourceRef,
  packageName: string,
): string {
  return `${getInspectorSourceId(source)}:${packageName}`
}

export function getInspectorCatalogKeyFromDaemon(
  inspector: SurfaceInspector,
  source: InspectorSourceRef,
): string {
  return getInspectorCatalogKey(
    {
      sourceId: inspector.source_id,
      sourceKind: source?.sourceKind,
      workspaceId: source?.workspaceId,
      workspaceName: source?.workspaceName ?? null,
      repoUrl: source?.repoUrl ?? null,
      attachmentId: source?.attachmentId ?? null,
    },
    inspector.name,
  )
}

export function getInspectorSourceLabel(source: InspectorSourceRef): string | null {
  return (
    normalizeString(source.workspaceName)
    ?? repoDisplayName(source.repoUrl)
    ?? normalizeString(source.attachmentId)
    ?? normalizeString(source.workspaceId)
    ?? normalizeString(source.sourceId)
  )
}

export function toInspectorOption(
  inspector: SurfaceInspector,
  source: InspectorSourceRef,
): InspectorOption {
  const sourceRef = {
    sourceId: inspector.source_id,
    sourceKind: source.sourceKind,
    workspaceId: source.workspaceId,
    workspaceName: source.workspaceName ?? null,
    repoUrl: source.repoUrl ?? null,
    attachmentId: source.attachmentId ?? null,
  }
  return {
    catalogKey: getInspectorCatalogKeyFromDaemon(inspector, source),
    packageName: inspector.name,
    displayName: inspector.display_name ?? undefined,
    description: inspector.description ?? undefined,
    url: inspector.url ?? undefined,
    multiRun: inspector.multi_run ?? undefined,
    buildStatus: inspector.build_status ?? undefined,
    buildError: inspector.build_error ?? undefined,
    ...sourceRef,
    sourceLabel: getInspectorSourceLabel(sourceRef),
  }
}

export function inspectorMatchesSource(
  inspector: SurfaceInspector,
  source: InspectorSourceRef | null | undefined,
): boolean {
  if (!source) return false

  return inspector.source_id === source.sourceId
}

export function findInspectorMetadata(
  inspectors: SurfaceInspector[] | null | undefined,
  packageName: string,
  source: InspectorSourceRef | null | undefined,
): SurfaceInspector | null {
  return (inspectors ?? []).find(
    (inspector) => inspector.name === packageName && inspectorMatchesSource(inspector, source),
  ) ?? null
}
