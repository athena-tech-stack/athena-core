import type {
  BlockConfigs,
  RegistryInspector,
} from '@/types'
import type { DiscoveryTarget } from '@/utils/discoveryTargets'
import { isActiveDiscoverySource } from '@/utils/discoverySources'
import {
  discoveryBlockMatchScore,
  resolveDiscoveryBlockForNode,
  type NodeBlockRef,
} from '@/utils/discoveryMatching'
import type {
  BlockConfigEntry,
  ConfigRef,
  DiscoverySource,
  SurfaceDiscoveryIssue,
  SurfaceDiscoveryResponse,
  SurfaceDiscoveredBlock,
  SurfaceDiscoveredWorkflow,
  SurfaceInspector,
} from '@athena/contracts/generated/shared-contracts'

export interface DiscoveryView {
  sources: DiscoverySource[]
  blocks: SurfaceDiscoveredBlock[]
  workflows: SurfaceDiscoveredWorkflow[]
  blockConfigs: BlockConfigs
  blockConfigEntries: BlockConfigEntry[]
  inspectors: RegistryInspector[]
  surfaceInspectors: SurfaceInspector[]
  errors: DiscoveryIssue[]
  isLoading: boolean
  target: DiscoveryTarget | null
  resolveBlockForNode: (
    node: NodeBlockRef | null,
    preferredSourceId?: string | null,
  ) => SurfaceDiscoveredBlock | null
  resolveBlockMatches: (node: NodeBlockRef | null) => SurfaceDiscoveredBlock[]
  resolveBlockConfigEntry: (
    blockKey: string,
    sourceId: string | null | undefined,
    configRef: ConfigRef | null | undefined,
  ) => BlockConfigEntry | null
}

export interface DiscoveryIssue {
  stage: string | null
  severity: string | null
  message: string
  errorCode: string | null
  hint: string | null
  recoverable: boolean
  language: string | null
  interpreter: string | null
  file: string | null
  signature: string
}

interface NormalizedDiscoveryPayload {
  sources: DiscoverySource[]
  blocks: SurfaceDiscoveredBlock[]
  workflows: SurfaceDiscoveredWorkflow[]
  blockConfigEntries: BlockConfigEntry[]
  inspectors: SurfaceInspector[]
  errors: DiscoveryIssue[]
}

const EMPTY_SURFACE_INSPECTORS: SurfaceInspector[] = []
const EMPTY_BLOCKS: SurfaceDiscoveredBlock[] = []
const EMPTY_WORKFLOWS: SurfaceDiscoveredWorkflow[] = []
const EMPTY_SOURCES: DiscoverySource[] = []
const EMPTY_BLOCK_CONFIG_ENTRIES: BlockConfigEntry[] = []
const EMPTY_DISCOVERY_ERRORS: DiscoveryIssue[] = []

function configRefKey(configRef: ConfigRef | null | undefined): string | null {
  if (!configRef) return null
  return JSON.stringify({
    search_path: configRef.search_path,
    config_name: configRef.config_name,
    overrides: configRef.overrides ?? [],
  })
}

function buildDiscoveryIssueSignature(issue: Omit<DiscoveryIssue, 'signature'>): string {
  return [
    issue.stage ?? '',
    issue.severity ?? '',
    issue.errorCode ?? '',
    issue.language ?? '',
    issue.interpreter ?? '',
    issue.file ?? '',
    issue.message,
    issue.hint ?? '',
    issue.recoverable ? '1' : '0',
  ].join('::')
}

function normalizeDiscoveryErrors(payload: SurfaceDiscoveryResponse | null): DiscoveryIssue[] {
  const rawErrors = payload?.errors ?? []
  if (rawErrors.length === 0) return EMPTY_DISCOVERY_ERRORS

  const normalized = rawErrors.map((raw: SurfaceDiscoveryIssue) => {
    const issueBase = {
      stage: raw.stage ?? null,
      severity: raw.severity ?? null,
      message: raw.message,
      errorCode: raw.error_code ?? null,
      hint: raw.hint ?? null,
      recoverable: raw.recoverable ?? false,
      language: raw.language ?? null,
      interpreter: raw.interpreter ?? null,
      file: raw.file ?? null,
    }
    return {
      ...issueBase,
      signature: buildDiscoveryIssueSignature(issueBase),
    }
  })

  return normalized.length > 0 ? normalized : EMPTY_DISCOVERY_ERRORS
}

function normalizePayload(
  target: DiscoveryTarget | null,
  payload: SurfaceDiscoveryResponse | null,
): NormalizedDiscoveryPayload {
  const errors = normalizeDiscoveryErrors(payload)

  if (!target || !payload) {
    return {
      sources: EMPTY_SOURCES,
      blocks: EMPTY_BLOCKS,
      workflows: EMPTY_WORKFLOWS,
      blockConfigEntries: EMPTY_BLOCK_CONFIG_ENTRIES,
      inspectors: EMPTY_SURFACE_INSPECTORS,
      errors: EMPTY_DISCOVERY_ERRORS,
    }
  }

  const blocks = payload.registry.blocks ?? EMPTY_BLOCKS
  const workflows = payload.registry.workflows ?? EMPTY_WORKFLOWS
  const selectedAttachmentIds = new Set(
    target.kind === 'attachment'
      ? [target.attachmentId]
      : target.attachmentIds,
  )
  const sources = (payload.sources ?? EMPTY_SOURCES).filter(
    (source) => (
      source.source_kind === 'attachment'
      && typeof source.attachment_id === 'string'
      && selectedAttachmentIds.has(source.attachment_id)
    ),
  )
  const usableSourceIds = new Set(
    sources
      .filter(isActiveDiscoverySource)
      .map((source) => source.source_id),
  )
  const inspectorSourceIds = new Set(
    sources
      .filter((source) => (source.source_kind === 'attachment'
        && (source.inspector_availability === 'ready' || source.inspector_availability === 'error'))
        || isActiveDiscoverySource(source))
      .map((source) => source.source_id),
  )

  return {
    sources,
    blocks: blocks.filter((block) => usableSourceIds.has(block.source_id)),
    workflows: workflows.filter((workflow) => usableSourceIds.has(workflow.source_id)),
    blockConfigEntries: (payload.block_configs ?? EMPTY_BLOCK_CONFIG_ENTRIES)
      .filter((entry) => usableSourceIds.has(entry.source_id)),
    inspectors: (payload.inspectors ?? EMPTY_SURFACE_INSPECTORS)
      .filter((inspector) => inspectorSourceIds.has(inspector.source_id)),
    errors,
  }
}

function blockConfigEntryKey(entry: BlockConfigEntry): string {
  return `${entry.source_id}:${entry.block_key}`
}

export function buildDiscoveryView(
  target: DiscoveryTarget | null,
  payload: SurfaceDiscoveryResponse | null,
  options?: { isLoading?: boolean },
): DiscoveryView {
  const normalized = normalizePayload(target, payload)
  const blockConfigs: BlockConfigs = Object.fromEntries(
    normalized.blockConfigEntries.map((entry) => [blockConfigEntryKey(entry), entry.config]),
  )
  const sourceById = new Map(
    normalized.sources.map((source) => [source.source_id, source] as const),
  )

  const resolveBlockMatches = (
    node: NodeBlockRef | null,
  ) => {
    if (!node) return []
    return [...normalized.blocks]
      .map((block) => ({
        block,
        score: discoveryBlockMatchScore(node, block, sourceById.get(block.source_id)),
      }))
      .filter((item) => item.score >= 0)
      .sort((left, right) => right.score - left.score)
      .map((item) => item.block)
  }

  const resolveBlockForNode = (
    node: NodeBlockRef | null,
    preferredSourceId?: string | null,
  ) => {
    if (!node) return null
    return resolveDiscoveryBlockForNode(
      node,
      normalized.blocks,
      sourceById,
      preferredSourceId,
    ).block
  }

  const resolveBlockConfigEntry = (
    blockKey: string,
    sourceId: string | null | undefined,
    configRef: ConfigRef | null | undefined,
  ) => {
    const requestedConfigRefKey = configRefKey(configRef)
    if (!blockKey || !sourceId || !requestedConfigRefKey) return null
    return normalized.blockConfigEntries.find(
      (entry) =>
        entry.block_key === blockKey
        && entry.source_id === sourceId
        && configRefKey(entry.config_ref) === requestedConfigRefKey,
    ) ?? null
  }

  const inspectors: RegistryInspector[] = normalized.inspectors.map((inspector) => {
    const source = sourceById.get(inspector.source_id)
    return {
      name: inspector.display_name ?? inspector.name,
      description: inspector.description ?? undefined,
      sources: [inspector.path ?? inspector.name],
      hasPackage: Boolean(inspector.url),
      buildStatus: inspector.build_status ?? undefined,
      buildError: inspector.build_error ?? undefined,
      source_id: inspector.source_id,
      source_kind: source?.source_kind === 'attachment' ? 'attachment' : undefined,
      repo_url: source?.repo_url ?? null,
      workspace_name: source?.workspace_name ?? null,
    }
  })

  return {
    sources: normalized.sources,
    blocks: normalized.blocks,
    workflows: normalized.workflows,
    blockConfigs,
    blockConfigEntries: normalized.blockConfigEntries,
    inspectors,
    surfaceInspectors: normalized.inspectors,
    errors: normalized.errors,
    isLoading: options?.isLoading ?? false,
    target,
    resolveBlockForNode,
    resolveBlockMatches,
    resolveBlockConfigEntry,
  }
}
