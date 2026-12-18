import type {
  DiscoverySource,
  SurfaceDiscoveredBlock,
  WorkflowGraphNode,
} from '@athena/contracts/generated/shared-contracts'

export type NodeBlockRef = Pick<
  WorkflowGraphNode,
  'block_key' | 'code_ref' | 'authored_code_selector'
>

export interface DiscoveryBlockResolution {
  block: SurfaceDiscoveredBlock | null
  ambiguous: boolean
}

function normalizedRepoUrl(value: string | null | undefined): string | null {
  const normalized = String(value ?? '').trim()
  return normalized || null
}

export function discoveryRepoUrlForNode(node: NodeBlockRef): string | null {
  return normalizedRepoUrl(node.authored_code_selector?.repo_url ?? node.code_ref?.repo_url)
}

export function discoverySourceMatchesNode(
  node: NodeBlockRef,
  source?: Pick<DiscoverySource, 'repo_url' | 'branch_name' | 'commit_sha' | 'is_dirty'> | null,
): boolean {
  const nodeRepoUrl = discoveryRepoUrlForNode(node)
  const sourceRepoUrl = normalizedRepoUrl(source?.repo_url)
  const selector = node.authored_code_selector
  if (selector) {
    if (!source || sourceRepoUrl !== nodeRepoUrl) return false
    return 'branch_name' in selector
      ? source.branch_name === selector.branch_name
      : source.commit_sha === selector.commit_sha && source.is_dirty === false
  }
  if (nodeRepoUrl && sourceRepoUrl && sourceRepoUrl !== nodeRepoUrl) {
    return false
  }
  return true
}

export function discoveryBlockMatchScore(
  node: NodeBlockRef,
  block: Pick<SurfaceDiscoveredBlock, 'block_key'>,
  source?: Pick<DiscoverySource, 'repo_url' | 'branch_name' | 'commit_sha' | 'is_dirty'> | null,
): number {
  if (!node.block_key || block.block_key !== node.block_key || !discoverySourceMatchesNode(node, source)) {
    return -1
  }

  let score = 1
  const nodeRepoUrl = discoveryRepoUrlForNode(node)
  const sourceRepoUrl = normalizedRepoUrl(source?.repo_url)
  if (nodeRepoUrl && sourceRepoUrl === nodeRepoUrl) {
    score += 10
  }

  return score
}

export function resolveDiscoveryBlockForNode(
  node: NodeBlockRef,
  blocks: readonly SurfaceDiscoveredBlock[],
  sourceById: ReadonlyMap<string, DiscoverySource>,
  preferredSourceId?: string | null,
): DiscoveryBlockResolution {
  const scored = blocks
    .map((block) => ({
      block,
      score: discoveryBlockMatchScore(node, block, sourceById.get(block.source_id)),
    }))
    .filter((candidate) => candidate.score >= 0)
    .sort((left, right) => right.score - left.score)

  const preferredSource = preferredSourceId ? sourceById.get(preferredSourceId) : null
  const preferredSourceApplies = Boolean(
    !node.authored_code_selector
    && preferredSourceId
    && preferredSource
    && discoverySourceMatchesNode(node, preferredSource),
  )
  const candidates = preferredSourceApplies
    ? scored.filter((candidate) => candidate.block.source_id === preferredSourceId)
    : scored
  const topScore = candidates[0]?.score
  if (topScore === undefined) {
    return { block: null, ambiguous: false }
  }

  const top = candidates.filter((candidate) => candidate.score === topScore)
  return {
    block: top.length === 1 ? top[0].block : null,
    ambiguous: top.length > 1,
  }
}
