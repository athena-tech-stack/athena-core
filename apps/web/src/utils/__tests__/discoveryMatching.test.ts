import { describe, expect, it } from 'vitest'
import type { DiscoverySource, SurfaceDiscoveredBlock } from '@athena/contracts/generated/shared-contracts'
import { resolveDiscoveryBlockForNode, type NodeBlockRef } from '../discoveryMatching'

const workflowRepo: DiscoverySource = {
  source_id: 'attachment:workflow-repo',
  source_kind: 'attachment',
  attachment_id: 'workflow-repo',
  workspace_id: 'workflow-repo',
  repo_url: 'github.com/test/workflow-repo',
  branch_name: 'main',
  commit_sha: 'a'.repeat(40),
  is_dirty: false,
  availability: 'ready',
  availability_label: 'ready',
  availability_tone: 'active',
  is_active: true,
  can_edit_config: true,
  sdk_versions: {},
}
const sharedBlocks: DiscoverySource = {
  ...workflowRepo,
  source_id: 'attachment:shared-blocks',
  attachment_id: 'shared-blocks',
  workspace_id: 'shared-blocks',
  repo_url: 'github.com/test/shared-blocks',
  branch_name: 'experiment/posterior',
  commit_sha: 'b'.repeat(40),
}
const infer: NodeBlockRef = {
  block_key: 'src/shared_blocks/blocks/posterior_inference.py:infer_posterior_wells',
  code_ref: null,
  authored_code_selector: {
    repo_url: sharedBlocks.repo_url!,
    branch_name: sharedBlocks.branch_name!,
  },
}
function block(source: DiscoverySource): SurfaceDiscoveredBlock {
  return {
    name: 'Infer posterior',
    block_key: infer.block_key!,
    entrypoint: 'infer_posterior_wells',
    file_path: 'src/shared_blocks/blocks/posterior_inference.py',
    source_id: source.source_id,
  }
}
function resolve(node: NodeBlockRef, sources: DiscoverySource[], preferred = workflowRepo.source_id) {
  return resolveDiscoveryBlockForNode(node, sources.map(block), new Map(sources.map(s => [s.source_id, s])), preferred)
}

describe('explicit call discovery matching', () => {
  it('finds external shared-blocks repo despite the containing workflow attachment and a same-key local block', () => {
    expect(resolve(infer, [workflowRepo, sharedBlocks]).block?.source_id).toBe(sharedBlocks.source_id)
    expect(resolve(infer, [{ ...sharedBlocks, is_dirty: true }]).block?.source_id).toBe(sharedBlocks.source_id)
  })

  it('honors an explicit different branch within the workflow repository', () => {
    const root = { ...sharedBlocks, source_id: workflowRepo.source_id, branch_name: 'main' }
    expect(resolve(infer, [root, sharedBlocks]).block?.source_id).toBe(sharedBlocks.source_id)
  })

  it('rejects wrong branches, repositories, paths, and absent source identity', () => {
    expect(resolve(infer, [workflowRepo, { ...sharedBlocks, branch_name: 'main' }]).block).toBeNull()
    expect(resolve(infer, [{ ...sharedBlocks, repo_url: workflowRepo.repo_url }]).block).toBeNull()
    expect(resolve({ ...infer, block_key: 'other.py:infer_posterior_wells' }, [sharedBlocks]).block).toBeNull()
    expect(resolveDiscoveryBlockForNode(infer, [block(sharedBlocks)], new Map()).block).toBeNull()
  })

  it('matches exact commits only against clean discovery of that commit', () => {
    const pinned: NodeBlockRef = {
      ...infer,
      authored_code_selector: { repo_url: sharedBlocks.repo_url!, commit_sha: sharedBlocks.commit_sha! },
    }
    expect(resolve(pinned, [sharedBlocks]).block?.source_id).toBe(sharedBlocks.source_id)
    expect(resolve(pinned, [{ ...sharedBlocks, commit_sha: 'c'.repeat(40) }]).block).toBeNull()
    expect(resolve(pinned, [{ ...sharedBlocks, is_dirty: true }]).block).toBeNull()
    expect(resolve(pinned, [{ ...sharedBlocks, is_dirty: undefined }]).block).toBeNull()
  })

  it('leaves multiple matching external attachments ambiguous instead of inheriting the root preference', () => {
    const duplicate = { ...sharedBlocks, source_id: workflowRepo.source_id }
    expect(resolve(infer, [sharedBlocks, duplicate])).toEqual({ block: null, ambiguous: true })
  })

  it('retains exact attachment preference for selector-free local calls', () => {
    const local = { ...infer, authored_code_selector: null, code_ref: { repo_url: sharedBlocks.repo_url!, commit_sha: sharedBlocks.commit_sha! } }
    const root = { ...sharedBlocks, source_id: workflowRepo.source_id }
    expect(resolve(local, [sharedBlocks, root]).block?.source_id).toBe(workflowRepo.source_id)
  })
})
