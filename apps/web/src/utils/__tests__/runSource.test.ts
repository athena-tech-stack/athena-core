import { describe, expect, it } from 'vitest'

import type { RunLaunchSource, RunSummary } from '@/types'
import {
  runSourceBranchName,
  runSourceIsDirty,
  runSourceRef,
  runSourceWorkspaceId,
} from '../runSource'

function run(launchSource: RunLaunchSource): Pick<RunSummary, 'launch_source'> {
  return { launch_source: launchSource }
}

describe('run source projections', () => {
  it('projects attachment identity and preparing dirty state', () => {
    const value = run({
      kind: 'attachment',
      attachment_id: 'attachment-1',
      workspace_id: 'workspace-1',
      authoring_context_id: 'context-1',
      repo_id: 'github.com/acme/repo',
      repo_url: 'https://github.com/acme/repo.git',
      branch_name: 'feature/train',
      revision: {
        state: 'preparing',
        observed_head_sha: 'observed',
        is_dirty: true,
      },
    })

    expect(runSourceWorkspaceId(value)).toBe('workspace-1')
    expect(runSourceBranchName(value)).toBe('feature/train')
    expect(runSourceRef(value)).toEqual({ kind: 'branch', branch_name: 'feature/train' })
    expect(runSourceIsDirty(value)).toBe(true)
  })

  it('projects a published branch ref without workspace or dirty state', () => {
    const value = run({
      kind: 'published_ref',
      repo_id: 'github.com/acme/repo',
      repo_url: 'https://github.com/acme/repo.git',
      requested_ref: {
        kind: 'branch',
        branch_name: 'main',
      },
      commit_sha: 'published',
    })

    expect(runSourceWorkspaceId(value)).toBeNull()
    expect(runSourceBranchName(value)).toBe('main')
    expect(runSourceRef(value)).toEqual({ kind: 'branch', branch_name: 'main' })
    expect(runSourceIsDirty(value)).toBe(false)
  })

  it('does not invent a branch for a published commit selector', () => {
    const value = run({
      kind: 'published_ref',
      repo_id: 'github.com/acme/repo',
      repo_url: 'https://github.com/acme/repo.git',
      requested_ref: {
        kind: 'commit',
        commit_sha: 'published',
      },
      commit_sha: 'published',
    })

    expect(runSourceBranchName(value)).toBeNull()
    expect(runSourceRef(value)).toEqual({ kind: 'commit', commit_sha: 'published' })
  })
})
