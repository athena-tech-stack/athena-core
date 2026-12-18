import { describe, expect, it } from 'vitest'

import { hasActiveWorkspaceHost } from '../labPage'
import type { Workspace } from '@/types'

function buildWorkspace(hasActiveHost: boolean): Workspace {
  return {
    id: 'workspace-1',
    lab_id: 'lab-1',
    name: 'Athena Repo',
    repo_url: 'https://github.com/test/athena',
    last_seen_at: '2026-03-13T00:00:00Z',
    last_commit_sha: 'abcdef1234567890', // pragma: allowlist secret
    is_dirty: false,
    current_branch: 'main',
    status: 'connected',
    connected_daemon_count: 1,
    connected_daemons: [
      {
        compute_endpoint_id: 'endpoint-1',
        compute_pool_id: 'pool-1',
        connection_generation: 1,
        name: 'Session daemon',
        machine_id: 'machine-1',
        local_path: '/tmp/athena',
        current_branch: 'main',
        is_selected_surface: true,
        is_preferred_host: hasActiveHost,
        is_active_host: hasActiveHost,
      },
    ],
    readiness: {
      has_active_host: hasActiveHost,
      status_label: hasActiveHost ? 'Connected' : 'Disconnected',
    },
    created_at: '2026-03-13T00:00:00Z',
  }
}

describe('hasActiveWorkspaceHost', () => {
  it('returns true when readiness reports an active workspace host', () => {
    expect(hasActiveWorkspaceHost(buildWorkspace(true))).toBe(true)
  })

  it('returns false when readiness reports no active workspace host', () => {
    expect(hasActiveWorkspaceHost(buildWorkspace(false))).toBe(false)
  })
})
