import { create, fromJson } from '@bufbuild/protobuf'
import { LiveNotificationSchema } from '@/api/generated/proto/athena/notification/v1/notification_pb'
import { notificationMessage } from '@/api/notificationAdapter'
import { workspaceStatusWire } from '@/test/notificationContracts'
import { describe, expect, it } from 'vitest'

import type { Workspace, WorkspaceStatusPayload } from '@/types'
import {
  applyWorkspaceStatusUpdate,
} from '@/utils/workspaces'

const readiness: Workspace['readiness'] = {
  has_active_host: true,
  status_label: 'Connected',
}

function workspace(id: string): Workspace {
  return {
    id,
    lab_id: 'lab-1',
    name: id,
    repo_url: null,
    repo_id: null,
    last_seen_at: '2026-07-28T00:00:00.000000Z',
    last_commit_sha: 'stale-head',
    is_dirty: true,
    current_branch: 'stale-workspace-branch',
    status: 'disconnected',
    connected_daemon_count: 0,
    connected_daemons: [],
    readiness: {
      has_active_host: false,
      status_label: 'Disconnected',
    },
    created_at: '2026-07-28T00:00:00.000000Z',
  }
}

function canonicalStatus(): WorkspaceStatusPayload {
  return {
    type: 'workspace_status',
    lab_id: 'lab-1',
    workspace_id: 'workspace-1',
    status: 'connected',
    last_seen_at: '2026-07-29T00:00:00.000000Z',
    is_dirty: false,
    last_commit_sha: null,
    branch_name: null,
    connected_daemon_count: 1,
    connected_daemons: [{
      is_dirty: false,
      last_commit_sha: null,
      compute_endpoint_id: 'endpoint-1',
      compute_pool_id: 'pool-1',
      connection_generation: 7,
      name: 'daemon',
      machine_id: 'machine-1',
      local_path: '/tmp/repository',
      current_branch: 'attachment/private-branch',
      is_selected_surface: false,
      is_preferred_host: false,
      is_active_host: false,
    }],
    readiness,
  }
}

describe('workspace status projection', () => {
  it('parses the canonical nullable workspace projection', () => {
    expect(notificationMessage(fromJson(LiveNotificationSchema, workspaceStatusWire(canonicalStatus())))).toEqual(canonicalStatus())
  })

  it('rejects workspace updates without canonical readiness', () => {
    expect(() => notificationMessage(create(LiveNotificationSchema, {
      notification: { case: 'workspaceStatus', value: { workspaceId: 'workspace-1' } },
    }))).toThrow('Workspace readiness is missing')
  })

  it('clears stale workspace-wide repository state on only the targeted workspace', () => {
    const otherWorkspace = workspace('workspace-2')
    const updated = applyWorkspaceStatusUpdate({
      total: 2,
      workspaces: [workspace('workspace-1'), otherWorkspace],
    }, canonicalStatus())

    expect(updated?.workspaces[0]).toMatchObject({
      id: 'workspace-1',
      status: 'connected',
      last_commit_sha: null,
      is_dirty: false,
      current_branch: null,
      connected_daemon_count: 1,
    })
    expect(updated?.workspaces[0].connected_daemons[0].current_branch)
      .toBe('attachment/private-branch')
    expect(updated?.workspaces[1]).toBe(otherWorkspace)
  })
})
