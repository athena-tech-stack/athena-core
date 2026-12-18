import { create, fromJson, type JsonValue } from '@bufbuild/protobuf'
import { NotificationService, LiveNotificationSchema, WatchNotificationsResponseSchema, type WatchNotificationsResponse } from '@/api/generated/proto/athena/notification/v1/notification_pb'
import { workspaceStatusWire } from '@/test/notificationContracts'
import { QueryClient, QueryClientProvider, QueryObserver } from '@tanstack/react-query'
import { act, render, waitFor } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { useUserEvents } from '@/hooks/useUserEvents'
import { sessionKeys } from '@/api/sessionKeys'
import { api } from '@/api/client'
import { useWorkspaces } from '@/api/hooks/workspaces'
import type { WorkspaceListData } from '@/utils/workspaces'
import type { Workspace, WorkspaceStatusPayload } from '@/types'
import { LabNotificationType } from '@/types'

type StreamOptions = {
  onOpen: (scope: string) => Promise<void>
  scopeKey: string | null
  method: typeof NotificationService.method.watchNotifications
  request: (scope: string) => { labId?: string }
  onMessage: (event: WatchNotificationsResponse) => Promise<void>
}

let latestStreamOptions: StreamOptions | null = null

vi.mock('@/hooks/useGrpcStream', () => ({
  useGrpcStream: vi.fn((options: StreamOptions) => {
    latestStreamOptions = options
    return {
      isConnected: false,
      isConnecting: false,
      error: null,
      retryCount: 0,
      reconnect: vi.fn(),
    }
  }),
}))

function notificationUpdate(json: JsonValue): WatchNotificationsResponse {
  return create(WatchNotificationsResponseSchema, { notification: fromJson(LiveNotificationSchema, json) })
}

function UserEventsHarness() {
  useUserEvents()
  return null
}

const CONNECTED_WORKSPACE_READINESS: Workspace['readiness'] = {
  has_active_host: true,
  status_label: 'Connected',
}

function buildWorkspaceStatusPayload(
  overrides: Partial<WorkspaceStatusPayload> = {},
): WorkspaceStatusPayload {
  return {
    type: LabNotificationType.WORKSPACE_STATUS,
    lab_id: 'lab-1',
    workspace_id: 'workspace-1',
    status: 'connected',
    last_seen_at: '2026-03-23T17:00:00.000000Z',
    is_dirty: false,
    last_commit_sha: null,
    branch_name: null,
    connected_daemon_count: 1,
    connected_daemons: [{
      is_dirty: false,
      last_commit_sha: null,
      compute_endpoint_id: 'endpoint-1',
      compute_pool_id: 'pool-1',
      connection_generation: 1,
      name: 'Session daemon',
      machine_id: 'machine-1',
      local_path: '/tmp/athena',
      current_branch: 'main',
      is_selected_surface: true,
      is_preferred_host: true,
      is_active_host: true,
    }],
    readiness: CONNECTED_WORKSPACE_READINESS,
    ...overrides,
  }
}

describe('useUserEvents', () => {
  beforeEach(() => {
    latestStreamOptions = null
    vi.clearAllMocks()
  })

  it('reconciles workspace, lab, and discovery snapshots after missed notifications', async () => {
    const queryClient = new QueryClient()
    const discoveryKey = ['discovery', { kind: 'attachment', attachmentId: 'a', labId: 'lab-1' }]
    queryClient.setQueryData(discoveryKey, { inspectors: [] })
    queryClient.setQueryData(['workspaces', 'lab-1'], { workspaces: [] })
    queryClient.setQueryData(['teams', 'team-1', 'labs'], { labs: [] })
    queryClient.setQueryData(['teams', 'team-1', 'billing'], { tier: 'free' })
    queryClient.setQueryData(['unrelated'], 'unchanged')
    render(<QueryClientProvider client={queryClient}><UserEventsHarness /></QueryClientProvider>)
    await act(async () => latestStreamOptions!.onOpen('reconnected'))
    expect(queryClient.getQueryState(['workspaces', 'lab-1'])?.isInvalidated).toBe(true)
    expect(queryClient.getQueryState(['teams', 'team-1', 'labs'])?.isInvalidated).toBe(true)
    expect(queryClient.getQueryState(['teams', 'team-1', 'billing'])?.isInvalidated).toBe(false)
    expect(queryClient.getQueryState(discoveryKey)?.isInvalidated).toBe(true)
    expect(queryClient.getQueryState(['unrelated'])?.isInvalidated).toBe(false)
  })

  it('replaces reads started before reconnect and ignores their late stale results', async () => {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const key = ['workspaces', 'lab-1']
    const stale = { workspaces: [{ id: 'workspace-1', status: 'connected' }] }
    const current = { workspaces: [{ id: 'workspace-1', status: 'disconnected' }] }
    let resolveOldRead!: (value: typeof stale) => void
    const oldRead = new Promise<typeof stale>((resolve) => { resolveOldRead = resolve })
    const queryFn = vi.fn().mockReturnValueOnce(oldRead).mockResolvedValue(current)
    queryClient.setQueryData(key, stale)
    const observer = new QueryObserver(queryClient, { queryKey: key, queryFn })
    const unsubscribe = observer.subscribe(() => {})
    render(<QueryClientProvider client={queryClient}><UserEventsHarness /></QueryClientProvider>)

    expect(queryFn).toHaveBeenCalledTimes(1)
    await act(async () => latestStreamOptions!.onOpen('reconnected'))
    expect(queryFn).toHaveBeenCalledTimes(2)
    expect(queryClient.getQueryData(key)).toEqual(current)

    await act(async () => resolveOldRead(stale))
    expect(queryClient.getQueryData(key)).toEqual(current)
    unsubscribe()
    queryClient.clear()
  })

  it.each(['initial', 'reconnect', 'completing'])('keeps live status newer than a late snapshot (%s)', async (mode) => {
    const cached = mode !== 'initial'
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const key = ['workspaces', 'lab-1']
    const stale: WorkspaceListData = {
      total: 1,
      workspaces: [{
        id: 'workspace-1', lab_id: 'lab-1', name: 'Repository', repo_url: null,
        repo_id: null, last_seen_at: null, last_commit_sha: null, is_dirty: false,
        current_branch: null, status: 'disconnected', connected_daemon_count: 0,
        connected_daemons: [], readiness: { has_active_host: false, status_label: 'Disconnected' },
        created_at: '2026-03-19T00:00:00.000000Z',
      }],
    }
    const payload = buildWorkspaceStatusPayload()
    const fresh: WorkspaceListData = {
      ...stale,
      workspaces: [{ ...stale.workspaces[0], name: 'Renamed repository', status: 'connected',
        connected_daemon_count: payload.connected_daemon_count,
        connected_daemons: payload.connected_daemons, readiness: payload.readiness,
      }],
    }
    const replies: Array<(value: WorkspaceListData) => void> = []
    const get = vi.spyOn(api, 'get').mockImplementation(() => {
      const response = new Promise<WorkspaceListData>((resolve) => { replies.push(resolve) })
      if (mode === 'completing' && replies.length === 2) {
        // Deliver the event after HTTP finishes but before React Query commits it.
        void response.then(() => queueMicrotask(() => latestStreamOptions!.onMessage(
          notificationUpdate(workspaceStatusWire(payload)),
        )))
      }
      return response
    })
    if (cached) queryClient.setQueryData(key, stale)
    function WorkspaceEvents() {
      useUserEvents()
      useWorkspaces('lab-1')
      return null
    }
    const rendered = render(<QueryClientProvider client={queryClient}><WorkspaceEvents /></QueryClientProvider>)
    await waitFor(() => expect(replies).toHaveLength(1))
    let opening!: Promise<void>
    act(() => { opening = latestStreamOptions!.onOpen('connected') })
    await waitFor(() => expect(replies).toHaveLength(2))

    if (mode === 'completing') {
      await act(async () => replies[1](stale))
    } else {
      await act(async () => latestStreamOptions!.onMessage(notificationUpdate(workspaceStatusWire(payload))))
    }
    await waitFor(() => expect(replies).toHaveLength(3))
    if (cached) {
      expect(queryClient.getQueryData<WorkspaceListData>(key)?.workspaces[0].status).toBe('connected')
    }
    // The mock deliberately ignores AbortSignal and delivers the stale response.
    await act(async () => replies[1](stale))
    expect(queryClient.getQueryData<WorkspaceListData>(key)?.workspaces[0].status).not.toBe('disconnected')
    await act(async () => replies[2](fresh))
    await waitFor(() => expect(queryClient.getQueryData(key)).toEqual(fresh))
    await act(async () => { replies[0](stale); await opening })
    expect(queryClient.getQueryData(key)).toEqual(fresh)
    expect(queryClient.getQueryState(key)?.error).toBeNull()
    for (const call of get.mock.calls) {
      expect(call).toEqual(['/v1/workspaces', { lab_id: 'lab-1' }, { signal: expect.any(AbortSignal) }])
    }
    rendered.unmount()
    queryClient.clear()
    get.mockRestore()
  })

  it('patches cached workspaces without treating status events as discovery changes', async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          retry: false,
        },
      },
    })
    queryClient.setQueryData(['workspaces', 'lab-1'], {
      total: 1,
      workspaces: [{
        id: 'workspace-1',
        lab_id: 'lab-1',
        name: 'Athena Repo',
        repo_url: 'https://github.com/test/athena',
        last_seen_at: '2026-03-19T00:00:00.000000Z',
        last_commit_sha: null,
        is_dirty: false,
        current_branch: 'main',
        status: 'disconnected',
        connected_daemon_count: 0,
        connected_daemons: [],
        readiness: {
          has_active_host: false,
          status_label: 'Disconnected',
        },
        created_at: '2026-03-19T00:00:00.000000Z',
      } satisfies Workspace],
    })
    queryClient.setQueryData(['teams', 'team-1', 'labs'], {
      total: 1,
      labs: [{
        id: 'lab-1',
        name: 'Athena Lab',
        description: null,
        creator_id: 'user-1',
        created_at: '2026-03-19T00:00:00.000000Z',
        daemon_status: 'disconnected',
      }],
    })
    queryClient.setQueryData(['teams', 'team-1', 'billing', 'subscription'], {
      tier: 'pro',
    })
    const discoveryKey = ['discovery', { kind: 'lab', labId: 'lab-1' }] as const
    queryClient.setQueryData(discoveryKey, {
      items: [],
    })

    render(
      <QueryClientProvider client={queryClient}>
        <UserEventsHarness />
      </QueryClientProvider>,
    )

    expect(latestStreamOptions).not.toBeNull()
    expect(latestStreamOptions?.method).toBe(NotificationService.method.watchNotifications)
    expect(latestStreamOptions?.request('user-notifications')).toEqual({})

    act(() => {
      latestStreamOptions?.onMessage(
        notificationUpdate(workspaceStatusWire(buildWorkspaceStatusPayload())),
      )
    })

    await waitFor(() => {
      expect(
        queryClient.getQueryData<{ workspaces: Workspace[]; total: number }>(['workspaces', 'lab-1']),
      ).toMatchObject({
        total: 1,
        workspaces: [{
          id: 'workspace-1',
          status: 'connected',
          last_commit_sha: null,
          current_branch: null,
          connected_daemon_count: 1,
          connected_daemons: [{
            is_dirty: false,
      last_commit_sha: null,
      compute_endpoint_id: 'endpoint-1',
          }],
          readiness: CONNECTED_WORKSPACE_READINESS,
        }],
      })
      expect(queryClient.getQueryState(['teams', 'team-1', 'labs'])?.isInvalidated).toBe(true)
      expect(queryClient.getQueryState(discoveryKey)?.isInvalidated).toBe(false)
    })
    expect(
      queryClient.getQueryState(['teams', 'team-1', 'billing', 'subscription'])?.isInvalidated,
    ).toBe(false)
  })

  it('invalidates only discovery projections containing the notified source', async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          retry: false,
        },
      },
    })
    const matchingKey = ['discovery', {
      kind: 'attachment_collection',
      labId: 'lab-1',
      attachmentIds: ['attachment-1', 'attachment-2'],
    }] as const
    const unrelatedKey = ['discovery', {
      kind: 'attachment_collection',
      labId: 'lab-2',
      attachmentIds: ['attachment-1'],
    }] as const
    const unrelatedSourceKey = ['discovery', {
      kind: 'attachment_collection',
      labId: 'lab-1',
      attachmentIds: ['attachment-1'],
    }] as const
    queryClient.setQueryData(matchingKey, { items: [] })
    queryClient.setQueryData(unrelatedKey, { items: [] })
    queryClient.setQueryData(unrelatedSourceKey, { items: [] })

    render(
      <QueryClientProvider client={queryClient}>
        <UserEventsHarness />
      </QueryClientProvider>,
    )

    act(() => {
      latestStreamOptions?.onMessage(
        notificationUpdate({ discoveryProjectionUpdated: { labId: 'lab-1', sourceId: 'attachment:attachment-2' } }),
      )
    })

    await waitFor(() => {
      expect(queryClient.getQueryState(matchingKey)?.isInvalidated).toBe(true)
    })
    expect(queryClient.getQueryState(unrelatedKey)?.isInvalidated).toBe(false)
    expect(queryClient.getQueryState(unrelatedSourceKey)?.isInvalidated).toBe(false)
  })

  it('invalidates caller-private attachment consumers on the user stream', async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          retry: false,
        },
      },
    })
    const attachmentKey = sessionKeys.sessionAttachments('lab-1', 'session-1')
    const peerLabAttachmentKey = sessionKeys.sessionAttachments('lab-2', 'session-1')
    const sessionListKey = sessionKeys.sessions('lab-1')
    const deletePreviewKey = sessionKeys.deletePreview('lab-1', 'session-1')
    const discoveryKey = ['discovery', {
      kind: 'attachment_collection',
      labId: 'lab-1',
      attachmentIds: [],
    }] as const
    const previewKey = ['runs', 'preview', { lab_id: 'lab-1' }] as const
    const unrelatedPreviewKey = ['runs', 'preview', { lab_id: 'lab-2' }] as const
    for (const key of [
      attachmentKey,
      peerLabAttachmentKey,
      sessionListKey,
      deletePreviewKey,
      discoveryKey,
      previewKey,
      unrelatedPreviewKey,
    ]) {
      queryClient.setQueryData(key, { cached: true })
    }

    render(
      <QueryClientProvider client={queryClient}>
        <UserEventsHarness />
      </QueryClientProvider>,
    )

    act(() => {
      latestStreamOptions?.onMessage(
        notificationUpdate({ sessionCollectionInvalidated: { labId: 'lab-1', sessionId: 'session-1' } }),
      )
    })

    await waitFor(() => {
      expect(queryClient.getQueryState(attachmentKey)?.isInvalidated).toBe(true)
      expect(queryClient.getQueryState(deletePreviewKey)?.isInvalidated).toBe(true)
      expect(queryClient.getQueryState(discoveryKey)?.isInvalidated).toBe(true)
      expect(queryClient.getQueryState(previewKey)?.isInvalidated).toBe(true)
    })
    expect(queryClient.getQueryState(peerLabAttachmentKey)?.isInvalidated).toBe(false)
    expect(queryClient.getQueryState(unrelatedPreviewKey)?.isInvalidated).toBe(false)
    expect(queryClient.getQueryState(sessionListKey)?.isInvalidated).toBe(true)
  })
})
