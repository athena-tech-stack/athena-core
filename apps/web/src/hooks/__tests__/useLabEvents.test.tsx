import { create, fromJson, type JsonValue } from '@bufbuild/protobuf'
import { NotificationService, LiveNotificationSchema, WatchNotificationsResponseSchema, type WatchNotificationsResponse } from '@/api/generated/proto/athena/notification/v1/notification_pb'
import { sessionWire } from '@/test/sessionContracts'
import { QueryClient, QueryClientProvider, QueryObserver } from '@tanstack/react-query'
import { act, render, renderHook, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { computeKeys, runKeys, workspaceKeys } from '@/api/queryKeys'
import { noteKeys } from '@/api/notes'
import { referenceKeys } from '@/api/references'
import { sessionKeys } from '@/api/sessionKeys'
import { api, ApiError } from '@/api/client'
import { useLabEvents, type LabRunDeletedEvent } from '@/hooks/useLabEvents'
import { useSessionSelection } from '@/hooks/useSessionSelection'
import type { SessionSummary } from '@/types'

type StreamOptions = {
  scopeKey: string | null
  method: typeof NotificationService.method.watchNotifications
  request: (scope: string) => { labId?: string }
  onMessage: (event: WatchNotificationsResponse) => void
  onOpen: () => void | Promise<void>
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

function LabEventsHarness({
  onRunDeleted,
}: {
  onRunDeleted?: (event: LabRunDeletedEvent) => void
}) {
  useLabEvents('lab-1', { onRunDeleted })
  return null
}

describe('useLabEvents', () => {
  beforeEach(() => {
    latestStreamOptions = null
    vi.clearAllMocks()
    vi.useFakeTimers()
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  it('scopes notes and reconciles workspace consumers after reconnect', async () => {
    const client = new QueryClient()
    const attachments = sessionKeys.sessionAttachments('lab-1', 'session-1')
    const otherAttachments = sessionKeys.sessionAttachments('lab-2', 'session-2')
    const preview = ['runs', 'preview', { lab_id: 'lab-1' }] as const
    const otherPreview = ['runs', 'preview', { lab_id: 'lab-2' }] as const
    for (const key of [attachments, otherAttachments, preview, otherPreview]) {
      client.setQueryData(key, [])
    }
    const invalidate = vi.spyOn(client, 'invalidateQueries')
    render(<QueryClientProvider client={client}><LabEventsHarness /></QueryClientProvider>)
    act(() => latestStreamOptions?.onMessage(notificationUpdate({ notesInvalidated: { labId: 'other', noteId: 'n1' } })))
    expect(invalidate).not.toHaveBeenCalled()
    act(() => latestStreamOptions?.onMessage(notificationUpdate({ notesInvalidated: { labId: 'lab-1', noteId: 'n1' } })))
    expect(invalidate).toHaveBeenCalledWith({ queryKey: noteKeys.lab('lab-1') })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: referenceKeys.lab('lab-1') })
    invalidate.mockClear()
    await act(async () => { await latestStreamOptions?.onOpen() })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: noteKeys.lab('lab-1') })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: workspaceKeys.list('lab-1') })
    expect(client.getQueryState(attachments)?.isInvalidated).toBe(true)
    expect(client.getQueryState(preview)?.isInvalidated).toBe(true)
    expect(client.getQueryState(otherAttachments)?.isInvalidated).toBe(false)
    expect(client.getQueryState(otherPreview)?.isInvalidated).toBe(false)
  })

  it('recovers missed run creation for all and session lists on each connection', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    let serverRuns = ['run-1']
    const keys = [
      runKeys.list('lab-1'),
      runKeys.list('lab-1', { scope: 'session', sessionId: 'session-1' }),
      runKeys.list('lab-2'),
    ]
    const reads = keys.map(() => vi.fn(async () => [...serverRuns]))
    const unsubscribe = keys.map((queryKey, index) => {
      client.setQueryData(queryKey, [...serverRuns])
      return new QueryObserver(client, {
        queryKey,
        queryFn: reads[index],
        staleTime: Infinity,
      }).subscribe(() => {})
    })
    const inactiveList = runKeys.list('lab-1', { scope: 'session', sessionId: 'session-2' })
    client.setQueryData(inactiveList, [...serverRuns])
    const view = render(<QueryClientProvider client={client}><LabEventsHarness /></QueryClientProvider>)

    try {
      // Initial subscription refreshes lists loaded before the stream opened.
      await act(async () => { await latestStreamOptions?.onOpen() })
      expect(reads.map((read) => read.mock.calls.length)).toEqual([1, 1, 0])

      // No notification is delivered for the run created during disconnection.
      serverRuns = ['run-2', 'run-1']
      await act(async () => { await latestStreamOptions?.onOpen() })

      expect(client.getQueryData(keys[0])).toEqual(serverRuns)
      expect(client.getQueryData(keys[1])).toEqual(serverRuns)
      expect(client.getQueryData(keys[2])).toEqual(['run-1'])
      expect(reads.map((read) => read.mock.calls.length)).toEqual([2, 2, 0])
      expect(client.getQueryState(inactiveList)?.isInvalidated).toBe(true)
    } finally {
      view.unmount()
      unsubscribe.forEach((stop) => stop())
      client.clear()
    }
  })

  it.each([
    { scope: 'Run', queryKey: runKeys.list('lab-1'), delivery: 'reconnect' },
    { scope: 'Session', queryKey: sessionKeys.sessions('lab-1'), delivery: 'reconnect' },
    { scope: 'Session', queryKey: sessionKeys.sessions('lab-1'), delivery: 'notification' },
  ].flatMap(scope => [false, true].map(hasSnapshot => ({ ...scope, hasSnapshot }))))(
    'replaces a pending $scope list request on $delivery (cached snapshot: $hasSnapshot)',
    async ({ queryKey: key, hasSnapshot, delivery }) => {
      const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
      const oldItems = ['deleted-item', 'remaining-item']
      const currentItems = ['remaining-item']
      let resolveOld!: (items: string[]) => void
      const oldRequest = new Promise<string[]>((resolve) => { resolveOld = resolve })
      const read = vi.fn()
        .mockImplementationOnce(() => oldRequest)
        .mockResolvedValue(currentItems)
      const view = render(<QueryClientProvider client={client}><LabEventsHarness /></QueryClientProvider>)
      if (delivery === 'notification') {
        await act(async () => { await latestStreamOptions?.onOpen() })
      }
      if (hasSnapshot) client.setQueryData(key, oldItems)
      const observer = new QueryObserver(client, { queryKey: key, queryFn: read })
      const unsubscribe = observer.subscribe(() => {})

      try {
        expect(read).toHaveBeenCalledTimes(1)
        // The old response must neither satisfy reconciliation nor overwrite it later.
        await act(async () => {
          if (delivery === 'reconnect') await latestStreamOptions?.onOpen()
          else await latestStreamOptions?.onMessage(notificationUpdate({ sessionCollectionInvalidated: { labId: 'lab-1', sessionId: 'deleted-item' } }))
        })
        expect(read).toHaveBeenCalledTimes(2)
        expect(client.getQueryData(key)).toEqual(currentItems)
        await act(async () => {
          resolveOld(oldItems)
          await oldRequest
        })
        expect(client.getQueryData(key)).toEqual(currentItems)
      } finally {
        resolveOld(oldItems)
        view.unmount()
        unsubscribe()
        client.clear()
      }
    },
  )

  it.each(['notification', 'reconnect'] as const)(
    'reconciles a selected session through %s using its exact server state', async (delivery) => {
      vi.useRealTimers()
      const client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } })
      const selected: SessionSummary = {
        id: 'session-1', title: 'Selected', created_by_user_id: 'user-1', status: 'idle',
        authoring_compute_pool_id: null, authoring_pool_version: 0,
        pending_directive_count: 0, open_transcript_id: null, active_runtime: null,
        created_at: '2026-11-18T12:00:00.000000Z', last_activity: '2026-11-18T12:00:00.000000Z',
      }
      const remaining = { ...selected, id: 'session-2', title: 'Remaining' }
      const exactKey = sessionKeys.session('lab-1', selected.id)
      const otherLab = sessionKeys.sessions('lab-2')
      client.setQueryData(sessionKeys.sessions('lab-1'), [selected, remaining])
      client.setQueryData(exactKey, selected)
      client.setQueryData(otherLab, [selected])
      let outcome: 'unlisted' | 'failed' | 'deleted' = 'unlisted'
      const get = vi.spyOn(api, 'get').mockImplementation(async (url) => {
        if (url === '/v1/labs/lab-1/sessions') return [sessionWire(remaining)]
        if (url !== '/v1/labs/lab-1/sessions/session-1') throw new Error(`Unexpected read: ${url}`)
        if (outcome === 'unlisted') return sessionWire(selected)
        if (outcome === 'failed') throw new TypeError('Failed to fetch')
        throw new ApiError(404, 'Not Found', { failure: {
          kind: 'not_found', code: 'not_found', message: 'Session not found',
          retryable: false, certainty: 'known',
        } })
      })
      const { result, unmount } = renderHook(() => {
        useLabEvents('lab-1')
        return useSessionSelection('lab-1', selected.id)
      }, { wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider> })
      const refresh = async () => {
        await act(async () => {
          if (delivery === 'reconnect') await latestStreamOptions?.onOpen()
          else await latestStreamOptions?.onMessage(notificationUpdate({ sessionCollectionInvalidated: { labId: 'lab-1', sessionId: selected.id } }))
        })
        await waitFor(() => expect(client.isFetching()).toBe(0))
      }
      try {
        expect(result.current.session).toEqual(selected)
        // A session missing from the visible collection may still be an authorized exact link.
        await refresh()
        await waitFor(() => expect(result.current.sessions).toEqual([remaining]))
        expect(result.current.session).toEqual(selected)
        outcome = 'failed'
        await refresh()
        expect(client.getQueryState(exactKey)?.error).toBeInstanceOf(TypeError)
        expect(result.current.session).toEqual(selected)
        // Deletion elsewhere is authoritative only after an exact not_found response.
        outcome = 'deleted'
        await refresh()
        await waitFor(() => expect(result.current.session).toBeNull())
        expect(result.current.sessions).toEqual([remaining])
        expect(result.current.listUnavailable).toBe(false)
        expect(result.current.unavailable).toBe(false)
        expect(client.getQueryData(exactKey)).toBeNull()
        expect(client.getQueryState(otherLab)?.isInvalidated).toBe(false)
      } finally {
        unmount()
        client.clear()
        get.mockRestore()
      }
    },
  )

  it('coalesces compute status bursts and refreshes compute plus workspace topology', () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          retry: false,
        },
      },
    })
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')

    render(
      <QueryClientProvider client={queryClient}>
        <LabEventsHarness />
      </QueryClientProvider>,
    )

    expect(latestStreamOptions).not.toBeNull()
    expect(latestStreamOptions?.method).toBe(NotificationService.method.watchNotifications)
    expect(latestStreamOptions?.request('lab-1')).toEqual({ labId: 'lab-1' })

    act(() => {
      latestStreamOptions?.onMessage(
        notificationUpdate({ computeStatus: { computePoolId: 'pool-1', computeEndpointId: null } }),
      )
      latestStreamOptions?.onMessage(
        notificationUpdate({ computeStatus: { computePoolId: 'pool-1', computeEndpointId: 'endpoint-1' } }),
      )
    })

    expect(invalidateSpy).not.toHaveBeenCalled()

    act(() => {
      vi.advanceTimersByTime(499)
    })
    expect(invalidateSpy).not.toHaveBeenCalled()

    act(() => {
      vi.advanceTimersByTime(1)
    })

    expect(invalidateSpy).toHaveBeenCalledTimes(2)
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: computeKeys.summary('lab-1'),
    })
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: workspaceKeys.list('lab-1'),
    })
  })

  it('discards the previous lab compute timer and schedules updates for the new lab', () => {
    const client = new QueryClient()
    const oldKeys = [computeKeys.summary('lab-1'), workspaceKeys.list('lab-1')]
    const newKeys = [computeKeys.summary('lab-2'), workspaceKeys.list('lab-2')]
    for (const key of [...oldKeys, ...newKeys]) client.setQueryData(key, {})
    const { rerender, unmount } = renderHook(({ labId }) => useLabEvents(labId), {
      initialProps: { labId: 'lab-1' },
      wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
    })
    const notify = () => latestStreamOptions?.onMessage(notificationUpdate({ computeStatus: { computePoolId: 'pool-1', computeEndpointId: null } }))

    try {
      act(() => { void notify() })
      act(() => vi.advanceTimersByTime(250))
      rerender({ labId: 'lab-2' })
      act(() => { void notify() })
      act(() => vi.advanceTimersByTime(250))
      for (const key of [...oldKeys, ...newKeys]) {
        expect(client.getQueryState(key)?.isInvalidated).toBe(false)
      }
      act(() => vi.advanceTimersByTime(250))
      for (const key of oldKeys) expect(client.getQueryState(key)?.isInvalidated).toBe(false)
      for (const key of newKeys) expect(client.getQueryState(key)?.isInvalidated).toBe(true)
    } finally {
      unmount()
      client.clear()
    }
  })

  it('cancels queued compute refreshes when unmounted', () => {
    const client = new QueryClient()
    const invalidate = vi.spyOn(client, 'invalidateQueries')
    const view = render(<QueryClientProvider client={client}><LabEventsHarness /></QueryClientProvider>)
    act(() => {
      void latestStreamOptions?.onMessage(notificationUpdate({ computeStatus: { computePoolId: 'pool-1', computeEndpointId: null } }))
    })
    view.unmount()
    act(() => vi.advanceTimersByTime(500))
    expect(invalidate).not.toHaveBeenCalled()
    client.clear()
  })

  it('invalidates workspace and session attachment consumers from a workspace notification', () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          retry: false,
        },
      },
    })
    queryClient.setQueryData(runKeys.detail('run-1'), { id: 'run-1' })
    queryClient.setQueryData(runKeys.detail('run-2'), { id: 'run-2' })
    const matchingAttachmentKey = sessionKeys.sessionAttachments('lab-1', 'session-1')
    const otherLabAttachmentKey = sessionKeys.sessionAttachments('lab-2', 'session-2')
    queryClient.setQueryData(matchingAttachmentKey, [{ workspace_id: 'workspace-1' }])
    queryClient.setQueryData(otherLabAttachmentKey, [])
    const unrelatedKey = sessionKeys.sessionAttachments('lab-1', 'unrelated')
    queryClient.setQueryData(unrelatedKey, [{ workspace_id: 'workspace-2' }])
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')

    render(
      <QueryClientProvider client={queryClient}>
        <LabEventsHarness />
      </QueryClientProvider>,
    )

    act(() => {
      latestStreamOptions?.onMessage(
        notificationUpdate({ workspaceStatusInvalidated: { labId: 'lab-1', workspaceId: 'workspace-1' } }),
      )
    })

    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: workspaceKeys.list('lab-1'),
    })
    expect(queryClient.getQueryState(matchingAttachmentKey)?.isInvalidated).toBe(true)
    expect(queryClient.getQueryState(otherLabAttachmentKey)?.isInvalidated).toBe(false)
    expect(queryClient.getQueryState(unrelatedKey)?.isInvalidated).toBe(false)
    act(() => vi.advanceTimersByTime(2000))
    expect(queryClient.getQueryState(runKeys.detail('run-1'))?.isInvalidated).toBe(false)
    expect(queryClient.getQueryState(runKeys.detail('run-2'))?.isInvalidated).toBe(false)
  })

  it('invalidates the shared session collection and affected session consumers', async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          retry: false,
        },
      },
    })
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')

    render(
      <QueryClientProvider client={queryClient}>
        <LabEventsHarness />
      </QueryClientProvider>,
    )

    await act(async () => {
      await latestStreamOptions?.onMessage(
        notificationUpdate({ sessionCollectionInvalidated: { labId: 'lab-1', sessionId: 'session-1' } }),
      )
    })

    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.sessions('lab-1'),
    })
    expect(invalidateSpy).toHaveBeenCalledWith(expect.objectContaining({
      predicate: expect.any(Function),
    }))
  })

  it('invalidates a run detail from the direct run status notification', () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          retry: false,
        },
      },
    })
    const snapshot = { id: 'run-1', status: 'succeeded', held_nodes: null }
    queryClient.setQueryData(runKeys.detail('run-1'), snapshot)
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')

    render(
      <QueryClientProvider client={queryClient}>
        <LabEventsHarness />
      </QueryClientProvider>,
    )

    act(() => {
      latestStreamOptions?.onMessage(
        notificationUpdate({ runStatus: { runId: 'run-1' } }),
      )
    })

    expect(queryClient.getQueryData(runKeys.detail('run-1'))).toBe(snapshot)
    act(() => vi.advanceTimersByTime(500))
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: runKeys.detail('run-1'),
      exact: true,
    })
  })

  it('cancels queued Run refreshes when switching labs or unmounting', () => {
    const queryClient = new QueryClient()
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')
    const wrapper = ({ children }: { children: React.ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { rerender, unmount } = renderHook(({ lab }) => useLabEvents(lab), {
      wrapper, initialProps: { lab: 'lab-1' },
    })
    act(() => latestStreamOptions?.onMessage(notificationUpdate({ runStatus: { runId: 'run-1' } })))
    rerender({ lab: 'lab-2' })
    invalidate.mockClear()
    act(() => vi.advanceTimersByTime(500))
    expect(invalidate).not.toHaveBeenCalled()

    act(() => latestStreamOptions?.onMessage(notificationUpdate({ runStatus: { runId: 'run-2' } })))
    unmount()
    invalidate.mockClear()
    act(() => vi.advanceTimersByTime(500))
    expect(invalidate).not.toHaveBeenCalled()
  })

  it('ignores notifications without a variant', () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          retry: false,
        },
      },
    })
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')

    render(
      <QueryClientProvider client={queryClient}>
        <LabEventsHarness />
      </QueryClientProvider>,
    )

    act(() => {
      latestStreamOptions?.onMessage(
        notificationUpdate({}),
      )
    })

    expect(invalidateSpy).not.toHaveBeenCalled()
  })

  it('removes run caches from the direct run deleted notification', () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: {
          retry: false,
        },
      },
    })
    queryClient.setQueryData(runKeys.detail('run-1'), { id: 'run-1' })
    queryClient.setQueryData(['artifacts', 'run-1'], { artifacts: [] })
    queryClient.setQueryData(runKeys.detail('run-2'), { id: 'run-2' })
    queryClient.setQueryData(['artifacts', 'artifact-2'], { id: 'artifact-2' })
    const onRunDeleted = vi.fn()

    render(
      <QueryClientProvider client={queryClient}>
        <LabEventsHarness onRunDeleted={onRunDeleted} />
      </QueryClientProvider>,
    )

    act(() => {
      latestStreamOptions?.onMessage(
        notificationUpdate({ runDeleted: { runId: 'run-1' } }),
      )
    })

    expect(queryClient.getQueryData(runKeys.detail('run-1'))).toBeUndefined()
    expect(queryClient.getQueryData(['artifacts', 'run-1'])).toBeUndefined()
    expect(queryClient.getQueryState(runKeys.detail('run-2'))?.isInvalidated).toBe(true)
    expect(queryClient.getQueryState(['artifacts', 'artifact-2'])?.isInvalidated).toBe(true)
    expect(onRunDeleted).toHaveBeenCalledWith({
      kind: 'deleted',
      runId: 'run-1',
    })
  })
})
