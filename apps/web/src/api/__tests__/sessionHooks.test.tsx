import { sessionWire } from '@/test/sessionContracts'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '../client'
import {
  useAppendSessionAttachments,
  useCreateSession,
  useDeleteSession,
  useDeleteSessionAttachment,
  useSession,
  useSessionDeletePreview,
  useSessions,
} from '../hooks/sessions'
import { sessionKeys } from '../sessionKeys'
import type { SessionSummary } from '@/types'

function session(id: string, title = id): SessionSummary {
  return {
    id,
    title,
    created_by_user_id: 'user-1',
    status: 'idle',
    authoring_compute_pool_id: null,
    authoring_pool_version: 0,
    pending_directive_count: 0,
    open_transcript_id: null,
    active_runtime: null,
    created_at: '2026-08-25T12:00:00.000000Z',
    last_activity: '2026-08-25T12:00:00.000000Z',
  }
}

function harness() {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  })
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  )
  return { queryClient, wrapper }
}

describe('session hooks', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('loads session collections, exact sessions, and delete previews only when scoped', async () => {
    const { wrapper } = harness()
    const get = vi.spyOn(api, 'get')
      .mockResolvedValueOnce(([session('session-1')]).map(sessionWire))
      .mockResolvedValueOnce(sessionWire(session('session-1')))
      .mockResolvedValueOnce({ can_delete: true })

    const sessions = renderHook(() => useSessions('lab-1'), { wrapper })
    await waitFor(() => expect(sessions.result.current.isSuccess).toBe(true))
    const exact = renderHook(() => useSession('lab-1', 'session-1'), { wrapper })
    await waitFor(() => expect(exact.result.current.isSuccess).toBe(true))
    const preview = renderHook(
      () => useSessionDeletePreview('lab-1', 'session-1'),
      { wrapper },
    )
    await waitFor(() => expect(preview.result.current.isSuccess).toBe(true))

    expect(get.mock.calls).toEqual([
      ['/v1/labs/lab-1/sessions'],
      ['/v1/labs/lab-1/sessions/session-1'],
      ['/labs/lab-1/sessions/session-1/delete-preview'],
    ])

    renderHook(() => useSessions(''), { wrapper })
    renderHook(() => useSession('lab-1', null), { wrapper })
    renderHook(
      () => useSessionDeletePreview('lab-1', 'session-1', { enabled: false }),
      { wrapper },
    )
    await Promise.resolve()
    expect(get).toHaveBeenCalledTimes(3)
  })

  it('lets the ordinary read policy retry a transient delete-preview failure', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: 1, retryDelay: 0 } },
    })
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const get = vi.spyOn(api, 'get')
      .mockRejectedValueOnce(new TypeError('temporary transport failure'))
      .mockResolvedValueOnce({ can_delete: true })

    const preview = renderHook(
      () => useSessionDeletePreview('lab-1', 'session-1'),
      { wrapper },
    )

    await waitFor(() => expect(preview.result.current.isSuccess).toBe(true))
    expect(get).toHaveBeenCalledTimes(2)
  })

  it('creates sessions with canonical repository payloads and reconciles cached identity', async () => {
    const { queryClient, wrapper } = harness()
    const post = vi.spyOn(api, 'post')
      .mockResolvedValueOnce(sessionWire(session('session-2', 'Created')))
      .mockResolvedValueOnce(sessionWire(session('session-2', 'Updated')))
    queryClient.setQueryData(sessionKeys.sessions('lab-1'), [session('session-1')])
    const { result } = renderHook(() => useCreateSession(), { wrapper })
    const input = {
      labId: 'lab-1',
      idempotencyKey: 'operation-1',
      repos: [{
        canonicalRef: 'github.com/acme/repo',
        branchName: 'main',
      }],
    }

    await result.current.mutateAsync(input)
    expect(post).toHaveBeenNthCalledWith(1, '/labs/lab-1/sessions', {
      idempotency_key: 'operation-1',
      title: null,
      repos: [{
        canonical_ref: 'github.com/acme/repo',
        branch_name: 'main',
      }],
    })
    expect(queryClient.getQueryData<SessionSummary[]>(sessionKeys.sessions('lab-1')))
      .toEqual([session('session-1'), session('session-2', 'Created')])

    await result.current.mutateAsync({ ...input, title: 'Updated' })
    expect(queryClient.getQueryData<SessionSummary[]>(sessionKeys.sessions('lab-1')))
      .toEqual([session('session-1'), session('session-2', 'Updated')])
  })

  it('updates attachments through their exact routes', async () => {
    const { queryClient, wrapper } = harness()
    queryClient.setQueryData(sessionKeys.sessions('lab-1'), [session('session-1')])
    const updated = {
      ...session('session-1'),
      authoring_compute_pool_id: 'pool-1',
      authoring_pool_version: 2,
    }
    const post = vi.spyOn(api, 'post').mockResolvedValue(sessionWire(updated))
    const deleteJson = vi.spyOn(api, 'deleteJson').mockResolvedValue({
      attachment_id: 'attachment-1',
      deleted: true,
      idempotent_replay: false,
    })

    const append = renderHook(() => useAppendSessionAttachments(), { wrapper })
    await append.result.current.mutateAsync({
      labId: 'lab-1',
      sessionId: 'session-1',
      idempotencyKey: 'append-1',
      repos: [{ canonicalRef: 'github.com/acme/repo', branchName: 'topic' }],
    })
    expect(post).toHaveBeenCalledWith(
      '/labs/lab-1/sessions/session-1/attachments',
      {
        idempotency_key: 'append-1',
        repos: [{
          canonical_ref: 'github.com/acme/repo',
          branch_name: 'topic',
        }],
      },
    )

    const remove = renderHook(() => useDeleteSessionAttachment(), { wrapper })
    await remove.result.current.mutateAsync({
      labId: 'lab-1',
      sessionId: 'session-1',
      attachmentId: 'attachment-1',
      operationId: 'remove-1',
    })
    expect(deleteJson).toHaveBeenCalledWith(
      '/labs/lab-1/sessions/session-1/attachments/attachment-1',
      { operation_id: 'remove-1' },
    )
  })

  it('deletes a session and evicts its exact cached surfaces', async () => {
    const { queryClient, wrapper } = harness()
    const deleteJson = vi.spyOn(api, 'deleteJson').mockResolvedValue({
      session_id: 'session-1',
      deleted: true,
      idempotent_replay: false,
    })
    queryClient.setQueryData(sessionKeys.sessions('lab-1'), [
      session('session-1'),
      session('session-2'),
    ])
    queryClient.setQueryData(sessionKeys.session('lab-1', 'session-1'), session('session-1'))
    queryClient.setQueryData(
      sessionKeys.deletePreview('lab-1', 'session-1'),
      { can_delete: true },
    )
    const { result } = renderHook(() => useDeleteSession(), { wrapper })

    await result.current.mutateAsync({
      labId: 'lab-1',
      sessionId: 'session-1',
      operationId: 'delete-1',
    })

    expect(deleteJson).toHaveBeenCalledWith('/labs/lab-1/sessions/session-1', {
      operation_id: 'delete-1',
    })
    expect(queryClient.getQueryData<SessionSummary[]>(sessionKeys.sessions('lab-1')))
      .toEqual([session('session-2')])
    expect(queryClient.getQueryData(sessionKeys.session('lab-1', 'session-1')))
      .toBeUndefined()
    expect(queryClient.getQueryData(sessionKeys.deletePreview('lab-1', 'session-1')))
      .toBeUndefined()
  })
})
