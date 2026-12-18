import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query'
import { renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '../client'
import {
  usePrepareAndStartRun,
  useRunNodeSessions,
} from '../hooks/runs'
import { DEFAULT_RUN_PROFILE_SELECTION } from '../runRequests'
import { runKeys } from '../queryKeys'
import { runQueryOptions } from '../hooks/runs'
import type { Run } from '@/types'

const request = {
  idempotency_key: '11111111-1111-4111-8111-111111111111',
  lab_id: 'lab-1',
  launch_transcript_id: 'transcript-1',
  workflow: {
    source_id: 'attachment:attachment-1',
    workflow_key: 'workflows/demo.py:run',
  },
  run_profile: DEFAULT_RUN_PROFILE_SELECTION,
}

describe('run launch hooks', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('forwards private launch provenance when preparing a run', async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    })
    const post = vi.spyOn(api, 'post').mockResolvedValue({ id: 'run-1' })
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const prepare = renderHook(() => usePrepareAndStartRun(), { wrapper })

    await prepare.result.current.mutateAsync(request)

    expect(post).toHaveBeenNthCalledWith(
      1,
      '/v1/labs/lab-1/runs/prepare-and-start',
      expect.objectContaining({
        idempotency_key: request.idempotency_key,
        launch_transcript_id: 'transcript-1',
      }),
    )
    expect(post.mock.calls[0]?.[1]).not.toHaveProperty('lab_id')
    expect(post.mock.calls[0]?.[1]).not.toHaveProperty('run_profile')
    expect(post.mock.calls[0]?.[1]).not.toHaveProperty('upload_code_bundle')
    await prepare.result.current.mutateAsync({ ...request, upload_code_bundle: true })
    expect(post.mock.calls[1]?.[1]).toHaveProperty('upload_code_bundle', true)
    expect(queryClient.getQueryData(runKeys.detail('run-1'))).toBeUndefined()

    const detail = { id: 'run-1', graph: null, attempts: [] } as unknown as Run
    const get = vi.spyOn(api, 'get').mockResolvedValue(detail)
    const selectedRun = renderHook(() => useQuery(runQueryOptions('run-1')), { wrapper })
    await waitFor(() => expect(selectedRun.result.current.data).toEqual(detail))
    expect(get).toHaveBeenCalledWith('/v1/runs/run-1', undefined, { signal: expect.any(AbortSignal) })
  })

  it('reads exact node sessions', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const get = vi.spyOn(api, 'get')
      .mockResolvedValueOnce({ sessions: [] })
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const nodeSessions = renderHook(
      () => useRunNodeSessions('run-1', 'node-1'),
      { wrapper },
    )
    await waitFor(() => expect(nodeSessions.result.current.isSuccess).toBe(true))
    expect(get).toHaveBeenNthCalledWith(
      1,
      '/runs/run-1/node-sessions',
      { node_id: 'node-1' },
    )
  })
})
