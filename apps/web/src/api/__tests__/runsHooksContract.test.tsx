import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '../client'
import * as grpc from '../grpcWeb'
import { RunService } from '../generated/proto/athena/run/v1/run_service_pb'
import {
  runsInfiniteQueryOptions,
  useBulkDeleteRuns,
  useDeleteRun,
  useKillRun,
  usePauseRun,
  usePreviewRun,
  useResumeRun,
  useRunInspect,
  useRuns,
  useRunsByIds,
  useStartRun,
} from '../hooks/runs'
import { runKeys } from '../queryKeys'
import type { Run, RunSummary } from '@/types'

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

function run(id: string): Run {
  return { id, status: 'created' } as Run
}

function runList(...runs: RunSummary[]) {
  return {
    pages: [{ runs, total: runs.length, has_more: false, next_offset: null }],
    pageParams: [0],
  }
}

describe('Run query contracts', () => {
  afterEach(() => vi.restoreAllMocks())

  it('builds a scoped paginated request and exposes the server continuation', async () => {
    const response = {
      runs: [run('run-1')],
      total: 1,
      has_more: true,
      next_offset: 50,
    }
    const get = vi.spyOn(api, 'get').mockResolvedValue(response)
    const options = runsInfiniteQueryOptions('lab-1', {
      scope: 'session',
      sessionId: 'session-1',
      status: 'running',
      principalUserId: 'user-1',
      pageSize: 25,
    })

    await expect(options.queryFn({ pageParam: 25 })).resolves.toBe(response)

    expect(options.queryKey).toEqual([
      'labs', 'lab-1', 'runs', 'session', 'session-1', 25, 'running', 'user-1',
    ])
    expect(get).toHaveBeenCalledWith('/v1/labs/lab-1/runs', {
      scope: 'session',
      session_id: 'session-1',
      principal_user_id: 'user-1',
      status: 'running',
      limit: 25,
      offset: 25,
    })
    expect(options.getNextPageParam(response)).toBe(50)
    expect(options.getNextPageParam({ ...response, next_offset: null })).toBeUndefined()
    expect(options.enabled).toBe(true)
  })

  it('requires the selected list scope and honors explicit disablement', () => {
    expect(runsInfiniteQueryOptions('').enabled).toBe(false)
    expect(runsInfiniteQueryOptions('lab-1', { enabled: false }).enabled).toBe(false)
    expect(runsInfiniteQueryOptions('lab-1', { scope: 'session' }).enabled).toBe(false)
    expect(runsInfiniteQueryOptions('lab-1', {
      scope: 'session',
      sessionId: 'session-1',
    }).enabled).toBe(true)
    expect(runsInfiniteQueryOptions('lab-1', {
      scope: 'all',
      sessionId: 'ignored',
    }).queryKey).toEqual([
      'labs', 'lab-1', 'runs', 'all', null, 30, undefined, null,
    ])
  })

  it('runs the infinite list hook against the canonical route', async () => {
    const { wrapper } = harness()
    const response = { runs: [], total: 0, has_more: false, next_offset: null }
    const get = vi.spyOn(api, 'get').mockResolvedValue(response)

    const { result } = renderHook(() => useRuns('lab-1'), { wrapper })

    await waitFor(() => expect(result.current.isSuccess).toBe(true))
    expect(get).toHaveBeenCalledWith('/v1/labs/lab-1/runs', {
      scope: 'all',
      session_id: undefined,
      status: undefined,
      limit: 30,
      offset: 0,
    })
  })

  it('loads exact Run identities in batches', async () => {
    const { wrapper } = harness()
    const get = vi.spyOn(api, 'get').mockImplementation(async (path) => (
      run(path.split('/').at(-1) ?? 'missing')
    ))

    const batch = renderHook(() => useRunsByIds(['run-2', 'run-3']), { wrapper })
    await waitFor(() => expect(batch.result.current.every((query) => query.isSuccess)).toBe(true))

    expect(get.mock.calls).toEqual([
      ['/v1/runs/run-2', undefined, { signal: expect.any(AbortSignal) }],
      ['/v1/runs/run-3', undefined, { signal: expect.any(AbortSignal) }],
    ])
  })

  it('loads inspection projections and keeps disabled identities idle', async () => {
    const { wrapper } = harness()
    const get = vi.spyOn(api, 'get')
      .mockResolvedValueOnce({ run_id: 'run-1' })

    const inspect = renderHook(() => useRunInspect('run-1'), { wrapper })
    await waitFor(() => expect(inspect.result.current.isSuccess).toBe(true))

    const disabledInspect = renderHook(() => useRunInspect('', { enabled: true }), { wrapper })

    expect(get.mock.calls).toEqual([
      ['/v1/runs/run-1/inspect'],
    ])
    expect(disabledInspect.result.current.fetchStatus).toBe('idle')
  })

  it('keeps a null preview disabled', async () => {
    const { wrapper } = harness()
    const post = vi.spyOn(api, 'post').mockResolvedValue(run('run-1'))
    const preview = renderHook(() => usePreviewRun(null), { wrapper })

    expect(preview.result.current.fetchStatus).toBe('idle')
    expect(post).not.toHaveBeenCalled()
  })
})

describe('Run mutation and cache contracts', () => {
  afterEach(() => vi.restoreAllMocks())

  it('invalidates the commanded Run using the real lifecycle receipt shape', async () => {
    const { queryClient, wrapper } = harness()
    const listKey = runKeys.list('lab-1')
    queryClient.setQueryData(listKey, runList(run('run-1') as RunSummary))
    for (const id of ['start', 'pause', 'resume']) {
      queryClient.setQueryData(runKeys.detail(`run-${id}`), run(`run-${id}`))
    }
    const post = vi.spyOn(api, 'post').mockImplementation(async (path) => {
      const [, , runId] = path.split('/')
      return { run_id: runId, status: 'running' }
    })

    const start = renderHook(() => useStartRun(), { wrapper })
    const pause = renderHook(() => usePauseRun(), { wrapper })
    const resumeRequest = vi.spyOn(api, 'resumeRun').mockImplementation(async () => ({ ...run('run-resume'), run_id: 'run-resume' }))
    const resume = renderHook(() => useResumeRun(), { wrapper })
    await start.result.current.mutateAsync('run-start')
    await pause.result.current.mutateAsync('run-pause')
    await resume.result.current.mutateAsync({ runId: 'run-resume', reviewId: 'pause-1' })
    expect(resumeRequest).toHaveBeenCalledWith('run-resume', 'pause-1', undefined)

    expect(post.mock.calls).toEqual([
      ['/v1/runs/run-start/start'],
      ['/v1/runs/run-pause/pause'],
    ])
    for (const id of ['start', 'pause', 'resume']) {
      expect(queryClient.getQueryState(runKeys.detail(`run-${id}`))?.isInvalidated).toBe(true)
    }
    expect(queryClient.getQueryState(listKey)?.isInvalidated).toBe(true)
  })

  it('kills through the generated RPC with the caller’s stable intent', async () => {
    const { queryClient, wrapper } = harness()
    queryClient.setQueryData(runKeys.detail('run-1'), run('run-1'))
    const rpc = vi.spyOn(grpc, 'grpcWebUnary')
      .mockRejectedValueOnce(new TypeError('Connection lost'))
      .mockResolvedValueOnce({} as never)
    const kill = renderHook(() => useKillRun(), { wrapper })
    const request = { runId: 'run-1', idempotencyKey: 'kill-intent-1' }

    await expect(kill.result.current.mutateAsync(request)).rejects.toThrow('Connection lost')
    expect(queryClient.getQueryState(runKeys.detail('run-1'))?.isInvalidated).toBe(false)
    await kill.result.current.mutateAsync(request)

    expect(rpc.mock.calls).toEqual([
      [RunService.method.killRun, request],
      [RunService.method.killRun, request],
    ])
    expect(queryClient.getQueryState(runKeys.detail('run-1'))?.isInvalidated).toBe(true)
  })

  it('deletes one Run and clears every Run- and artifact-scoped cache entry', async () => {
    const { queryClient, wrapper } = harness()
    const listKey = runKeys.list('lab-1')
    queryClient.setQueryData(runKeys.detail('run-1'), run('run-1'))
    queryClient.setQueryData(runKeys.inspect('run-1'), { run_id: 'run-1' })
    queryClient.setQueryData(['artifacts', 'run-1'], { artifacts: [] })
    queryClient.setQueryData(runKeys.detail('run-2'), run('run-2'))
    queryClient.setQueryData(listKey, runList(run('run-1') as RunSummary))
    const remove = vi.spyOn(api, 'delete').mockResolvedValue({ deleted: ['run-1'] })
    const mutation = renderHook(() => useDeleteRun(), { wrapper })

    await mutation.result.current.mutateAsync('run-1')

    expect(remove).toHaveBeenCalledWith('/v1/runs/run-1')
    expect(queryClient.getQueryData(runKeys.detail('run-1'))).toBeUndefined()
    expect(queryClient.getQueryData(runKeys.inspect('run-1'))).toBeUndefined()
    expect(queryClient.getQueryData(['artifacts', 'run-1'])).toBeUndefined()
    expect(queryClient.getQueryData(runKeys.detail('run-2'))).toBeDefined()
    expect(queryClient.getQueryState(runKeys.detail('run-2'))?.isInvalidated).toBe(true)
    expect(queryClient.getQueryState(listKey)?.isInvalidated).toBe(true)
  })

  it('bulk deletes exact identities and refreshes surviving dependent caches', async () => {
    const { queryClient, wrapper } = harness()
    for (const id of ['run-1', 'run-2', 'run-3']) {
      queryClient.setQueryData(runKeys.detail(id), run(id))
      queryClient.setQueryData(['artifacts', id], { artifacts: [] })
    }
    const post = vi.spyOn(api, 'post').mockResolvedValue({ deleted: ['run-1', 'run-2'] })
    const mutation = renderHook(() => useBulkDeleteRuns(), { wrapper })

    await mutation.result.current.mutateAsync(['run-1', 'run-2'])

    expect(post).toHaveBeenCalledWith('/runs/bulk-delete', {
      run_ids: ['run-1', 'run-2'],
    })
    expect(queryClient.getQueryData(runKeys.detail('run-1'))).toBeUndefined()
    expect(queryClient.getQueryData(['artifacts', 'run-2'])).toBeUndefined()
    expect(queryClient.getQueryData(runKeys.detail('run-3'))).toBeDefined()
    expect(queryClient.getQueryData(['artifacts', 'run-3'])).toBeDefined()
    expect(queryClient.getQueryState(runKeys.detail('run-3'))?.isInvalidated).toBe(true)
    expect(queryClient.getQueryState(['artifacts', 'run-3'])?.isInvalidated).toBe(true)
  })

  it('preserves caches when a destructive request fails', async () => {
    const { queryClient, wrapper } = harness()
    const detailKey = runKeys.detail('run-1')
    const listKey = runKeys.list('lab-1')
    queryClient.setQueryData(detailKey, run('run-1'))
    queryClient.setQueryData(listKey, runList(run('run-1') as RunSummary))
    vi.spyOn(api, 'delete').mockRejectedValue(new Error('conflict'))
    const mutation = renderHook(() => useDeleteRun(), { wrapper })

    await expect(mutation.result.current.mutateAsync('run-1')).rejects.toThrow('conflict')

    expect(queryClient.getQueryData(detailKey)).toBeDefined()
    expect(queryClient.getQueryState(listKey)?.isInvalidated).toBe(false)
  })
})
