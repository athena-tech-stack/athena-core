import { QueryClient, QueryObserver, type InfiniteData } from '@tanstack/react-query'
import { describe, expect, it, vi } from 'vitest'

import {
  createRunStatusInvalidator,
  invalidateRunListQueries,
  invalidateRunPreviewQueries,
  invalidateRunQueries,
  reconcileDeletedRunCaches,
  reconcileRunSnapshotQueries,
} from '@/api/runCache'
import { artifactKeys, inspectorSessionKeys, runKeys } from '@/api/queryKeys'
import type { Run, RunInspect, RunSummary } from '@/types'

it('coalesces Run status bursts while preserving terminal progress refreshes', () => {
  vi.useFakeTimers()
  try {
    const client = new QueryClient()
    const invalidate = vi.spyOn(client, 'invalidateQueries')
    const refresh = createRunStatusInvalidator(client)
    for (let i = 0; i < 100; i++) refresh.schedule('run-1', i === 1)
    refresh.schedule('run-2')
    expect(vi.getTimerCount()).toBe(1)
    vi.advanceTimersByTime(500)
    expect(invalidate.mock.calls.filter(([filter]) => filter?.queryKey?.join('/') === 'runs/run-1')).toHaveLength(1)
    expect(invalidate).toHaveBeenCalledWith({ queryKey: runKeys.latestProgress('run-1') })
    expect(invalidate).not.toHaveBeenCalledWith({ queryKey: runKeys.latestProgress('run-2') })
    invalidate.mockClear()
    refresh.schedule('run-1')
    refresh.cancel()
    vi.advanceTimersByTime(500)
    expect(invalidate).not.toHaveBeenCalled()
  } finally {
    vi.useRealTimers()
  }
})

interface RunListPage {
  runs: RunSummary[]
  total: number
  has_more: boolean
  next_offset: number | null
}

function run(id: string, status = 'created'): Run {
  return { id, status } as Run
}

function summary(id: string, status = 'created'): RunSummary {
  return { id, status } as RunSummary
}

function listData(...pages: RunSummary[][]): InfiniteData<RunListPage, number> {
  return {
    pages: pages.map((runs) => ({
      runs,
      total: runs.length,
      has_more: false,
      next_offset: null,
    })),
    pageParams: pages.map((_, index) => index),
  }
}

function queryClient() {
  return new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
}

describe('run cache invalidation scopes', () => {
  it.each(['mutation', 'deletion'] as const)('refreshes only affected inspector contexts after a Run %s', (change) => {
    const client = queryClient()
    const affected = inspectorSessionKeys.session(1, 'binding', 'attachment', 'inspector', ['run-1', 'run-2'])
    const unrelated = inspectorSessionKeys.session(1, 'binding', 'attachment', 'inspector', ['run-3'])
    client.setQueryData(affected, { runs: [] })
    client.setQueryData(unrelated, { runs: [] })

    if (change === 'mutation') invalidateRunQueries(client, 'run-1')
    else reconcileDeletedRunCaches(client, ['run-1'])

    expect(client.getQueryState(affected)?.isInvalidated).toBe(true)
    expect(client.getQueryState(unrelated)?.isInvalidated).toBe(false)
    client.clear()
  })

  it('refreshes inspector context without holding event handoff on its response', async () => {
    const client = queryClient()
    const key = inspectorSessionKeys.session(1, 'binding', 'attachment', 'inspector', ['run-1'])
    client.setQueryData(key, { runs: [summary('run-1')] })
    let signal: AbortSignal | undefined
    const observer = new QueryObserver(client, {
      queryKey: key,
      staleTime: Infinity,
      queryFn: context => {
        signal = context.signal
        return new Promise<never>(() => {})
      },
    })
    const unsubscribe = observer.subscribe(() => {})
    try {
      await reconcileRunSnapshotQueries(client, ['run-1'])
      expect(signal).toBeDefined()
      expect(client.getQueryState(key)?.fetchStatus).toBe('fetching')
      expect(client.getQueryData(key)).toEqual({ runs: [summary('run-1')] })
    } finally {
      unsubscribe()
      client.clear()
    }
    expect(signal?.aborted).toBe(true)
  })

  it('refreshes watched Run snapshots and artifact collections after the watch checkpoint', async () => {
    const client = queryClient()
    const detailKey = runKeys.detail('run-1')
    const inspectKey = runKeys.inspect('run-1')
    const listKey = runKeys.list('lab-1')
    const artifactsKey = artifactKeys.list('run-1', 'lab-1')
    const unrelatedDetailKey = runKeys.detail('run-2')
    const unrelatedInspectKey = runKeys.inspect('run-2')
    const unrelatedArtifactsKey = artifactKeys.list('run-2', 'lab-1')

    client.setQueryData(detailKey, run('run-1', 'running'))
    client.setQueryData(inspectKey, run('run-1', 'running') as RunInspect)
    client.setQueryData(listKey, listData([summary('run-1', 'running')]))
    client.setQueryData(artifactsKey, { artifacts: [], total: 0, has_more: false })
    client.setQueryData(unrelatedDetailKey, run('run-2', 'running'))
    client.setQueryData(unrelatedInspectKey, run('run-2', 'running') as RunInspect)
    client.setQueryData(unrelatedArtifactsKey, { artifacts: [], total: 0, has_more: false })

    const detailObserver = new QueryObserver(client, {
      queryKey: detailKey,
      queryFn: async () => run('run-1', 'succeeded'),
      staleTime: Infinity,
    })
    const inspectObserver = new QueryObserver(client, {
      queryKey: inspectKey,
      queryFn: async () => run('run-1', 'succeeded') as RunInspect,
      staleTime: Infinity,
    })
    const listObserver = new QueryObserver(client, {
      queryKey: listKey,
      queryFn: async () => listData([summary('run-1', 'succeeded')]),
      staleTime: Infinity,
    })
    const artifactsObserver = new QueryObserver(client, {
      queryKey: artifactsKey,
      queryFn: async () => ({
        artifacts: [{ id: 'artifact-1' }],
        total: 1,
        has_more: false,
      }),
      staleTime: Infinity,
    })
    const unsubscribe = [
      detailObserver.subscribe(() => {}),
      inspectObserver.subscribe(() => {}),
      listObserver.subscribe(() => {}),
      artifactsObserver.subscribe(() => {}),
    ]

    await reconcileRunSnapshotQueries(client, ['run-1'])

    expect(client.getQueryData<Run>(detailKey)?.status).toBe('succeeded')
    expect(client.getQueryData<RunInspect>(inspectKey)?.status).toBe('succeeded')
    expect(client.getQueryData<InfiniteData<RunListPage>>(listKey)?.pages[0].runs[0].status)
      .toBe('succeeded')
    expect(client.getQueryData<{ artifacts: Array<{ id: string }> }>(artifactsKey)?.artifacts)
      .toEqual([{ id: 'artifact-1' }])
    expect(client.getQueryState(unrelatedDetailKey)?.isInvalidated).toBe(false)
    expect(client.getQueryState(unrelatedInspectKey)?.isInvalidated).toBe(false)
    expect(client.getQueryState(unrelatedArtifactsKey)?.isInvalidated).toBe(false)

    unsubscribe.forEach((stop) => stop())
  })

  it('invalidates Run lists only within the requested lab', () => {
    const client = queryClient()
    const labOne = runKeys.list('lab-1')
    const labTwo = runKeys.list('lab-2')
    client.setQueryData(labOne, listData([summary('run-1')]))
    client.setQueryData(labTwo, listData([summary('run-2')]))

    invalidateRunListQueries(client, 'lab-1')

    expect(client.getQueryState(labOne)?.isInvalidated).toBe(true)
    expect(client.getQueryState(labTwo)?.isInvalidated).toBe(false)
  })

  it('invalidates only previews belonging to the selected lab', () => {
    const client = queryClient()
    const labOne = runKeys.preview({ lab_id: 'lab-1' } as never)
    const labTwo = runKeys.preview({ lab_id: 'lab-2' } as never)
    const noLab = runKeys.preview({ workflow: 'train' } as never)
    client.setQueryData(labOne, { nodes: [] })
    client.setQueryData(labTwo, { nodes: [] })
    client.setQueryData(noLab, { nodes: [] })

    invalidateRunPreviewQueries(client, 'lab-1')

    expect(client.getQueryState(labOne)?.isInvalidated).toBe(true)
    expect(client.getQueryState(labTwo)?.isInvalidated).toBe(false)
    expect(client.getQueryState(noLab)?.isInvalidated).toBe(false)
  })

  it('invalidates one Run detail together with every Run list', () => {
    const client = queryClient()
    const targetDetail = runKeys.detail('run-1')
    const otherDetail = runKeys.detail('run-2')
    const labOne = runKeys.list('lab-1')
    const labTwo = runKeys.list('lab-2')
    client.setQueryData(targetDetail, run('run-1'))
    client.setQueryData(otherDetail, run('run-2'))
    client.setQueryData(labOne, listData([summary('run-1')]))
    client.setQueryData(labTwo, listData([summary('run-2')]))

    invalidateRunQueries(client, 'run-1')

    expect(client.getQueryState(targetDetail)?.isInvalidated).toBe(true)
    expect(client.getQueryState(otherDetail)?.isInvalidated).toBe(false)
    expect(client.getQueryState(labOne)?.isInvalidated).toBe(true)
    expect(client.getQueryState(labTwo)?.isInvalidated).toBe(true)
  })

  it('removes deleted Run caches and refreshes surviving provenance and lineage', () => {
    const client = queryClient()
    const deletedDetail = runKeys.detail('run-1')
    const survivingDetail = runKeys.detail('run-2')
    const survivingInspect = runKeys.inspect('run-2')
    const deletedArtifacts = ['artifacts', 'run-1'] as const
    const survivingArtifact = ['artifacts', 'artifact-2'] as const
    client.setQueryData(deletedDetail, run('run-1'))
    client.setQueryData(survivingDetail, run('run-2'))
    client.setQueryData(survivingInspect, { run_id: 'run-2' })
    client.setQueryData(deletedArtifacts, { artifacts: [] })
    client.setQueryData(survivingArtifact, { id: 'artifact-2' })

    reconcileDeletedRunCaches(client, ['run-1'])

    expect(client.getQueryData(deletedDetail)).toBeUndefined()
    expect(client.getQueryData(deletedArtifacts)).toBeUndefined()
    expect(client.getQueryState(survivingDetail)?.isInvalidated).toBe(true)
    expect(client.getQueryState(survivingInspect)?.isInvalidated).toBe(true)
    expect(client.getQueryState(survivingArtifact)?.isInvalidated).toBe(true)
  })
})
