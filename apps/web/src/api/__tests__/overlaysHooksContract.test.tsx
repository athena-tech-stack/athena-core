import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { RunEventHistoryBridgeProvider } from '@/context/RunEventHistoryBridgeContext'
import { api } from '../client'
import {
  acquireArtifactDownload,
  useArtifact,
  useArtifactExplorer,
  useArtifactLineage,
  useArtifacts,
  useCreateOverlayInspector,
  useDeleteOverlayInspector,
  useEvents,
  useLatestProgress,
  useLiveEvents,
  useOverlayInspectors,
} from '../hooks/overlays'

function makeHarness(readyRunIds?: ReadonlySet<string>) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  })
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={queryClient}>
      {readyRunIds === undefined
        ? children
        : (
          <RunEventHistoryBridgeProvider readyRunIds={readyRunIds}>
            {children}
          </RunEventHistoryBridgeProvider>
        )}
    </QueryClientProvider>
  )
  return { queryClient, wrapper }
}

describe('overlay and artifact hook contracts', () => {
  afterEach(() => {
    localStorage.clear()
    vi.restoreAllMocks()
  })

  it('waits for the live bridge before querying durable event history', () => {
    const { wrapper } = makeHarness(new Set())
    const { result } = renderHook(
      () => useEvents('run-1', { eventType: 'metric', nodeId: 'train', pageSize: 25 }),
      { wrapper },
    )

    expect(result.current.fetchStatus).toBe('idle')
    expect(result.current.data).toBeUndefined()
  })

  it('keeps live events local and scopes latest progress to one run', async () => {
    const get = vi.spyOn(api, 'get').mockResolvedValue({ progress: {} })
    const { wrapper } = makeHarness()
    const disabledLive = renderHook(() => useLiveEvents(''), { wrapper })
    const disabledProgress = renderHook(() => useLatestProgress(''), { wrapper })
    expect(disabledLive.result.current.fetchStatus).toBe('idle')
    expect(disabledProgress.result.current.fetchStatus).toBe('idle')
    disabledLive.unmount()
    disabledProgress.unmount()

    const live = renderHook(() => useLiveEvents('run-1'), { wrapper })
    await waitFor(() => expect(live.result.current.data).toEqual([]))
    const progress = renderHook(() => useLatestProgress('run-1'), { wrapper })
    await waitFor(() => expect(progress.result.current.data).toEqual({ progress: {} }))

    expect(get).toHaveBeenCalledOnce()
    expect(get).toHaveBeenCalledWith('/v1/events/progress/latest', { run_id: 'run-1' })
  })

  it('loads artifact list, detail, and lineage through their canonical scopes', async () => {
    const get = vi.spyOn(api, 'get').mockImplementation((path) => {
      if (path === '/v1/artifacts') {
        return Promise.resolve({ artifacts: [{ id: 'artifact-1' }], total: 1, has_more: false })
      }
      if (path === '/v1/artifacts/artifact-1/lineage') {
        return Promise.resolve({
          artifact_id: 'artifact-1',
          artifact_name: 'artifact',
          inputs: [],
          outputs: [],
        })
      }
      return Promise.resolve({ id: 'artifact-1' })
    })
    const { wrapper } = makeHarness()
    const disabled = renderHook(() => useArtifacts('run-1', ''), { wrapper })
    expect(disabled.result.current.fetchStatus).toBe('idle')
    disabled.unmount()

    const list = renderHook(() => useArtifacts('run-1', 'lab-1'), { wrapper })
    const detail = renderHook(() => useArtifact('artifact-1'), { wrapper })
    const lineage = renderHook(() => useArtifactLineage('artifact-1'), { wrapper })
    await waitFor(() => expect(list.result.current.data?.total).toBe(1))
    await waitFor(() => expect(detail.result.current.data).toEqual({ id: 'artifact-1' }))
    await waitFor(() => expect(lineage.result.current.data).toEqual({
      artifact_id: 'artifact-1',
      artifact_name: 'artifact',
      inputs: [],
      outputs: [],
    }))

    expect(get).toHaveBeenCalledWith('/v1/artifacts', { run_id: 'run-1', lab_id: 'lab-1' })
    expect(get).toHaveBeenCalledWith('/v1/artifacts/artifact-1')
    expect(get).toHaveBeenCalledWith('/v1/artifacts/artifact-1/lineage')
  })

  it('paginates artifact exploration by the number of rows received', async () => {
    const get = vi.spyOn(api, 'get')
      .mockResolvedValueOnce({
        artifacts: [{ id: 'artifact-1' }, { id: 'artifact-2' }],
        total: 3,
        has_more: true,
      })
      .mockResolvedValueOnce({
        artifacts: [{ id: 'artifact-3' }],
        total: 3,
        has_more: false,
      })
    const { wrapper } = makeHarness()
    const { result } = renderHook(() => useArtifactExplorer('run-1', 'lab-1'), { wrapper })

    await waitFor(() => expect(result.current.hasNextPage).toBe(true))
    await act(async () => {
      await result.current.fetchNextPage()
    })

    expect(get).toHaveBeenNthCalledWith(1, '/v1/artifacts', {
      run_id: 'run-1',
      lab_id: 'lab-1',
      limit: 100,
      offset: 0,
    })
    expect(get).toHaveBeenNthCalledWith(2, '/v1/artifacts', {
      run_id: 'run-1',
      lab_id: 'lab-1',
      limit: 100,
      offset: 2,
    })
    await waitFor(() => {
      expect(result.current.data?.pages.map((page) => page.offset)).toEqual([0, 2])
      expect(result.current.hasNextPage).toBe(false)
    })
  })

  it('acquires an artifact download descriptor instead of fetching bytes inline', async () => {
    const descriptor = { kind: 'signed_url', url: 'https://example.test/artifact' }
    const get = vi.spyOn(api, 'get').mockResolvedValue(descriptor)

    await expect(acquireArtifactDownload('artifact-1')).resolves.toBe(descriptor)
    expect(get).toHaveBeenCalledWith('/artifacts/artifact-1/data', { download: true })
  })

  it('preserves successful inspectors while projecting a collection error', async () => {
    const failure = new Error('attachment unavailable')
    vi.spyOn(api, 'get').mockImplementation((path) => (
      path.includes('attachment-1')
        ? Promise.resolve({ inspectors: [{ id: 'overlay-1' }], total: 1 })
        : Promise.reject(failure)
    ))
    const { wrapper } = makeHarness()
    const { result } = renderHook(
      () => useOverlayInspectors({
        kind: 'attachment_collection',
        labId: 'lab-1',
        attachmentIds: ['attachment-1', 'attachment-2'],
      }),
      { wrapper },
    )

    await waitFor(() => expect(result.current.isError).toBe(true))
    expect(result.current.data).toEqual({ inspectors: [{ id: 'overlay-1' }], total: 1 })
    expect(result.current.error).toBe(failure)
    expect(result.current.isLoading).toBe(false)
  })

  it('invalidates inspector discovery and clears only deleted inspector state', async () => {
    vi.spyOn(api, 'post').mockResolvedValue({ id: 'overlay-2' })
    vi.spyOn(api, 'delete').mockResolvedValue(undefined)
    const removeItem = vi.spyOn(Storage.prototype, 'removeItem')
    const { queryClient, wrapper } = makeHarness()
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')
    const create = renderHook(() => useCreateOverlayInspector(), { wrapper })
    const remove = renderHook(() => useDeleteOverlayInspector(), { wrapper })
    const target = { kind: 'attachment' as const, labId: 'lab-1', attachmentId: 'attachment-1' }

    await act(async () => {
      await create.result.current.mutateAsync({
        target,
        data: { package_name: 'gallery', display_name: 'Gallery', inputs: { columns: 3 } },
      })
      await remove.result.current.mutateAsync({
        target,
        inspectorId: 'overlay-2',
        overlayItemId: 'runtime:overlay-2',
      })
    })

    expect(api.post).toHaveBeenCalledWith(
      '/labs/lab-1/attachments/attachment-1/inspectors',
      { package_name: 'gallery', display_name: 'Gallery', inputs: { columns: 3 } },
    )
    expect(api.delete).toHaveBeenCalledWith(
      '/labs/lab-1/attachments/attachment-1/inspectors/overlay-2',
    )
    expect(invalidate).toHaveBeenCalledTimes(2)
    expect(invalidate).toHaveBeenCalledWith({
      queryKey: ['labs', 'lab-1', 'overlay-surfaces', 'attachment', 'attachment-1', 'inspectors'],
    })
    expect(removeItem).toHaveBeenCalledWith('athena:inspector-state:lab-1:runtime:overlay-2')
  })

  it('preserves cache and local state when inspector deletion fails', async () => {
    const failure = new Error('delete rejected')
    vi.spyOn(api, 'delete').mockRejectedValue(failure)
    const removeItem = vi.spyOn(Storage.prototype, 'removeItem')
    const { queryClient, wrapper } = makeHarness()
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')
    const { result } = renderHook(() => useDeleteOverlayInspector(), { wrapper })

    await expect(result.current.mutateAsync({
      target: { kind: 'attachment', labId: 'lab-1', attachmentId: 'attachment-1' },
      inspectorId: 'overlay-1',
      overlayItemId: 'runtime:overlay-1',
    })).rejects.toBe(failure)
    expect(invalidate).not.toHaveBeenCalled()
    expect(removeItem).not.toHaveBeenCalled()
  })
})
