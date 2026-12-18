import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '../client'
import {
  useCreateOverlayInspector,
  useDeleteOverlayInspector,
  useOverlayInspectors,
} from '../hooks'

const WORKSPACE_ID = '11111111-1111-1111-1111-111111111111'

function createWrapper() {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  })
  return ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  )
}

describe('overlay surface hooks', () => {
  vi.stubGlobal('localStorage', {
    getItem: vi.fn(() => null),
    setItem: vi.fn(),
    removeItem: vi.fn(),
    clear: vi.fn(),
  })

  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('loads attachment overlay inspectors through the canonical attachment route', async () => {
    const getSpy = vi.spyOn(api, 'get').mockResolvedValue({ inspectors: [], total: 0 })

    renderHook(
      () => useOverlayInspectors({ kind: 'attachment', labId: 'lab-1', attachmentId: 'attachment-1' }),
      { wrapper: createWrapper() },
    )

    await waitFor(() => {
      expect(getSpy).toHaveBeenCalledWith(
        '/labs/lab-1/attachments/attachment-1/inspectors',
      )
    })
  })

  it('loads and merges attachment overlay inspectors across multiple attachment surfaces', async () => {
    const getSpy = vi.spyOn(api, 'get')
      .mockResolvedValueOnce({
        inspectors: [
          {
            id: 'overlay-1',
            package_name: 'metrics',
            source_id: 'attachment:attachment-1',
            source_kind: 'attachment',
            workspace_id: WORKSPACE_ID,
            attachment_id: 'attachment-1',
            inputs: {},
            display_name: 'Metrics',
            created_at: '2026-06-19T00:00:00Z',
            updated_at: null,
          },
        ],
        total: 1,
      })
      .mockResolvedValueOnce({
        inspectors: [
          {
            id: 'overlay-2',
            package_name: 'gallery',
            source_id: 'attachment:attachment-2',
            source_kind: 'attachment',
            workspace_id: '22222222-2222-2222-2222-222222222222',
            attachment_id: 'attachment-2',
            inputs: {},
            display_name: 'Gallery',
            created_at: '2026-06-19T00:01:00Z',
            updated_at: null,
          },
        ],
        total: 1,
      })

    const { result } = renderHook(
      () => useOverlayInspectors({
        kind: 'attachment_collection',
        labId: 'lab-1',
        attachmentIds: ['attachment-1', 'attachment-2'],
      }),
      { wrapper: createWrapper() },
    )

    await waitFor(() => {
      expect(getSpy).toHaveBeenCalledTimes(2)
    })
    expect(getSpy).toHaveBeenNthCalledWith(
      1,
      '/labs/lab-1/attachments/attachment-1/inspectors',
    )
    expect(getSpy).toHaveBeenNthCalledWith(
      2,
      '/labs/lab-1/attachments/attachment-2/inspectors',
    )
    await waitFor(() => {
      expect(result.current.data).toEqual({
        inspectors: [
          expect.objectContaining({ id: 'overlay-1' }),
          expect.objectContaining({ id: 'overlay-2' }),
        ],
        total: 2,
      })
    })
  })

  it('creates attachment overlay inspectors through the canonical attachment route', async () => {
    const postSpy = vi.spyOn(api, 'post').mockResolvedValue({
      id: 'overlay-1',
      package_name: 'gallery',
      source_id: 'attachment:attachment-1',
      source_kind: 'attachment',
      workspace_id: WORKSPACE_ID,
      attachment_id: 'attachment-1',
      inputs: {},
      display_name: 'Gallery',
      created_at: '2026-06-19T00:00:00Z',
      updated_at: null,
    })

    const { result } = renderHook(() => useCreateOverlayInspector(), {
      wrapper: createWrapper(),
    })

    await result.current.mutateAsync({
      target: { kind: 'attachment', labId: 'lab-1', attachmentId: 'attachment-1' },
      data: {
        package_name: 'gallery',
        display_name: 'Gallery',
        inputs: {},
      },
    })

    expect(postSpy).toHaveBeenCalledWith(
      '/labs/lab-1/attachments/attachment-1/inspectors',
      {
        package_name: 'gallery',
        display_name: 'Gallery',
        inputs: {},
      },
    )
  })

  it('deletes attachment overlay inspectors through the canonical overlay-surface route', async () => {
    const deleteSpy = vi.spyOn(api, 'delete').mockResolvedValue(undefined)

    const { result } = renderHook(() => useDeleteOverlayInspector(), {
      wrapper: createWrapper(),
    })

    await result.current.mutateAsync({
      target: { kind: 'attachment', labId: 'lab-1', attachmentId: 'attachment-1' },
      inspectorId: 'overlay-1',
      overlayItemId: 'runtime:overlay-1',
    })

    expect(deleteSpy).toHaveBeenCalledWith(
      '/labs/lab-1/attachments/attachment-1/inspectors/overlay-1',
    )
  })
})
