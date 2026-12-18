import { sessionWire } from '@/test/sessionContracts'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api, ApiError } from '@/api/client'
import { sessionKeys } from '@/api/sessionKeys'
import type { SessionSummary } from '@/types'
import { useSessionSelection } from '../useSessionSelection'

const cachedSession: SessionSummary = {
  id: 'session-1',
  title: 'Cached session',
  created_by_user_id: 'user-1',
  status: 'idle',
  authoring_compute_pool_id: null,
  authoring_pool_version: 0,
  pending_directive_count: 0,
  open_transcript_id: null,
  active_runtime: null,
  created_at: '2026-11-05T12:00:00.000000Z',
  last_activity: '2026-11-05T12:00:00.000000Z',
}

const exactKey = sessionKeys.session('lab-1', cachedSession.id)

function harness(initial: SessionSummary | undefined) {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false, staleTime: Infinity, gcTime: Infinity } },
  })
  queryClient.setQueryData(sessionKeys.sessions('lab-1'), [])
  queryClient.setQueryData(exactKey, initial)
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  )
  return { queryClient, wrapper }
}

describe('useSessionSelection', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('lets confirmed absence override a stale collection response arriving during the exact read', async () => {
    const { queryClient, wrapper } = harness(cachedSession)
    let rejectExact!: (error: Error) => void
    vi.spyOn(api, 'get').mockImplementation(() => new Promise((_resolve, reject) => {
      rejectExact = reject
    }))
    const { result } = renderHook(() => useSessionSelection('lab-1', cachedSession.id), { wrapper })
    let refresh!: Promise<void>
    act(() => {
      refresh = queryClient.refetchQueries({ queryKey: exactKey, exact: true })
    })
    await act(async () => {
      queryClient.setQueryData(sessionKeys.sessions('lab-1'), [cachedSession])
    })
    await waitFor(() => expect(result.current.listedSession).toEqual(cachedSession))

    await act(async () => {
      rejectExact(new ApiError(404, 'Not Found', {
        failure: {
          kind: 'not_found', code: 'not_found', message: 'Session not found',
          retryable: false, certainty: 'known',
        },
      }))
      await refresh
    })

    expect(queryClient.getQueryData(exactKey)).toBeNull()
    await waitFor(() => expect(result.current.session).toBeNull())
    expect(result.current.loading).toBe(false)
    expect(result.current.unavailable).toBe(false)
  })

  it('keeps confirmed absence across remounts and failed refreshes until a successful read', async () => {
    const { queryClient, wrapper } = harness(cachedSession)
    const networkError = new TypeError('Failed to fetch')
    const restoredSession = { ...cachedSession, title: 'Available again' }
    const get = vi.spyOn(api, 'get')
      .mockRejectedValueOnce(new ApiError(404, 'Not Found', {
        failure: {
          kind: 'not_found',
          code: 'not_found',
          message: 'Session not found',
          retryable: false,
          certainty: 'known',
        },
      }))
      .mockRejectedValueOnce(networkError)
      .mockResolvedValueOnce(sessionWire(restoredSession))
    const first = renderHook(() => useSessionSelection('lab-1', cachedSession.id), { wrapper })

    expect(first.result.current.session).toEqual(cachedSession)
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: exactKey, exact: true })
    })
    await waitFor(() => expect(first.result.current.session).toBeNull())
    expect(queryClient.getQueryState(exactKey)).toMatchObject({ data: null, error: null, status: 'success' })

    first.unmount()
    const { result } = renderHook(() => useSessionSelection('lab-1', cachedSession.id), { wrapper })
    expect(result.current.session).toBeNull()
    expect(get).toHaveBeenCalledExactlyOnceWith('/v1/labs/lab-1/sessions/session-1')

    await act(async () => {
      await queryClient.refetchQueries({ queryKey: exactKey, exact: true })
    })
    expect(queryClient.getQueryState(exactKey)).toMatchObject({ data: null, error: networkError })
    expect(result.current.session).toBeNull()
    expect(result.current.loading).toBe(false)
    expect(result.current.unavailable).toBe(false)

    await act(async () => {
      await queryClient.refetchQueries({ queryKey: exactKey, exact: true })
    })
    await waitFor(() => {
      expect(result.current.session).toEqual(restoredSession)
    })
    expect(queryClient.getQueryState(exactKey)).toMatchObject({ data: restoredSession, error: null })
    expect(get).toHaveBeenCalledTimes(3)
  })

  it.each([
    { outcome: 'a transient failure', error: new TypeError('Failed to fetch') },
    { outcome: 'an unstructured 404', error: new ApiError(404, 'Not Found') },
  ])('retains an existing session after $outcome', async ({ error }) => {
    const { queryClient, wrapper } = harness(cachedSession)
    vi.spyOn(api, 'get').mockRejectedValue(error)
    const { result } = renderHook(() => useSessionSelection('lab-1', cachedSession.id), { wrapper })

    await act(async () => {
      await queryClient.refetchQueries({ queryKey: exactKey, exact: true })
    })

    expect(queryClient.getQueryState(exactKey)).toMatchObject({ data: cachedSession, error })
    expect(result.current.session).toEqual(cachedSession)
    expect(result.current.unavailable).toBe(false)
  })

  it('keeps an initial transport failure unavailable rather than treating it as absence', async () => {
    const { wrapper } = harness(undefined)
    vi.spyOn(api, 'get').mockRejectedValue(new TypeError('Failed to fetch'))
    const { result } = renderHook(() => useSessionSelection('lab-1', cachedSession.id), { wrapper })

    await waitFor(() => expect(result.current.unavailable).toBe(true))
    expect(result.current.session).toBeNull()
    expect(result.current.loading).toBe(false)
  })
})
