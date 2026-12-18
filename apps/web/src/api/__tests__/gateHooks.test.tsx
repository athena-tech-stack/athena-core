import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '../client'
import {
  gateMutationIntent,
  useGateFirings,
  usePendingGateBudgetIds,
  useRunOverlay,
  useSetGateBudget,
} from '../hooks/gates'
import type { JsonValue } from '@bufbuild/protobuf'

function createWrapper() {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  })
  return function Wrapper({ children }: { children: ReactNode }) {
    return <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  }
}

function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (error: Error) => void
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise
    reject = rejectPromise
  })
  return { promise, resolve, reject }
}

const response = {
  id: 'gate-1', runId: 'run-1', source: 'GATE_SOURCE_RUNTIME',
  definition: { name: 'Gate', predicate: { runStatus: { status: 'RUN_STATUS_FAILED' } },
    actions: [{ pause: {} }], budget: { remaining: '0' } },
  activeFromSequence: '1', createdAt: '2026-07-28T00:00:00Z', updatedAt: '2026-07-28T00:00:00Z',
  predicateDisplay: { label: 'Run', detail: 'failed' },
}

describe('gate hooks', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('updates on/off state through budget without an enable alias', async () => {
    const put = vi.spyOn(api, 'put').mockResolvedValue(response)
    const { result } = renderHook(() => useSetGateBudget(), { wrapper: createWrapper() })
    const intent = gateMutationIntent()

    await act(async () => {
      await result.current.mutateAsync({
        runId: 'run-1',
        gateId: 'gate-1',
        budget: 0,
        intent,
      })
    })

    expect(put).toHaveBeenCalledWith(
      '/v1/runs/run-1/overlay/gates/gate-1/budget',
      { budget: { remaining: '0' }, idempotency_key: intent.idempotencyKey },
    )
  })

  it('tracks concurrent gate updates independently across success, failure, and run changes', async () => {
    const first = deferred<JsonValue>()
    const second = deferred<JsonValue>()
    const otherRun = deferred<JsonValue>()
    const put = vi.spyOn(api, 'put')
      .mockReturnValueOnce(first.promise)
      .mockReturnValueOnce(second.promise)
      .mockReturnValueOnce(otherRun.promise)
    const { result, rerender } = renderHook(({ runId }) => ({
      mutation: useSetGateBudget(),
      pendingGateIds: usePendingGateBudgetIds(runId),
    }), {
      initialProps: { runId: 'run-1' },
      wrapper: createWrapper(),
    })

    act(() => {
      for (const [runId, gateId] of [['run-1', 'gate-1'], ['run-1', 'gate-2'], ['run-2', 'gate-1']]) {
        result.current.mutation.mutate({ runId, gateId, budget: 0, intent: gateMutationIntent() })
      }
    })
    await waitFor(() => expect(put).toHaveBeenCalledTimes(3))
    await waitFor(() => expect(result.current.pendingGateIds).toEqual(['gate-1', 'gate-2']))

    // Changing the viewed run must not carry pending state from the previous run.
    rerender({ runId: 'run-2' })
    expect(result.current.pendingGateIds).toEqual(['gate-1'])
    rerender({ runId: 'run-1' })
    expect(result.current.pendingGateIds).toEqual(['gate-1', 'gate-2'])

    await act(async () => { second.resolve(response) })
    await waitFor(() => expect(result.current.pendingGateIds).toEqual(['gate-1']))

    await act(async () => { first.reject(new Error('Budget update failed')) })
    await waitFor(() => expect(result.current.pendingGateIds).toEqual([]))
    rerender({ runId: 'run-2' })
    expect(result.current.pendingGateIds).toEqual(['gate-1'])

    await act(async () => { otherRun.resolve(response) })
    await waitFor(() => expect(result.current.pendingGateIds).toEqual([]))
  })

  it('keeps the changed gate pending until the overlay refresh completes', async () => {
    const overlay = { runId: 'run-1', gates: [] }
    const refreshedOverlay = deferred<JsonValue>()
    const get = vi.spyOn(api, 'get')
      .mockResolvedValueOnce(overlay)
      .mockReturnValueOnce(refreshedOverlay.promise)
    vi.spyOn(api, 'put').mockResolvedValue(response)
    const { result } = renderHook(() => ({
      mutation: useSetGateBudget(),
      overlay: useRunOverlay('run-1'),
      pendingGateIds: usePendingGateBudgetIds('run-1'),
    }), { wrapper: createWrapper() })
    await waitFor(() => expect(result.current.overlay.isSuccess).toBe(true))

    act(() => {
      result.current.mutation.mutate({
        runId: 'run-1', gateId: 'gate-1', budget: 0, intent: gateMutationIntent(),
      })
    })
    await waitFor(() => expect(get).toHaveBeenCalledTimes(2))
    await waitFor(() => expect(result.current.overlay.isFetching).toBe(true))
    expect(result.current.pendingGateIds).toEqual(['gate-1'])

    await act(async () => { refreshedOverlay.resolve(overlay) })
    await waitFor(() => expect(result.current.pendingGateIds).toEqual([]))
    expect(result.current.overlay.isFetching).toBe(false)
  })

  it('loads firing history with decimal-string keyset cursors', async () => {
    const get = vi.spyOn(api, 'get').mockResolvedValue({
      firings: [],
      hasMore: false,
      nextBeforeSequence: null,
    })
    const { result } = renderHook(
      () => useGateFirings('run-1', 'gate-1', { pageSize: 25 }),
      { wrapper: createWrapper() },
    )

    await waitFor(() => expect(result.current.isSuccess).toBe(true))

    expect(get).toHaveBeenCalledWith(
      '/v1/runs/run-1/overlay/gates/gate-1/firings',
      { limit: 25, before_sequence: undefined },
    )
  })
})
