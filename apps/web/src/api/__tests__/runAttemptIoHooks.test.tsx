import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '../client'
import { useRunAttemptIo } from '../hooks/runs'
import { runKeys } from '../queryKeys'
import type { RunAttemptIo } from '@/types'

function queryWrapper(queryClient: QueryClient) {
  return function Wrapper({ children }: { children: ReactNode }) {
    return <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  }
}

describe('useRunAttemptIo', () => {
  afterEach(() => vi.restoreAllMocks())

  it('loads and caches the canonical attempt I/O projection', async () => {
    const response: RunAttemptIo = {
      run_id: 'run-1',
      attempt_id: 'attempt-1',
      inputs: [{ name: 'count', state: 'resolved', value: { kind: 'json', value: 26 } }],
      outputs: [{ name: 'result', state: 'unavailable', reason: 'not_produced' }],
    }
    const get = vi.spyOn(api, 'get').mockResolvedValue(response)
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })

    const { result } = renderHook(
      () => useRunAttemptIo('run-1', 'attempt-1'),
      { wrapper: queryWrapper(queryClient) },
    )

    await waitFor(() => expect(result.current.isSuccess).toBe(true))
    expect(get).toHaveBeenCalledWith('/runs/run-1/attempts/attempt-1/io')
    expect(queryClient.getQueryData(runKeys.attemptIo('run-1', 'attempt-1'))).toEqual(response)
  })

  it('does not request I/O without both durable identities', () => {
    const get = vi.spyOn(api, 'get')
    const queryClient = new QueryClient()

    const { result } = renderHook(
      () => useRunAttemptIo('run-1', ''),
      { wrapper: queryWrapper(queryClient) },
    )

    expect(result.current.fetchStatus).toBe('idle')
    expect(get).not.toHaveBeenCalled()
  })
})
