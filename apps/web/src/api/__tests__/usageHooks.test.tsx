import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '../client'
import {
  usePersonalUsage,
  useTeamStorageBreakdown,
  useTeamStorageSummary,
} from '../hooks/usage'

vi.mock('../hooks/auth', () => ({
  useActiveTeamId: () => 'team-1',
}))

function buildWrapper() {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
    },
  })

  return ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  )
}

describe('usage hooks', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('loads personal usage within the active team scope', async () => {
    const getSpy = vi.spyOn(api, 'get').mockResolvedValue({
      total_cost_usd: 0,
      items: [],
    })

    renderHook(() => usePersonalUsage(), {
      wrapper: buildWrapper(),
    })

    await waitFor(() => {
      expect(getSpy).toHaveBeenCalledWith('/teams/team-1/usage/me', { days: 30 })
    })
  })

  it('loads team storage summary from the team usage storage route', async () => {
    const getSpy = vi.spyOn(api, 'get').mockResolvedValue({
      billable_storage_bytes: 250,
      limit_bytes: 1000,
      usage_percent: 25,
      managed_artifact_bytes: 200,
      code_bundle_bytes: 50,
    })

    const { result } = renderHook(() => useTeamStorageSummary(), {
      wrapper: buildWrapper(),
    })

    await waitFor(() => {
      expect(getSpy).toHaveBeenCalledWith('/teams/team-1/usage/storage')
    })
    await waitFor(() => {
      expect(result.current.data?.billable_storage_bytes).toBe(250)
    })
  })

  it('loads the storage breakdown only after the caller enables it', async () => {
    const getSpy = vi.spyOn(api, 'get').mockResolvedValue({
      labs: [],
    })

    const { rerender } = renderHook(
      ({ enabled }) => useTeamStorageBreakdown(enabled),
      {
        initialProps: { enabled: false },
        wrapper: buildWrapper(),
      },
    )

    expect(getSpy).not.toHaveBeenCalled()

    rerender({ enabled: true })

    await waitFor(() => {
      expect(getSpy).toHaveBeenCalledWith('/teams/team-1/usage/storage/breakdown')
    })
  })
})
