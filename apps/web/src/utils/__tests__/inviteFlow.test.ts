import { QueryClient } from '@tanstack/react-query'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '@/api/client'
import { getPostAuthInviteDestination } from '@/utils/inviteFlow'

describe('inviteFlow', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('accepts ready invites and invalidates active-team caches', async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
      },
    })
    queryClient.setQueryData(['currentUser'], { id: 'user-1' })
    queryClient.setQueryData(['teams'], [{ id: 'team-1' }])
    queryClient.setQueryData(['teams', 'team-1', 'labs'], { labs: [], total: 0 })

    vi.spyOn(api, 'get').mockResolvedValue({
      team_name: 'Target Team',
      state: 'already_member',
    })
    const postSpy = vi.spyOn(api, 'post').mockResolvedValue({})

    await expect(getPostAuthInviteDestination('token-123', queryClient)).resolves.toBe(
      '/app/settings?tab=team&joined=true',
    )

    expect(postSpy).toHaveBeenCalledWith('/teams/invites/accept', { token: 'token-123' })
    expect(queryClient.getQueryState(['currentUser'])?.isInvalidated).toBe(true)
    expect(queryClient.getQueryState(['teams'])?.isInvalidated).toBe(true)
    expect(queryClient.getQueryState(['teams', 'team-1', 'labs'])?.isInvalidated).toBe(true)
  })

  it('falls back to the invite page without invalidating caches when accept is skipped', async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
      },
    })
    queryClient.setQueryData(['currentUser'], { id: 'user-1' })
    queryClient.setQueryData(['teams'], [{ id: 'team-1' }])

    vi.spyOn(api, 'get').mockRejectedValue(new Error('status failed'))
    const postSpy = vi.spyOn(api, 'post').mockResolvedValue({})

    await expect(getPostAuthInviteDestination('token-123', queryClient)).resolves.toBe(
      '/invite/token-123',
    )

    expect(postSpy).not.toHaveBeenCalled()
    expect(queryClient.getQueryState(['currentUser'])?.isInvalidated).toBe(false)
    expect(queryClient.getQueryState(['teams'])?.isInvalidated).toBe(false)
  })
})
