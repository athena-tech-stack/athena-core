import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { useAuthStore } from '@/stores/auth'
import { api } from '../client'
import {
  useAcceptInvite,
  useCreateInvite,
  useInviteStatus,
  useMyTeams,
  useRemoveTeamMember,
  useRevokeInvite,
  useSelectTeam,
  useTeamInvites,
  useTeamMembers,
} from '../hooks/team'

function makeHarness() {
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

describe('team hook contracts', () => {
  afterEach(() => {
    useAuthStore.setState({ token: null })
    vi.restoreAllMocks()
  })

  it('scopes team discovery to authenticated users', async () => {
    const get = vi.spyOn(api, 'get').mockResolvedValue([{ id: 'team-1' }])
    const { wrapper } = makeHarness()
    const disabled = renderHook(() => useMyTeams(), { wrapper })

    expect(disabled.result.current.fetchStatus).toBe('idle')
    expect(get).not.toHaveBeenCalled()
    disabled.unmount()

    useAuthStore.setState({ token: 'access-token' })
    const enabled = renderHook(() => useMyTeams(), { wrapper })
    await waitFor(() => expect(enabled.result.current.data).toEqual([{ id: 'team-1' }]))
    expect(get).toHaveBeenCalledWith('/teams')
  })

  it('enables invite status only with both invite and auth tokens', async () => {
    const get = vi.spyOn(api, 'get').mockResolvedValue({ status: 'pending' })
    const { wrapper } = makeHarness()
    const missingInvite = renderHook(() => useInviteStatus('', 'auth-token'), { wrapper })
    const missingAuth = renderHook(() => useInviteStatus('invite-token', null), { wrapper })

    expect(missingInvite.result.current.fetchStatus).toBe('idle')
    expect(missingAuth.result.current.fetchStatus).toBe('idle')
    expect(get).not.toHaveBeenCalled()
    missingInvite.unmount()
    missingAuth.unmount()

    const enabled = renderHook(
      () => useInviteStatus('invite-token', 'auth-token'),
      { wrapper },
    )
    await waitFor(() => expect(enabled.result.current.data).toEqual({ status: 'pending' }))
    expect(get).toHaveBeenCalledWith('/teams/invites/invite-token/status')
  })

  it('loads members and invites only for a concrete team', async () => {
    const get = vi.spyOn(api, 'get')
      .mockResolvedValueOnce([{ id: 'member-1' }])
      .mockResolvedValueOnce([{ id: 'invite-1' }])
    const { wrapper } = makeHarness()
    const disabledMembers = renderHook(() => useTeamMembers(''), { wrapper })
    const disabledInvites = renderHook(() => useTeamInvites(''), { wrapper })
    const capabilityDisabledInvites = renderHook(() => useTeamInvites('team-1', false), { wrapper })
    expect(disabledMembers.result.current.fetchStatus).toBe('idle')
    expect(disabledInvites.result.current.fetchStatus).toBe('idle')
    expect(capabilityDisabledInvites.result.current.fetchStatus).toBe('idle')
    disabledMembers.unmount()
    disabledInvites.unmount()
    capabilityDisabledInvites.unmount()

    const members = renderHook(() => useTeamMembers('team-1'), { wrapper })
    await waitFor(() => expect(members.result.current.data).toEqual([{ id: 'member-1' }]))
    const invites = renderHook(() => useTeamInvites('team-1'), { wrapper })
    await waitFor(() => expect(invites.result.current.data).toEqual([{ id: 'invite-1' }]))

    expect(get).toHaveBeenNthCalledWith(1, '/teams/team-1/members')
    expect(get).toHaveBeenNthCalledWith(2, '/teams/team-1/invites')
  })

  it('creates, revokes, and removes against exact team resources', async () => {
    const post = vi.spyOn(api, 'post').mockResolvedValue({ id: 'invite-1' })
    const remove = vi.spyOn(api, 'delete').mockResolvedValue(undefined)
    const { queryClient, wrapper } = makeHarness()
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')
    const create = renderHook(() => useCreateInvite(), { wrapper })
    const revoke = renderHook(() => useRevokeInvite(), { wrapper })
    const member = renderHook(() => useRemoveTeamMember(), { wrapper })

    await act(async () => {
      await create.result.current.mutateAsync({
        teamId: 'team-1',
        data: { email: 'person@example.com', role: 'member' },
      })
      await revoke.result.current.mutateAsync({ teamId: 'team-1', inviteId: 'invite-1' })
      await member.result.current.mutateAsync({ teamId: 'team-1', userId: 'user-2' })
    })

    expect(post).toHaveBeenCalledWith('/teams/team-1/invites', {
      email: 'person@example.com',
      role: 'member',
    })
    expect(remove).toHaveBeenNthCalledWith(1, '/teams/team-1/invites/invite-1')
    expect(remove).toHaveBeenNthCalledWith(2, '/teams/team-1/members/user-2')
    expect(invalidate).toHaveBeenCalledWith({ queryKey: ['teams', 'team-1', 'invites'] })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: ['teams', 'team-1', 'members'] })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: ['teams'] })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: ['teams', 'team-1'] })
  })

  it('accepts invitations and refreshes active-team projections', async () => {
    const post = vi.spyOn(api, 'post').mockResolvedValue({ id: 'membership-1' })
    const { queryClient, wrapper } = makeHarness()
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')
    const { result } = renderHook(() => useAcceptInvite(), { wrapper })

    await act(async () => {
      await result.current.mutateAsync({ token: 'invite-token' })
    })

    expect(post).toHaveBeenCalledWith('/teams/invites/accept', { token: 'invite-token' })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: ['currentUser'] })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: ['teams'] })
  })

  it('does not apply success cache effects when a mutation fails', async () => {
    const failure = new Error('invite rejected')
    vi.spyOn(api, 'post').mockRejectedValue(failure)
    const { queryClient, wrapper } = makeHarness()
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')
    const { result } = renderHook(() => useCreateInvite(), { wrapper })

    await expect(result.current.mutateAsync({
      teamId: 'team-1',
      data: { email: 'person@example.com', role: 'admin' },
    })).rejects.toBe(failure)
    expect(invalidate).not.toHaveBeenCalled()
  })

  it('selects the server-returned team without inventing absent cache entries', async () => {
    vi.spyOn(api, 'post').mockResolvedValue({ selected_team_id: 'team-2' })
    const { queryClient, wrapper } = makeHarness()
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')
    const { result } = renderHook(() => useSelectTeam(), { wrapper })

    await act(async () => {
      await result.current.mutateAsync('requested-team')
    })

    expect(api.post).toHaveBeenCalledWith('/teams/requested-team/select')
    expect(queryClient.getQueryData(['currentUser'])).toBeUndefined()
    expect(queryClient.getQueryData(['teams'])).toBeUndefined()
    expect(invalidate).toHaveBeenCalledWith({ queryKey: ['currentUser'] })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: ['teams'] })
  })
})
