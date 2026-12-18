import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'

import { api } from '../client'
import { invalidateActiveTeamQueries } from '../cacheInvalidation'
import { teamAccessKeys } from '../queryKeys'
import { useAuthStore } from '@/stores/auth'
import type { InviteStatus, TeamRole, TeamSummary, User } from '@/types'

// Teams
export function useMyTeams() {
  const token = useAuthStore((state) => state.token)
  return useQuery({
    queryKey: ['teams'],
    queryFn: () => api.get<TeamSummary[]>('/teams'),
    staleTime: 300_000,
    enabled: !!token,
  })
}

export function useSelectTeam() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (teamId: string) => api.post<{ selected_team_id: string }>(`/teams/${teamId}/select`),
    onSuccess: ({ selected_team_id: selectedTeamId }) => {
      queryClient.setQueryData<User>(['currentUser'], (current) => (
        current ? { ...current, selected_team_id: selectedTeamId } : current
      ))
      queryClient.setQueryData<TeamSummary[]>(['teams'], (current) => current?.map((team) => ({
        ...team,
        is_selected: team.id === selectedTeamId,
      })))
      invalidateActiveTeamQueries(queryClient)
    },
  })
}

export function useInviteStatus(token: string, authToken: string | null) {
  return useQuery({
    queryKey: ['teams', 'invite-status', token, authToken],
    queryFn: () => api.get<InviteStatus>(`/teams/invites/${token}/status`),
    enabled: !!token && !!authToken,
    staleTime: 0,
    gcTime: 0,
  })
}

export function useTeamMembers(teamId: string) {
  return useQuery({
    queryKey: ['teams', teamId, 'members'],
    queryFn: () => api.get<Array<{
      id: string
      team_id: string
      user_id: string
      user_email: string | null
      user_display_name: string | null
      role: TeamRole
      custom_role_id?: string | null
      custom_role_name?: string | null
      created_at: string
    }>>(`/teams/${teamId}/members`),
    enabled: !!teamId,
  })
}

export function useTeamInvites(teamId: string, enabled = true) {
  return useQuery({
    queryKey: ['teams', teamId, 'invites'],
    queryFn: () => api.get<Array<{
      id: string
      team_id: string
      email: string
      role: TeamRole
      status: string
      created_at: string
      expires_at: string
    }>>(`/teams/${teamId}/invites`),
    enabled: !!teamId && enabled,
  })
}

export function useCreateInvite() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({ teamId, data }: { teamId: string; data: { email: string; role: TeamRole } }) =>
      api.post(`/teams/${teamId}/invites`, data),
    onSuccess: (_, variables) => {
      queryClient.invalidateQueries({ queryKey: ['teams', variables.teamId, 'invites'] })
      queryClient.invalidateQueries({ queryKey: ['teams'] })
      queryClient.invalidateQueries({ queryKey: teamAccessKeys.root(variables.teamId) })
    },
  })
}

export function useRevokeInvite() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({ teamId, inviteId }: { teamId: string; inviteId: string }) =>
      api.delete(`/teams/${teamId}/invites/${inviteId}`),
    onSuccess: (_, variables) => {
      queryClient.invalidateQueries({ queryKey: ['teams', variables.teamId, 'invites'] })
      queryClient.invalidateQueries({ queryKey: ['teams'] })
      queryClient.invalidateQueries({ queryKey: teamAccessKeys.root(variables.teamId) })
    },
  })
}

export function useAcceptInvite() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (data: { token: string }) =>
      api.post<{
        id: string
        team_id: string
        user_id: string
        user_email: string | null
        user_display_name: string | null
        role: TeamRole
        created_at: string
      }>('/teams/invites/accept', data),
    onSuccess: () => {
      invalidateActiveTeamQueries(queryClient)
    },
  })
}

export function useRemoveTeamMember() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({ teamId, userId }: { teamId: string; userId: string }) =>
      api.delete(`/teams/${teamId}/members/${userId}`),
    onSuccess: (_, variables) => {
      queryClient.invalidateQueries({ queryKey: ['teams', variables.teamId, 'members'] })
      queryClient.invalidateQueries({ queryKey: ['teams'] })
      queryClient.invalidateQueries({ queryKey: teamAccessKeys.root(variables.teamId) })
    },
  })
}
