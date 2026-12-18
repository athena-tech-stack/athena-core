import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { api } from '@/api/client'
import type {
  AgentAuthority,
  ApiCredentialKind,
  ApiCredentialRecord,
  AssignableLabRolesResponse,
  CreatedApiCredential,
  CustomLabRoleRecord,
  CustomTeamRoleRecord,
  LabAccessProjection,
  LabRoleRef,
  LabRolesResponse,
  TeamRole,
  TeamRoleRef,
  TeamRolesResponse,
} from '@/types'

export const rbacQueryKeys = {
  agentAuthority: (labId: string, sessionId: string | null, agentId: string | null) =>
    ['labs', labId, 'sessions', sessionId, 'agents', agentId, 'authority'] as const,
  labAccess: (labId: string) => ['labs', labId, 'access'] as const,
  labRoles: (labId: string) => ['labs', labId, 'roles'] as const,
  assignableLabRoles: (labId: string) => ['labs', labId, 'roles', 'assignable'] as const,
  labCredentials: (labId: string, kind?: ApiCredentialKind) =>
    ['labs', labId, 'api-credentials', kind ?? 'all'] as const,
  teamRoles: (teamId: string) => ['teams', teamId, 'roles'] as const,
  teamCredentials: (teamId: string) => ['teams', teamId, 'api-credentials'] as const,
}

export function useLabAccess(labId: string, enabled = true) {
  return useQuery({
    queryKey: rbacQueryKeys.labAccess(labId),
    queryFn: () => api.get<LabAccessProjection>(`/labs/${labId}/access`),
    enabled: Boolean(labId) && enabled,
  })
}

export function useUpdateLabDefaultTeamRole(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (default_team_role: LabRoleRef | null) =>
      api.patch<LabAccessProjection>(`/labs/${labId}/access`, { default_team_role }),
    onSuccess: (data) => {
      queryClient.setQueryData(rbacQueryKeys.labAccess(labId), data)
    },
  })
}

export function useUpsertLabMember(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({ userId, role }: { userId: string; role: LabRoleRef }) =>
      api.put<LabAccessProjection>(`/labs/${labId}/members/${userId}`, { role }),
    onSuccess: (data) => {
      queryClient.setQueryData(rbacQueryKeys.labAccess(labId), data)
    },
  })
}

export function useRemoveLabMember(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (userId: string) => api.delete<void>(`/labs/${labId}/members/${userId}`),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: rbacQueryKeys.labAccess(labId) })
    },
  })
}

export function useLabRoles(labId: string, enabled = true) {
  return useQuery({
    queryKey: rbacQueryKeys.labRoles(labId),
    queryFn: () => api.get<LabRolesResponse>(`/labs/${labId}/roles`),
    enabled: Boolean(labId) && enabled,
  })
}

export function useAssignableLabRoles(labId: string, enabled = true) {
  return useQuery({
    queryKey: rbacQueryKeys.assignableLabRoles(labId),
    queryFn: () => api.get<AssignableLabRolesResponse>(`/labs/${labId}/roles/assignable`),
    enabled: Boolean(labId) && enabled,
  })
}

export function useCreateLabRole(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (body: { name: string; description?: string | null; actions: string[] }) =>
      api.post<CustomLabRoleRecord>(`/labs/${labId}/roles`, body),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: rbacQueryKeys.labRoles(labId) })
      queryClient.invalidateQueries({ queryKey: rbacQueryKeys.assignableLabRoles(labId) })
    },
  })
}

export function useUpdateLabRole(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({
      roleId,
      ...body
    }: {
      roleId: string
      name?: string
      description?: string | null
      actions?: string[]
    }) => api.patch<CustomLabRoleRecord>(`/labs/${labId}/roles/${roleId}`, body),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: rbacQueryKeys.labRoles(labId) })
      queryClient.invalidateQueries({ queryKey: rbacQueryKeys.assignableLabRoles(labId) })
    },
  })
}

export function useDeleteLabRole(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (roleId: string) => api.delete<void>(`/labs/${labId}/roles/${roleId}`),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: rbacQueryKeys.labRoles(labId) })
      queryClient.invalidateQueries({ queryKey: rbacQueryKeys.assignableLabRoles(labId) })
    },
  })
}

export function useLabApiCredentials(labId: string, kind?: ApiCredentialKind, enabled = true) {
  return useQuery({
    queryKey: rbacQueryKeys.labCredentials(labId, kind),
    queryFn: () =>
      api.get<{ credentials: ApiCredentialRecord[] }>(
        `/labs/${labId}/api-credentials`,
        kind ? { kind } : undefined,
      ),
    enabled: Boolean(labId) && enabled,
  })
}

export function useCreateLabApiCredential(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (body: {
      kind: 'lab_api_key' | 'lab_mcp'
      name: string
      role: LabRoleRef
      expires_at?: string | null
    }) => api.post<CreatedApiCredential>(`/labs/${labId}/api-credentials`, body),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['labs', labId, 'api-credentials'] })
    },
  })
}

export function useRevokeLabApiCredential(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (credentialId: string) =>
      api.delete<void>(`/labs/${labId}/api-credentials/${credentialId}`),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['labs', labId, 'api-credentials'] })
    },
  })
}

export function useTeamRoles(teamId: string, enabled = true) {
  return useQuery({
    queryKey: rbacQueryKeys.teamRoles(teamId),
    queryFn: () => api.get<TeamRolesResponse>(`/teams/${teamId}/roles`),
    enabled: Boolean(teamId) && enabled,
  })
}

export function useCreateTeamRole(teamId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (body: { name: string; description?: string | null; actions: string[] }) =>
      api.post<CustomTeamRoleRecord>(`/teams/${teamId}/roles`, body),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: rbacQueryKeys.teamRoles(teamId) })
    },
  })
}

export function useUpdateTeamRole(teamId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({
      roleId,
      ...body
    }: {
      roleId: string
      name?: string
      description?: string | null
      actions?: string[]
    }) => api.patch<CustomTeamRoleRecord>(`/teams/${teamId}/roles/${roleId}`, body),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: rbacQueryKeys.teamRoles(teamId) })
      queryClient.invalidateQueries({ queryKey: ['teams', teamId, 'members'] })
    },
  })
}

export function useDeleteTeamRole(teamId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (roleId: string) => api.delete<void>(`/teams/${teamId}/roles/${roleId}`),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: rbacQueryKeys.teamRoles(teamId) })
    },
  })
}

export function useUpdateTeamMemberRole(teamId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({ userId, role }: { userId: string; role: TeamRoleRef }) =>
      api.patch<void>(`/teams/${teamId}/members/${userId}`, { role }),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['teams', teamId, 'members'] })
      queryClient.invalidateQueries({ queryKey: rbacQueryKeys.teamRoles(teamId) })
    },
  })
}

export function useTeamApiCredentials(teamId: string, enabled = true) {
  return useQuery({
    queryKey: rbacQueryKeys.teamCredentials(teamId),
    queryFn: () =>
      api.get<{ credentials: ApiCredentialRecord[] }>(`/teams/${teamId}/api-credentials`),
    enabled: Boolean(teamId) && enabled,
  })
}

export function useCreateTeamApiCredential(teamId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (body: { name: string; role: TeamRole | TeamRoleRef; expires_at?: string | null }) =>
      api.post<CreatedApiCredential>(`/teams/${teamId}/api-credentials`, body),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: rbacQueryKeys.teamCredentials(teamId) })
    },
  })
}

export function useRevokeTeamApiCredential(teamId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (credentialId: string) =>
      api.delete<void>(`/teams/${teamId}/api-credentials/${credentialId}`),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: rbacQueryKeys.teamCredentials(teamId) })
    },
  })
}

export function useAgentAuthority(labId: string, sessionId: string | null, agentId: string | null) {
  return useQuery({
    queryKey: rbacQueryKeys.agentAuthority(labId, sessionId, agentId),
    queryFn: () => api.get<AgentAuthority>(`/labs/${labId}/sessions/${sessionId}/agents/${agentId}/authority`),
    enabled: Boolean(labId && sessionId && agentId),
  })
}

export function useUpdateAgentAuthority(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({
      sessionId,
      agentId,
      authority,
    }: {
      sessionId: string
      agentId: string
      authority: AgentAuthority
    }) =>
      api.patch<{ agent_id: string; authority: AgentAuthority; effective_role_name: string }>(
        `/labs/${labId}/sessions/${sessionId}/agents/${agentId}/authority`,
        { authority },
      ),
    onSuccess: async (updated, { sessionId, agentId }) => {
      const key = rbacQueryKeys.agentAuthority(labId, sessionId, agentId)
      await queryClient.cancelQueries({ queryKey: key, exact: true })
      queryClient.setQueryData(key, updated.authority)
    },
  })
}
